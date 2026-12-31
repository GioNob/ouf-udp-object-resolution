set local lock_timeout='30s';

-- The owner already validated the correspondence when sealing the comparison.
-- Join its APPLIED generation, never a draft, a row number or a column sample.
create view ouf_udp.reference_key_publication with (security_barrier=true) as
select g.tenant_id,g.source_id,g.partition_id,g.visible_hash,g.seq,p.bundle,
       c.lot->>'partitionKey' partition_key,j.request::jsonb->'identityPlan' identity_plan,
       coalesce(m.same_identity,true) same_identity,v.state_hash,
       (select d.definition from ouf_udp.lot_reference_definition d
         where d.tenant_id=g.tenant_id and d.kind='tipo' and d.name=g.partition_id
         order by d.version desc limit 1) declaration
from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref and not p.revoked
left join ouf_udp.csv_source s on s.tenant=g.tenant_id and s.source_id=g.source_id
left join ouf_udp.csv_comparison j on j.source=s.id and j.generation=s.head
  and j.publication=c.bundle_ref and j.state='APPLIED' and j.seq=g.seq
left join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
where g.source_id like 'csv-%';

-- One existing plan per event, only the head can consume the wakeup.
alter table ouf_udp.reference_plan
  add column change_no bigint not null default 1,
  add column checked_no bigint not null default 0,
  add column key_id text,
  add column source_proof text,
  add column automatic boolean not null default true;
-- Preserve existing evidence on recheck. Never infer a missing decision from a later offer.
update ouf_udp.reference_plan set key_id=spec->>'keyId' where spec->>'keyId' is not null;
update ouf_udp.reference_plan set automatic=false where status in ('NEEDS_REVIEW','REVOKED');
create index reference_dependency_target on ouf_udp.reference_event
  (tenant_id,(payload#>>'{binding,spec,target,sourceId}'),(payload#>>'{binding,spec,target,type}'));
create index reference_dependency_source on ouf_udp.reference_event(tenant_id,source_id);
create index reference_dependency_columns on ouf_udp.reference_event using gin
  ((payload#>'{binding,spec,components}') jsonb_path_ops);
create index reference_plan_changed on ouf_udp.reference_plan(due,event_id) where automatic;

create function ouf_udp.reference_changed() returns trigger language plpgsql as $$
declare part text; tenant text; src text;
begin
  if tg_table_name='lot_partition' then
    part:=new.id;
  elsif tg_table_name='lot_reference_definition' then
    if new.kind<>'tipo' then return new; end if;
    part:=new.name;
  else
    select c.partition_id into part from ouf_udp.lot_candidate c
      where c.bundle_ref=new.bundle_ref and c.state='PROMOTED' limit 1;
  end if;
  select p.tenant_id,p.source_id into tenant,src from ouf_udp.lot_generation g
    join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p using(bundle_ref)
    where g.partition_id=part order by g.seq desc limit 1;
  if src is null or src not like 'csv-%' then return new; end if;
  update ouf_udp.reference_plan r set change_no=change_no+1,
    due=case when r.status='WAITING' then due else clock_timestamp() end
    from ouf_udp.reference_head h where h.event_id=r.event_id and r.automatic
      and h.tenant_id=tenant and (h.source_id=src or h.payload#>>'{binding,spec,target,sourceId}'=src
        or h.payload#>>'{binding,spec,target,sourceId}' is null);
  return new;
end $$;
create trigger reference_publication_change after update of visible_hash,denied on ouf_udp.lot_partition
  for each row when (old.visible_hash is distinct from new.visible_hash or old.denied is distinct from new.denied)
  execute function ouf_udp.reference_changed();
create trigger reference_declaration_change after insert on ouf_udp.lot_reference_definition
  for each row execute function ouf_udp.reference_changed();
create trigger reference_profile_change after update of revoked,enabled on ouf_udp.lot_profile
  for each row execute function ouf_udp.reference_changed();
create trigger reference_model_change after update of same_identity on ouf_udp.lot_model
  for each row execute function ouf_udp.reference_changed();

-- D-155 uses the existing fenced queue. The deadline only signals an overdue incident.
alter table ouf_udp.lot_reference_install
  add column remote_started boolean not null default false,
  add column incident_scope text,
  add column waiting_since timestamptz,
  add column leased boolean not null default false,
  add column total_attempts bigint not null default 0,
  add column deadline timestamptz,
  add column retry_after timestamptz;
update ouf_udp.lot_reference_install set total_attempts=attempts,deadline=retry_since+interval '24 hours'
  where pending->'binding' is not null;
create view ouf_udp.reference_install_impact as
select tenant_id,coalesce(incident_scope,rule_id) as scope,min(issue_opened) opened_at,count(*) affected
from ouf_udp.lot_reference_install
where pending->'binding' is not null and issue_opened is not null
group by tenant_id,coalesce(incident_scope,rule_id);
