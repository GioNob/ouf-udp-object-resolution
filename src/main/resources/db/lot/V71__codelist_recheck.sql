-- Where the recovery of coded values has to look (CodelistRecheck). Never what is permitted: codelist_target and
-- lot_authorized are read again before every effect, as before.

-- As in V57. With "offset 0" the planner cannot open the subquery into a join, which proves the controls of every
-- publication again for each one asked.
create or replace view ouf_udp.lot_authorized with (security_barrier=true) as
select p.* from ouf_udp.lot_profile p
join ouf_udp.lot_installation i using(bundle_ref)
join ouf_udp.lot_attestation a on a.attestation_ref=i.attestation_ref and a.bundle_ref=p.bundle_ref
  and a.tenant_id=p.tenant_id and a.source_id=p.source_id and a.bundle_hash=p.bundle->>'bundleHash'
  and a.configuration_hash=p.bundle->>'configurationHash' and a.config_revision=(p.bundle->>'configRevision')::bigint
where exists(select from ouf_udp.lot_control_ready ok where ok.attestation_ref=a.attestation_ref offset 0)
  and exists(select from ouf_udp.lot_control ctl where ctl.kind='install' and ctl.tenant_id=p.tenant_id
    and ctl.source_id=p.source_id and ctl.bundle_ref=p.bundle_ref)
  and (p.bundle#>>'{source,mode}'<>'CSV' or exists(select from ouf_udp.lot_asset x where x.attestation_ref=i.attestation_ref))
  and p.enabled and not p.revoked and (a.expires_at>i.installed_at or exists(
    select from ouf_udp.lot_recheck k where k.attestation_ref=i.attestation_ref and k.effect='INSTALL'
      and k.checked_at<=i.installed_at and k.valid_until>i.installed_at
      and (k.consent_until is null or k.consent_until>extract(epoch from i.installed_at)*1000)))
  and not exists(select from ouf_udp.api_source_block b where b.tenant_id=p.tenant_id and b.source_id=p.source_id)
  and not exists(select from ouf_udp.api_property_retirement r
      where r.tenant_id=p.tenant_id and r.source_id=p.source_id and r.publication_ref<>p.bundle_ref
        and exists(select from jsonb_array_elements(p.bundle->'include') leaf
          where leaf#>>'{target,propertyIri}'=r.property_iri));

-- The publication that answers for the unit of each one: the latest installed, authorized or not.
create view ouf_udp.codelist_latest as
select origin.bundle_ref,t.bundle_ref target_ref,t.bundle target_bundle
from ouf_udp.lot_profile origin cross join lateral (
  select p.bundle_ref,p.bundle from ouf_udp.lot_profile p join ouf_udp.lot_installation i using(bundle_ref)
  where p.tenant_id=origin.tenant_id and p.source_id=origin.source_id
    and p.bundle#>>'{source,unitProfileRef,unitRef}'=origin.bundle#>>'{source,unitProfileRef,unitRef}'
    and p.bundle#>>'{source,mode}'=origin.bundle#>>'{source,mode}'
    and p.bundle#>>'{scope,typeCode}'=origin.bundle#>>'{scope,typeCode}'
  order by (p.bundle->>'configRevision')::bigint desc,i.installed_at desc,p.bundle_ref limit 1
) t;
create index lot_profile_source on ouf_udp.lot_profile(tenant_id,source_id);

-- Same rows as before. Every subquery follows one occurrence, so one answer never proves the authority of all the sources.
create or replace view ouf_udp.codelist_target with (security_barrier=true) as
select s.id,s.tenant_id,s.source_id,s.unit_ref,s.bundle_ref,s.partition_id,s.visible_hash,s.urban_id,
       s.source_revision,s.handoff_id,s.field,s.iri,s.family,s.path,s.context,s.proof,s.observation_key,s.code_key,s.created_at,
       o.id occurrence_id,o.pending_id,o.version,o.reason,o.opened_at,o.checked_hash,
       t.target_ref,t.target_bundle,leaf.value target_leaf,
       coalesce(d.payload,h.payload_json)->>'rawObjectRef' original_ref
from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
join ouf_udp.lot_profile origin on origin.bundle_ref=s.bundle_ref and origin.tenant_id=s.tenant_id and origin.source_id=s.source_id
  and origin.bundle#>>'{source,unitProfileRef,unitRef}'=s.unit_ref
join ouf_udp.codelist_latest t on t.bundle_ref=s.bundle_ref
cross join lateral jsonb_array_elements(t.target_bundle->'include') leaf
cross join lateral (select from ouf_udp.lot_authorized x where x.bundle_ref=s.bundle_ref offset 0) origin_permitted
cross join lateral (select from ouf_udp.lot_authorized x where x.bundle_ref=t.target_ref offset 0) target_permitted
left join lateral (select true visible from ouf_udp.lot_current l where l.visible_hash=s.visible_hash limit 1) live on true
left join ouf_udp.lot_delivery d on s.visible_hash is not null and d.handoff_id=s.handoff_id
left join ouf_udp.handoff_intake h on s.visible_hash is null and h.handoff_id=s.handoff_id
where o.status='OPEN'
  and not (s.proof->>'contract' is not distinct from 'ouf.codelist.value.v2'
       and s.proof->>'reason' is not distinct from 'FIELD_MISSING')
  and (live.visible or (s.visible_hash is null and exists(select from ouf_udp.api_source_object u
       where u.tenant_id=s.tenant_id and u.source_id=s.source_id and u.urban_object_id=s.urban_id
       and u.current_handoff=s.handoff_id and u.state='ACTIVE' and u.last_revision::text=s.source_revision offset 0)))
  and leaf.value->>'field'=s.field and leaf.value#>>'{target,propertyIri}'=s.iri
  and leaf.value#>>'{codelist,ruleHash}'<>o.checked_hash
  and (t.target_ref=s.bundle_ref or (t.target_bundle->>'configRevision')::bigint>(origin.bundle->>'configRevision')::bigint)
  and exists(select from jsonb_array_elements(origin.bundle->'include') prior
      where prior->>'field'=s.field and prior->'target'=leaf.value->'target'
        and prior->'dataAccessLabel'=leaf.value->'dataAccessLabel'
        and prior->'policyRef' is not distinct from leaf.value->'policyRef'
        and case when s.proof->>'contract' in ('ouf.codelist.value.v2','ouf.codelist.value.v3') then
              prior#>>'{codelist,contract}'=replace(s.proof->>'contract','.value.','.rule.')
              and leaf.value#>>'{codelist,contract}'=prior#>>'{codelist,contract}'
              and prior#>>'{codelist,rule,field}'=s.field
              and leaf.value#>>'{codelist,rule,field}'=s.field
              and prior#>'{codelist,rule,target}'=leaf.value#>'{codelist,rule,target}'
              and ouf_udp.codelist_route_criteria(prior#>'{codelist,rule}')
                  =ouf_udp.codelist_route_criteria(leaf.value#>'{codelist,rule}')
            else leaf.value#>>'{codelist,rule,ruleId}'=s.family end
        and (origin.bundle#>>'{source,mode}'='SCHEMA'
             or (origin.bundle#>>'{source,mode}'='CSV'
                 and s.proof->>'contract' in ('ouf.codelist.value.v2','ouf.codelist.value.v3'))
             or coalesce(prior->'dependsOn','[]'::jsonb) @> coalesce(leaf.value->'dependsOn','[]'::jsonb)));

-- One row for the open occurrences that share publication, generation, property and compared rule: "is another rule
-- installed?" has one answer for all of them. States and transitions are in CodelistRecheck.
create table ouf_udp.codelist_recheck (
  id uuid primary key,
  tenant_id text not null, source_id text not null, bundle_ref text not null, visible_hash text,
  field text not null, iri text not null, contract text, checked_hash text not null,
  state text not null default 'SETTLED' check(state in ('SETTLED','COMPARING','WAITING')),
  signalled boolean not null default true,
  -- The publication compared last, and the last occurrence seen.
  target_ref text, after_time timestamptz not null default '-infinity', after_id uuid not null default '00000000-0000-0000-0000-000000000000',
  refused boolean not null default false, again boolean not null default false,
  turn timestamptz not null default clock_timestamp()
);
create index codelist_recheck_turn on ouf_udp.codelist_recheck(turn,id) where signalled or state='COMPARING';
create index codelist_recheck_waiting on ouf_udp.codelist_recheck(id) where state='WAITING';
create index codelist_recheck_source on ouf_udp.codelist_recheck(tenant_id,source_id);

alter table ouf_udp.codelist_pending_occurrence add column recheck_id uuid;
-- An operation without its permission leaves the queue until its codelist_recheck finds it again.
alter table ouf_udp.codelist_recovery_operation add column recheck_id uuid, add column suspended boolean not null default false;

create function ouf_udp.codelist_recheck_id(s ouf_udp.codelist_property_state,checked text) returns uuid language sql stable as $$
  select md5(jsonb_build_array(s.bundle_ref,s.visible_hash,s.field,s.iri,s.proof->>'contract',checked)::text)::uuid
$$;

update ouf_udp.codelist_pending_occurrence o set recheck_id=ouf_udp.codelist_recheck_id(s,o.checked_hash)
from ouf_udp.codelist_property_state s where s.id=o.property_id and (o.status='OPEN' or exists(
  select from ouf_udp.codelist_recovery_operation r where r.occurrence_id=o.id and r.state in ('READY','RUNNING','PROBE','PROBING')));
update ouf_udp.codelist_recovery_operation r set recheck_id=o.recheck_id
from ouf_udp.codelist_pending_occurrence o where o.id=r.occurrence_id and r.state in ('READY','RUNNING','PROBE','PROBING');
insert into ouf_udp.codelist_recheck(id,tenant_id,source_id,bundle_ref,visible_hash,field,iri,contract,checked_hash)
select distinct o.recheck_id,s.tenant_id,s.source_id,s.bundle_ref,s.visible_hash,s.field,s.iri,s.proof->>'contract',o.checked_hash
from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id where o.recheck_id is not null;

create index codelist_recheck_open on ouf_udp.codelist_pending_occurrence(recheck_id,opened_at,id) where status='OPEN';
create index codelist_recheck_active on ouf_udp.codelist_recovery_operation(recheck_id,suspended)
  where state in ('READY','RUNNING','PROBE','PROBING');
create index codelist_recheck_history on ouf_udp.codelist_recovery_operation(occurrence_id);
create index codelist_recheck_due on ouf_udp.codelist_recovery_operation(due,id)
  where kind='OCCURRENCE' and not suspended and state in ('READY','RUNNING','PROBE','PROBING');

create function ouf_udp.place_codelist_recheck() returns trigger language plpgsql as $$
begin
  select ouf_udp.codelist_recheck_id(s,new.checked_hash) into new.recheck_id
    from ouf_udp.codelist_property_state s where s.id=new.property_id;
  return new;
end $$;
create trigger codelist_recheck_place before insert or update of property_id,checked_hash on ouf_udp.codelist_pending_occurrence
  for each row execute function ouf_udp.place_codelist_recheck();
create function ouf_udp.place_codelist_operation() returns trigger language plpgsql as $$
begin
  select o.recheck_id into new.recheck_id from ouf_udp.codelist_pending_occurrence o where o.id=new.occurrence_id;
  return new;
end $$;
create trigger codelist_recheck_operation before insert on ouf_udp.codelist_recovery_operation
  for each row when (new.occurrence_id is not null) execute function ouf_udp.place_codelist_operation();

-- The signals. Each is written by the transaction that makes the change, so no change is without its signal. The update
-- is never conditional on "not signalled": it must wait for a comparison in progress, which may not have seen the change.
-- Rows are always locked in the order of their id, so that two transactions that signal the same ones wait and never deadlock.
create function ouf_udp.signal_codelist_open(ids uuid[]) returns void language sql as $$
  insert into ouf_udp.codelist_recheck(id,tenant_id,source_id,bundle_ref,visible_hash,field,iri,contract,checked_hash)
  select o.recheck_id,s.tenant_id,s.source_id,s.bundle_ref,s.visible_hash,s.field,s.iri,s.proof->>'contract',o.checked_hash
  from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
  where o.id=any(ids) order by o.recheck_id
  on conflict(id) do update set signalled=true
$$;
create function ouf_udp.signal_codelist_opened() returns trigger language plpgsql as $$
begin
  perform ouf_udp.signal_codelist_open(array(
    select (array_agg(id))[1] from added where status='OPEN' and recheck_id is not null group by recheck_id));
  return null;
end $$;
create trigger codelist_recheck_opened after insert on ouf_udp.codelist_pending_occurrence
  referencing new table as added for each statement execute function ouf_udp.signal_codelist_opened();
create function ouf_udp.signal_codelist_changed() returns trigger language plpgsql as $$
declare
  open_ids uuid[];
  left_ids uuid[];
begin
  if not exists(select from old_rows b join new_rows a using(id) where (a.status,a.version,a.recheck_id) is distinct from (b.status,b.version,b.recheck_id)) then
    return null;
  end if;
  open_ids:=array(select (array_agg(a.id))[1] from old_rows b join new_rows a using(id)
    where a.status='OPEN' and a.recheck_id is not null
      and (a.status,a.version,a.recheck_id) is distinct from (b.status,b.version,b.recheck_id) group by a.recheck_id);
  -- An operation that is no longer needed, or nothing left to compare. The one in execution ends by itself.
  left_ids:=array(select b.recheck_id from old_rows b join new_rows a using(id)
    left join ouf_udp.codelist_recovery_operation r on r.occurrence_id=b.id and r.state in ('READY','RUNNING','PROBE','PROBING')
    where b.recheck_id is not null and (a.status,a.version,a.recheck_id) is distinct from (b.status,b.version,b.recheck_id)
    group by b.recheck_id having bool_or(r.state<>'RUNNING')
      or not exists(select from ouf_udp.codelist_pending_occurrence o where o.recheck_id=b.recheck_id and o.status='OPEN'));
  perform from ouf_udp.codelist_recheck g where g.id=any(left_ids||array(
    select o.recheck_id from ouf_udp.codelist_pending_occurrence o where o.id=any(open_ids))) order by g.id for update;
  perform ouf_udp.signal_codelist_open(open_ids);
  update ouf_udp.codelist_recheck g set signalled=true where g.id=any(left_ids);
  return null;
end $$;
create trigger codelist_recheck_changed after update on ouf_udp.codelist_pending_occurrence
  referencing old table as old_rows new table as new_rows for each statement execute function ouf_udp.signal_codelist_changed();

create function ouf_udp.signal_codelist_source() returns trigger language plpgsql as $$
declare
  tenant text;
  source text;
begin
  if tg_table_name='lot_installation' then
    select p.tenant_id,p.source_id into tenant,source from ouf_udp.lot_profile p where p.bundle_ref=new.bundle_ref;
  elsif tg_op='DELETE' then
    tenant:=old.tenant_id; source:=old.source_id;
  else
    tenant:=new.tenant_id; source:=new.source_id;
  end if;
  perform from ouf_udp.codelist_recheck g where g.tenant_id=tenant and g.source_id=source order by g.id for update;
  update ouf_udp.codelist_recheck g set signalled=true where g.tenant_id=tenant and g.source_id=source;
  return null;
end $$;
create trigger codelist_recheck_installed after insert on ouf_udp.lot_installation
  for each row execute function ouf_udp.signal_codelist_source();
create trigger codelist_recheck_profile after update of enabled,revoked on ouf_udp.lot_profile
  for each row execute function ouf_udp.signal_codelist_source();
create trigger codelist_recheck_control after insert on ouf_udp.lot_control
  for each row when (new.kind<>'decision') execute function ouf_udp.signal_codelist_source();
create trigger codelist_recheck_unblocked after delete on ouf_udp.api_source_block
  for each row execute function ouf_udp.signal_codelist_source();
