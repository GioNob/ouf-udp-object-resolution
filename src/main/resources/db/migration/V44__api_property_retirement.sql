-- D-080 expand from task-75c (2d91db1f96773e36d67de6bf160b1d89d96786db), after V43.
-- The predecessor can read the unchanged view shape. The new command is disabled by default.
alter table ouf_udp.api_property_profile add column publication_activated_at timestamptz;

create table ouf_udp.api_property_retirement (
  tenant_id text not null,
  source_id text not null,
  type_code text not null,
  canonical_type text not null,
  property_iri text not null,
  publication_ref text not null,
  publication_activated_at timestamptz not null,
  verified_before timestamptz not null,
  primary key (tenant_id,source_id,type_code,canonical_type,property_iri,publication_ref)
);
create trigger api_property_retirement_immutable
  before update or delete on ouf_udp.api_property_retirement
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.api_retired_property_contribution (
  contribution_id uuid primary key references ouf_udp.property_contribution,
  publication_ref text not null,
  retired_at timestamptz not null default transaction_timestamp()
);
create trigger api_retired_property_contribution_immutable
  before update or delete on ouf_udp.api_retired_property_contribution
  for each row execute function ouf_udp.reject_append_only_mutation();

create index api_property_retirement_scan
  on ouf_udp.property_contribution(source_id,property_iri,urban_object_id);

create or replace view ouf_udp.current_property_contribution as
  select c.* from ouf_udp.property_contribution c
  where not exists(select 1 from ouf_udp.api_withdrawn_support w where w.handoff_id=c.handoff_id)
    and not exists(select 1 from ouf_udp.api_retired_property_contribution r
      where r.contribution_id=c.contribution_id);

-- An already admitted delivery may finish under its original publication.
-- Preserve the evidence, while keeping its retired property out of current support.
create function ouf_udp.fence_late_retired_property() returns trigger language plpgsql as $$
begin
  insert into ouf_udp.api_retired_property_contribution(contribution_id,publication_ref)
  select new.contribution_id,r.publication_ref
  from ouf_udp.handoff_intake h
  left join ouf_udp.api_property_profile pin using(handoff_id)
  join ouf_udp.urban_object u on u.urban_object_id=new.urban_object_id
  join ouf_udp.api_property_retirement r on r.tenant_id=u.tenant_id and r.source_id=h.source_id
    and r.type_code=h.type_code and r.canonical_type=u.canonical_type and r.property_iri=new.property_iri
    and r.publication_ref<>h.payload_json #>> '{contractRefs,bundleRef}'
  where h.handoff_id=new.handoff_id and h.source_id=new.source_id
    and jsonb_exists(h.payload_json,'apiObservation')
    and coalesce(pin.publication_activated_at<r.publication_activated_at,h.received_at<=r.verified_before)
  order by r.publication_activated_at,r.publication_ref
  limit 1;
  return new;
end $$;
create trigger fence_late_retired_property after insert on ouf_udp.property_contribution
  for each row execute function ouf_udp.fence_late_retired_property();

-- V43 can still run on this schema. Only V44 can dispatch jobs carrying ROW provenance.
alter table ouf_udp.materialization_job
  add column api_provenance_dispatch_at timestamptz,
  add column api_provenance_quarantine_code text;
create index api_provenance_dispatch_due on ouf_udp.materialization_job(api_provenance_dispatch_at)
  where api_provenance_dispatch_at is not null;

create function ouf_udp.fence_api_provenance_dispatch() returns trigger language plpgsql as $$
begin
  if not new.api_semantics or not exists (
    select 1 from ouf_udp.handoff_intake where handoff_id=new.handoff_id
      and jsonb_exists(payload_json,'propertyProvenance')
  ) then return new; end if;

  if tg_op='UPDATE' and new.state='RUNNING'
      and (old.state<>'RUNNING' or new.attempts<>old.attempts)
      and new.api_provenance_dispatch_at is not distinct from old.api_provenance_dispatch_at then
    return null;
  end if;
  if new.state in ('PAUSED','RUNNING') then
    new.api_provenance_dispatch_at:=coalesce(new.api_delta_dispatch_at,new.api_provenance_dispatch_at);
  else
    new.api_provenance_dispatch_at:=null;
  end if;
  new.api_delta_dispatch_at:=null;

  -- V43 also selects these two quarantine codes without consulting its dispatch clock.
  if new.state='QUARANTINED' and new.safe_failure_code in ('UDP_EVENT_CONFLICT','UDP_SOURCE_EPOCH_CHANGED') then
    new.api_provenance_quarantine_code:=new.safe_failure_code;
    new.safe_failure_code:='UDP_PROPERTY_PROVENANCE_REQUIRES_V44';
  elsif new.state<>'QUARANTINED' or new.safe_failure_code is distinct from 'UDP_PROPERTY_PROVENANCE_REQUIRES_V44' then
    new.api_provenance_quarantine_code:=null;
  end if;
  return new;
end $$;
-- Runs after api_rev4_dispatch, which receives the older dispatch clocks.
create trigger api_rev5_provenance_dispatch before insert or update on ouf_udp.materialization_job
  for each row execute function ouf_udp.fence_api_provenance_dispatch();

update ouf_udp.materialization_job j
  set state='PAUSED',state_version=state_version+1,claimed_by=null,lease_until=null,
      next_integrity_check_at=transaction_timestamp(),updated_at=transaction_timestamp()
  from ouf_udp.handoff_intake h where h.handoff_id=j.handoff_id and j.api_semantics and j.state='RUNNING'
    and jsonb_exists(h.payload_json,'propertyProvenance');
update ouf_udp.materialization_job j set api_delta_dispatch_at=api_delta_dispatch_at
  from ouf_udp.handoff_intake h where h.handoff_id=j.handoff_id and j.api_semantics
    and j.state in ('PAUSED','QUARANTINED') and jsonb_exists(h.payload_json,'propertyProvenance');
