-- Protected provenance. Only accepted effects write here, under the visibility/source lock.
create table ouf_udp.codelist_property_state (
  id uuid primary key default gen_random_uuid(),
  tenant_id text not null, source_id text not null, unit_ref text not null,
  bundle_ref text not null references ouf_udp.lot_profile,
  partition_id text references ouf_udp.lot_partition, visible_hash text references ouf_udp.lot_generation,
  urban_id uuid not null, source_revision text not null, handoff_id text not null,
  field text not null, iri text not null, family text not null,
  path jsonb not null, context jsonb not null, proof jsonb not null,
  observation_key text not null, code_key text, created_at timestamptz not null default transaction_timestamp(),
  unique(handoff_id,iri), check ((partition_id is null)=(visible_hash is null))
);
create index codelist_revision on ouf_udp.codelist_property_state(urban_id,source_revision);
create index codelist_scope on ouf_udp.codelist_property_state(tenant_id,source_id,field,partition_id);
create index codelist_generation on ouf_udp.codelist_property_state(visible_hash,urban_id);
create index codelist_rules on ouf_udp.codelist_property_state(family,(proof->>'ruleVersion'),(proof->>'ruleHash'));
create table ouf_udp.codelist_pending (
  id uuid primary key default gen_random_uuid(), code_key text not null unique,
  created_at timestamptz not null default transaction_timestamp()
);
create table ouf_udp.codelist_pending_occurrence (
  id uuid primary key default gen_random_uuid(), pending_id uuid not null references ouf_udp.codelist_pending,
  observation_key text not null unique, property_id uuid not null references ouf_udp.codelist_property_state,
  version bigint not null default 1, status text not null default 'OPEN',
  reason text not null, checked_hash text not null, opened_at timestamptz not null default transaction_timestamp()
);
create index codelist_open on ouf_udp.codelist_pending_occurrence(status,opened_at,pending_id);
create index codelist_property on ouf_udp.codelist_pending_occurrence(property_id);
create table ouf_udp.codelist_recovery_operation (
  id uuid primary key, occurrence_id uuid references ouf_udp.codelist_pending_occurrence,
  kind text not null default 'OCCURRENCE' check(kind in ('OCCURRENCE','DELTA','LOT','INSTALL')),
  attestation_ref uuid references ouf_udp.lot_install_request,
  check ((kind='INSTALL')=(attestation_ref is not null)),
  check ((kind='INSTALL')=(target_ref is null)),
  handoff_id text,
  check ((kind='OCCURRENCE')=(occurrence_id is not null)),
  session_no bigint not null default 1, probes bigint not null default 0,
  failed_dependency text, failed_operation text,
  lease_until timestamptz, progress jsonb not null default '{}',
  expected_version bigint not null, target_ref text references ouf_udp.lot_profile,
  effect_key text not null unique, state text not null default 'READY',
  fence bigint not null default 0, attempts bigint not null default 0,
  due timestamptz not null default clock_timestamp(), incident_key text not null
);
create index codelist_due on ouf_udp.codelist_recovery_operation(state,due);
create unique index codelist_delta_wait on ouf_udp.codelist_recovery_operation(handoff_id)
  where kind='DELTA' and state in ('READY','RUNNING','PROBE','PROBING');
create unique index codelist_one_worker on ouf_udp.codelist_recovery_operation(occurrence_id)
  where state in ('READY','RUNNING','PROBE','PROBING');
create unique index codelist_lot_wait on ouf_udp.codelist_recovery_operation(target_ref)
  where kind='LOT' and state in ('READY','RUNNING','PROBE','PROBING','INVALID');
create unique index codelist_install_wait on ouf_udp.codelist_recovery_operation(attestation_ref)
  where kind='INSTALL' and state in ('READY','RUNNING','PROBE','PROBING','INVALID');
-- INSTALL has a durable request but no installed lot_profile yet.
create view ouf_udp.codelist_mapping_read as
select r.id,p.bundle from ouf_udp.codelist_recovery_operation r
join ouf_udp.lot_authorized p on p.bundle_ref=r.target_ref where r.kind='LOT'
union all
select r.id,i.mapping from ouf_udp.codelist_recovery_operation r
join ouf_udp.lot_install_request i using(attestation_ref)
join ouf_udp.lot_install_job j using(attestation_ref)
join ouf_udp.lot_control_ready a using(attestation_ref)
where r.kind='INSTALL' and j.state='READY';
-- A crashed probe consumes the hour, including across operations sharing a dependency.
create table ouf_udp.codelist_probe (
  probe_key text primary key, due timestamptz not null, positive_at timestamptz,
  owner_id uuid, owner_fence bigint, dispatched_at timestamptz
);
create table ouf_udp.codelist_recovery_session (
  operation_id uuid not null references ouf_udp.codelist_recovery_operation,
  number bigint not null, started timestamptz not null, attempts bigint not null default 0,
  failed_dependency text, failed_operation text, probes bigint not null default 0,
  exhausted_at timestamptz, primary key(operation_id,number)
);
create table ouf_udp.codelist_recovery_outbox (
  operation_id uuid primary key references ouf_udp.codelist_recovery_operation,
  request jsonb not null, response jsonb
);
create table ouf_udp.codelist_recovery_effect (
  effect_key text primary key references ouf_udp.codelist_recovery_operation(effect_key),
  receipt jsonb not null, created_at timestamptz not null default transaction_timestamp()
);
create table ouf_udp.codelist_incident (
  incident_key text primary key, opened_at timestamptz not null default clock_timestamp(),
  status text not null default 'OPEN'
);
create table ouf_udp.codelist_projection (
  revision_id uuid primary key default gen_random_uuid(), visible_hash text not null, urban_object_id uuid not null,
  effect_key text unique not null references ouf_udp.codelist_recovery_effect,
  iri text not null, concept text not null, position bigint generated always as identity,
  foreign key(visible_hash,urban_object_id) references ouf_udp.lot_object
);
create trigger codelist_projection_history before update or delete on ouf_udp.codelist_projection
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger codelist_proof_history before update or delete on ouf_udp.codelist_property_state
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger codelist_effect_history before update or delete on ouf_udp.codelist_recovery_effect
  for each row execute function ouf_udp.reject_append_only_mutation();

create view ouf_udp.codelist_current with (security_barrier=true) as
select s.*,o.id occurrence_id,o.pending_id,o.version,o.reason,o.opened_at,o.checked_hash
from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
join ouf_udp.lot_authorized a on a.bundle_ref=s.bundle_ref
where o.status='OPEN' and
  (exists(select from ouf_udp.lot_current l where l.visible_hash=s.visible_hash)
   or (s.visible_hash is null and exists(select from ouf_udp.api_source_object u
       where u.tenant_id=s.tenant_id and u.source_id=s.source_id and u.urban_object_id=s.urban_id
       and u.current_handoff=s.handoff_id and u.state='ACTIVE' and u.last_revision::text=s.source_revision)));

-- Derived property revisions share the immutable lot and its authority. No cursor change.
create view ouf_udp.codelist_visible_object with (security_barrier=true) as
select v.urban_object_id,v.canonical_type,coalesce(d.revision_id,v.revision_id) revision_id,
       v.seq,v.source_id,v.run_id,v.visible_hash,v.recorded_at,v.bundle_ref,v.tenant_id,
       case when d.values_json is null then v.body else
       jsonb_set(v.body,'{properties}',(v.body->'properties')||d.values_json) end body
from ouf_udp.lot_visible_object v left join lateral (
  select (array_agg(p.revision_id order by p.position desc))[1] revision_id,
         jsonb_object_agg(p.iri,p.concept order by p.position) values_json
    from ouf_udp.codelist_projection p join ouf_udp.codelist_recovery_operation r using(effect_key)
    join ouf_udp.lot_authorized a on a.bundle_ref=r.target_ref
   where p.visible_hash=v.visible_hash and p.urban_object_id=v.urban_object_id
) d on true;
create index codelist_projection_lookup on ouf_udp.codelist_projection(visible_hash,urban_object_id,position);

-- Never fall back to an older target if the latest installation loses authority.
create view ouf_udp.codelist_target with (security_barrier=true) as
select s.*,t.bundle_ref target_ref,t.bundle target_bundle,leaf.value target_leaf,
       coalesce(d.payload,h.payload_json)->>'rawObjectRef' original_ref
from ouf_udp.codelist_current s
join ouf_udp.lot_profile origin on origin.bundle_ref=s.bundle_ref
join lateral (
  select p.bundle_ref,p.bundle from ouf_udp.lot_profile p join ouf_udp.lot_installation i using(bundle_ref)
  where p.tenant_id=s.tenant_id and p.source_id=s.source_id
    and p.bundle#>>'{source,unitProfileRef,unitRef}'=s.unit_ref
    and p.bundle#>>'{source,mode}'=origin.bundle#>>'{source,mode}'
    and p.bundle#>>'{scope,typeCode}'=origin.bundle#>>'{scope,typeCode}'
  order by (p.bundle->>'configRevision')::bigint desc,i.installed_at desc,p.bundle_ref limit 1
) t on true
join ouf_udp.lot_authorized a on a.bundle_ref=t.bundle_ref
cross join lateral jsonb_array_elements(t.bundle->'include') leaf
left join ouf_udp.lot_delivery d on s.visible_hash is not null and d.handoff_id=s.handoff_id
left join ouf_udp.handoff_intake h on s.visible_hash is null and h.handoff_id=s.handoff_id
where leaf.value->>'field'=s.field and leaf.value#>>'{target,propertyIri}'=s.iri
  and leaf.value#>>'{codelist,rule,ruleId}'=s.family
  and leaf.value#>>'{codelist,ruleHash}'<>s.checked_hash
  and (t.bundle->>'configRevision')::bigint>(origin.bundle->>'configRevision')::bigint
  and exists(select from jsonb_array_elements(origin.bundle->'include') prior
      where prior->>'field'=s.field and prior->'target'=leaf.value->'target'
        and prior->'dataAccessLabel'=leaf.value->'dataAccessLabel'
        and prior->'policyRef' is not distinct from leaf.value->'policyRef'
        and (origin.bundle#>>'{source,mode}'='SCHEMA'
             or coalesce(prior->'dependsOn','[]'::jsonb) @> coalesce(leaf.value->'dependsOn','[]'::jsonb)));

create view ouf_udp.codelist_pending_counts as
select tenant_id,source_id,field,reason,checked_hash,count(distinct pending_id) codes,
       count(*) occurrences,min(opened_at) oldest
from ouf_udp.codelist_current group by tenant_id,source_id,field,reason,checked_hash;
