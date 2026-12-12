-- Deployment installs only negotiated, approved pairs for NEW practices.
-- No seed, grant, job or change of visibility at upgrade.
create table ouf_udp.lot_profile (
  bundle_ref text primary key,
  tenant_id text not null,
  source_id text not null,
  bundle jsonb not null,
  enabled boolean not null default false,
  revoked boolean not null default false,
  check (bundle->>'contract' = 'ouf.mapping-bundle.v1' and bundle#>>'{model,contract}' = 'ouf.row-model.v2'
     and bundle#>>'{scope,bundleRef}' = bundle_ref and bundle#>>'{scope,sourceId}' = source_id
     and bundle#>>'{scope,tenant}' = tenant_id and jsonb_exists(bundle,'bundleHash') and jsonb_exists(bundle,'scope') and jsonb_exists(bundle,'model')),
  outcome_contract text not null check (outcome_contract = 'ouf.lot-outcome.v1')
);
create function ouf_udp.lock_lot_pin() returns trigger language plpgsql as $$
begin
  if tg_op='DELETE' or old.revoked or (old.enabled and not new.enabled and not new.revoked) or
     (new.bundle_ref,new.tenant_id,new.source_id,new.bundle) is distinct from
     (old.bundle_ref,old.tenant_id,old.source_id,old.bundle) then
    raise exception 'UDP_LOT_PIN_IMMUTABLE';
  end if;
  return new;
end $$;
create trigger lot_pin before update or delete on ouf_udp.lot_profile
  for each row execute function ouf_udp.lock_lot_pin();

create table ouf_udp.lot_partition (
  id text primary key,
  seq bigint not null default 0,
  visible_hash text,
  denied boolean not null default false
);
create table ouf_udp.lot_candidate (
  id text primary key,
  partition_id text not null references ouf_udp.lot_partition,
  bundle_ref text not null references ouf_udp.lot_profile,
  lot jsonb not null,
  outcome jsonb,
  refused_hash text,
  receipt uuid unique,
  state text not null default 'WAITING' check(state in ('WAITING','READY','HELD','PROMOTED')),
  reason text,
  accepted integer not null default 0,
  bytes bigint not null default 0,
  attempts integer not null default 0,
  fence bigint not null default 0,
  due timestamptz not null default clock_timestamp(),
  deadline timestamptz not null default clock_timestamp()+interval '24 hours',
  check ((receipt is null)=(outcome is null))
);
create unique index lot_sequence on ouf_udp.lot_candidate(partition_id,((lot->>'sequenceNo')::bigint));
create index lot_due on ouf_udp.lot_candidate(due,id) where state='READY';
create index lot_by_profile on ouf_udp.lot_candidate(bundle_ref,state);
create index lot_expiry on ouf_udp.lot_candidate(deadline) where state in ('READY','WAITING');
create table ouf_udp.lot_delivery (
  handoff_id text primary key,
  candidate_id text not null references ouf_udp.lot_candidate,
  receipt uuid unique not null,
  item jsonb not null,
  payload jsonb not null,
  raw_id uuid not null references ouf_udp.lake_object,
  urban_id uuid not null default gen_random_uuid()
);
create index lot_manifest on ouf_udp.lot_delivery(candidate_id);
create trigger lot_delivery_immutable before update or delete on ouf_udp.lot_delivery
  for each row execute function ouf_udp.reject_append_only_mutation();

-- A V46 process must never consume the flat mapping of a negotiated publication.
create function ouf_udp.reject_flat_lot() returns trigger language plpgsql as $$
begin
  if exists(select from ouf_udp.lot_profile where bundle_ref=new.payload_json#>>'{contractRefs,bundleRef}')
      or exists(select from ouf_udp.lot_delivery where handoff_id=new.handoff_id) then
    raise exception 'UDP_LOT_ROUTE_REQUIRED';
  end if;
  return new;
end $$;
create trigger lot_route before insert on ouf_udp.handoff_intake
  for each row execute function ouf_udp.reject_flat_lot();

create table ouf_udp.lot_conflict (
  candidate_id text primary key references ouf_udp.lot_candidate,
  first_seen timestamptz not null default clock_timestamp(),
  digest text not null,
  occurrences bigint not null default 1
);
create table ouf_udp.lot_tombstone (
  partition_id text not null references ouf_udp.lot_partition,
  type_code text not null,
  object_id text not null,
  seq bigint not null,
  handoff_id text not null references ouf_udp.lot_delivery,
  primary key(partition_id,type_code,object_id)
);
-- One immutable version includes bindings, graph, reverse indexes, aggregates and local proofs.
create table ouf_udp.lot_generation (
  visible_hash text primary key,
  candidate_id text unique not null references ouf_udp.lot_candidate,
  partition_id text not null references ouf_udp.lot_partition,
  seq bigint not null,
  recorded_at timestamptz not null default transaction_timestamp(),
  document jsonb not null,
  unique(partition_id,seq)
);
create trigger lot_generation_immutable before update or delete on ouf_udp.lot_generation
  for each row execute function ouf_udp.reject_append_only_mutation();
alter table ouf_udp.lot_partition add foreign key(visible_hash) references ouf_udp.lot_generation;
create view ouf_udp.lot_current with (security_barrier=true) as
  select p.tenant_id,p.source_id,g.* from ouf_udp.lot_partition s
  join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash and g.partition_id=s.id
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
  where not s.denied and p.enabled and not p.revoked and c.state='PROMOTED'
    and not exists(select from ouf_udp.api_source_block b
      where b.tenant_id=p.tenant_id and b.source_id=p.source_id)
    and not exists(select from ouf_udp.api_property_retirement r
      where r.tenant_id=p.tenant_id and r.source_id=p.source_id and r.publication_ref<>p.bundle_ref
        and exists(select from jsonb_array_elements(p.bundle->'include') leaf
          where leaf#>>'{target,propertyIri}'=r.property_iri));

create table ouf_udp.lot_object (
  visible_hash text not null references ouf_udp.lot_generation,
  urban_object_id uuid not null,
  revision_id uuid not null default gen_random_uuid(),
  canonical_type text not null,
  body jsonb not null,
  primary key(visible_hash,urban_object_id)
);
create index lot_object_type on ouf_udp.lot_object(canonical_type,urban_object_id);
create index lot_object_lookup on ouf_udp.lot_object(urban_object_id);
create table ouf_udp.lot_edge (
  visible_hash text not null,
  relationship_id uuid primary key default gen_random_uuid(),
  source_object_id uuid not null,
  relation_iri text not null,
  target_object_id uuid not null,
  foreign key(visible_hash,source_object_id) references ouf_udp.lot_object,
  foreign key(visible_hash,target_object_id) references ouf_udp.lot_object
);
create index lot_forward on ouf_udp.lot_edge(visible_hash,source_object_id,relationship_id);
create index lot_inverse on ouf_udp.lot_edge(visible_hash,target_object_id,relationship_id);
create trigger lot_object_immutable before update or delete on ouf_udp.lot_object
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger lot_edge_immutable before update or delete on ouf_udp.lot_edge
  for each row execute function ouf_udp.reject_append_only_mutation();
create view ouf_udp.lot_visible_object with (security_barrier=true) as
  select o.*,g.tenant_id,g.source_id,g.seq,g.recorded_at,c.bundle_ref,
    c.lot->>'ingestionRunId' as run_id
  from ouf_udp.lot_current g join ouf_udp.lot_object o using(visible_hash)
  join ouf_udp.lot_candidate c on c.id=g.candidate_id;

create table ouf_udp.lot_final (
  handoff_id text primary key references ouf_udp.lot_delivery,
  position bigint unique not null default nextval(pg_get_serial_sequence('ouf_udp.api_handoff_outcome','position')::regclass),
  tenant_id text not null, source_id text not null, ingestion_run_id text not null,
  source_object_id text not null, revision bigint not null,
  outcome text not null check(outcome in ('APPLIED','RETIRED','CONFLICT','SUPERSEDED','DUPLICATE','SEEN','REVISION_ADVANCED','DUPLICATE_REPUBLISHED','REACTIVATED')),
  urban_object_id uuid
);
create index lot_feed on ouf_udp.lot_final(tenant_id,source_id,ingestion_run_id,position);
create trigger lot_final_immutable before update or delete on ouf_udp.lot_final
  for each row execute function ouf_udp.reject_append_only_mutation();
