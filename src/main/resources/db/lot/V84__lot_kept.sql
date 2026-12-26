-- Private. The objects that a version of an interface shows although its lot does not bring them, because their row is
-- held or their end is not certain (D-202, D-206). They have no term (D-207): each version takes them from the one before.
-- No backfill: no version of an interface is in use yet.
set local lock_timeout='30s';
create table ouf_udp.lot_kept (
  visible_hash text not null references ouf_udp.lot_generation,
  -- As the source writes it, hence personal in some sources: never in logs, errors or pages.
  root_id text not null,
  urban_object_id uuid not null,
  -- The lot that last described the object.
  candidate_id text not null references ouf_udp.lot_candidate,
  cause text not null check(cause in ('HELD','UNCONFIRMED','ORDER')),
  -- The first of the consecutive versions that keep it. The cause may change in the meantime.
  since_candidate text not null references ouf_udp.lot_candidate,
  since timestamptz not null,
  primary key(visible_hash,root_id),
  unique(visible_hash,urban_object_id)
);
create trigger lot_kept_immutable before update or delete on ouf_udp.lot_kept
  for each row execute function ouf_udp.reject_append_only_mutation();

-- What the row of a kept object describes, itself included: known from here on without reading the older lots again.
create table ouf_udp.lot_kept_object (
  visible_hash text not null,
  root uuid not null,
  urban_object_id uuid not null,
  -- Its place in the mapping, which says the links that this row states.
  type_code text not null,
  -- Another row describes this one: it is linked, never kept.
  reference boolean not null,
  raw_id uuid not null,
  primary key(visible_hash,root,urban_object_id,type_code,raw_id)
);
create trigger lot_kept_object_immutable before update or delete on ouf_udp.lot_kept_object
  for each row execute function ouf_udp.reject_append_only_mutation();

-- A value found by a recheck stays found in the kept object: the same effect holds in each version that shows it.
alter table ouf_udp.codelist_projection drop constraint codelist_projection_effect_key_key;
alter table ouf_udp.codelist_projection add constraint codelist_projection_effect
  unique(effect_key,visible_hash,urban_object_id,iri);
