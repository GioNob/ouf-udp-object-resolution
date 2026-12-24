-- A grouped lot is written in parts, outside the source lock, and becomes visible with one change of pointer (D-195).
-- Additive for every generation already present: it has no row here and is read as before.
--
--   (absent) --first attempt--> BUILDING --every part written and proven--> COMPLETE --pointer moved--> PUBLISHED
--                                  ^                                           |
--                                  +--------- an input changed ----------------+
--
-- BUILDING and COMPLETE are never readable: only lot_partition.visible_hash makes a generation visible.
-- A crash leaves BUILDING, and the next attempt goes on by itself. PUBLISHED is immutable.
create table ouf_udp.lot_build (
  visible_hash text primary key references ouf_udp.lot_generation,
  candidate_id text not null unique references ouf_udp.lot_candidate,
  state text not null default 'BUILDING' check (state in ('BUILDING','COMPLETE','PUBLISHED')),
  -- The attempt that may write. It follows lot_candidate.fence: a late worker finds another number.
  fence bigint not null,
  -- Digest of all that decides the content. Equal inputs give equal rows, so an attempt can go on from the previous one.
  inputs text not null,
  -- The part of a body that is the same for every object.
  shared jsonb not null,
  objects bigint not null default 0,
  edges bigint not null default 0,
  aggregates jsonb,
  proofs jsonb,
  -- Epochs of the observations of an interface, checked again under the source lock.
  epochs jsonb,
  -- Every result of this source up to here was considered by lot_build_result.
  results_seen bigint not null default 0,
  published_at timestamptz,
  -- Order of publication among the loads of controlled values, whatever the time the rows were written.
  position bigint,
  check ((state='PUBLISHED')=(published_at is not null and position is not null))
);
create index lot_build_open on ouf_udp.lot_build(visible_hash) where state<>'PUBLISHED';

create function ouf_udp.guard_lot_build() returns trigger language plpgsql as $$
begin
  if tg_op='DELETE' or old.state='PUBLISHED'
      or (old.visible_hash,old.candidate_id) is distinct from (new.visible_hash,new.candidate_id) then
    raise exception 'UDP_LOT_BUILD_IMMUTABLE';
  end if;
  if new.state='PUBLISHED' and old.state<>'COMPLETE' or old.state='COMPLETE' and new.state<>'BUILDING'
      and (old.inputs,old.shared,old.objects,old.edges,old.aggregates,old.proofs,old.epochs) is distinct from
          (new.inputs,new.shared,new.objects,new.edges,new.aggregates,new.proofs,new.epochs) then
    raise exception 'UDP_LOT_BUILD_TRANSITION_INVALID';
  end if;
  return new;
end $$;
create trigger lot_build_guard before update or delete on ouf_udp.lot_build
  for each row execute function ouf_udp.guard_lot_build();

-- What a single generation keeps in its document, one row each.
create table ouf_udp.lot_stable_key (
  visible_hash text not null references ouf_udp.lot_generation,
  key_digest text not null,
  binding text not null,
  urban_object_id uuid not null,
  primary key (visible_hash,key_digest)
);
create index lot_stable_key_lookup on ouf_udp.lot_stable_key(key_digest);
create table ouf_udp.lot_local_concept (
  visible_hash text not null references ouf_udp.lot_generation,
  concept_id text not null,
  body jsonb not null,
  primary key (visible_hash,concept_id)
);
create table ouf_udp.lot_dependency (
  visible_hash text not null references ouf_udp.lot_generation,
  urban_object_id uuid not null,
  dependency_hash text not null references ouf_udp.lot_generation,
  primary key (visible_hash,urban_object_id)
);
create table ouf_udp.lot_suspended_edge (
  visible_hash text not null references ouf_udp.lot_generation,
  id uuid not null,
  -- Null when the endpoint could not be pinned: the requirement can never be satisfied in this generation.
  edge jsonb,
  requires jsonb not null,
  primary key (visible_hash,id)
);
-- The parts already written, named after their first and last element. An attempt that goes on does not write them again.
create table ouf_udp.lot_build_part (
  visible_hash text not null references ouf_udp.lot_generation,
  part uuid not null,
  primary key (visible_hash,part)
);
-- Links to another partition. lot_reference withdraws a generation together with its dependency: it is written only by
-- the publication, from here.
create table ouf_udp.lot_external_edge (
  visible_hash text not null references ouf_udp.lot_generation,
  dependency_hash text not null references ouf_udp.lot_generation,
  source_object_id uuid not null,
  relation_iri text not null,
  target_object_id uuid not null,
  primary key (visible_hash,source_object_id,relation_iri,target_object_id)
);

-- Results decided before the publication. The feed is read by position, hence lot_final is written only under the source
-- lock, from here: a position assigned earlier could appear behind the cursor of a reader.
create table ouf_udp.lot_build_result (
  visible_hash text not null references ouf_udp.lot_generation,
  handoff_id text not null,
  ingestion_run_id text not null,
  source_object_id text not null,
  type_code text not null,
  revision bigint not null,
  outcome text not null,
  urban_object_id uuid,
  primary key (visible_hash,handoff_id)
);
create index lot_final_object on ouf_udp.lot_final(tenant_id,source_id,source_object_id,position desc);

-- How many rows a file may have is decided by csv-max-rows. This is only the physical bound (LotOccurrence.MAX_ROWS).
alter table ouf_udp.lot_asset drop constraint lot_asset_row_hashes_check,
  add constraint lot_asset_row_hashes_check check (jsonb_typeof(row_hashes)='array' and jsonb_array_length(row_hashes)<=1000000);

-- The roots of a generation in order, without opening the objects derived from them.
create index lot_object_root on ouf_udp.lot_object(visible_hash,(body->>'typeCode'),urban_object_id);

create view ouf_udp.lot_known_key as
select visible_hash,key_digest,binding,urban_object_id from ouf_udp.lot_stable_key
union all
select g.visible_hash,k.key,k.value->>'binding',(k.value->>'urban')::uuid
from ouf_udp.lot_generation g cross join lateral jsonb_each(g.document->'stableKeys') k;

-- Published rows stay append-only. Rows that nobody could ever read may be removed, to build them again.
create function ouf_udp.keep_visible_lot() returns trigger language plpgsql as $$
begin
  if tg_op='DELETE' then
    if exists(select from ouf_udp.lot_build b where b.visible_hash=old.visible_hash and b.state='BUILDING') then return old; end if;
  end if;
  raise exception '% is append-only',tg_table_name;
end $$;
do $$
declare
  t record;
begin
  for t in select * from (values ('lot_object','lot_object_immutable'),('lot_edge','lot_edge_immutable'),
      ('codelist_property_state','codelist_proof_history')) x(name,trigger) loop
    execute format('drop trigger %I on ouf_udp.%I',t.trigger,t.name);
  end loop;
  for t in select * from (values ('lot_object','lot_object_immutable'),('lot_edge','lot_edge_immutable'),
      ('codelist_property_state','codelist_proof_history'),
      ('lot_stable_key','lot_stable_key_immutable'),('lot_local_concept','lot_local_concept_immutable'),
      ('lot_dependency','lot_dependency_immutable'),('lot_suspended_edge','lot_suspended_edge_immutable'),
      ('lot_external_edge','lot_external_edge_immutable')) x(name,trigger) loop
    execute format('create trigger %I before update or delete on ouf_udp.%I for each row execute function ouf_udp.keep_visible_lot()',
      t.trigger,t.name);
  end loop;
end $$;

create or replace view ouf_udp.lot_current with (security_barrier=true) as
with recursive eligible as (
  select p.tenant_id,p.source_id,g.visible_hash,g.candidate_id,g.partition_id,g.seq,
    coalesce(b.published_at,g.recorded_at) recorded_at,g.document
  from ouf_udp.lot_partition s
  join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash and g.partition_id=s.id
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  join ouf_udp.lot_authorized p on p.bundle_ref=c.bundle_ref
  left join ouf_udp.lot_build b on b.visible_hash=g.visible_hash
  where not s.denied and c.state='PROMOTED'
    -- The elements of a grouped lot have no copies of their own: only the parts of the original count.
    and (b.visible_hash is not null or not exists(
      select from ouf_udp.lot_delivery d join ouf_udp.lake_object l on l.lake_object_id=d.raw_id
      where d.candidate_id=c.id and l.state not in ('VERIFIED','COMPACTED')))
    and not exists(select from ouf_udp.lot_original o join ouf_udp.lake_object l using(lake_object_id)
      where o.candidate_id=c.id and l.state not in ('VERIFIED','COMPACTED'))
), invalid(h) as (
  select r.visible_hash from ouf_udp.lot_reference r
    where not exists(select from eligible e where e.visible_hash=r.dependency_hash)
  union
  select r.visible_hash from ouf_udp.lot_reference r join invalid d on d.h=r.dependency_hash
)
select e.* from eligible e where not exists(select from invalid where h=e.visible_hash);

create or replace view ouf_udp.lot_visible_object with (security_barrier=true) as
  select o.visible_hash,o.urban_object_id,o.revision_id,o.canonical_type,
    case when b.visible_hash is null then o.body else o.body||b.shared end body,
    g.tenant_id,g.source_id,g.seq,g.recorded_at,c.bundle_ref,c.lot->>'ingestionRunId' as run_id
  from ouf_udp.lot_current g join ouf_udp.lot_object o using(visible_hash)
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  left join ouf_udp.lot_build b on b.visible_hash=o.visible_hash;

create or replace view ouf_udp.codelist_object_history with (security_barrier=true) as
select o.visible_hash,o.urban_object_id,o.canonical_type,coalesce(d.revision_id,o.revision_id) revision_id,
       coalesce(d.effective_at,b.published_at,g.recorded_at) recorded_at,
       g.seq+(select count(*) from ouf_udp.codelist_projection prior
         join ouf_udp.lot_generation pg on pg.visible_hash=prior.visible_hash
         where pg.partition_id=g.partition_id and prior.urban_object_id=o.urban_object_id
           and (pg.seq<g.seq or (pg.seq=g.seq and prior.position<=d.position))) revision,
       case when d.position is null then whole.body else
         jsonb_set(whole.body,'{properties}',(whole.body->'properties')||d.props) end body
from ouf_udp.lot_object o join ouf_udp.lot_generation g using(visible_hash)
left join ouf_udp.lot_build b on b.visible_hash=o.visible_hash
cross join lateral (select case when b.visible_hash is null then o.body else o.body||b.shared end body) whole
cross join lateral (
  select null::uuid revision_id,null::timestamptz effective_at,null::bigint position,null::jsonb props
  union all
  select p.revision_id,p.effective_at,p.position,
         jsonb_object_agg(p.iri,p.concept) over(order by p.position)
  from ouf_udp.codelist_authorized_projection p
  where p.visible_hash=o.visible_hash and p.urban_object_id=o.urban_object_id
) d
where b.state is null or b.state='PUBLISHED';

create view ouf_udp.lot_waiting_edge as
select g.visible_hash,x.edge,x.requires,
  coalesce(once.dependencies->>(x.edge->>0),a.dependency_hash) source_hash,
  coalesce(once.dependencies->>(x.edge->>2),z.dependency_hash) target_hash
from ouf_udp.lot_generation g
-- The document of a single lot is opened once, not again for each of its links.
cross join lateral (select g.document->'dependencies' dependencies,g.document->'suspendedEdges' edges offset 0) once
cross join lateral (
  select s.edge,s.requires from jsonb_to_recordset(once.edges) as s(edge jsonb,requires jsonb)
  union all
  select s.edge,s.requires from ouf_udp.lot_suspended_edge s where s.visible_hash=g.visible_hash
) x
left join ouf_udp.lot_dependency a on a.visible_hash=g.visible_hash and a.urban_object_id=(x.edge->>0)::uuid
left join ouf_udp.lot_dependency z on z.visible_hash=g.visible_hash and z.urban_object_id=(x.edge->>2)::uuid;

create or replace view ouf_udp.codelist_visible_edge with (security_barrier=true) as
select distinct anchor.h visible_hash,md5(jsonb_build_array(g.visible_hash,x.edge)::text)::uuid relationship_id,
       (x.edge->>0)::uuid source_object_id,x.edge->>1 relation_iri,(x.edge->>2)::uuid target_object_id
from ouf_udp.lot_current g join ouf_udp.lot_waiting_edge x using(visible_hash)
cross join lateral (values(g.visible_hash),(coalesce(x.source_hash,x.target_hash))) anchor(h)
where anchor.h is not null and jsonb_array_length(x.requires)>0
  and not exists(select from jsonb_array_elements(x.requires) req
    where not exists(select from ouf_udp.codelist_authorized_projection p
      where p.visible_hash=g.visible_hash and p.urban_object_id=(req->>0)::uuid and p.iri=req->>1))
  and not exists(select from (values((x.edge->>0)::uuid,x.source_hash),((x.edge->>2)::uuid,x.target_hash)) endpoint(id,home)
    where not exists(select from ouf_udp.lot_current live
      join ouf_udp.lot_object o on o.visible_hash=live.visible_hash and o.urban_object_id=endpoint.id
      where live.visible_hash=coalesce(endpoint.home,g.visible_hash)
        and live.tenant_id=g.tenant_id and live.source_id=g.source_id));
