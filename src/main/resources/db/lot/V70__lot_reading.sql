-- Reading one generation costs what that generation costs, however many others there are (D-195).
-- What a generation says about itself never changes: counted once while it is written, and read afterwards.

-- What an authorization can depend on in an object, unless it names that object alone (LotClasses).
-- Null for the objects written before: their generations are read as before, object by object.
alter table ouf_udp.lot_object add column class uuid;

-- Each part of a grouped lot adds its own rows: parts written together never wait for each other. When every part is
-- there, they become one row for each class, with part 0.
create table ouf_udp.lot_class (
  visible_hash text not null references ouf_udp.lot_generation,
  part uuid not null,
  class uuid not null,
  type_code text not null,
  body jsonb not null,
  objects bigint not null check (objects>0),
  -- Places of the properties that at least one of these objects has, and of those that all of them have.
  present integer[] not null,
  always integer[] not null,
  primary key (visible_hash,part,class)
);
create table ouf_udp.lot_presence (
  visible_hash text not null references ouf_udp.lot_generation,
  part uuid not null,
  class uuid not null,
  present integer[] not null,
  objects bigint not null check (objects>0)
);
create index lot_presence_class on ouf_udp.lot_presence(visible_hash,class);
create table ouf_udp.lot_link_class (
  visible_hash text not null references ouf_udp.lot_generation,
  part uuid not null,
  source_class uuid not null,
  relation_iri text not null,
  target_class uuid not null,
  links bigint not null check (links>0),
  primary key (visible_hash,part,source_class,relation_iri,target_class)
);

-- A link still waiting for a value can end in another generation, which shows it too: from there back to its owner.
create table ouf_udp.lot_waiting (
  dependency_hash text not null references ouf_udp.lot_generation,
  visible_hash text not null references ouf_udp.lot_generation,
  primary key (dependency_hash,visible_hash)
);
-- Only a generation in place can still be read: a pointer never goes back.
insert into ouf_udp.lot_waiting
select distinct coalesce(x.source_hash,x.target_hash),x.visible_hash
from ouf_udp.lot_partition s join ouf_udp.lot_waiting_edge x on x.visible_hash=s.visible_hash
where coalesce(x.source_hash,x.target_hash) is not null and jsonb_array_length(x.requires)>0;

-- The links of one object with another partition, from both sides.
create index lot_external_edge_target on ouf_udp.lot_external_edge(visible_hash,target_object_id);
create index lot_external_edge_from on ouf_udp.lot_external_edge(dependency_hash,source_object_id);
create index lot_external_edge_to on ouf_udp.lot_external_edge(dependency_hash,target_object_id);

do $$
declare
  t text;
begin
  foreach t in array array['lot_class','lot_presence','lot_link_class','lot_waiting'] loop
    execute format('create trigger %I before update or delete on ouf_udp.%I for each row execute function ouf_udp.keep_visible_lot()',
      t||'_immutable',t);
  end loop;
end $$;

-- The installation of one publication, among the controls of a source.
create index lot_control_install on ouf_udp.lot_control(tenant_id,source_id,bundle_ref) where kind='install';

create or replace view ouf_udp.codelist_authorized_projection with (security_barrier=true) as
select p.revision_id,p.visible_hash,p.urban_object_id,p.effect_key,p.iri,p.concept,p.position,p.published_at,
       coalesce(p.published_at,e.created_at) effective_at,a.bundle_ref target_ref,p.decision_id
from ouf_udp.codelist_projection p left join ouf_udp.codelist_recovery_effect e using(effect_key)
left join ouf_udp.codelist_recovery_operation r using(effect_key)
cross join lateral (select x.bundle_ref from ouf_udp.lot_authorized x where x.bundle_ref=coalesce(r.target_ref,p.target_ref) offset 0) a;

-- A generation that its own conditions let be read, whatever it depends on.
create view ouf_udp.lot_eligible with (security_barrier=true) as
select p.tenant_id,p.source_id,g.visible_hash,g.candidate_id,g.partition_id,g.seq,
  coalesce(b.published_at,g.recorded_at) recorded_at,g.document
from ouf_udp.lot_partition s
join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash and g.partition_id=s.id
join ouf_udp.lot_candidate c on c.id=g.candidate_id
-- The proofs of one publication, never those of all.
cross join lateral (select * from ouf_udp.lot_authorized a where a.bundle_ref=c.bundle_ref offset 0) p
left join ouf_udp.lot_build b on b.visible_hash=g.visible_hash
where not s.denied and c.state='PROMOTED'
  -- The elements of a grouped lot have no copies of their own: only the parts of the original count.
  and (b.visible_hash is not null or not exists(
    select from ouf_udp.lot_delivery d join ouf_udp.lake_object l on l.lake_object_id=d.raw_id
    where d.candidate_id=c.id and l.state not in ('VERIFIED','COMPACTED')))
  and not exists(select from ouf_udp.lot_original o join ouf_udp.lake_object l using(lake_object_id)
    where o.candidate_id=c.id and l.state not in ('VERIFIED','COMPACTED'));

-- The same rule as before: withdrawn together with any generation it depends on, directly or not. Followed from the
-- generation asked for, never from all of them. "offset 0" keeps a subquery correlated: as a join it would open the others.
create or replace view ouf_udp.lot_current with (security_barrier=true) as
select e.* from ouf_udp.lot_eligible e where not exists(
  with recursive reached(h) as (
    select d.dependency_hash from ouf_udp.lot_generation_dependency d where d.visible_hash=e.visible_hash
    union
    select d.dependency_hash from reached r join ouf_udp.lot_generation_dependency d on d.visible_hash=r.h
  )
  select from reached r where not exists(select from ouf_udp.lot_eligible x where x.visible_hash=r.h offset 0));

-- The generation is named by its own row: a condition on it then reaches lot_current, not only the objects.
create or replace view ouf_udp.lot_visible_object with (security_barrier=true) as
  select g.visible_hash,o.urban_object_id,o.revision_id,o.canonical_type,
    case when b.visible_hash is null then o.body else o.body||b.shared end body,
    g.tenant_id,g.source_id,g.seq,g.recorded_at,c.bundle_ref,c.lot->>'ingestionRunId' as run_id
  from ouf_udp.lot_current g join ouf_udp.lot_object o using(visible_hash)
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  left join ouf_udp.lot_build b on b.visible_hash=o.visible_hash;

-- A waiting link whose values have all arrived, seen from the generation that owns it.
create view ouf_udp.lot_open_edge with (security_barrier=true) as
select g.visible_hash,x.edge,coalesce(x.source_hash,x.target_hash) dependency_hash
from ouf_udp.lot_current g join ouf_udp.lot_waiting_edge x using(visible_hash)
where jsonb_array_length(x.requires)>0
  and not exists(select from jsonb_array_elements(x.requires) req
    where not exists(select from ouf_udp.codelist_authorized_projection p
      where p.visible_hash=g.visible_hash and p.urban_object_id=(req->>0)::uuid and p.iri=req->>1 offset 0))
  and not exists(select from (values((x.edge->>0)::uuid,x.source_hash),((x.edge->>2)::uuid,x.target_hash)) endpoint(id,home)
    where not exists(select from ouf_udp.lot_current live
      join ouf_udp.lot_object o on o.visible_hash=live.visible_hash and o.urban_object_id=endpoint.id
      where live.visible_hash=coalesce(endpoint.home,g.visible_hash)
        and live.tenant_id=g.tenant_id and live.source_id=g.source_id offset 0));

create or replace view ouf_udp.codelist_visible_edge with (security_barrier=true) as
select distinct a.visible_hash,md5(jsonb_build_array(a.owner,a.edge)::text)::uuid relationship_id,
       (a.edge->>0)::uuid source_object_id,a.edge->>1 relation_iri,(a.edge->>2)::uuid target_object_id
from (
  select x.visible_hash,x.visible_hash as owner,x.edge from ouf_udp.lot_open_edge x
  union all
  select w.dependency_hash,w.visible_hash,x.edge from ouf_udp.lot_waiting w cross join lateral (
    select o.edge from ouf_udp.lot_open_edge o
    where o.visible_hash=w.visible_hash and o.dependency_hash=w.dependency_hash offset 0) x
) a;
