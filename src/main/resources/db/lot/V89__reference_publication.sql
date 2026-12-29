set local lock_timeout='30s';
alter table ouf_udp.lot_reference_install add column progress jsonb not null default '{}';
alter table ouf_udp.lot_open_link add column projected jsonb;

-- Private builder projection. No labels or access decisions. The serving path must
-- still join the current object views and authorize each input on both ends.
create view ouf_udp.lot_reference_input as
select visible_hash,urban_object_id,
  jsonb_build_object('properties',body->'properties',
    'referenceOriginals',body->'referenceOriginals','handoffId',body->'handoffId') reference_input
from ouf_udp.lot_object;

-- Stored edges can cross generations. Their endpoint lookup is by UUID alone.
create index lot_reference_endpoint on ouf_udp.lot_object(urban_object_id,visible_hash);
create index lot_reference_forward on ouf_udp.lot_reference(visible_hash,source_object_id,relationship_id);
create index lot_reference_backward on ouf_udp.lot_reference(visible_hash,target_object_id,relationship_id);
create index lot_reference_dep_forward on ouf_udp.lot_reference(dependency_hash,source_object_id,relationship_id);
create index lot_reference_dep_backward on ouf_udp.lot_reference(dependency_hash,target_object_id,relationship_id);
create index lot_reference_citation_page on ouf_udp.lot_open_link(visible_hash,plan,key_hash,origin,link_hash)
  where plan is not null and not offered;

-- Documents are immutable. Expand suspended edges once, at insertion, including
-- both home generations. Grouped lots already write one row per edge.
create table ouf_udp.lot_single_suspended (
  visible_hash text not null references ouf_udp.lot_generation,
  edge jsonb, requires jsonb not null, source_hash text, target_hash text
);
create function ouf_udp.index_single_suspended() returns trigger language plpgsql as $$
begin
  insert into ouf_udp.lot_single_suspended
  select new.visible_hash,x.edge,x.requires,new.document->'dependencies'->>(x.edge->>0),
    new.document->'dependencies'->>(x.edge->>2)
  from jsonb_to_recordset(new.document->'suspendedEdges') as x(edge jsonb,requires jsonb);
  return new;
end $$;
create trigger lot_single_suspended_insert after insert on ouf_udp.lot_generation
  for each row when (jsonb_exists(new.document,'suspendedEdges')) execute function ouf_udp.index_single_suspended();
insert into ouf_udp.lot_single_suspended
select g.visible_hash,x.edge,x.requires,g.document->'dependencies'->>(x.edge->>0),
  g.document->'dependencies'->>(x.edge->>2)
from ouf_udp.lot_generation g
cross join lateral jsonb_to_recordset(g.document->'suspendedEdges') as x(edge jsonb,requires jsonb);
create trigger lot_single_suspended_immutable before update or delete on ouf_udp.lot_single_suspended
  for each row execute function ouf_udp.reject_append_only_mutation();
create index lot_single_suspended_src on ouf_udp.lot_single_suspended(visible_hash,((edge->>0)::uuid));
create index lot_single_suspended_dst on ouf_udp.lot_single_suspended(visible_hash,((edge->>2)::uuid));
create index lot_suspended_src on ouf_udp.lot_suspended_edge(visible_hash,((edge->>0)::uuid));
create index lot_suspended_dst on ouf_udp.lot_suspended_edge(visible_hash,((edge->>2)::uuid));
create or replace view ouf_udp.lot_waiting_edge as
select visible_hash,edge,requires,source_hash,target_hash from ouf_udp.lot_single_suspended
union all
select s.visible_hash,s.edge,s.requires,a.dependency_hash,z.dependency_hash
from ouf_udp.lot_suspended_edge s
left join ouf_udp.lot_dependency a on a.visible_hash=s.visible_hash and a.urban_object_id=(s.edge->>0)::uuid
left join ouf_udp.lot_dependency z on z.visible_hash=s.visible_hash and z.urban_object_id=(s.edge->>2)::uuid;

-- Only a fully prepared batch may be attached to a published generation.
-- The reservation belongs to lot_candidate. Reacquisition reuses completed pages.
create table ouf_udp.lot_reference_epoch (
  visible_hash text primary key references ouf_udp.lot_generation,
  revision bigint not null
);
create table ouf_udp.lot_reference_batch (
  batch text primary key, candidate_id text not null references ouf_udp.lot_candidate,
  fresh int not null default 0, last_kept uuid, complete boolean not null default false
);
create index lot_reference_candidate on ouf_udp.lot_reference_batch(candidate_id);
create table ouf_udp.lot_reference_staged (
  batch text not null references ouf_udp.lot_reference_batch,
  origin uuid not null, handoff text not null, plan text not null, offered boolean not null,
  original jsonb, canonical jsonb, key_hash text not null, link_hash bytea not null,
  projected jsonb,
  primary key(batch,link_hash,handoff)
);
create index lot_staged_object on ouf_udp.lot_reference_staged(batch,plan,offered,origin);
create index lot_staged_key on ouf_udp.lot_reference_staged(batch,plan,offered,key_hash,origin);
create table ouf_udp.lot_reference_publication (
  visible_hash text primary key references ouf_udp.lot_generation,
  batch text unique not null references ouf_udp.lot_reference_batch
);
create trigger lot_reference_publication_immutable before update or delete on ouf_udp.lot_reference_publication
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger lot_reference_staged_immutable before update or delete on ouf_udp.lot_reference_staged
  for each row execute function ouf_udp.reject_append_only_mutation();
-- A kept row is selected only when the exact original handoff survived composition.
create view ouf_udp.lot_reference_posting as
select visible_hash,origin,plan,offered,original,canonical,key_hash,link_hash
from ouf_udp.lot_open_link where plan is not null
union all
select p.visible_hash,s.origin,s.plan,s.offered,s.original,s.canonical,s.key_hash,s.link_hash
from ouf_udp.lot_reference_publication p join ouf_udp.lot_reference_staged s using(batch)
join ouf_udp.lot_object o on o.visible_hash=p.visible_hash and o.urban_object_id=s.origin
  and o.body->>'handoffId'=s.handoff;

-- Admission has not happened. The authenticated sender still owns the original,
-- retry and credentials. This row can never mint a receipt or promote a lot.
create table ouf_udp.lot_predecessor_wait (
  partition_id text not null, seq bigint not null, candidate_id text not null,
  bundle_ref text not null references ouf_udp.lot_profile,
  lot_hash text not null, first_seen timestamptz not null default clock_timestamp(),
  primary key(partition_id,seq,candidate_id)
);
