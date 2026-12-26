-- A withdrawal hides its object, never the data set (D-206). What becomes of an object of the version in place:
--
--   shown  --its row is withdrawn with certainty-->  hidden, in the same transaction
--   hidden --the next version is published-->        absent, with its withdrawal in the history
--                                                    shown, if that version has a later change of its row
--
-- Nothing else changes the state. A lot that stops leaves its objects hidden; another one takes its place. An object that
-- other rows describe too is hidden with the last of them. A record that others only name goes with its own row.
set local lock_timeout='30s';
create table ouf_udp.lot_hidden (
  -- The version in place at that moment: another one is born without the object, or with its later change.
  visible_hash text not null references ouf_udp.lot_generation,
  urban_object_id uuid not null,
  primary key(visible_hash,urban_object_id)
) with (fillfactor=10); -- Sparse pages: a few dozen rows are enough for a search by key to cost less than the whole table.
create trigger lot_hidden_immutable before update or delete on ouf_udp.lot_hidden
  for each row execute function ouf_udp.reject_append_only_mutation();

-- For whoever passes over many hidden objects to fill a page: by key also when the statement was planned on an empty table.
create function ouf_udp.hidden(version text,object uuid) returns boolean language plpgsql stable parallel safe
  set enable_seqscan=off as $$
begin
  return exists(select from ouf_udp.lot_hidden where visible_hash=version and urban_object_id=object);
end $$;

-- From a row to what it describes, and back. Only for the interfaces: a file has no withdrawals, and pays nothing.
-- Their condition is written as nobody else does: a search by handoff alone must never take one of these for its own index.
create index lot_interface_row on ouf_udp.lot_delivery(candidate_id,root_id) where left(handoff_id,4)='api:';
create index lot_interface_result on ouf_udp.lot_build_result(visible_hash,urban_object_id) where left(handoff_id,4)='api:';
create index lot_interface_final on ouf_udp.lot_final(candidate_id,urban_object_id) where left(handoff_id,4)='api:';
create index lot_kept_member on ouf_udp.lot_kept_object(visible_hash,urban_object_id);
create index lot_tombstone_row on ouf_udp.lot_tombstone(partition_id,object_id);

-- Called with the row of the partition locked, by whoever writes a withdrawal. Repeated, it changes nothing.
-- Each step follows a key: the work grows with the rows withdrawn, whatever the size of the version and its statistics.
create function ouf_udp.hide_withdrawn(dataset text,asked text[]) returns void language plpgsql
  set plan_cache_mode=force_custom_plan set jit=off set enable_seqscan=off set enable_hashjoin=off set enable_mergejoin=off as $$
declare
  shown record;
  referred text[];
  gone text[];
begin
  select g.visible_hash,g.candidate_id,g.seq,p.bundle into shown
  from ouf_udp.lot_partition s join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash
  join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref where s.id=dataset;
  if not found then return; end if;
  -- Null: every withdrawal that came after the version in place.
  select array_agg(distinct t.object_id) into gone from ouf_udp.lot_tombstone t
  where t.partition_id=dataset and t.seq>shown.seq and (asked is null or t.object_id=any(asked));
  if gone is null then return; end if;
  -- Another record of the source, that a row names and does not describe.
  select coalesce(array_agg(x->>'typeCode'),'{}') into referred
  from jsonb_array_elements(shown.bundle->'projections') x join jsonb_array_elements(shown.bundle->'nodes') n on n->>'id'=x->>'node'
  where (x->>'step')::integer>0 and jsonb_exists(n->'path'->((x->>'step')::integer-1),'recordGroup');

  -- The questions on the values of the withdrawn rows, and the answers already given.
  update ouf_udp.codelist_pending_occurrence o set status='DELETED',version=o.version+1
  from ouf_udp.lot_delivery d join ouf_udp.codelist_property_state s on s.visible_hash=shown.visible_hash and s.handoff_id=d.handoff_id
  where d.candidate_id=shown.candidate_id and d.root_id=any(gone) and left(d.handoff_id,4)='api:'
    and o.property_id=s.id and (o.status='OPEN' or o.status='RESOLVED' and o.decision_id is not null);

  insert into ouf_udp.lot_hidden(visible_hash,urban_object_id)
  with described as materialized (
    select f.urban_object_id as id from ouf_udp.lot_delivery d cross join lateral (
      select r.urban_object_id from ouf_udp.lot_build_result r where r.visible_hash=shown.visible_hash and r.handoff_id=d.handoff_id
      union all select r.urban_object_id from ouf_udp.lot_final r where r.handoff_id=d.handoff_id) f
    where d.candidate_id=shown.candidate_id and d.root_id=any(gone) and left(d.handoff_id,4)='api:' and d.item->>'typeCode'<>all(referred)
    union
    select m.urban_object_id from ouf_udp.lot_kept k join ouf_udp.lot_kept_object m on m.visible_hash=k.visible_hash and m.root=k.urban_object_id
    where k.visible_hash=shown.visible_hash and k.root_id=any(gone) and not m.reference)
  select shown.visible_hash,x.id from described x
  where exists(select from ouf_udp.lot_object o where o.visible_hash=shown.visible_hash and o.urban_object_id=x.id offset 0)
    and not exists(
      select from (
        select r.handoff_id,r.outcome from ouf_udp.lot_build_result r
        where r.visible_hash=shown.visible_hash and r.urban_object_id=x.id and left(r.handoff_id,4)='api:'
        union all
        select r.handoff_id,r.outcome from ouf_udp.lot_final r
        where r.candidate_id=shown.candidate_id and r.urban_object_id=x.id and left(r.handoff_id,4)='api:') r
      join ouf_udp.lot_delivery d on d.candidate_id=shown.candidate_id and d.handoff_id=r.handoff_id
      -- The others brought nothing to this version.
      where r.outcome not in ('CONFLICT','SUPERSEDED','RETIRED') and d.item->>'typeCode'<>all(referred)
        and not exists(select from ouf_udp.lot_tombstone t
          where t.partition_id=dataset and t.object_id=d.root_id and t.seq>shown.seq offset 0) offset 0)
    and not exists(
      select from ouf_udp.lot_kept_object m join ouf_udp.lot_kept k on k.visible_hash=m.visible_hash and k.urban_object_id=m.root
      where m.visible_hash=shown.visible_hash and m.urban_object_id=x.id and not m.reference
        and not exists(select from ouf_udp.lot_tombstone t
          where t.partition_id=dataset and t.object_id=k.root_id and t.seq>shown.seq offset 0) offset 0)
  on conflict do nothing;
end $$;

-- As in V77, without the hidden objects.
create or replace view ouf_udp.lot_visible_object with (security_barrier=true) as
  select g.visible_hash,o.urban_object_id,o.revision_id,o.canonical_type,
    case when v.columns is null then whole.body else ouf_udp.visible_body(whole.body,v.columns,v.links) end body,
    g.tenant_id,g.source_id,g.seq,g.recorded_at,c.bundle_ref,c.lot->>'ingestionRunId' as run_id
  from ouf_udp.lot_current g join ouf_udp.lot_object o using(visible_hash)
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  left join ouf_udp.lot_build b on b.visible_hash=o.visible_hash
  left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
  cross join lateral (select case when b.visible_hash is null then o.body else o.body||b.shared end body) whole
  where not exists(select from ouf_udp.lot_hidden x where x.visible_hash=o.visible_hash and x.urban_object_id=o.urban_object_id offset 0);

-- As in V70, without the links of the hidden objects.
create or replace view ouf_udp.lot_open_edge with (security_barrier=true) as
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
        and live.tenant_id=g.tenant_id and live.source_id=g.source_id
        and not exists(select from ouf_udp.lot_hidden d where d.visible_hash=o.visible_hash and d.urban_object_id=o.urban_object_id) offset 0));

-- As in V80, but a withdrawal hides all that its row brought, not only the element that has the name of the row.
create or replace view ouf_udp.lot_readable_delivery with (security_barrier=true) as
select d.handoff_id,d.candidate_id,d.receipt,d.item,d.payload,d.raw_id,d.urban_id,d.idempotency_key,d.key_digest,d.row_ref,
  d.occurrence_key,d.root_id,p.tenant_id,p.source_id,c.state,c.reason
from ouf_udp.lot_delivery d join ouf_udp.lot_candidate c on c.id=d.candidate_id
join ouf_udp.lot_authorized p on p.bundle_ref=c.bundle_ref
join ouf_udp.lot_partition s on s.id=c.partition_id
where d.occurrence_key is not null
  and exists(select from ouf_udp.lake_object l where l.lake_object_id=d.raw_id and l.state in ('VERIFIED','COMPACTED'))
  and (c.state<>'PROMOTED' or not exists(
    select from ouf_udp.lot_generation_dependency r join ouf_udp.lot_generation g on g.visible_hash=r.visible_hash
    where g.candidate_id=c.id and not exists(select from ouf_udp.lot_current live where live.visible_hash=r.dependency_hash)))
  and (not s.denied or d.payload->>'operation'='TOMBSTONE')
  and not exists(select from ouf_udp.lot_tombstone t where t.partition_id=c.partition_id
    and t.object_id=d.root_id and t.handoff_id<>d.handoff_id
    and (t.origin<>'SOURCE' or (c.lot->>'sequenceNo')::bigint<t.seq
      -- The withdrawal of a stopped lot never hides the lot published in its place.
      or ((c.lot->>'sequenceNo')::bigint=t.seq and t.candidate_id<>c.id and c.state<>'PROMOTED')));

-- The data sets closed as a whole by a withdrawal, as it was until now.
do $$ begin
  perform ouf_udp.hide_withdrawn(id,null) from ouf_udp.lot_partition where denied;
  update ouf_udp.lot_partition set denied=false where denied;
end $$;
