-- Only source withdrawals have a source clock. A denial without that evidence is permanent.
alter table ouf_udp.lot_tombstone add column origin text not null default 'AUTHORITY'
  check(origin in ('SOURCE','AUTHORITY'));
alter table ouf_udp.lot_delivery add column source_clock text check(source_clock in ('REVISION','CHANGED_AT'));
create index lot_source_rows on ouf_udp.lot_delivery(root_id,candidate_id) where source_clock is not null;
create index lot_source_deletions on ouf_udp.lot_delivery(candidate_id,root_id)
  where source_clock is not null and payload->>'operation'='TOMBSTONE';

-- Decisions for the roots affected by withdrawals. Written only at the publication fence.
create table ouf_udp.lot_source_event (
  candidate_id text not null,
  handoff_id text not null,
  urban_id uuid not null,
  revision_id uuid not null default gen_random_uuid(),
  labels jsonb not null,
  outcome text not null,
  reason text,
  recorded_at timestamptz not null default transaction_timestamp(),
  primary key(candidate_id,handoff_id),
  foreign key(candidate_id,handoff_id) references ouf_udp.lot_delivery(candidate_id,handoff_id)
);
create index lot_source_history on ouf_udp.lot_source_event(urban_id);
create trigger lot_source_event_immutable before update or delete on ouf_udp.lot_source_event
  for each row execute function ouf_udp.reject_append_only_mutation();

-- A source withdrawal still hides the preceding deliveries. Its own lot and successors have their own results.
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
    and t.type_code=d.item->>'typeCode' and t.object_id=d.item->>'sourceObjectId'
    and t.handoff_id<>d.handoff_id
    and (t.origin<>'SOURCE' or (c.lot->>'sequenceNo')::bigint<t.seq
      -- The withdrawal of a stopped lot never hides the lot published in its place.
      or ((c.lot->>'sequenceNo')::bigint=t.seq and t.candidate_id<>c.id and c.state<>'PROMOTED')));
