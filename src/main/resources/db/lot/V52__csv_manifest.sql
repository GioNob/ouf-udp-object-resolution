-- Untrusted until the ordered items reproduce the recorded outcome. No payload,
-- RAW reservation, receipt or global handoff/idempotency claim at this stage.
create table ouf_udp.lot_csv_manifest (
  candidate_id text not null references ouf_udp.lot_candidate,
  occurrence_key text not null,
  item jsonb not null,
  primary key (candidate_id, occurrence_key)
);

alter table ouf_udp.lot_candidate add column csv_manifest_verified boolean not null default false;
