-- An identity pin only. No cached permission, token or retry budget is restored on restart.
create table ouf_udp.lot_owner_run (
  tenant_id text not null,
  run_id uuid not null,
  source_id text not null,
  type_code text not null, -- root of the installed mapping, independent of RAW projection
  bundle_ref text not null references ouf_udp.lot_profile(bundle_ref),
  publication_id uuid not null,
  lot_id uuid not null check (lot_id <> run_id),
  grant_hash text not null check (grant_hash ~ '^sha256:[0-9a-f]{64}$'),
  primary key (tenant_id,run_id),
  unique (tenant_id,lot_id),
  unique (tenant_id,grant_hash)
);
create trigger lot_owner_run_immutable before update or delete on ouf_udp.lot_owner_run
  for each row execute function ouf_udp.reject_append_only_mutation();

-- Same transaction as staging. The first object stays pinned even after compaction.
create table ouf_udp.lot_owner_raw (
  tenant_id text not null,
  run_id uuid not null,
  idempotency_key text not null check (idempotency_key like 'raw:%' and length(idempotency_key) between 5 and 512),
  request_hash text not null check (request_hash ~ '^sha256:[0-9a-f]{64}$'),
  lake_object_id uuid not null references ouf_udp.lake_object(lake_object_id),
  primary key (tenant_id,run_id,idempotency_key),
  foreign key (tenant_id,run_id) references ouf_udp.lot_owner_run(tenant_id,run_id)
);
create trigger lot_owner_raw_immutable before update or delete on ouf_udp.lot_owner_raw
  for each row execute function ouf_udp.reject_append_only_mutation();
