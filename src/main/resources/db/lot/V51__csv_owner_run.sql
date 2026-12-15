-- An identity pin only. No cached permission, token or retry budget is restored on restart.
create table ouf_udp.lot_owner_run (
  tenant_id text not null,
  run_id uuid not null,
  source_id text not null,
  type_code text not null,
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
