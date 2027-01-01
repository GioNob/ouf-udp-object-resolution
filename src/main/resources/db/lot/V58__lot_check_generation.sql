-- CHECK renews only technical validity. Owner events still name the original UUID.
create table ouf_udp.lot_check_generation (
  attestation_ref uuid not null references ouf_udp.lot_attestation,
  expires_at timestamptz not null,
  primary key(attestation_ref,expires_at)
);
create trigger lot_check_generation_immutable before update or delete on ouf_udp.lot_check_generation
  for each row execute function ouf_udp.reject_append_only_mutation();

-- A shorter human deadline survives even a failed effect transaction.
create table ouf_udp.lot_consent_limit (
  attestation_ref uuid primary key references ouf_udp.lot_install_request,
  consent_until bigint
);
insert into ouf_udp.lot_consent_limit
  select attestation_ref,min(consent_until) from ouf_udp.lot_recheck group by attestation_ref;
