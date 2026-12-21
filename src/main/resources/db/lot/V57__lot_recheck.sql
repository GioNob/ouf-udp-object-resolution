create table ouf_udp.lot_recheck (
  attestation_ref uuid not null references ouf_udp.lot_install_request,
  effect text not null, proof_ref uuid unique not null,
  checked_at timestamptz not null default clock_timestamp(),
  valid_until timestamptz not null, consent_until bigint,
  primary key(attestation_ref,effect), check(valid_until>checked_at)
);
create trigger lot_recheck_immutable before update or delete on ouf_udp.lot_recheck
  for each row execute function ouf_udp.reject_append_only_mutation();

create or replace view ouf_udp.lot_authorized with (security_barrier=true) as
select p.* from ouf_udp.lot_profile p
join ouf_udp.lot_installation i using(bundle_ref)
join ouf_udp.lot_attestation a on a.attestation_ref=i.attestation_ref and a.bundle_ref=p.bundle_ref
  and a.tenant_id=p.tenant_id and a.source_id=p.source_id and a.bundle_hash=p.bundle->>'bundleHash'
  and a.configuration_hash=p.bundle->>'configurationHash' and a.config_revision=(p.bundle->>'configRevision')::bigint
where exists(select from ouf_udp.lot_control_ready ok where ok.attestation_ref=a.attestation_ref)
  and exists(select from ouf_udp.lot_control ctl where ctl.kind='install' and ctl.tenant_id=p.tenant_id
    and ctl.source_id=p.source_id and ctl.bundle_ref=p.bundle_ref)
  and (p.bundle#>>'{source,mode}'<>'CSV' or exists(select from ouf_udp.lot_asset x where x.attestation_ref=i.attestation_ref))
  and p.enabled and not p.revoked and (a.expires_at>i.installed_at or exists(
    select from ouf_udp.lot_recheck k where k.attestation_ref=i.attestation_ref and k.effect='INSTALL'
      and k.checked_at<=i.installed_at and k.valid_until>i.installed_at
      and (k.consent_until is null or k.consent_until>extract(epoch from i.installed_at)*1000)))
  and not exists(select from ouf_udp.api_source_block b where b.tenant_id=p.tenant_id and b.source_id=p.source_id)
  and not exists(select from ouf_udp.api_property_retirement r
      where r.tenant_id=p.tenant_id and r.source_id=p.source_id and r.publication_ref<>p.bundle_ref
        and exists(select from jsonb_array_elements(p.bundle->'include') leaf
          where leaf#>>'{target,propertyIri}'=r.property_iri));
