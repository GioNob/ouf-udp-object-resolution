-- Additional Flyway location for the coordinated deferred profile only.
-- No raw rows, credentials, bearer tokens or native publications in this journal.
create table ouf_udp.lot_control (
  producer text not null check (producer in ('ONBOARDING','AUTHORIZATION')),
  event_id uuid not null, tenant_id text not null, source_id text not null, bundle_ref text not null,
  kind text not null check (kind in ('withdrawal','authority','install','decision')),
  body_hash text not null, receipt_ref uuid unique not null default gen_random_uuid(),
  source_seq bigint, version_id uuid, effective_at timestamptz,
  authority_seq bigint, authority_version bigint, withdrawal_head bigint,
  received_at timestamptz not null default clock_timestamp(),
  primary key (producer,event_id),
  check (kind<>'withdrawal' or (producer='ONBOARDING' and source_seq is not null and source_seq>0
    and version_id is not null and effective_at is not null)),
  check (kind<>'authority' or (authority_seq is not null and authority_seq>0
    and authority_version is not null and authority_version>0 and withdrawal_head is not null and withdrawal_head>=0))
);
create unique index lot_withdrawal_sequence on ouf_udp.lot_control (tenant_id,source_id,source_seq)
  where kind='withdrawal';
create unique index lot_control_authority on ouf_udp.lot_control(producer,tenant_id,source_id,bundle_ref,authority_seq)
  where kind='authority';
create trigger lot_control_immutable before update or delete on ouf_udp.lot_control
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.lot_stream_fault (
  tenant_id text not null, source_id text not null, first_seen timestamptz not null default clock_timestamp(),
  primary key (tenant_id,source_id)
);
create trigger lot_stream_fault_immutable before update or delete on ouf_udp.lot_stream_fault
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.lot_asset (
  attestation_ref uuid primary key references ouf_udp.lot_install_request,
  file_hash text not null, unit_hash text not null, row_hashes jsonb not null,
  check (jsonb_typeof(row_hashes)='array' and jsonb_array_length(row_hashes)<=10000)
);
create trigger lot_asset_immutable before update or delete on ouf_udp.lot_asset
  for each row execute function ouf_udp.reject_append_only_mutation();

-- A missing V61 event can concern ANY bundle of this source. A received
-- withdrawal remains a veto for that pin even after an authority refresh.
create view ouf_udp.lot_control_ready with (security_barrier=true) as
select a.attestation_ref,a.tenant_id,a.source_id,a.bundle_ref
from ouf_udp.lot_attestation a
cross join lateral (
  select count(*) as n,coalesce(max(source_seq),0) as last_seq,
         bool_or(bundle_ref=a.bundle_ref) as withdrawn
  from ouf_udp.lot_control w where w.kind='withdrawal'
    and w.tenant_id=a.tenant_id and w.source_id=a.source_id
) w
where w.n=w.last_seq and not coalesce(w.withdrawn,false)
  and not exists(select from ouf_udp.lot_stream_fault f where f.tenant_id=a.tenant_id and f.source_id=a.source_id)
  and not exists(select from ouf_udp.lot_authority_fault f where f.tenant_id=a.tenant_id
    and f.source_id=a.source_id and f.bundle_ref=a.bundle_ref)
  and 2=(select count(*) from (
    select e.producer from ouf_udp.lot_authority_event e
    left join ouf_udp.lot_control c on c.kind='authority' and c.producer=e.producer and c.event_id=e.event_id
      and c.tenant_id=e.tenant_id and c.source_id=e.source_id and c.bundle_ref=e.bundle_ref and c.authority_seq=e.seq
    where e.tenant_id=a.tenant_id and e.source_id=a.source_id and e.bundle_ref=a.bundle_ref
    group by e.producer having count(*)=max(e.seq) and count(c.event_id)=count(*)
      and max(c.withdrawal_head)<=w.n and bool_and(e.version=a.config_revision and not e.denied)
      and (array_agg(e.effective_at order by e.seq desc))[1]<=clock_timestamp()
      and (array_agg(e.fresh_until order by e.seq desc))[1]>clock_timestamp()
  ) streams);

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
  and p.enabled and not p.revoked and a.expires_at>i.installed_at
  and not exists(select from ouf_udp.api_source_block b where b.tenant_id=p.tenant_id and b.source_id=p.source_id)
  and not exists(select from ouf_udp.api_property_retirement r
      where r.tenant_id=p.tenant_id and r.source_id=p.source_id and r.publication_ref<>p.bundle_ref
        and exists(select from jsonb_array_elements(p.bundle->'include') leaf
          where leaf#>>'{target,propertyIri}'=r.property_iri));

create or replace view ouf_udp.lot_current with (security_barrier=true) as
with recursive eligible as (
  select p.tenant_id,p.source_id,g.* from ouf_udp.lot_partition s
  join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash and g.partition_id=s.id
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  join ouf_udp.lot_authorized p on p.bundle_ref=c.bundle_ref
  where not s.denied and c.state='PROMOTED'
    and not exists(select from ouf_udp.lot_delivery d join ouf_udp.lake_object l on l.lake_object_id=d.raw_id
      where d.candidate_id=c.id and l.state not in ('VERIFIED','COMPACTED'))
), invalid(h) as (
  select r.visible_hash from ouf_udp.lot_reference r
    where not exists(select from eligible e where e.visible_hash=r.dependency_hash)
  union
  select r.visible_hash from ouf_udp.lot_reference r join invalid d on d.h=r.dependency_hash
)
select e.* from eligible e where not exists(select from invalid where h=e.visible_hash);

create or replace view ouf_udp.lot_readable_delivery with (security_barrier=true) as
select d.*,p.tenant_id,p.source_id,c.state,c.reason
from ouf_udp.lot_delivery d join ouf_udp.lot_candidate c on c.id=d.candidate_id
join ouf_udp.lot_authorized p on p.bundle_ref=c.bundle_ref
join ouf_udp.lot_partition s on s.id=c.partition_id
where d.occurrence_key is not null
  and exists(select from ouf_udp.lake_object l where l.lake_object_id=d.raw_id and l.state in ('VERIFIED','COMPACTED'))
  and (c.state<>'PROMOTED' or not exists(
    select from ouf_udp.lot_reference r join ouf_udp.lot_generation g on g.visible_hash=r.visible_hash
    where g.candidate_id=c.id and not exists(select from ouf_udp.lot_current live where live.visible_hash=r.dependency_hash)))
  and (not s.denied or d.payload->>'operation'='TOMBSTONE')
  and not exists(select from ouf_udp.lot_tombstone t where t.partition_id=c.partition_id
    and t.type_code=d.item->>'typeCode' and t.object_id=d.item->>'sourceObjectId'
    and t.handoff_id<>d.handoff_id);
