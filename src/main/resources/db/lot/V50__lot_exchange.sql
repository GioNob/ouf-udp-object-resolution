-- Predecessor V49 (both Flyway locations). V48 authority projection stays U-only.
-- Preserve the exact wire document, including the opaque scope string and reader.
create table ouf_udp.lot_v62 (
  producer text not null check (producer in ('ONBOARDING','AUTHORIZATION')),
  event_id uuid not null, tenant_id text not null, source_id text not null, bundle_ref text not null,
  scope text not null, applies boolean not null, version_id uuid not null,
  authority_seq bigint not null check(authority_seq>0), authority_version bigint not null check(authority_version>0),
  withdrawal_head bigint not null check(withdrawal_head>=0),
  wire_body text not null, body_hash text not null, receipt_ref uuid not null unique,
  primary key(producer,event_id),
  unique(producer,tenant_id,source_id,scope,authority_seq)
);
create index lot_v62_head on ouf_udp.lot_v62(tenant_id,source_id,withdrawal_head);
create trigger lot_v62_immutable before update or delete on ouf_udp.lot_v62
  for each row execute function ouf_udp.reject_append_only_mutation();

alter table ouf_udp.lot_control add column decision_run uuid, add column decision_ref uuid references ouf_udp.lot_conclusion;
create view ouf_udp.lot_receipts with (security_barrier=true) as
select producer,event_id,tenant_id,source_id,bundle_ref,kind,body_hash,receipt_ref,decision_run,decision_ref,true as applies
from ouf_udp.lot_control
union all
select producer,event_id,tenant_id,source_id,bundle_ref,'authority',body_hash,receipt_ref,null::uuid,null::uuid,false
from ouf_udp.lot_v62 where not applies;

-- Same V49 signature. Require positive provenance for both streams, including after restart.
-- An old row with no V62 proof or a missing withdrawal prefix cannot confer authority.
create or replace view ouf_udp.lot_control_ready with (security_barrier=true) as
select a.attestation_ref,a.tenant_id,a.source_id,a.bundle_ref
from ouf_udp.lot_attestation a
cross join lateral (
  select count(*) as n,coalesce(max(source_seq),0) as last_seq,
         bool_or(bundle_ref=a.bundle_ref) as withdrawn
  from ouf_udp.lot_control w where w.kind='withdrawal'
    and w.tenant_id=a.tenant_id and w.source_id=a.source_id
) w
where not exists(select from ouf_udp.lot_v62 h where h.tenant_id=a.tenant_id and h.source_id=a.source_id
    and h.withdrawal_head>w.n)
  and w.n=w.last_seq and not coalesce(w.withdrawn,false)
  and not exists(select from ouf_udp.lot_stream_fault f where f.tenant_id=a.tenant_id and f.source_id=a.source_id)
  and not exists(select from ouf_udp.lot_authority_fault f where f.tenant_id=a.tenant_id
    and f.source_id=a.source_id and f.bundle_ref=a.bundle_ref)
  and 2=(select count(*) from (
    select e.producer from ouf_udp.lot_authority_event e
    left join ouf_udp.lot_control c on c.kind='authority' and c.producer=e.producer and c.event_id=e.event_id
      and c.tenant_id=e.tenant_id and c.source_id=e.source_id and c.bundle_ref=e.bundle_ref and c.authority_seq=e.seq
    left join ouf_udp.lot_v62 v on v.producer=c.producer and v.event_id=c.event_id and v.applies
      and v.body_hash=c.body_hash and v.authority_seq=c.authority_seq and v.authority_version=c.authority_version
      and v.version_id::text=a.capabilities->>'onboardingVersionId'
    where e.tenant_id=a.tenant_id and e.source_id=a.source_id and e.bundle_ref=a.bundle_ref
    group by e.producer having count(*)=max(e.seq) and count(v.event_id)=count(*)
      and max(c.withdrawal_head)<=w.n and bool_and(e.version=a.config_revision and not e.denied)
      and (array_agg(e.effective_at order by e.seq desc))[1]<=clock_timestamp()
      and (array_agg(e.fresh_until order by e.seq desc))[1]>clock_timestamp()
  ) streams);

-- Original page coordinates come from the authenticated I report, never from Authorization.
create table ouf_udp.lot_page_evidence (
  handoff_id text not null references ouf_udp.lot_delivery,
  occurrence_ref text not null, item_sha256 text not null check(item_sha256 ~ '^[0-9a-f]{64}$'),
  primary key(handoff_id,occurrence_ref)
);
create trigger lot_page_immutable before update or delete on ouf_udp.lot_page_evidence
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.lot_human_approval (
  decision_ref uuid primary key references ouf_udp.governance_audit,
  handoff_id text not null, occurrence_ref text not null,
  foreign key(handoff_id,occurrence_ref) references ouf_udp.lot_page_evidence
);
create trigger lot_approval_immutable before update or delete on ouf_udp.lot_human_approval
  for each row execute function ouf_udp.reject_append_only_mutation();
create unique index lot_one_terminal on ouf_udp.lot_conclusion(handoff_id,occurrence_ref)
  where disposition<>'RETRY_AUTHORIZED';
