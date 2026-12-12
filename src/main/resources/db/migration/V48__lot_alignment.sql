-- Additive. Never infer authority, receipt keys or occurrence coordinates for V47 rows.
alter table ouf_udp.lot_delivery add column idempotency_key text, add column key_digest text,
  add column row_ref text, add column occurrence_key text, add column root_id text;
create unique index lot_idempotency on ouf_udp.lot_delivery(key_digest);
create unique index lot_occurrence on ouf_udp.lot_delivery(candidate_id,occurrence_key);
alter table ouf_udp.lot_delivery add constraint lot_evidence_required
  check (idempotency_key is not null and key_digest is not null and row_ref is not null and occurrence_key is not null
    and root_id is not null) not valid;

create table ouf_udp.lot_attestation (
  attestation_ref uuid primary key default gen_random_uuid(),
  tenant_id text not null, source_id text not null, bundle_ref text not null,
  candidate_hash text not null, publication_hash text not null, bundle_hash text not null, configuration_hash text not null,
  config_revision bigint not null, capabilities jsonb not null, expires_at timestamptz not null,
  unique (tenant_id,source_id,bundle_ref)
);
create trigger lot_attestation_immutable before update or delete on ouf_udp.lot_attestation
  for each row execute function ouf_udp.reject_append_only_mutation();

-- Installation is a separate owner action, never a consequence of the preflight POST.
create table ouf_udp.lot_installation (
  bundle_ref text primary key references ouf_udp.lot_profile,
  attestation_ref uuid unique not null references ouf_udp.lot_attestation,
  ingestion_attestation text not null, installed_at timestamptz not null default clock_timestamp()
);
create trigger lot_installation_immutable before update or delete on ouf_udp.lot_installation
  for each row execute function ouf_udp.reject_append_only_mutation();

-- Append-only inbox of authenticated owner deliveries. Sequence starts at one per producer/pin.
create table ouf_udp.lot_authority_event (
  producer text not null check(producer in ('ONBOARDING','AUTHORIZATION')),
  event_id uuid not null, tenant_id text not null, source_id text not null,
  bundle_ref text not null, version bigint not null check(version>0),
  seq bigint not null check(seq>0), effective_at timestamptz not null,
  fresh_until timestamptz not null, denied boolean not null,
  primary key(producer,event_id), unique(producer,tenant_id,source_id,bundle_ref,seq),
  check (denied or fresh_until>effective_at)
);
create trigger lot_authority_immutable before update or delete on ouf_udp.lot_authority_event
  for each row execute function ouf_udp.reject_append_only_mutation();
create table ouf_udp.lot_authority_fault (
  tenant_id text not null, source_id text not null, bundle_ref text not null,
  first_seen timestamptz not null default clock_timestamp(), primary key(tenant_id,source_id,bundle_ref)
);
create function ouf_udp.fence_lot_authority() returns trigger language plpgsql as $$
begin
  perform pg_advisory_xact_lock(hashtextextended('api-source:'||
    jsonb_build_array(new.tenant_id,new.source_id)::text,0));
  if exists(select from ouf_udp.lot_authority_event e where e=new) then return null; end if;
  if exists(select from ouf_udp.lot_authority_event e where e.producer=new.producer
      and (e.event_id=new.event_id or (e.tenant_id,e.source_id,e.bundle_ref,e.seq)=
       (new.tenant_id,new.source_id,new.bundle_ref,new.seq))) then
    insert into ouf_udp.lot_authority_fault(tenant_id,source_id,bundle_ref)
      values(new.tenant_id,new.source_id,new.bundle_ref) on conflict do nothing;
    return null;
  end if;
  return new;
end $$;
create trigger lot_authority_lock before insert on ouf_udp.lot_authority_event
  for each row execute function ouf_udp.fence_lot_authority();

create view ouf_udp.lot_authorized with (security_barrier=true) as
select p.* from ouf_udp.lot_profile p
join ouf_udp.lot_installation i using(bundle_ref)
join ouf_udp.lot_attestation a on a.attestation_ref=i.attestation_ref and a.bundle_ref=p.bundle_ref
  and a.tenant_id=p.tenant_id and a.source_id=p.source_id and a.bundle_hash=p.bundle->>'bundleHash'
  and a.configuration_hash=p.bundle->>'configurationHash' and a.config_revision=(p.bundle->>'configRevision')::bigint
where p.enabled and not p.revoked and a.expires_at>i.installed_at
  and not exists(select from ouf_udp.api_source_block b where b.tenant_id=p.tenant_id and b.source_id=p.source_id)
  and not exists(select from ouf_udp.api_property_retirement r
      where r.tenant_id=p.tenant_id and r.source_id=p.source_id and r.publication_ref<>p.bundle_ref
        and exists(select from jsonb_array_elements(p.bundle->'include') leaf
          where leaf#>>'{target,propertyIri}'=r.property_iri))
  and not exists(select from ouf_udp.lot_authority_fault f where f.tenant_id=p.tenant_id
    and f.source_id=p.source_id and f.bundle_ref=p.bundle_ref)
  and 2=(select count(*) from (
    select producer from ouf_udp.lot_authority_event e
    where e.tenant_id=p.tenant_id and e.source_id=p.source_id and e.bundle_ref=p.bundle_ref
    group by producer having count(*)=max(seq) and bool_and(version=a.config_revision)
      and not bool_or(denied and effective_at<=clock_timestamp())
      and (array_agg(effective_at order by seq desc))[1]<=clock_timestamp()
      and (array_agg(fresh_until order by seq desc))[1]>clock_timestamp()
  ) streams);

alter table ouf_udp.lot_candidate add column session_no bigint not null default 1,
  add column attempt_limit integer not null default 128 check(attempt_limit between 1 and 128),
  add column total_attempts bigint not null default 0,
  add column retry_after timestamptz,
  add column observed_generation bigint not null default 0;
update ouf_udp.lot_candidate set total_attempts=attempts where attempts>0;
create table ouf_udp.lot_renewal (
  candidate_id text not null references ouf_udp.lot_candidate, session_no bigint not null,
  operation_id uuid unique not null, actor text not null, decision_ref text not null,
  reason text not null, exhausted_attempts int not null, exhausted_deadline timestamptz not null,
  cumulative_attempts bigint not null, attempt_limit int not null, deadline timestamptz not null,
  recorded_at timestamptz not null default clock_timestamp(), primary key(candidate_id,session_no)
);
create trigger lot_renewal_immutable before update or delete on ouf_udp.lot_renewal
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.lot_availability (
  bundle_ref text primary key references ouf_udp.lot_profile, generation bigint not null
);
-- External endpoints are references only. Never copy a foreign contribution into current.
create table ouf_udp.lot_reference (
  visible_hash text not null references ouf_udp.lot_generation,
  dependency_hash text not null references ouf_udp.lot_generation,
  relationship_id uuid primary key default gen_random_uuid(), source_object_id uuid not null,
  relation_iri text not null, target_object_id uuid not null,
  check (visible_hash<>dependency_hash)
);
create index lot_reference_owner on ouf_udp.lot_reference(visible_hash);
create index lot_reference_dependency on ouf_udp.lot_reference(dependency_hash);
create trigger lot_reference_immutable before update or delete on ouf_udp.lot_reference
  for each row execute function ouf_udp.reject_append_only_mutation();

create or replace view ouf_udp.lot_current with (security_barrier=true) as
with recursive eligible as (
  select p.tenant_id,p.source_id,g.* from ouf_udp.lot_partition s
  join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash and g.partition_id=s.id
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  join ouf_udp.lot_authorized p on p.bundle_ref=c.bundle_ref
  where not s.denied and c.state='PROMOTED'
), invalid(h) as (
  select r.visible_hash from ouf_udp.lot_reference r
    where not exists(select from eligible e where e.visible_hash=r.dependency_hash)
  union
  select r.visible_hash from ouf_udp.lot_reference r join invalid d on d.h=r.dependency_hash
)
select e.* from eligible e where not exists(select from invalid where h=e.visible_hash);

create view ouf_udp.lot_readable_delivery with (security_barrier=true) as
select d.*,p.tenant_id,p.source_id,c.state,c.reason
from ouf_udp.lot_delivery d join ouf_udp.lot_candidate c on c.id=d.candidate_id
join ouf_udp.lot_authorized p on p.bundle_ref=c.bundle_ref
join ouf_udp.lot_partition s on s.id=c.partition_id
where d.occurrence_key is not null
  and (c.state<>'PROMOTED' or not exists(
    select from ouf_udp.lot_reference r join ouf_udp.lot_generation g on g.visible_hash=r.visible_hash
    where g.candidate_id=c.id and not exists(select from ouf_udp.lot_current live where live.visible_hash=r.dependency_hash)))
  and (not s.denied or d.payload->>'operation'='TOMBSTONE')
  and not exists(select from ouf_udp.lot_tombstone t where t.partition_id=c.partition_id
    and t.type_code=d.item->>'typeCode' and t.object_id=d.item->>'sourceObjectId'
    and t.handoff_id<>d.handoff_id);

-- Only occurrence-specific decisions imported by the governed owner adapter.
create table ouf_udp.lot_conclusion (
  decision_ref uuid primary key references ouf_udp.governance_audit,
  handoff_id text not null references ouf_udp.lot_delivery,
  occurrence_ref text not null check(occurrence_ref ~ '^api-page:[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}/[0-9]{1,19}/[0-9]{1,4}$'),
  item_sha256 text not null check(item_sha256 ~ '^[0-9a-f]{64}$'),
  disposition text not null check(disposition in ('TERMINAL_DISCARD','RETRY_AUTHORIZED','APPLIED'))
);
create index lot_conclusion_lookup on ouf_udp.lot_conclusion(handoff_id);
create trigger lot_conclusion_immutable before update or delete on ouf_udp.lot_conclusion
  for each row execute function ouf_udp.reject_append_only_mutation();

-- Owner-only, explicit activation after both consumers signed the exact candidate.
-- No grants, credentials or automatic requests. Payloads contain no RAW or source items.
create table ouf_udp.lot_install_request (
  attestation_ref uuid primary key references ouf_udp.lot_attestation,
  candidate_hash text not null, mapping jsonb not null, attestations jsonb not null,
  created_at timestamptz not null default clock_timestamp()
);
create trigger lot_install_request_immutable before update or delete on ouf_udp.lot_install_request
  for each row execute function ouf_udp.reject_append_only_mutation();
create table ouf_udp.lot_install_job (
  attestation_ref uuid primary key references ouf_udp.lot_install_request,
  attempts int not null default 0, due timestamptz not null default clock_timestamp(),
  state text not null default 'READY' check(state in ('READY','INSTALLED','HELD')),
  reason text
);
create function ouf_udp.schedule_lot_install() returns trigger language plpgsql as $$
begin
  insert into ouf_udp.lot_install_job(attestation_ref) values(new.attestation_ref);
  return new;
end $$;
create trigger lot_install_schedule after insert on ouf_udp.lot_install_request
  for each row execute function ouf_udp.schedule_lot_install();

-- One persistent owner issue per logical lot. A new session never deletes its history.
create table ouf_udp.lot_issue (
  candidate_id text primary key references ouf_udp.lot_candidate,
  opened_at timestamptz not null default clock_timestamp(), reason text not null,
  resolved_at timestamptz
);
create function ouf_udp.track_lot_issue() returns trigger language plpgsql as $$
begin
  if new.state='HELD' or new.reason='NO_MATCH' then
    insert into ouf_udp.lot_issue(candidate_id,reason) values(new.id,new.reason)
    on conflict(candidate_id) do update set reason=excluded.reason;
  elsif new.state='PROMOTED' then
    update ouf_udp.lot_issue set resolved_at=clock_timestamp() where candidate_id=new.id;
  end if;
  return new;
end $$;
create trigger lot_issue_state after update of state on ouf_udp.lot_candidate
  for each row execute function ouf_udp.track_lot_issue();
