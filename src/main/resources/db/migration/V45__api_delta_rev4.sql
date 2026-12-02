-- Widen the V40 value set. The original outcome rows and their positions remain immutable.
alter table ouf_udp.api_handoff_outcome drop constraint api_handoff_outcome_outcome_check;
alter table ouf_udp.api_handoff_outcome add constraint api_handoff_outcome_outcome_check
  check (outcome in ('APPLIED','DUPLICATE','DUPLICATE_REPUBLISHED','CONFLICT','SUPERSEDED',
    'RETIRED','REACTIVATED','SEEN','REVISION_ADVANCED'));

alter table ouf_udp.api_quarantine_decision add column failure_code text;
alter table ouf_udp.api_quarantine_decision drop constraint api_quarantine_decision_action_check;
alter table ouf_udp.api_quarantine_decision add constraint api_quarantine_decision_action_check
  check (action in ('KEEP_PRIOR','ACCEPT_INCOMING','SAME_HISTORY','NEW_HISTORY',
    'RESUME_REACTIVATION','REASSESS_WITHDRAWAL','RETRY_RECONCILED','DISCARD'));

create table ouf_udp.api_conflict_occurrence (
  occurrence_ref text primary key,
  handoff_id text not null references ouf_udp.handoff_intake,
  tenant_id text not null,
  source_id text not null,
  item_sha256 text not null check (item_sha256 ~ '^[a-f0-9]{64}$'),
  reported_at timestamptz not null default transaction_timestamp()
);
create index api_conflict_occurrence_source on ouf_udp.api_conflict_occurrence(tenant_id,source_id);
create index api_conflict_occurrence_handoff on ouf_udp.api_conflict_occurrence(handoff_id);
create trigger api_conflict_occurrence_immutable before update or delete on ouf_udp.api_conflict_occurrence
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.api_conflict_occurrence_evidence (
  occurrence_ref text primary key references ouf_udp.api_conflict_occurrence,
  envelope jsonb not null,
  item jsonb not null,
  raw_id uuid not null references ouf_udp.lake_object
);
create trigger api_conflict_occurrence_evidence_immutable before update or delete on ouf_udp.api_conflict_occurrence_evidence
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.api_conflict_occurrence_discard (
  occurrence_ref text primary key references ouf_udp.api_conflict_occurrence,
  decision_id uuid not null unique references ouf_udp.governance_audit,
  correction_handoff text unique references ouf_udp.handoff_intake
);
create trigger api_conflict_occurrence_discard_immutable before update or delete on ouf_udp.api_conflict_occurrence_discard
  for each row execute function ouf_udp.reject_append_only_mutation();

-- Ingestion follows the occurrence conclusion on its original handoff.
-- Internal correction IDs do not belong to the delivery feed of the reread run.
create or replace view ouf_udp.api_handoff_outcome_feed as
  select position,handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,revision,outcome,urban_object_id
  from ouf_udp.api_handoff_outcome o where not exists(
    select 1 from ouf_udp.api_conflict_occurrence_discard d where d.correction_handoff=o.handoff_id)
  union all
  select r.position,o.handoff_id,o.tenant_id,o.source_id,o.ingestion_run_id,o.source_object_id,o.revision,r.outcome,r.urban_object_id
  from ouf_udp.api_conflict_resolution r join ouf_udp.api_handoff_outcome o using(handoff_id)
  where not exists(select 1 from ouf_udp.api_conflict_occurrence_discard d where d.correction_handoff=o.handoff_id);

-- Preserve the failure code for V42 GET. V43 still owns API dispatch.
alter table ouf_udp.materialization_job
  add column api_delta_dispatch_at timestamptz;
create index api_delta_dispatch_due on ouf_udp.materialization_job(api_delta_dispatch_at) where api_semantics;

create function ouf_udp.fence_api_delta_dispatch() returns trigger language plpgsql as $$
begin
  if not new.api_semantics then return new; end if;
  if tg_op='UPDATE' and old.state='QUARANTINED' and new.state='RUNNING'
      and new.api_delta_dispatch_at is null then
    -- V42 can find an early-wake row after approval. Hand it to the V43 queue
    -- without issuing a live claim or consuming an attempt on the old binary.
    new.state:='PAUSED';
    new.claimed_by:=null;
    new.lease_until:=transaction_timestamp();
    new.attempts:=old.attempts;
    new.safe_failure_code:=old.safe_failure_code;
    new.api_delta_dispatch_at:=transaction_timestamp();
    new.api_governed_dispatch_at:=null;
    return new;
  end if;
  if new.state not in ('RUNNING','PAUSED') then
    new.api_delta_dispatch_at:=null;
  elsif new.api_governed_dispatch_at is not null then
    new.api_delta_dispatch_at:=new.api_governed_dispatch_at;
  end if;
  new.api_governed_dispatch_at:=null;
  return new;
end $$;
create trigger api_rev4_dispatch before insert or update on ouf_udp.materialization_job
  for each row execute function ouf_udp.fence_api_delta_dispatch();

-- Revoke unpublished claims so a worker from the previous binary cannot commit after cutover.
update ouf_udp.materialization_job
  set state='PAUSED',state_version=state_version+1,claimed_by=null,lease_until=null,
      next_integrity_check_at=transaction_timestamp(),updated_at=transaction_timestamp()
  where api_semantics and state='RUNNING';
update ouf_udp.materialization_job set api_governed_dispatch_at=api_governed_dispatch_at
  where api_semantics and api_governed_dispatch_at is not null;
