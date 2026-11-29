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

create table ouf_udp.api_conflict_occurrence_discard (
  occurrence_ref text primary key references ouf_udp.api_conflict_occurrence,
  decision_id uuid not null unique references ouf_udp.governance_audit
);
create trigger api_conflict_occurrence_discard_immutable before update or delete on ouf_udp.api_conflict_occurrence_discard
  for each row execute function ouf_udp.reject_append_only_mutation();

-- V42 knows the V41 clock and two early-wake predicates on quarantine codes.
-- Keep both out of its dispatch path when binaries are rolled back.
alter table ouf_udp.materialization_job
  add column api_delta_dispatch_at timestamptz,
  add column api_delta_quarantine_code text;
create index api_delta_dispatch_due on ouf_udp.materialization_job(api_delta_dispatch_at) where api_semantics;

create function ouf_udp.fence_api_delta_dispatch() returns trigger language plpgsql as $$
begin
  if not new.api_semantics then return new; end if;
  if new.state not in ('RUNNING','PAUSED') then
    new.api_delta_dispatch_at:=null;
  elsif new.api_governed_dispatch_at is not null then
    new.api_delta_dispatch_at:=new.api_governed_dispatch_at;
  end if;
  new.api_governed_dispatch_at:=null;
  if new.state='QUARANTINED' and new.safe_failure_code in ('UDP_EVENT_CONFLICT','UDP_SOURCE_EPOCH_CHANGED') then
    new.api_delta_quarantine_code:=new.safe_failure_code;
    new.safe_failure_code:=null;
  elsif new.state<>'QUARANTINED' or new.safe_failure_code is not null then
    new.api_delta_quarantine_code:=null;
  end if;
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
  where api_semantics and (api_governed_dispatch_at is not null
    or safe_failure_code in ('UDP_EVENT_CONFLICT','UDP_SOURCE_EPOCH_CHANGED'));
