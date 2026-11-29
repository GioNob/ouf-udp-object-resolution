-- Preserve the V39/V40 dispatch fence during a binary rollback. The older
-- binaries can still admit handoffs and process file jobs on this schema.
alter table ouf_udp.materialization_job add column api_governed_dispatch_at timestamptz;
create index api_governed_dispatch_due on ouf_udp.materialization_job(api_governed_dispatch_at)
  where api_semantics;
create function ouf_udp.fence_api_governed_dispatch() returns trigger language plpgsql as $$
begin
  if new.api_semantics then
    if new.state not in ('RUNNING','PAUSED') then
      new.api_governed_dispatch_at:=null;
    elsif new.api_dispatch_at is not null then
      new.api_governed_dispatch_at:=new.api_dispatch_at;
    end if;
    new.api_dispatch_at:=null;
  end if;
  return new;
end $$;
-- PostgreSQL runs these triggers by name, after the V40 api_dispatch trigger.
create trigger api_governed_dispatch before insert or update on ouf_udp.materialization_job
  for each row execute function ouf_udp.fence_api_governed_dispatch();
-- Revoke V40 claims that have not committed materialization at the cutover.
update ouf_udp.materialization_job
  set state='PAUSED',state_version=state_version+1,claimed_by=null,lease_until=null,
      next_integrity_check_at=transaction_timestamp(),updated_at=transaction_timestamp()
  where api_semantics and state='RUNNING';
update ouf_udp.materialization_job set api_dispatch_at=api_dispatch_at
  where api_semantics and api_dispatch_at is not null;

create table ouf_udp.api_quarantine_decision (
  decision_id uuid primary key,
  handoff_id text not null references ouf_udp.handoff_intake,
  job_version bigint not null,
  tenant_id text not null,
  action text not null check(action in ('KEEP_PRIOR','ACCEPT_INCOMING','SAME_HISTORY','NEW_HISTORY',
    'RESUME_REACTIVATION','REASSESS_WITHDRAWAL')),
  evidence_ref text,
  actor_subject text not null,
  authorization_decision_ref text not null,
  reason_code text not null,
  correlation_id text not null,
  decided_at timestamptz not null default transaction_timestamp(),
  unique(handoff_id,job_version)
);
create trigger api_quarantine_decision_immutable before update or delete on ouf_udp.api_quarantine_decision
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.api_epoch_transition (
  decision_id uuid primary key references ouf_udp.api_quarantine_decision,
  tenant_id text not null, source_id text not null,
  previous_epoch text not null, accepted_epoch text not null,
  same_history boolean not null,
  check(previous_epoch<>accepted_epoch),
  unique(tenant_id,source_id,previous_epoch),
  unique(tenant_id,source_id,accepted_epoch)
);
create trigger api_epoch_transition_immutable before update or delete on ouf_udp.api_epoch_transition
  for each row execute function ouf_udp.reject_append_only_mutation();
create index api_source_first_outcome on ouf_udp.api_handoff_outcome(tenant_id,source_id,position);
create index api_source_first_outcome on ouf_udp.api_handoff_outcome(tenant_id,source_id,position);

create table ouf_udp.api_source_object_archive (
  decision_id uuid not null references ouf_udp.api_epoch_transition,
  type_code text not null, source_object_id text not null, state jsonb not null,
  primary key(decision_id,type_code,source_object_id)
);
create trigger api_source_object_archive_immutable before update or delete on ouf_udp.api_source_object_archive
  for each row execute function ouf_udp.reject_append_only_mutation();

-- Append a second result for a decided R4 without changing its original evidence.
-- Use the same position sequence so a cursor that already read the conflict can
-- read the resolution after it commits.
create table ouf_udp.api_conflict_resolution (
  handoff_id text primary key references ouf_udp.api_handoff_outcome,
  decision_id uuid not null unique references ouf_udp.api_quarantine_decision,
  position bigint not null unique,
  chosen_handoff text not null references ouf_udp.api_handoff_outcome,
  outcome text not null check(outcome='SUPERSEDED'),
  urban_object_id uuid references ouf_udp.urban_object
);
create trigger api_conflict_resolution_immutable before update or delete on ouf_udp.api_conflict_resolution
  for each row execute function ouf_udp.reject_append_only_mutation();

create view ouf_udp.api_handoff_outcome_feed as
  select position,handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,revision,outcome,urban_object_id
  from ouf_udp.api_handoff_outcome
  union all
  select r.position,o.handoff_id,o.tenant_id,o.source_id,o.ingestion_run_id,o.source_object_id,o.revision,r.outcome,r.urban_object_id
  from ouf_udp.api_conflict_resolution r join ouf_udp.api_handoff_outcome o using(handoff_id);
