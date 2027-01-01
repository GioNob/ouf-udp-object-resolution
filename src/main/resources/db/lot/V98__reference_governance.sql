set local lock_timeout='30s';

alter table ouf_udp.lot_reference_decision add column compatibility_hash text;

-- The accepted document and the materialized plan have different lifetimes.
-- In particular, no partition is manufactured to represent an absent target.
create table ouf_udp.reference_event (
  event_id uuid primary key, receipt_ref uuid unique not null,
  tenant_id text not null, source_id text not null, rule_id text not null,
  version bigint not null check(version>0), body_hash text not null,
  actor text not null, payload jsonb not null, definition jsonb,
  unique(tenant_id,rule_id,version)
);
create trigger reference_event_immutable before update or delete on ouf_udp.reference_event
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.reference_plan (
  event_id uuid primary key references ouf_udp.reference_event,
  spec jsonb, status text not null, code text, due timestamptz not null default clock_timestamp(),
  attempts integer not null default 0, retry_since timestamptz, issue_opened timestamptz
);
create index reference_plan_due on ouf_udp.reference_plan(due) where status in ('WAITING_TARGET','WAITING');
create view ouf_udp.reference_head as
  select distinct on (tenant_id,rule_id) * from ouf_udp.reference_event
  order by tenant_id,rule_id,version desc;

-- A profile is local to the pinned definition. Two rules on the same target
-- can use the same profile name with different component mappings.
alter view ouf_udp.lot_reference_wanted rename to lot_reference_configured;
create view ouf_udp.lot_reference_wanted as
  select c.* from ouf_udp.lot_reference_configured c where not exists(
    select from ouf_udp.reference_head h where h.tenant_id=c.tenant_id and h.rule_id=c.rule_id)
  union all
  select h.tenant_id,h.rule_id,p.spec from ouf_udp.reference_head h join ouf_udp.reference_plan p using(event_id)
    where p.spec is not null and p.status='PREPARING';

-- An original that cannot fit on a page stays in the posting. Isolate that
-- group and retain its technical reason without copying any part of the cell.
create table ouf_udp.reference_correction (
  tenant_id text not null, rule_id text not null, version bigint not null,
  group_hash text not null, code text not null, occurred_at timestamptz not null default clock_timestamp(),
  primary key(tenant_id,rule_id,version,group_hash)
);

create table ouf_udp.reference_list (
  list_id uuid primary key, tenant_id text not null, actor text not null,
  expires_at timestamptz not null, groups_count integer not null
);
create index reference_list_expiry on ouf_udp.reference_list(expires_at);
create table ouf_udp.reference_group (
  group_id uuid primary key, list_id uuid not null references ouf_udp.reference_list on delete cascade,
  page integer not null, position integer not null, group_hash text not null,
  snapshot jsonb not null, item jsonb not null,
  unique(list_id,page,position)
);

-- Receipts and the ties to individual governance_audit rows outlive the page.
create table ouf_udp.reference_command (
  command_key uuid primary key, tenant_id text not null, actor text not null,
  group_hash text not null, body_hash text not null, command jsonb not null,
  source_id text not null, rule_id text not null, decision_ref uuid not null unique, receipt jsonb not null,
  authorization_decision_ref text not null, decided_at timestamptz not null default clock_timestamp(),
  unique(tenant_id,group_hash)
);
create trigger reference_command_immutable before update or delete on ouf_udp.reference_command
  for each row execute function ouf_udp.reject_append_only_mutation();
create table ouf_udp.reference_evidence (
  decision_ref uuid not null references ouf_udp.reference_command(decision_ref),
  audit_id uuid primary key references ouf_udp.governance_audit
);
create trigger reference_evidence_immutable before update or delete on ouf_udp.reference_evidence
  for each row execute function ouf_udp.reject_append_only_mutation();
