-- The accepted HUMAN command survives the request. A lease is not an authorization.
alter table ouf_udp.lake_shadow_rebuild_plan
  drop constraint lake_shadow_rebuild_plan_state_check,
  drop constraint lake_shadow_rebuild_plan_check,
  add column cutover_intent jsonb,
  add column ready_generation bigint,
  add column checked_through uuid,
  add column waiting_since timestamptz,
  add constraint lake_shadow_rebuild_plan_state_check
    check(state in ('DRAFT','BUILDING','READY','VERIFYING','CUTOVER','ROLLED_BACK','FAILED')),
  add constraint lake_shadow_rebuild_lease check(
    (state in ('BUILDING','VERIFYING') and lease_owner is not null and lease_until is not null)
    or (state not in ('BUILDING','VERIFYING') and lease_owner is null and lease_until is null)),
  add constraint lake_shadow_cutover_intent check(state<>'VERIFYING' or
    (cutover_intent is not null and ready_generation is not null and ready_generation<lease_generation));

-- V13 retained only creation time and the next lease for a paused build.
-- Preserve its previous reporting baseline and leave the retry floor untouched.
update ouf_udp.lake_shadow_rebuild_plan set waiting_since=created_at,version=version+1
  where state='BUILDING' and safe_error_code is not null;

drop index ouf_udp.lake_shadow_one_active_plan;
create unique index lake_shadow_one_active_plan on ouf_udp.lake_shadow_rebuild_plan(tenant_id,tier)
  where state in ('DRAFT','BUILDING','READY','VERIFYING');
create index lake_shadow_waiting on ouf_udp.lake_shadow_rebuild_plan(waiting_since,plan_id)
  where state in ('BUILDING','VERIFYING') and waiting_since is not null;

create or replace function ouf_udp.guard_lake_shadow_plan() returns trigger language plpgsql as $$
begin
  if tg_op='DELETE' then raise exception 'Shadow rebuild plan cannot be deleted'; end if;
  if (old.plan_id,old.tenant_id,old.tier,old.expected_object_count,old.baseline_digest,
      old.created_by_subject,old.created_at,old.correlation_id)
     is distinct from
     (new.plan_id,new.tenant_id,new.tier,new.expected_object_count,new.baseline_digest,
      new.created_by_subject,new.created_at,new.correlation_id)
    then raise exception 'Shadow rebuild plan identity is immutable'; end if;
  if old.state<>new.state and not (
       (old.state='DRAFT' and new.state in ('BUILDING','FAILED'))
    or (old.state='BUILDING' and new.state in ('READY','FAILED'))
    or (old.state='READY' and new.state in ('VERIFYING','FAILED'))
    or (old.state='VERIFYING' and new.state in ('CUTOVER','FAILED'))
    or (old.state='CUTOVER' and new.state='ROLLED_BACK'))
    then raise exception 'Invalid shadow rebuild transition % -> %',old.state,new.state; end if;
  if old.state='READY' and new.state='VERIFYING' then
    if new.ready_generation<>old.lease_generation
       or (new.cutover_intent->>'version')::bigint is distinct from old.version
      then raise exception 'Invalid shadow command version'; end if;
  elsif (old.cutover_intent,old.ready_generation) is distinct from (new.cutover_intent,new.ready_generation)
    then raise exception 'Shadow command is immutable'; end if;
  if new.version<>old.version+1 or new.lease_generation<old.lease_generation
    then raise exception 'Invalid shadow version'; end if;
  return new;
end $$;
