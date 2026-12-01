-- Predecessor conflict review returns provenance_json verbatim. Keep its old
-- writable relation over the legacy columns. The base table retains all FKs,
-- indexes and append-only protection, and stores the complete ROW provenance.
alter table ouf_udp.property_contribution rename to property_contribution_record;
alter table ouf_udp.property_contribution_record rename column provenance_json to legacy_provenance_json;
alter table ouf_udp.property_contribution_record add column row_property_provenance jsonb;
alter table ouf_udp.property_contribution_record disable trigger property_contribution_append_only;
update ouf_udp.property_contribution_record
   set row_property_provenance = legacy_provenance_json->'propertyProvenance',
       legacy_provenance_json = legacy_provenance_json - 'propertyProvenance'
 where jsonb_exists(legacy_provenance_json, 'propertyProvenance');
alter table ouf_udp.property_contribution_record enable trigger property_contribution_append_only;
alter table ouf_udp.property_contribution_record
  add constraint property_contribution_row_provenance_isolated
    check (not jsonb_exists(legacy_provenance_json, 'propertyProvenance')),
  add column provenance_json jsonb generated always as
    (case when row_property_provenance is null then legacy_provenance_json
       else jsonb_set(legacy_provenance_json, '{propertyProvenance}', row_property_provenance) end) stored;

create view ouf_udp.property_contribution as
  select contribution_id,urban_object_id,handoff_id,property_iri,value_json,value_hash,access_label,
         source_id,authority_rank,legacy_provenance_json as provenance_json,observed_at,created_at
    from ouf_udp.property_contribution_record;

-- Predecessor workers only claim READY, expired RUNNING and due PAUSED jobs.
-- Keep ROW jobs out of that queue without changing leases, due dates or budgets.
alter table ouf_udp.materialization_job
  drop constraint materialization_job_state_check,
  drop constraint materialization_job_claim_check,
  add constraint materialization_job_state_check
    check (state in ('READY','RUNNING','PAUSED','ROW_READY','ROW_RUNNING','ROW_PAUSED','QUARANTINED','SUCCEEDED','FAILED')),
  add constraint materialization_job_claim_check
    check ((state in ('RUNNING','ROW_RUNNING')) = (claimed_by is not null and lease_until is not null));

create function ouf_udp.scope_row_job_claims() returns trigger language plpgsql as $$
begin
  if new.state in ('READY', 'RUNNING', 'PAUSED') and exists (
    select 1 from ouf_udp.handoff_intake
     where handoff_id = new.handoff_id and jsonb_exists(payload_json, 'propertyProvenance')
  ) then
    new.state := 'ROW_' || new.state;
  end if;
  return new;
end;
$$;

create trigger materialization_job_row_claims
before insert or update of state on ouf_udp.materialization_job
for each row execute function ouf_udp.scope_row_job_claims();

update ouf_udp.materialization_job job set state = job.state
  from ouf_udp.handoff_intake handoff
 where handoff.handoff_id = job.handoff_id
   and job.state in ('READY', 'RUNNING', 'PAUSED')
   and jsonb_exists(handoff.payload_json, 'propertyProvenance');
