-- V1's (state, lease_until, created_at) still supports the base schema.
create index materialization_choice_seek on ouf_udp.materialization_job(created_at,job_id)
  where state='QUARANTINED' and claimed_by is null and lease_until is null
    and api_provenance_quarantine_code is null;

-- Review checks for earlier canonical effects and retained diagnostics by handoff.
create index materialization_revision_handoff on ouf_udp.object_revision(source_handoff_id);
create index materialization_binding_handoff on ouf_udp.source_binding(first_handoff_id);
create index materialization_reference_evidence on ouf_udp.handoff_event(handoff_id,created_at desc,event_id desc)
  where event_type='REFERENCE_INTEGRITY_QUARANTINED' and jsonb_exists(safe_detail,'semanticId');
