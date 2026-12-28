-- The job's immutable attestation is the incident identity. Retain the first
-- opening across retries and restarts, including a withdrawal during a pause.
alter table ouf_udp.lot_install_job
  add column issue_opened_at timestamptz,
  add column issue_resolved_at timestamptz;

create function ouf_udp.track_link_install_issue() returns trigger language plpgsql as $$
begin
  if new.state='INSTALLED' and new.issue_opened_at is not null then
    new.issue_resolved_at := coalesce(old.issue_resolved_at,clock_timestamp());
  elsif new.state='READY' and new.retry_since is not null and new.issue_opened_at is null
      and (new.attempts>=128 or new.retry_since<=clock_timestamp()-interval '24 hours')
      and exists(select from ouf_udp.lot_install_request r where r.attestation_ref=new.attestation_ref
                 and r.mapping->'openLinksV1'='true'::jsonb) then
    new.issue_opened_at := clock_timestamp();
  end if;
  return new;
end $$;

create trigger lot_link_install_issue before update of state,retry_since on ouf_udp.lot_install_job
  for each row execute function ouf_udp.track_link_install_issue();
