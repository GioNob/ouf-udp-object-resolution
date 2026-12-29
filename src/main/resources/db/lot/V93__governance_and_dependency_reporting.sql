alter table ouf_udp.governance_plan add column execution_intent text;
create index materialization_dependency_reporting on ouf_udp.materialization_job(dependency_started_at,job_id)
  where dependency_episode_id is not null and state in ('PAUSED','ROW_PAUSED');
