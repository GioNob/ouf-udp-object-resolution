alter table ouf_udp.api_conflict_resolution drop constraint api_conflict_resolution_outcome_check;
alter table ouf_udp.api_conflict_resolution add constraint api_conflict_resolution_outcome_check
  check(outcome in ('SUPERSEDED','APPLIED','RETIRED','REACTIVATED','DUPLICATE'));
