-- A doubt no longer depends on the validity date, and includes the entries offered (D-185).
-- Existing rows keep 1 until the service regroups them: the identity needs its secret key.
alter table ouf_udp.codelist_pending_occurrence add column question_version smallint not null default 1;
create index codelist_regroup on ouf_udp.codelist_pending_occurrence(id)
  where question_version=1 and status='OPEN' and pending_id is not null;
