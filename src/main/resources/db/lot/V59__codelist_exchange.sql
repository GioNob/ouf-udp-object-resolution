-- Protected, read-only Semantic checkpoints. No bearer or authority is persisted.
create table ouf_udp.codelist_fetch (
  id text primary key, route text not null, request jsonb not null, page_pin jsonb,
  state text not null default 'READY', fence bigint not null default 0,
  started timestamptz not null default clock_timestamp(), due timestamptz not null default clock_timestamp(),
  session_no bigint not null default 1, attempts bigint not null default 0,
  total bigint not null default 0, probes bigint not null default 0,
  lease_until timestamptz, response jsonb,
  check (state in ('READY','RUNNING','PROBE','PROBING','INVALID','VERIFIED','INSTALLED')),
  check ((state='VERIFIED')=(response is not null))
);
create index codelist_fetch_due on ouf_udp.codelist_fetch(due,id)
  where state in ('READY','RUNNING','PROBE','PROBING');
create index codelist_fetch_staging on ouf_udp.codelist_fetch((coalesce(request->>'digest',request->>'indexHash')))
  where state not in ('INSTALLED','INVALID');
create table ouf_udp.codelist_fetch_history (
  id text not null references ouf_udp.codelist_fetch, session_no bigint not null,
  started timestamptz not null, exhausted_at timestamptz not null default clock_timestamp(),
  attempts bigint not null, primary key(id,session_no)
);
revoke all on ouf_udp.codelist_fetch,ouf_udp.codelist_fetch_history from public;
