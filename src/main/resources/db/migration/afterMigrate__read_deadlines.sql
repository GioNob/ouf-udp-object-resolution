-- V48 can run alone and must remain restartable by the preceding version.
-- A Flyway callback works with both migration locations without changing the
-- version train. V55 workers continue to share codelist_probe during upgrades.
create table if not exists ouf_udp.read_deadline (
  probe_key text primary key, due timestamptz not null
);
