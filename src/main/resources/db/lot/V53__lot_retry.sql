-- Additive. The previous version ignores both columns and can return to service on this schema.
-- No row changes here: the workers resume HELD rows, also after a rollback and a new upgrade.
alter table ouf_udp.lot_candidate add column retry_since timestamptz;
alter table ouf_udp.lot_install_job add column retry_since timestamptz;
create index lot_held on ouf_udp.lot_candidate(id) where state='HELD';
