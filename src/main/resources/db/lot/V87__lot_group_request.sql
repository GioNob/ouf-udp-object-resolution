-- Historical receipts lack the full request digest. Do not infer it from items_hash.
alter table ouf_udp.lot_group add column request_hash text;
