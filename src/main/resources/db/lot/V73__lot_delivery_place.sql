-- A row over the usual limit, about 2 KB, is compressed; when that is not enough, its longest values go to a second table
-- with an index of its own. Nearly every payload went there, and was read from there again. MAIN keeps the limit, and so
-- the compression, but moves a value out only when the row does not fit in a page. It is set on every column that could
-- be moved: the ones left as they were would go out first, in place of the payload.
-- Only the place of the next rows changes: no type, no value, and nothing already written is touched.
alter table ouf_udp.lot_delivery
  alter column handoff_id set storage main,
  alter column candidate_id set storage main,
  alter column item set storage main,
  alter column payload set storage main,
  alter column idempotency_key set storage main,
  alter column key_digest set storage main,
  alter column row_ref set storage main,
  alter column occurrence_key set storage main,
  alter column root_id set storage main;
