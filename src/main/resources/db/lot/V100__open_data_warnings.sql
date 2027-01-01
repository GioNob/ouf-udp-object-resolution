-- D-252. A sealed draft may omit rows even when its accepted list was empty.
update ouf_udp.open_data_edition
set code='OPEN_DATA_DRAFT_CHANGED', draft_hash=null, report='{}'
where draft and state='READY' and code is null;

-- The existing publication job must recompute the selection before resuming.
update ouf_udp.open_data_edition
set state='COMPUTING', draft_hash=null
where not draft and state='READY';
