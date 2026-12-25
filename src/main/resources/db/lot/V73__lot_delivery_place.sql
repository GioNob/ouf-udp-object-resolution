-- The payload of an element, compressed, is a little too long for the usual limit of a row: nearly every one was written
-- in a second table, with an index of its own, and read from there again. Now it stays in its row whenever the page can
-- hold it. Only the place of the new rows changes: no type, no value, and nothing already written is touched.
alter table ouf_udp.lot_delivery set (toast_tuple_target=8160);
