-- A lot stopped for good and never published gives back its place in the sequence. Its row, its elements and its reasons
-- stay: only the place is free for another lot.
--
--   (free) --admitted--> WAITING, READY --published--> PROMOTED, forever
--                             |  ^
--                      stopped |  | taken up again, only while the place is still free
--                             v  |
--                            HELD: (free)
--
-- The index alone decides between two processes: one lot at most waits, is ready or is published in a place, and a stopped
-- lot cannot come back to a place that another has taken.
set local lock_timeout='30s';
drop index ouf_udp.lot_sequence;
create unique index lot_sequence on ouf_udp.lot_candidate(partition_id,((lot->>'sequenceNo')::bigint)) where state<>'HELD';
create index lot_stopped on ouf_udp.lot_candidate(partition_id) where state='HELD';
-- A grouped lot has its generation before the publication: a stopped one keeps it, unreadable, next to that of the lot that
-- took its place. The published one is unique through its candidate.
alter table ouf_udp.lot_generation drop constraint lot_generation_partition_id_seq_key;
create index lot_generation_place on ouf_udp.lot_generation(partition_id,seq);
