-- The preparation of a grouped lot may begin while its groups are still being received. Additive: a lot without a row here
-- is prepared after its closure, as before.
--
--   (absent) --first groups received--> PREPARING --the whole lot is written and proven--> DONE
--                                        |    ^
--            process gone, no group comes, |    | lease ended, moment come, new groups received
--            passing failure               v    |
--                                        PAUSED
--   PREPARING --definitive refusal--> DONE: the ordinary preparation judges the lot
--   any, when the lot is PROMOTED                      --> (absent)
--   any, when the lot is HELD or past its deadline     --> its unpublished rows are removed --> (absent)
--
-- PREPARING lease in the future; DONE due='infinity'; PAUSED all the others. Nothing here says anything about the lot, and
-- losing a row costs only time.
create table ouf_udp.lot_ahead (
  candidate_id text primary key references ouf_udp.lot_candidate,
  fence bigint not null,
  -- Until then nobody else prepares the lot. It ends by itself after the process that wrote it.
  lease timestamptz not null,
  due timestamptz not null default clock_timestamp(),
  -- Received when the last attempt stopped waiting. Another one begins only if there are more.
  groups integer not null default 0
);

-- lot_build.fence orders the attempts. Those of the publication count from 1: each of these comes after the previous one
-- and before all of them, so the publication always takes over and is never overtaken.
create sequence ouf_udp.lot_ahead_attempt as bigint minvalue -9223372036854775807 maxvalue -1 start -9223372036854775807;

-- The elements of some rows, without reading those of the whole lot.
create index lot_delivery_place on ouf_udp.lot_delivery(candidate_id,row_ordinal,handoff_id) where row_ordinal is not null;
