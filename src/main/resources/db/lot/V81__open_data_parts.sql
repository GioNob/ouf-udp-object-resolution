-- Beside the files of an edition. The rows themselves stay where they are.
set local lock_timeout='30s';
-- In which part of the preview each row of a draft falls, some hundreds at a time and in order: a page reads its own only.
create table ouf_udp.open_data_part (
  edition_id uuid not null references ouf_udp.open_data_edition on delete cascade,
  part text not null check(part in ('FILE','HELD','OUT')),
  last_id uuid not null,
  ids uuid[] not null,
  primary key(edition_id,part,last_id)
);
-- The rows that a person left out one by one, with the chosen cells as they were when the row was last found: with new
-- identifiers it is the only way to show the person which ones they were. Never read by anything public.
--
--   found      --the row is not in the new rows--> not found: no automatic edition leaves
--   not found  --a person approves the draft-->    seen: it does not stop the following ones
--
-- open_data.excluded names the edition whose list is in force. The others are those of drafts and of work in progress.
create table ouf_udp.open_data_excluded (
  edition_id uuid not null,
  partition_id text not null references ouf_udp.open_data,
  urban_object_id uuid not null,
  found boolean not null,
  cells jsonb not null,
  evidence jsonb,
  primary key(edition_id,urban_object_id)
);
create index open_data_excluded_partition on ouf_udp.open_data_excluded(partition_id);
alter table ouf_udp.open_data add column excluded uuid;
