-- Private. The permanent numbers of the rows in files without a code: never shown, never reused. No backfill.
-- A lot takes one range for all its rows, so that numbering a million rows costs the publication as much as one.
set local lock_timeout='30s';
create table ouf_udp.csv_row_range (
  candidate_id text primary key references ouf_udp.lot_candidate,
  source bigint not null references ouf_udp.csv_source,
  -- The end of the range before this one. Each end has one successor, so two ranges of a source cannot overlap.
  previous bigint, last bigint not null check(last>coalesce(previous,0)),
  unique(source,last), unique nulls not distinct(source,previous),
  foreign key(source,previous) references ouf_udp.csv_row_range(source,last)
);
create trigger csv_row_range_immutable before update or delete on ouf_udp.csv_row_range
  for each row execute function ouf_udp.reject_append_only_mutation();

-- In the order of the file. The elements of a lot never change either.
create view ouf_udp.csv_row_number as
select r.source,d.urban_id as object_id,coalesce(r.previous,0)+row_number() over(partition by r.candidate_id
  order by coalesce(d.row_ordinal,(d.payload#>>'{lotOccurrence,ordinal}')::bigint)) as number
from ouf_udp.csv_row_range r join ouf_udp.lot_delivery d using(candidate_id)
where d.payload#>>'{lotOccurrence,node}'='record';
