-- Closure counts transport elements and distinct source rows independently.
alter table ouf_udp.lot_candidate
  add column rejected integer not null default 0 check (rejected>=0),
  add column quarantined_rows integer not null default 0 check (quarantined_rows between 0 and rejected),
  add column quarantine_kept integer not null default 0 check (quarantine_kept between 0 and quarantined_rows);
create index lot_rejection_row on ouf_udp.lot_rejection(candidate_id,ordinal);

-- A row may span groups. Keep every accepted delivery as evidence, even if a
-- different projection of its row failed. None of those projections is a new event.
create view ouf_udp.lot_eligible_delivery as
  select d.* from ouf_udp.lot_delivery d where not exists(
    select from ouf_udp.lot_rejection q where q.candidate_id=d.candidate_id and q.ordinal=d.row_ordinal);

-- The approved comparison is immutable. Associate the exceptions with the exact
-- publication in the same transaction that installs its membership.
create table ouf_udp.csv_quarantine (
  ref uuid, pos integer, candidate_id text not null, target_id uuid not null, kept boolean not null,
  primary key(ref,pos), unique(ref,target_id),
  foreign key(ref,pos) references ouf_udp.csv_input,
  foreign key(candidate_id,pos) references ouf_udp.lot_row
);
create trigger csv_quarantine_immutable before update or delete on ouf_udp.csv_quarantine
  for each row execute function ouf_udp.reject_append_only_mutation();
create view ouf_udp.csv_published_slot as
  select s.* from ouf_udp.csv_slot s where not exists(
    select from ouf_udp.csv_quarantine q where q.ref=s.ref and q.pos=s.pos);
create view ouf_udp.csv_published_effect as
  select e.ref,e.old_id,case when q.pos is null then e.action else 'KEPT' end as action
  from ouf_udp.csv_effect e left join ouf_udp.csv_quarantine q using(ref,pos)
  where q.pos is null or e.action='RECOGNIZED';
