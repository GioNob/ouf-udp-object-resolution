-- The original of an acquisition, kept once per run and part (D-197). One row per copy, never deleted.
--
--   RECEIVING --bytes proven--> STORED          a receipt exists only for this state
--       |                          |
--       | no attempt, or           | its bytes were lost before any lot used it
--       | replaced by other bytes  |
--       +--------> ABANDONED <-----+
--                      |
--                      +--bytes removed from storage--> CLEANED
--
-- No state needs a person: a repeated request resumes RECEIVING, the scheduled cleanup ends the rest.
create table ouf_udp.lake_original (
  id uuid primary key,
  tenant_id text not null,
  source_id text not null,
  run_id uuid not null,
  part integer not null check (part between 1 and 100000),
  content_hash text not null check (content_hash ~ '^sha256:[0-9a-f]{64}$'),
  size_bytes bigint not null check (size_bytes>=0),
  media_type text not null,
  -- Two runs that acquire the same bytes share a verified object.
  lake_object_id uuid not null references ouf_udp.lake_object,
  state text not null default 'RECEIVING' check (state in ('RECEIVING','STORED','ABANDONED','CLEANED')),
  touched_at timestamptz not null default clock_timestamp(),
  -- The one reference taken by the lot, at its announcement.
  candidate_id text references ouf_udp.lot_candidate,
  check (candidate_id is null or state='STORED')
);
create unique index lake_original_live on ouf_udp.lake_original(tenant_id,run_id,part) where state in ('RECEIVING','STORED');
create index lake_original_work on ouf_udp.lake_original(touched_at) where state in ('RECEIVING','ABANDONED');
create index lake_original_object on ouf_udp.lake_original(lake_object_id);

create function ouf_udp.guard_lake_original() returns trigger language plpgsql as $$
begin
  if tg_op='DELETE' or (old.id,old.tenant_id,old.source_id,old.run_id,old.part,old.content_hash,old.size_bytes,
      old.media_type,old.lake_object_id) is distinct from (new.id,new.tenant_id,new.source_id,new.run_id,new.part,
      new.content_hash,new.size_bytes,new.media_type,new.lake_object_id)
      or old.candidate_id is not null and new.candidate_id is distinct from old.candidate_id then
    raise exception 'UDP_ORIGINAL_IMMUTABLE';
  end if;
  if old.state<>new.state and (old.state,new.state) not in (('RECEIVING','STORED'),('RECEIVING','ABANDONED'),
      ('STORED','ABANDONED'),('ABANDONED','CLEANED')) then
    raise exception 'UDP_ORIGINAL_TRANSITION_INVALID';
  end if;
  return new;
end $$;
create trigger lake_original_guard before update or delete on ouf_udp.lake_original
  for each row execute function ouf_udp.guard_lake_original();
