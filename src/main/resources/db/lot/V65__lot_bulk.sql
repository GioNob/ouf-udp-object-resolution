-- Additive. Open lots stay SINGLE and no existing row changes.
alter table ouf_udp.lot_candidate
  add column transport text not null default 'SINGLE' check (transport in ('SINGLE','BULK')),
  add column manifest_hash text check (manifest_hash ~ '^sha256:[0-9a-f]{64}$'),
  add column manifest_final boolean not null default false,
  add column common jsonb;
alter table ouf_udp.lot_candidate add constraint lot_bulk_manifest
  check ((transport='BULK')=(manifest_hash is not null and common is not null)) not valid;
-- A group names its lot by identifier only.
create index lot_identity on ouf_udp.lot_candidate((lot->>'lotId'));
create index lot_bulk_open on ouf_udp.lot_candidate(due,id) where transport='BULK' and state='WAITING';

-- One acquired original in ordered, immutable parts: the file, or each page of an interface.
create table ouf_udp.lot_original (
  candidate_id text not null references ouf_udp.lot_candidate,
  part integer not null check (part>0),
  lake_object_id uuid not null references ouf_udp.lake_object,
  content_hash text not null check (content_hash ~ '^sha256:[0-9a-f]{64}$'),
  size_bytes bigint not null check (size_bytes>=0),
  primary key (candidate_id,part)
);

-- The record is text: jsonb would rewrite some numbers and lose the bytes under the hash.
create table ouf_udp.lot_row (
  candidate_id text not null,
  ordinal bigint not null check (ordinal>=0),
  part integer not null,
  group_id text not null,
  byte_from bigint check (byte_from>=0),
  byte_to bigint,
  record_hash text not null check (record_hash ~ '^sha256:[0-9a-f]{64}$'),
  record text,
  redaction_ref uuid,
  primary key (candidate_id,ordinal),
  foreign key (candidate_id,part) references ouf_udp.lot_original,
  check ((byte_from is null)=(byte_to is null) and byte_from<=byte_to),
  check ((record is null)=(redaction_ref is not null))
);

-- DECLARED --commit--> RECEIVED. There is no state in between for a crash to leave behind.
create table ouf_udp.lot_group (
  candidate_id text not null references ouf_udp.lot_candidate,
  items_hash text not null check (items_hash ~ '^sha256:[0-9a-f]{64}$'),
  mode text not null check (mode in ('SHARED','EXCLUSIVE')),
  elements integer not null check (elements>0),
  first_row bigint not null check (first_row>=0),
  last_row bigint not null check (last_row>=first_row),
  state text not null default 'DECLARED' check (state in ('DECLARED','RECEIVED')),
  receipt uuid unique,
  received integer,
  bytes bigint,
  rules text,
  response jsonb,
  primary key (candidate_id,items_hash),
  check ((state='RECEIVED')=(receipt is not null and received is not null and bytes is not null
    and rules is not null and response is not null)),
  check (received between 0 and elements)
);

create table ouf_udp.lot_rejection (
  candidate_id text not null references ouf_udp.lot_candidate,
  handoff_id text not null,
  ordinal bigint not null,
  item jsonb not null,
  code text not null check (code ~ '^[A-Z][A-Z0-9_]{1,80}$'),
  primary key (candidate_id,handoff_id)
);

alter table ouf_udp.lot_delivery add column row_ordinal bigint;
-- Not checked on the rows already present: their ordinal is null.
alter table ouf_udp.lot_delivery add constraint lot_delivery_row
  foreign key (candidate_id,row_ordinal) references ouf_udp.lot_row not valid;

create function ouf_udp.keep_received_lot_group() returns trigger language plpgsql as $$
begin
  if old.state='RECEIVED' then raise exception 'UDP_LOT_GROUP_IMMUTABLE'; end if;
  if tg_op='DELETE' then return old; end if;
  return new;
end $$;
create trigger lot_group_received before update or delete on ouf_udp.lot_group
  for each row execute function ouf_udp.keep_received_lot_group();
create trigger lot_original_immutable before update or delete on ouf_udp.lot_original
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger lot_row_immutable before update or delete on ouf_udp.lot_row
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger lot_rejection_immutable before update or delete on ouf_udp.lot_rejection
  for each row execute function ouf_udp.reject_append_only_mutation();
