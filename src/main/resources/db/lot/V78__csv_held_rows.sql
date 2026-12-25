-- Fixed when the immutable generation is created. Read with the same pin as its objects.
alter table ouf_udp.lot_generation add column held_rows integer not null default 0 check (held_rows >= 0);

-- A missing record of this file has no object to expose through the edge views.
-- Origin is the object making the reference, also for an inverse relationship.
create table ouf_udp.lot_open_link (
  visible_hash text not null references ouf_udp.lot_generation,
  origin uuid not null,
  relation_iri text not null,
  direction text not null check (direction in ('FORWARD','INVERSE')),
  key_hash text not null check (key_hash ~ '^sha256:[0-9a-f]{64}$'),
  -- The relation IRI has no wire length bound. Keep it out of the index.
  link_hash bytea not null check (octet_length(link_hash)=32),
  primary key (visible_hash,link_hash)
);
create trigger lot_open_link_immutable before update or delete on ouf_udp.lot_open_link
  for each row execute function ouf_udp.keep_visible_lot();
