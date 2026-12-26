-- Private. No backfill. The source row serializes the first generation too.
set local lock_timeout='30s';
create table ouf_udp.csv_source (
  id bigint generated always as identity primary key,
  tenant text not null, source_id text not null, head uuid,
  unique(tenant,source_id)
);

create table ouf_udp.csv_comparison (
  ref uuid primary key, source bigint not null references ouf_udp.csv_source,
  practice uuid not null, revision bigint not null, request text not null,
  opened timestamptz not null, expires timestamptz not null,
  state text not null check(state in ('RECEIVING','READY','BOUND','APPLIED','STALE','EXPIRED','BLOCKED')),
  result jsonb, frozen jsonb, finish jsonb, candidate text, publication text, decision uuid,
  generation uuid unique, lot uuid, outcome text, seq bigint not null,
  unique(source,practice,revision), unique(source,generation), unique(source,lot,seq),
  check ((state='APPLIED')=(generation is not null)),
  check (state not in ('READY','BOUND','APPLIED') or (frozen is not null and finish is not null)),
  check (state<>'APPLIED' or (lot is not null and outcome is not null and candidate is not null))
);
alter table ouf_udp.csv_source add foreign key(id,head) references ouf_udp.csv_comparison(source,generation);

create table ouf_udp.csv_batch (
  ref uuid references ouf_udp.csv_comparison, num int, first_row int not null, last_row int not null,
  items_hash text not null, body text not null, primary key(ref,num)
);
create table ouf_udp.csv_input (
  ref uuid not null, batch int not null, pos int not null, label text not null, row_hash text not null,
  kind text not null check(kind in ('VALID','HELD','EXCLUDED','COPY','OTHER')),
  digest text collate "C", canonical text collate "C",
  primary key(ref,pos), foreign key(ref,batch) references ouf_udp.csv_batch,
  check((digest is null)=(canonical is null)), check(kind<>'VALID' or digest is not null),
  check(digest='sha256:'||encode(sha256(convert_to(canonical,'UTF8')),'hex'))
);
create index csv_input_key on ouf_udp.csv_input(ref,digest);

-- A seed is private to the occurrence. Only BOUND resolves occurrences to reservations.
create table ouf_udp.csv_slot (
  ref uuid, pos int, role_id uuid, parent_role uuid, depth int not null,
  kind text not null check(kind in ('ROOT','KEY','CHILD','REFERENCE')),
  digest text collate "C", canonical text collate "C", seed uuid not null,
  parent_id uuid, object_id uuid,
  primary key(ref,pos,role_id), foreign key(ref,pos) references ouf_udp.csv_input,
  check((kind='CHILD')=(canonical is null)), check((canonical is null)=(digest is null)),
  check(digest='sha256:'||encode(sha256(convert_to(canonical,'UTF8')),'hex'))
);
create index csv_slot_depth on ouf_udp.csv_slot(ref,depth);
create index csv_slot_key on ouf_udp.csv_slot(ref,digest);

-- Hash is a bounded index discriminator. Full canonical equality is mandatory on every lookup.
create table ouf_udp.csv_identity (
  source bigint not null references ouf_udp.csv_source, object_id uuid primary key,
  role_id uuid not null, parent_id uuid, digest text collate "C", canonical text collate "C",
  unique(source,object_id), foreign key(source,parent_id) references ouf_udp.csv_identity(source,object_id),
  unique(source,digest), unique(source,parent_id,role_id),
  check((parent_id is null)=(canonical is not null)),
  check((digest is null)=(canonical is null)),
  check(digest='sha256:'||encode(sha256(convert_to(canonical,'UTF8')),'hex'))
);
create trigger csv_identity_immutable before update or delete on ouf_udp.csv_identity
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.csv_member (
  source bigint not null, generation uuid, object_id uuid, is_root boolean not null,
  origin_lot uuid not null, origin_seq bigint not null, origin_pos int not null,
  primary key(generation,object_id),
  foreign key(source,origin_lot,origin_seq) references ouf_udp.csv_comparison(source,lot,seq),
  foreign key(source,generation) references ouf_udp.csv_comparison(source,generation),
  foreign key(source,object_id) references ouf_udp.csv_identity(source,object_id)
);
create index csv_member_history on ouf_udp.csv_member(source,object_id,origin_seq desc) where is_root;
create table ouf_udp.csv_support (
  generation uuid, root_id uuid, object_id uuid, parent_id uuid, role_id uuid,
  primary key(generation,root_id,parent_id,role_id,object_id),
  foreign key(generation,root_id) references ouf_udp.csv_member,
  foreign key(generation,object_id) references ouf_udp.csv_member,
  foreign key(generation,parent_id) references ouf_udp.csv_member
);
create index csv_support_target on ouf_udp.csv_support(generation,object_id);
create index csv_support_parent on ouf_udp.csv_support(generation,parent_id,role_id);

-- Last valid root, including ceased roots. Its generation also pins the old support graph.
create table ouf_udp.csv_last_root (
  source bigint not null, object_id uuid primary key, generation uuid not null,
  foreign key(source,object_id) references ouf_udp.csv_identity(source,object_id),
  foreign key(generation,object_id) references ouf_udp.csv_member
);
create table ouf_udp.csv_effect (
  ref uuid references ouf_udp.csv_comparison, idx bigint, digest text collate "C" not null,
  action text not null check(action in ('NEW','RECOGNIZED','RETURNED','KEPT','CEASED')),
  pos int, uncertain boolean not null, previous jsonb, old_id uuid,
  primary key(ref,idx), unique(ref,digest)
);
create index csv_effect_old on ouf_udp.csv_effect(ref,old_id);

create trigger csv_batch_immutable before update or delete on ouf_udp.csv_batch
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger csv_input_immutable before update or delete on ouf_udp.csv_input
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger csv_effect_immutable before update or delete on ouf_udp.csv_effect
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger csv_member_immutable before update or delete on ouf_udp.csv_member
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger csv_support_immutable before update or delete on ouf_udp.csv_support
  for each row execute function ouf_udp.reject_append_only_mutation();
