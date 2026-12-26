-- The pointer, the 512 revision and all transitions below serialize on lot_partition.
set local lock_timeout='30s';
-- Same index seek as LotServing.roots. No values or access labels are exposed here.
create view ouf_udp.open_data_root as
select visible_hash,urban_object_id,body->>'typeCode' type_code from ouf_udp.lot_object;
create table ouf_udp.open_data (
  partition_id text primary key references ouf_udp.lot_partition,
  tenant_id text not null,
  number bigint not null default 0,
  status text not null default 'OFF' check(status in ('OFF','ACTIVE','HELD','STOPPED')),
  effective_rule jsonb,
  meaning text,
  observed bigint not null default -1,
  waiting jsonb,
  urgent boolean not null default false,
  last_publication timestamptz,
  unique(partition_id,tenant_id)
);
create table ouf_udp.open_data_revision (
  partition_id text references ouf_udp.open_data,
  number bigint check(number>0),
  action text not null check(action in ('APPROVE','STOP','WITHDRAW')),
  rule jsonb,
  event_id uuid unique,
  recorded_at timestamptz not null default clock_timestamp(),
  primary key(partition_id,number)
);
create table ouf_udp.open_data_receipt (
  event_id uuid primary key,
  partition_id text not null references ouf_udp.open_data,
  body_hash text not null,
  receipt_ref uuid unique,
  decision_ref uuid not null,
  effective_at timestamptz not null,
  recorded_at timestamptz not null default clock_timestamp()
);
-- Reservation survives a change of name, cancellation and withdrawal.
create table ouf_udp.open_data_name (
  tenant_id text not null,
  name text not null,
  partition_id text not null,
  primary key(tenant_id,name),
  foreign key(partition_id,tenant_id) references ouf_udp.open_data(partition_id,tenant_id),
  unique(partition_id,name)
);
create trigger open_data_revision_fixed before update or delete on ouf_udp.open_data_revision
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger open_data_receipt_fixed before update or delete on ouf_udp.open_data_receipt
  for each row execute function ouf_udp.reject_append_only_mutation();
create trigger open_data_name_fixed before update or delete on ouf_udp.open_data_name
  for each row execute function ouf_udp.reject_append_only_mutation();

create table ouf_udp.open_data_edition (
  id uuid primary key,
  partition_id text not null,
  number bigint not null,
  name text not null,
  rule jsonb not null,
  draft boolean not null,
  base_hash text,
  expires_at timestamptz,
  state text not null check(state in ('COMPUTING','READY','CANCELLED','PUBLISHED','REMOVED')),
  code text,
  read_number bigint,
  visibility_number bigint,
  permit text,
  meaning text,
  report jsonb,
  draft_hash text,
  published_at timestamptz,
  removed_at timestamptz,
  foreign key(partition_id,name) references ouf_udp.open_data_name(partition_id,name),
  check((state in ('PUBLISHED','REMOVED'))=(published_at is not null)),
  check((state='REMOVED')=(removed_at is not null)),
  check(state not in ('READY','PUBLISHED','REMOVED') or report is not null)
);
create unique index open_data_current on ouf_udp.open_data_edition(partition_id) where state='PUBLISHED';
create function ouf_udp.open_data_keep_published() returns trigger language plpgsql as $$
begin
  if old.state in ('PUBLISHED','REMOVED') then
    if tg_op='DELETE' or old.state='REMOVED' or new.state<>'REMOVED'
       or (to_jsonb(old)-'state'-'removed_at')<>(to_jsonb(new)-'state'-'removed_at') then
      raise exception 'UDP_OPEN_DATA_EDITION_IMMUTABLE';
    end if;
  end if;
  if tg_op='DELETE' then return old; end if;
  return new;
end $$;
create trigger open_data_keep_published before update or delete on ouf_udp.open_data_edition
  for each row execute function ouf_udp.open_data_keep_published();
create unique index open_data_pending on ouf_udp.open_data_edition(partition_id,draft) where state in ('COMPUTING','READY');
create index open_data_history on ouf_udp.open_data_edition(partition_id,name,published_at desc) where published_at is not null;
create table ouf_udp.open_data_job (
  edition_id uuid primary key references ouf_udp.open_data_edition,
  partition_id text not null references ouf_udp.open_data,
  renew_at timestamptz not null default clock_timestamp(),
  fence bigint not null default 0,
  leased boolean not null default false,
  attempts integer not null default 0,
  retry_since timestamptz,
  reason text
);
create unique index open_data_one_worker on ouf_udp.open_data_job(partition_id) where leased;
create index open_data_due on ouf_udp.open_data_job(renew_at);
-- Write intent before PUT. Superseded attempts also remain discoverable for deletion.
create table ouf_udp.open_data_file (
  locator text primary key,
  tier text not null default 'EXPORT' check(tier='EXPORT'),
  edition_id uuid not null references ouf_udp.open_data_edition,
  format text not null check(format in ('csv','jsonld','ttl')),
  bytes bigint not null check(bytes>=0),
  digest text not null,
  obsolete boolean not null default false,
  renew_at timestamptz not null default clock_timestamp(),
  attempts integer not null default 0,
  retry_since timestamptz,
  fence bigint not null default 0
);
create unique index open_data_format on ouf_udp.open_data_file(edition_id,format) where not obsolete;
create index open_data_cleanup on ouf_udp.open_data_file(renew_at) where obsolete;
create table ouf_udp.open_data_issue (
  scope text primary key,
  opened_at timestamptz not null default clock_timestamp(),
  reason text not null,
  resolved_at timestamptz
);

-- A name is visible only after a publication. An old edition can supply the tombstone, never a locator.
create view ouf_udp.open_data_page as
select n.tenant_id,n.name,n.partition_id,e.id,e.rule,e.state,e.report,e.published_at,e.removed_at,e.issued,d.urgent
from ouf_udp.open_data_name n join ouf_udp.open_data d using(partition_id,tenant_id)
cross join lateral (
  select x.*,min(x.published_at) over() issued from ouf_udp.open_data_edition x
  where x.partition_id=n.partition_id and x.name=n.name and x.published_at is not null
  order by (x.state='PUBLISHED') desc,x.published_at desc,x.id limit 1
) e;
