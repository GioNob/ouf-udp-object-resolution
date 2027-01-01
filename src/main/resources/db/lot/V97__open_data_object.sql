-- Only a publication takes the permanent address. PREPARE also reserves names.
set local lock_timeout='30s';
alter table ouf_udp.open_data add column stable_slug text,
  add column object_origin text,
  add foreign key(partition_id,stable_slug) references ouf_udp.open_data_name(partition_id,name);
update ouf_udp.open_data d set stable_slug=(
  select name from ouf_udp.open_data_edition e
  where e.partition_id=d.partition_id and published_at is not null
  order by published_at,number,id limit 1);
create trigger open_data_slug_fixed before update of stable_slug on ouf_udp.open_data
  for each row when (old.stable_slug is not null and old.stable_slug is distinct from new.stable_slug)
  execute function ouf_udp.reject_append_only_mutation();

alter table ouf_udp.open_data_edition add column object_origin text,
  add column object_slug text, add column object_generation text, add column projection_hash text,
  add foreign key(partition_id,object_slug) references ouf_udp.open_data_name(partition_id,name);

-- Only FILE rows. No original values, authority or operational document.
create table ouf_udp.open_data_object (
  edition_id uuid references ouf_udp.open_data_edition on delete cascade,
  object_id uuid not null,
  document text not null check(octet_length(document)<=3145728),
  dependencies uuid[] not null,
  targets jsonb not null,
  primary key(edition_id,object_id)
);
create function ouf_udp.open_data_object_guard() returns trigger language plpgsql as $$
begin
  if exists(select from ouf_udp.open_data_edition where id=coalesce(old.edition_id,new.edition_id)
            and state in ('READY','PUBLISHED','REMOVED')) or tg_op='UPDATE' then
    raise exception 'UDP_OPEN_DATA_OBJECT_IMMUTABLE';
  end if;
  if tg_op='DELETE' then return old; end if;
  return new;
end $$;
create trigger open_data_object_fixed before insert or update or delete on ouf_udp.open_data_object
  for each row execute function ouf_udp.open_data_object_guard();

-- A URL can only lose destinations after approval. No anonymous lookup of graph values.
create view ouf_udp.open_data_current_object as
select d.tenant_id,d.partition_id,d.stable_slug,d.object_origin,p.name,e.id as edition_id,
       e.object_generation,o.object_id,o.document,o.targets
from ouf_udp.open_data d join ouf_udp.open_data_page p using(partition_id,tenant_id)
join ouf_udp.open_data_edition e on e.id=p.id
join ouf_udp.open_data_object o on o.edition_id=e.id
join ouf_udp.lot_partition s on s.id=d.partition_id and s.visible_hash=e.object_generation
where p.state='PUBLISHED' and d.status in ('ACTIVE','HELD') and e.rule=d.effective_rule
  and e.object_origin=d.object_origin and e.object_slug=d.stable_slug and e.read_number=s.read_number
  and not exists(select from unnest(o.dependencies) dep(id) where not exists(
    select from ouf_udp.codelist_visible_object v
    where v.tenant_id=d.tenant_id and v.visible_hash=e.object_generation and v.urban_object_id=dep.id));
