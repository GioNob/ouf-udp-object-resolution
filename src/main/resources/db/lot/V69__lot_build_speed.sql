-- Cheaper writes for the preparation of a grouped lot, with the same protections, as V67 did for the intake. Only the
-- catalogue changes: no table is rewritten or read, so the locks are brief whatever the number of rows already present.

-- Every row of a generation names the same parent. A foreign key locks and reads it once for each row, and all the
-- writers of a lot meet there. These triggers ask the same question once for each statement:
--   insert          the generation exists
--   update          refused by the *_immutable triggers. lot_build_result can still change, and keeps its key
--   delete          of a lot_generation: refused by lot_generation_immutable, whoever names it
create function ouf_udp.require_lot_generation() returns trigger language plpgsql as $$
begin
  if exists(select from (select distinct visible_hash from added where visible_hash is not null) a
      where not exists(select from ouf_udp.lot_generation g where g.visible_hash=a.visible_hash offset 0)) then
    raise foreign_key_violation using message=tg_table_name||' without its lot_generation',
      constraint=tg_table_name||'_visible_hash_fkey';
  end if;
  return null;
end $$;
do $$
declare t text;
begin
  foreach t in array array['lot_object','lot_stable_key','lot_external_edge'] loop
    execute format('create trigger %I after insert on ouf_udp.%I referencing new table as added for each statement '
      'execute function ouf_udp.require_lot_generation()',t||'_generation',t);
    execute format('alter table ouf_udp.%I drop constraint %I',t,t||'_visible_hash_fkey');
  end loop;
end $$;

-- A proof names the profile too, and the partition of its generation: both or none, says a check. A profile is never
-- deleted (lock_lot_pin), a partition stays as long as a generation names it, and a proof is never updated.
create function ouf_udp.require_codelist_state_parents() returns trigger language plpgsql as $$
begin
  if exists(select from (select distinct bundle_ref from added) a
      where not exists(select from ouf_udp.lot_profile p where p.bundle_ref=a.bundle_ref offset 0)) then
    raise foreign_key_violation using message='codelist_property_state without its lot_profile',
      constraint='codelist_property_state_bundle_ref_fkey';
  end if;
  if exists(select from (select distinct visible_hash,partition_id from added where visible_hash is not null) a
      where not exists(select from ouf_udp.lot_generation g
        where g.visible_hash=a.visible_hash and g.partition_id=a.partition_id offset 0)) then
    raise foreign_key_violation using message='codelist_property_state without its lot_generation',
      constraint='codelist_property_state_visible_hash_fkey';
  end if;
  return null;
end $$;
create trigger codelist_property_state_parents after insert on ouf_udp.codelist_property_state
  referencing new table as added for each statement execute function ouf_udp.require_codelist_state_parents();
alter table ouf_udp.codelist_property_state drop constraint codelist_property_state_bundle_ref_fkey,
  drop constraint codelist_property_state_visible_hash_fkey,drop constraint codelist_property_state_partition_id_fkey;

-- Both ends of a link are objects of its generation. An object may be deleted only while its lot is BUILDING
-- (keep_visible_lot): the row of lot_build makes a deletion and the links that would need its object wait for each other.
-- The key share lets the attempt go on updating that row. An older snapshot could miss what has just been committed, so
-- both sides want read committed. No plan may depend on how many rows the table had when the session first wrote a link.
create function ouf_udp.require_lot_edge_ends() returns trigger language plpgsql set enable_seqscan=off as $$
begin
  perform from ouf_udp.lot_build where visible_hash in (select visible_hash from added) order by visible_hash for key share;
  if exists(select from added) and current_setting('transaction_isolation')<>'read committed' or exists(select from added a
      where not exists(select from ouf_udp.lot_object o where o.visible_hash=a.visible_hash and o.urban_object_id=a.source_object_id offset 0)
        or not exists(select from ouf_udp.lot_object o where o.visible_hash=a.visible_hash and o.urban_object_id=a.target_object_id offset 0)) then
    raise foreign_key_violation using message='lot_edge without its lot_object',constraint='lot_edge_visible_hash_source_object_id_fkey';
  end if;
  return null;
end $$;
create trigger lot_edge_ends after insert on ouf_udp.lot_edge
  referencing new table as added for each statement execute function ouf_udp.require_lot_edge_ends();
create function ouf_udp.keep_lot_edge_ends() returns trigger language plpgsql set enable_seqscan=off as $$
begin
  perform from ouf_udp.lot_build where visible_hash in (select visible_hash from removed) order by visible_hash for update;
  if exists(select from removed) and current_setting('transaction_isolation')<>'read committed'
      or exists(select from removed r
        where exists(select from ouf_udp.lot_edge e where e.visible_hash=r.visible_hash and e.source_object_id=r.urban_object_id offset 0)
          or exists(select from ouf_udp.lot_edge e where e.visible_hash=r.visible_hash and e.target_object_id=r.urban_object_id offset 0)) then
    raise foreign_key_violation using message='lot_object still has its lot_edge',constraint='lot_edge_visible_hash_source_object_id_fkey';
  end if;
  return null;
end $$;
create trigger lot_object_edges after delete on ouf_udp.lot_object
  referencing old table as removed for each statement execute function ouf_udp.keep_lot_edge_ends();
alter table ouf_udp.lot_edge drop constraint lot_edge_visible_hash_source_object_id_fkey,
  drop constraint lot_edge_visible_hash_target_object_id_fkey;

-- New values only. A server built without lz4 keeps its own method.
do $$
begin
  if exists(select from pg_settings where name='default_toast_compression' and 'lz4'=any(enumvals)) then
    alter table ouf_udp.lot_object alter column body set compression lz4;
    alter table ouf_udp.codelist_property_state alter column context set compression lz4, alter column proof set compression lz4;
  end if;
end $$;
