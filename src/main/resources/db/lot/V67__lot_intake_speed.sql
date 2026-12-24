-- Cheaper writes for bulk intake, with the same protections. Only the catalogue changes: no table is rewritten or
-- read, so the locks are brief whatever the number of rows already present.

-- lot_occurrence (candidate_id,occurrence_key) answers every query by lot. One index less to maintain.
drop index ouf_udp.lot_manifest;

-- Same language as {64}, which PostgreSQL matches about ten times slower. The rows already present passed the old form.
alter table ouf_udp.lot_row drop constraint lot_row_record_hash_check,
  add constraint lot_row_record_hash_check check (length(record_hash)=71 and record_hash ~ '^sha256:[0-9a-f]+$') not valid;

-- New values only. A server built without lz4 keeps its own method.
do $$
begin
  if exists(select from pg_settings where name='default_toast_compression' and 'lz4'=any(enumvals)) then
    alter table ouf_udp.lot_delivery alter column payload set compression lz4, alter column item set compression lz4;
  end if;
end $$;

-- A thousand elements have one lot and a few originals. A foreign key locks and reads those same parents a thousand
-- times, and all the writers of a lot meet there. These triggers do what the two keys did, once for each statement:
--   insert of a delivery     the parents exist and stay locked (for key share) until the end of the transaction
--   update of a delivery     refused by lot_delivery_immutable
--   delete, new identifier   of a lake_object: refused by lake_object_guard; of a lot_candidate: the second trigger
-- The key on lot_row stays: there every element has its own parent, and TRUNCATE still follows it from the lot.
create function ouf_udp.require_lot_delivery_parents() returns trigger language plpgsql as $$
declare present bigint;
begin
  perform from ouf_udp.lot_candidate where id in (select candidate_id from added) for key share;
  get diagnostics present=row_count;
  if present<>(select count(distinct candidate_id) from added) then
    raise foreign_key_violation using message='lot_delivery without its lot_candidate',
      constraint='lot_delivery_candidate_id_fkey';
  end if;
  perform from ouf_udp.lake_object where lake_object_id in (select raw_id from added) for key share;
  get diagnostics present=row_count;
  if present<>(select count(distinct raw_id) from added) then
    raise foreign_key_violation using message='lot_delivery without its lake_object',
      constraint='lot_delivery_raw_id_fkey';
  end if;
  return null;
end $$;
create trigger lot_delivery_parents after insert on ouf_udp.lot_delivery
  referencing new table as added for each statement execute function ouf_udp.require_lot_delivery_parents();

create function ouf_udp.keep_lot_delivery_candidate() returns trigger language plpgsql as $$
begin
  if tg_op='UPDATE' and new.id=old.id then return null; end if;
  -- An older snapshot could miss a delivery that has just been committed.
  if current_setting('transaction_isolation')<>'read committed'
      or exists(select from ouf_udp.lot_delivery where candidate_id=old.id) then
    raise foreign_key_violation using message='lot_candidate still has its lot_delivery',
      constraint='lot_delivery_candidate_id_fkey';
  end if;
  return null;
end $$;
create trigger lot_candidate_deliveries after delete or update of id on ouf_udp.lot_candidate
  for each row execute function ouf_udp.keep_lot_delivery_candidate();

alter table ouf_udp.lot_delivery drop constraint lot_delivery_candidate_id_fkey, drop constraint lot_delivery_raw_id_fkey;
