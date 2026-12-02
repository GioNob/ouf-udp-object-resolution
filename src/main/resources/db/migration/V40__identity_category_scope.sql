-- Expand D-059 while V39 remains a supported rollback target. Existing rows,
-- UUIDs and proofs remain in the uncategorized scope. PostgreSQL keeps existing
-- foreign keys and stored dependencies attached to the renamed base table.
alter table ouf_udp.urban_object rename to urban_object_record;
alter table ouf_udp.urban_object_record add column category_iri text check (category_iri <> '');
alter table ouf_udp.identity_preactivation_attestation add column category_iri text;

-- The original tables remain V39's writable uncategorized lookup. Keep their
-- primary keys and indexes so both legacy ON CONFLICT targets still resolve.
create table ouf_udp.category_identity_lookup_coverage (
  like ouf_udp.identity_lookup_coverage including defaults including constraints,
  category_iri text not null check (category_iri <> ''),
  primary key (tenant_id,canonical_class,category_iri,policy_ref,policy_version)
);
create table ouf_udp.category_identity_lookup_token (
  like ouf_udp.identity_lookup_token including defaults including constraints,
  category_iri text not null check (category_iri <> ''),
  foreign key (urban_object_id) references ouf_udp.urban_object_record on delete restrict,
  foreign key (revision_id) references ouf_udp.object_revision on delete restrict,
  primary key (tenant_id,canonical_class,category_iri,policy_ref,policy_version,urban_object_id,property_iri)
);
create table ouf_udp.category_identity_lookup_shape (
  like ouf_udp.identity_lookup_shape including defaults including constraints,
  category_iri text not null check (category_iri <> ''),
  foreign key (urban_object_id) references ouf_udp.urban_object_record on delete restrict,
  foreign key (revision_id) references ouf_udp.object_revision on delete restrict,
  primary key (tenant_id,canonical_class,category_iri,policy_ref,policy_version,urban_object_id)
);
create table ouf_udp.category_identity_lookup_shape_catalog (
  like ouf_udp.identity_lookup_shape_catalog including defaults including constraints,
  category_iri text not null check (category_iri <> ''),
  primary key (tenant_id,canonical_class,category_iri,policy_ref,policy_version,field_set_hash)
);

alter table ouf_udp.identity_lookup_coverage add column category_iri text check (category_iri is null);
alter table ouf_udp.identity_lookup_token add column category_iri text check (category_iri is null);
alter table ouf_udp.identity_lookup_shape add column category_iri text check (category_iri is null);
alter table ouf_udp.identity_lookup_shape_catalog add column category_iri text check (category_iri is null);

-- Attestations refer to either lookup family and already carry their scope.
create view ouf_udp.identity_lookup_coverage_all as
  select tenant_id,canonical_class,category_iri,policy_ref,policy_version,
         coverage_ref,policy_fingerprint,field_set_hash,complete
    from ouf_udp.identity_lookup_coverage
  union all
  select tenant_id,canonical_class,category_iri,policy_ref,policy_version,
         coverage_ref,policy_fingerprint,field_set_hash,complete
    from ouf_udp.category_identity_lookup_coverage;

-- Keep the V38 key and conflict target for uncategorized objects. The category
-- keys are separate so a V39 resolver cannot directly match them by either key.
alter table ouf_udp.urban_object_record
  add column category_canonical_key text,
  add column category_match_key text,
  add constraint urban_object_category_keys_check check (
    (category_iri is null and category_canonical_key is null and category_match_key is null)
    or (category_iri is not null and canonical_key is null and match_key is null));
-- V39 already takes this transaction lock before resolving a source binding
-- and holds it through materialization. Index its exact key to resolve the
-- backend's locks without scanning the binding table.
create function ouf_udp.source_binding_lock_id(source text, type_code text, source_object text)
returns bigint language sql immutable strict as $$
  select hashtextextended('source-binding:' || jsonb_build_array(source,type_code,source_object)::text,0)
$$;
create index source_binding_active_lock_idx on ouf_udp.source_binding
  (ouf_udp.source_binding_lock_id(source_id,type_code,source_object_id)) where state='ACTIVE';

-- Backfill and unbound matching still see the uncategorized scope. For a
-- locked active binding, V39 can also lock and update its existing target.
-- The candidate uses the base table throughout the rollback window.
create view ouf_udp.urban_object as
  select urban_object_id,canonical_type,canonical_key,match_key,status,revision,
         created_at,updated_at,current_revision_id,redirect_to,tenant_id
    from ouf_udp.urban_object_record
    where category_iri is null or (status='ACTIVE' and urban_object_id in (
      select b.urban_object_id from pg_catalog.pg_locks l
      join ouf_udp.source_binding b on ouf_udp.source_binding_lock_id(b.source_id,b.type_code,b.source_object_id)
        = ((l.classid::bigint << 32) | l.objid::bigint)
      where l.pid=pg_backend_pid() and l.locktype='advisory' and l.objsubid=1
        and l.granted and l.mode='ExclusiveLock' and b.state='ACTIVE'
    ))
  with local check option;

-- Binding visibility must never let a V39 governed refresh certify a
-- categorized object in the uncategorized lookup.
create function ouf_udp.enforce_legacy_identity_lookup_scope() returns trigger language plpgsql as $$
begin
  if exists (select 1 from ouf_udp.urban_object_record
      where urban_object_id=new.urban_object_id and category_iri is not null) then
    raise exception using errcode='23514', message='UDP_LEGACY_IDENTITY_LOOKUP_SCOPE_MISMATCH';
  end if;
  return new;
end $$;
create trigger legacy_identity_lookup_token_scope before insert or update of urban_object_id
  on ouf_udp.identity_lookup_token for each row execute function ouf_udp.enforce_legacy_identity_lookup_scope();
create trigger legacy_identity_lookup_shape_scope before insert or update of urban_object_id
  on ouf_udp.identity_lookup_shape for each row execute function ouf_udp.enforce_legacy_identity_lookup_scope();

create unique index urban_object_scope_key_idx on ouf_udp.urban_object_record
  (tenant_id,canonical_type,category_iri,category_canonical_key) where status='ACTIVE';
create index urban_object_category_match_idx on ouf_udp.urban_object_record
  (tenant_id,canonical_type,category_iri,category_match_key,urban_object_id) where status='ACTIVE';
create index urban_object_identity_backfill_idx on ouf_udp.urban_object_record
  (tenant_id,canonical_type,coalesce(category_iri,''),urban_object_id) where status='ACTIVE';
create index category_identity_lookup_seed_idx on ouf_udp.category_identity_lookup_token
  (tenant_id,canonical_class,coalesce(category_iri,''),policy_ref,policy_version,
   property_iri,semantic_ref,comparator,value_hash,urban_object_id);
create index category_identity_lookup_shape_idx on ouf_udp.category_identity_lookup_shape
  (tenant_id,canonical_class,coalesce(category_iri,''),policy_ref,policy_version,field_set_hash,urban_object_id);

-- One encoding for both application and trigger locks.
create function ouf_udp.identity_scope_lock_id(tenant text, class_iri text, category text)
returns bigint language sql stable as $$
  select hashtextextended(case when category is null then 'identity:' || tenant || ':' || class_iri
    else 'identity:' || jsonb_build_array(tenant,class_iri,category)::text end,0)
$$;

create or replace function ouf_udp.lock_identity_scope() returns trigger language plpgsql as $$
declare previous_id bigint; next_id bigint;
begin
  if tg_op <> 'INSERT' then
    previous_id := ouf_udp.identity_scope_lock_id(old.tenant_id,old.canonical_type,old.category_iri);
  end if;
  if tg_op <> 'DELETE' then
    next_id := ouf_udp.identity_scope_lock_id(new.tenant_id,new.canonical_type,new.category_iri);
  end if;
  perform pg_advisory_xact_lock(least(previous_id,next_id));
  if previous_id <> next_id then
    perform pg_advisory_xact_lock(greatest(previous_id,next_id));
  end if;
  if tg_op = 'DELETE' then return old; end if;
  return new;
end $$;

create function ouf_udp.invalidate_identity_scope(tenant text, class_iri text, category text,
    policy text default null, version text default null) returns void language plpgsql as $$
begin
  perform pg_advisory_xact_lock(ouf_udp.identity_scope_lock_id(tenant,class_iri,category));
  if category is null then
    update ouf_udp.identity_lookup_coverage set complete=false,updated_at=transaction_timestamp()
      where tenant_id=tenant and canonical_class=class_iri
        and (policy is null or (policy_ref=policy and policy_version=version)) and complete;
  else
    update ouf_udp.category_identity_lookup_coverage set complete=false,updated_at=transaction_timestamp()
      where tenant_id=tenant and canonical_class=class_iri and category_iri=category
        and (policy is null or (policy_ref=policy and policy_version=version)) and complete;
  end if;
end $$;

create or replace function ouf_udp.invalidate_identity_lookup_coverage() returns trigger language plpgsql as $$
begin
  if tg_op <> 'INSERT' then
    perform ouf_udp.invalidate_identity_scope(old.tenant_id,old.canonical_type,old.category_iri);
  end if;
  if tg_op <> 'DELETE' then
    perform ouf_udp.invalidate_identity_scope(new.tenant_id,new.canonical_type,new.category_iri);
  end if;
  return null;
end $$;
drop trigger identity_lookup_scope_change on ouf_udp.urban_object_record;
create trigger identity_lookup_scope_change after insert or delete or update of
  tenant_id,canonical_type,category_iri,status,current_revision_id on ouf_udp.urban_object_record
  for each row execute function ouf_udp.invalidate_identity_lookup_coverage();

create or replace function ouf_udp.invalidate_identity_lookup_token_coverage() returns trigger language plpgsql as $$
begin
  if tg_op <> 'INSERT' then
    perform ouf_udp.invalidate_identity_scope(old.tenant_id,old.canonical_class,old.category_iri,old.policy_ref,old.policy_version);
  end if;
  if tg_op <> 'DELETE' then
    perform ouf_udp.invalidate_identity_scope(new.tenant_id,new.canonical_class,new.category_iri,new.policy_ref,new.policy_version);
  end if;
  return null;
end $$;

create trigger category_identity_lookup_token_change after insert or update or delete
  on ouf_udp.category_identity_lookup_token for each row
  execute function ouf_udp.invalidate_identity_lookup_token_coverage();
create trigger category_identity_lookup_shape_change after insert or update or delete
  on ouf_udp.category_identity_lookup_shape for each row
  execute function ouf_udp.invalidate_identity_lookup_token_coverage();
create trigger category_identity_lookup_shape_catalog_change after insert or update or delete
  on ouf_udp.category_identity_lookup_shape_catalog for each row
  execute function ouf_udp.invalidate_identity_lookup_token_coverage();

create or replace function ouf_udp.invalidate_identity_lookup_property() returns trigger language plpgsql as $$
begin
  perform ouf_udp.invalidate_identity_scope(o.tenant_id,o.canonical_type,o.category_iri)
    from ouf_udp.object_revision r join ouf_udp.urban_object_record o on o.urban_object_id=r.urban_object_id
    where r.revision_id=new.revision_id and o.current_revision_id=new.revision_id;
  return null;
end $$;

create or replace function ouf_udp.invalidate_identity_lookup_projection() returns trigger language plpgsql as $$
begin
  if tg_op <> 'INSERT' then
    perform ouf_udp.invalidate_identity_scope(o.tenant_id,o.canonical_type,o.category_iri)
      from ouf_udp.urban_object_record o where o.urban_object_id=old.urban_object_id;
  end if;
  if tg_op <> 'DELETE' then
    perform ouf_udp.invalidate_identity_scope(o.tenant_id,o.canonical_type,o.category_iri)
      from ouf_udp.urban_object_record o where o.urban_object_id=new.urban_object_id;
  end if;
  return null;
end $$;
