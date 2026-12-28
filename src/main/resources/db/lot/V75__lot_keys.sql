-- The time of a load must not depend on how much was loaded before. A unique index on a random value spreads every write
-- over everything ever received; with the lot in front, a load only touches its own pages. The protections stay the same:
--
--   element of a file       its handoff is a name made from its occurrence (lot_delivery_handoff), and the occurrence is a
--                           digest that includes the whole lot (require_lot_delivery_parents). LotOccurrence proves both
--                           before writing, and the database proves them again: the same handoff cannot enter two lots.
--                           Inside a lot the primary key makes it unique
--   element of an interface its handoff ("api:") says nothing of the lot: lot_delivery_observation keeps it unique among
--                           all the lots, and only these elements pay for it
--
-- One transaction: everything or nothing, and a lot that is being received or prepared goes on afterwards from where it
-- was. The previous version of the service cannot write here any more: it must be stopped first.
-- A lock that does not come must not leave a queue behind it. The service starts again by itself, and so does this.
set local lock_timeout='30s';

-- What refers to an element names its lot too.
alter table ouf_udp.lot_tombstone add column candidate_id text;
alter table ouf_udp.lot_final add column candidate_id text;
alter table ouf_udp.lot_page_evidence add column candidate_id text;
alter table ouf_udp.lot_conclusion add column candidate_id text;
alter table ouf_udp.lot_final disable trigger lot_final_immutable;
alter table ouf_udp.lot_page_evidence disable trigger lot_page_immutable;
alter table ouf_udp.lot_conclusion disable trigger lot_conclusion_immutable;
update ouf_udp.lot_tombstone x set candidate_id=d.candidate_id from ouf_udp.lot_delivery d where d.handoff_id=x.handoff_id;
update ouf_udp.lot_final x set candidate_id=d.candidate_id from ouf_udp.lot_delivery d where d.handoff_id=x.handoff_id;
update ouf_udp.lot_page_evidence x set candidate_id=d.candidate_id from ouf_udp.lot_delivery d where d.handoff_id=x.handoff_id;
update ouf_udp.lot_conclusion x set candidate_id=d.candidate_id from ouf_udp.lot_delivery d where d.handoff_id=x.handoff_id;
alter table ouf_udp.lot_final enable trigger lot_final_immutable;
alter table ouf_udp.lot_page_evidence enable trigger lot_page_immutable;
alter table ouf_udp.lot_conclusion enable trigger lot_conclusion_immutable;
alter table ouf_udp.lot_tombstone drop constraint lot_tombstone_handoff_id_fkey, alter column candidate_id set not null;
alter table ouf_udp.lot_final drop constraint lot_final_handoff_id_fkey, alter column candidate_id set not null;
alter table ouf_udp.lot_page_evidence drop constraint lot_page_evidence_handoff_id_fkey, alter column candidate_id set not null;
alter table ouf_udp.lot_conclusion drop constraint lot_conclusion_handoff_id_fkey, alter column candidate_id set not null;

alter table ouf_udp.lot_delivery drop constraint lot_delivery_pkey;
alter table ouf_udp.lot_delivery add constraint lot_delivery_pkey primary key(candidate_id,handoff_id);
create unique index lot_delivery_observation on ouf_udp.lot_delivery(handoff_id) where handoff_id like 'api:%';
-- UUID.nameUUIDFromBytes: an MD5 in which the two digits left out here also hold the version and the variant.
-- The rows already there are not read: "alter table ... validate constraint lot_delivery_handoff" can be run at any time.
alter table ouf_udp.lot_delivery add constraint lot_delivery_handoff check (handoff_id like 'api:%'
  or overlay(overlay(replace(handoff_id,'-','') placing '0' from 13 for 1) placing '0' from 17 for 1)
    =overlay(overlay(md5('["'||occurrence_key||'","handoff"]') placing '0' from 13 for 1) placing '0' from 17 for 1)) not valid;


-- The text that LotContract.canonicalText hashes: no spaces, the keys in order.
create function ouf_udp.canonical_text(v jsonb) returns text language sql stable strict parallel safe as $$
  select case jsonb_typeof(v)
    when 'object' then '{'||coalesce((select string_agg(to_json(key)::text||':'||ouf_udp.canonical_text(value),',' order by key collate "C")
      from jsonb_each(v)),'')||'}'
    when 'array' then '['||coalesce((select string_agg(ouf_udp.canonical_text(value),',' order by n)
      from jsonb_array_elements(v) with ordinality e(value,n)),'')||']'
    when 'string' then to_json(v#>>'{}')::text
    else v::text end
$$;
-- As in V67, and the occurrence of an element of a file must be that of its own lot. The text of the lot is made once for
-- each statement; then two digests for each element, as LotOccurrence.Rows.of and LotOccurrence.key do.
create or replace function ouf_udp.require_lot_delivery_parents() returns trigger language plpgsql as $$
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
  if exists(select from added where handoff_id not like 'api:%') and exists(
      with lots as materialized (
        select c.id,'['||ouf_udp.canonical_text(c.lot)||','
          ||coalesce(ouf_udp.canonical_text(p.bundle#>'{source,unitProfileRef}'),'null')||',' as text
        from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref) where c.id in (select candidate_id from added))
      select from (select candidate_id,row_ref,occurrence_key,payload->'lotOccurrence' as at from added
          where handoff_id not like 'api:%' offset 0) d left join lots l on l.id=d.candidate_id
      where d.row_ref is distinct from 'sha256:'||encode(sha256(convert_to(
            l.text||to_json(d.at->>'group')::text||','||(d.at->>'ordinal')||']','UTF8')),'hex')
        or d.occurrence_key is distinct from 'sha256:'||encode(sha256(convert_to(
            '["'||d.row_ref||'",'||to_json(d.at->>'node')::text||','||(d.at->>'step')||','
              ||replace((d.at->'indices')::text,' ','')||']','UTF8')),'hex')) then
    raise check_violation using message='lot_delivery with the occurrence of another lot',constraint='lot_delivery_occurrence';
  end if;
  return null;
end $$;

alter table ouf_udp.lot_tombstone add constraint lot_tombstone_delivery
  foreign key(candidate_id,handoff_id) references ouf_udp.lot_delivery;
alter table ouf_udp.lot_final add constraint lot_final_delivery
  foreign key(candidate_id,handoff_id) references ouf_udp.lot_delivery;
alter table ouf_udp.lot_page_evidence add constraint lot_page_evidence_delivery
  foreign key(candidate_id,handoff_id) references ouf_udp.lot_delivery;
alter table ouf_udp.lot_conclusion add constraint lot_conclusion_delivery
  foreign key(candidate_id,handoff_id) references ouf_udp.lot_delivery;

-- The only way from a handoff alone to its element. PostgreSQL uses the index above only where its condition is written.
create view ouf_udp.lot_observation as
select handoff_id,candidate_id,root_id from ouf_udp.lot_delivery where handoff_id like 'api:%';

create or replace function ouf_udp.reject_flat_lot() returns trigger language plpgsql as $$
begin
  if exists(select from ouf_udp.lot_profile where bundle_ref=new.payload_json#>>'{contractRefs,bundleRef}')
      or exists(select from ouf_udp.lot_observation where handoff_id=new.handoff_id)
      -- An element of a file is looked for in each lot of its source: the name of the source is inside the handoff.
      or new.handoff_id not like 'api:%' and exists(
        select from ouf_udp.lot_profile p join ouf_udp.lot_candidate c using(bundle_ref) where p.source_id=new.source_id
          and exists(select from ouf_udp.lot_delivery d where d.candidate_id=c.id and d.handoff_id=new.handoff_id offset 0)) then
    raise exception 'UDP_LOT_ROUTE_REQUIRED';
  end if;
  return new;
end $$;

create or replace view ouf_udp.lot_result as
select handoff_id,position,tenant_id,source_id,ingestion_run_id,source_object_id,revision,outcome,urban_object_id,candidate_id
from ouf_udp.lot_final
union all
select r.handoff_id,b.results_from+r.ordinal,r.tenant_id,r.source_id,r.ingestion_run_id,r.source_object_id,r.revision,r.outcome,
  r.urban_object_id,b.candidate_id
from ouf_udp.lot_build_result r join ouf_udp.lot_build b using(visible_hash) where b.state='PUBLISHED';
-- A result is found from its lot: lot_build_result_pkey begins with its generation.
drop index ouf_udp.lot_build_result_handoff;

-- As in V71, except that the element is looked for in the lot of its generation.
create or replace view ouf_udp.codelist_target with (security_barrier=true) as
select s.id,s.tenant_id,s.source_id,s.unit_ref,s.bundle_ref,s.partition_id,s.visible_hash,s.urban_id,
       s.source_revision,s.handoff_id,s.field,s.iri,s.family,s.path,s.context,s.proof,s.observation_key,s.code_key,s.created_at,
       o.id occurrence_id,o.pending_id,o.version,o.reason,o.opened_at,o.checked_hash,
       t.target_ref,t.target_bundle,leaf.value target_leaf,
       coalesce(d.payload,h.payload_json)->>'rawObjectRef' original_ref
from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
join ouf_udp.lot_profile origin on origin.bundle_ref=s.bundle_ref and origin.tenant_id=s.tenant_id and origin.source_id=s.source_id
  and origin.bundle#>>'{source,unitProfileRef,unitRef}'=s.unit_ref
join ouf_udp.codelist_latest t on t.bundle_ref=s.bundle_ref
cross join lateral jsonb_array_elements(t.target_bundle->'include') leaf
cross join lateral (select from ouf_udp.lot_authorized x where x.bundle_ref=s.bundle_ref offset 0) origin_permitted
cross join lateral (select from ouf_udp.lot_authorized x where x.bundle_ref=t.target_ref offset 0) target_permitted
left join lateral (select true visible from ouf_udp.lot_current l where l.visible_hash=s.visible_hash limit 1) live on true
left join ouf_udp.lot_generation born on born.visible_hash=s.visible_hash
left join ouf_udp.lot_delivery d on d.candidate_id=born.candidate_id and d.handoff_id=s.handoff_id
left join ouf_udp.handoff_intake h on s.visible_hash is null and h.handoff_id=s.handoff_id
where o.status='OPEN'
  and not (s.proof->>'contract' is not distinct from 'ouf.codelist.value.v2'
       and s.proof->>'reason' is not distinct from 'FIELD_MISSING')
  and (live.visible or (s.visible_hash is null and exists(select from ouf_udp.api_source_object u
       where u.tenant_id=s.tenant_id and u.source_id=s.source_id and u.urban_object_id=s.urban_id
       and u.current_handoff=s.handoff_id and u.state='ACTIVE' and u.last_revision::text=s.source_revision offset 0)))
  and leaf.value->>'field'=s.field and leaf.value#>>'{target,propertyIri}'=s.iri
  and leaf.value#>>'{codelist,ruleHash}'<>o.checked_hash
  and (t.target_ref=s.bundle_ref or (t.target_bundle->>'configRevision')::bigint>(origin.bundle->>'configRevision')::bigint)
  and exists(select from jsonb_array_elements(origin.bundle->'include') prior
      where prior->>'field'=s.field and prior->'target'=leaf.value->'target'
        and prior->'dataAccessLabel'=leaf.value->'dataAccessLabel'
        and prior->'policyRef' is not distinct from leaf.value->'policyRef'
        and case when s.proof->>'contract' in ('ouf.codelist.value.v2','ouf.codelist.value.v3') then
              prior#>>'{codelist,contract}'=replace(s.proof->>'contract','.value.','.rule.')
              and leaf.value#>>'{codelist,contract}'=prior#>>'{codelist,contract}'
              and prior#>>'{codelist,rule,field}'=s.field
              and leaf.value#>>'{codelist,rule,field}'=s.field
              and prior#>'{codelist,rule,target}'=leaf.value#>'{codelist,rule,target}'
              and ouf_udp.codelist_route_criteria(prior#>'{codelist,rule}')
                  =ouf_udp.codelist_route_criteria(leaf.value#>'{codelist,rule}')
            else leaf.value#>>'{codelist,rule,ruleId}'=s.family end
        and (origin.bundle#>>'{source,mode}'='SCHEMA'
             or (origin.bundle#>>'{source,mode}'='CSV'
                 and s.proof->>'contract' in ('ouf.codelist.value.v2','ouf.codelist.value.v3'))
             or coalesce(prior->'dependsOn','[]'::jsonb) @> coalesce(leaf.value->'dependsOn','[]'::jsonb)));

-- Objects: an identifier or a type is always looked for in the generations in place, one for each partition.
create index lot_object_class on ouf_udp.lot_object(visible_hash,canonical_type,urban_object_id);
drop index ouf_udp.lot_object_type,ouf_udp.lot_object_lookup;
-- A relationship is always read inside its generation, and so is a stable key (its primary key begins with it).
alter table ouf_udp.lot_edge drop constraint lot_edge_pkey;
alter table ouf_udp.lot_edge add constraint lot_edge_pkey primary key(visible_hash,relationship_id);
drop index ouf_udp.lot_stable_key_lookup;

-- Values of the vocabularies. No query reads codelist_scope and codelist_rules, and codelist_revision serves only the
-- objects that have no lot. A handoff has one generation, so the generation in front changes nothing in what is unique.
drop index ouf_udp.codelist_scope,ouf_udp.codelist_rules,ouf_udp.codelist_revision;
create index codelist_revision on ouf_udp.codelist_property_state(urban_id,source_revision) where visible_hash is null;
alter table ouf_udp.codelist_property_state drop constraint codelist_property_state_handoff_id_iri_key;
alter table ouf_udp.codelist_property_state add constraint codelist_property_state_element
  unique nulls not distinct(visible_hash,handoff_id,iri);
-- Random identifiers that begin with the time: the new ones stay together at the end of the primary key.
create function ouf_udp.ordered_uuid() returns uuid language sql volatile parallel safe as $$
  select overlay(replace(gen_random_uuid()::text,'-','')
    placing lpad(to_hex((extract(epoch from clock_timestamp())*1000)::bigint),12,'0')||'7' from 1 for 13)::uuid
$$;
alter table ouf_udp.codelist_property_state alter column id set default ouf_udp.ordered_uuid();
-- After a publication the questions are written in steps, by id: without it, a step would read every earlier load.
create index codelist_generation_order on ouf_udp.codelist_property_state(visible_hash,id) where code_key is not null;
-- codelist_same_row stays as it is: it looks for the same row of the source among different loads.
