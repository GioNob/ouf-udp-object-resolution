set local lock_timeout='30s';

-- A preview seeks in source order across all parts. A change to a hidden
-- criterion must not change the page boundaries of any part.
alter table ouf_udp.open_data_part add column block_no integer;
-- Drafts already open at migration used independent chunks per part.
-- Repack the UUIDs only, preserving all classifications and edition IDs.
create temporary table preview_blocks on commit drop as
  select edition_id,part,((row_number() over(partition by edition_id order by id)-1)/1000)::integer block_no,id
  from ouf_udp.open_data_part cross join unnest(ids) id;
delete from ouf_udp.open_data_part where block_no is null;
insert into ouf_udp.open_data_part(edition_id,part,block_no,last_id,ids)
  select edition_id,part,block_no,(array_agg(id order by id desc))[1],array_agg(id order by id)
  from preview_blocks group by edition_id,part,block_no;
alter table ouf_udp.open_data_part alter column block_no set not null;
create index open_data_part_block on ouf_udp.open_data_part(edition_id,block_no);

-- Both the current and historical views call model_body, even without a model.
-- Source lexemes belong to the index only. Never return them in a read projection.
create or replace function ouf_udp.model_body(body jsonb,allowed jsonb) returns jsonb
language sql immutable parallel safe as $$
  select case when allowed is null then body - 'referenceOriginals' else (body - 'referenceOriginals') || coalesce((
    select jsonb_object_agg(name,coalesce((
      select jsonb_object_agg(k,v) from jsonb_each(body->name) entry(k,v) where jsonb_exists(allowed,k)
    ),'{}')) from unnest(array['properties','decimalLexemes','conceptStatus','datatypes']) x(name)
    where jsonb_exists(body,name)), '{}') end
$$;

-- The policy input map travels alongside the body. Remove a whole dependency
-- list if any required input is closed: a shorter list would grant more access.
create function ouf_udp.model_inputs(h text,inputs jsonb,model_limit jsonb) returns jsonb
language sql stable parallel safe as $$
  with limits as materialized (
    select ouf_udp.model_allowed(model_limit,(
      select v.columns from ouf_udp.publication_visibility_current v
      where v.partition_id=(select partition_id from ouf_udp.lot_generation where visible_hash=h)
    )) allowed
  )
  select case when allowed is null then inputs else coalesce((
    select jsonb_object_agg(k,deps) from jsonb_each(inputs) entry(k,deps)
    where jsonb_exists(allowed,k) and allowed @> deps
  ),'{}') end from limits
$$;

-- A later rebuild still needs the original spelling, but only for properties
-- that actually survived composition. Never copy an orphaned key.
create function ouf_udp.retained_body(body jsonb,allowed jsonb) returns jsonb
language sql immutable parallel safe as $$
  with masked as materialized (select ouf_udp.model_body(body,allowed) as kept)
  select kept || coalesce((
    select jsonb_build_object('referenceOriginals',jsonb_object_agg(k,v))
    from jsonb_each(body->'referenceOriginals') entry(k,v)
    where jsonb_exists(kept->'properties',k)
    having count(*)>0
  ),'{}') from masked
$$;

-- The preview may reauthorize only the exact objects and revisions of the
-- exclusion. History reapplies current visibility and projection authority.
create view ouf_udp.open_data_excluded_history with (security_barrier=true) as
select x.edition_id,x.urban_object_id as root,x.partition_id,p.tenant_id,
       o.urban_object_id,o.canonical_type,o.revision_id as current_revision_id,g.visible_hash,
       p.source_id as _policy_source,c.lot->>'ingestionRunId' as _policy_job,o.body,
       exists(select from ouf_udp.lot_attestation a where a.bundle_ref=c.bundle_ref and a.tenant_id=p.tenant_id
           and a.source_id=p.source_id and a.capabilities->>'sourceBinding'='OWNER') as _csv_owner
from ouf_udp.open_data_excluded x
join ouf_udp.lot_generation g on g.visible_hash=x.evidence->>'generation' and g.partition_id=x.partition_id
join ouf_udp.lot_candidate c on c.id=g.candidate_id and c.state='PROMOTED'
join ouf_udp.lot_authorized p on p.bundle_ref=c.bundle_ref
cross join lateral jsonb_each_text(x.evidence->'revisions') pin(id,revision)
join ouf_udp.codelist_object_history o on o.visible_hash=g.visible_hash
  and o.urban_object_id=pin.id::uuid and o.revision_id=pin.revision::uuid
where not x.found and not ouf_udp.hidden(g.visible_hash,o.urban_object_id);

-- Check the surviving handoff through the current projection. Neither the raw
-- object nor the private builder input is a source for the serving join.
create or replace view ouf_udp.lot_reference_posting as
select visible_hash,origin,plan,offered,original,canonical,key_hash,link_hash
from ouf_udp.lot_open_link l where plan is not null and (l.projected is null or exists(
  select from ouf_udp.codelist_visible_object v
  where v.visible_hash=l.visible_hash and v.urban_object_id=l.origin and (v.body->'properties') @> l.projected))
union all
select p.visible_hash,s.origin,s.plan,s.offered,s.original,s.canonical,s.key_hash,s.link_hash
from ouf_udp.lot_reference_publication p join ouf_udp.lot_reference_staged s using(batch)
join ouf_udp.lot_visible_object o on o.visible_hash=p.visible_hash and o.urban_object_id=s.origin
  and o.body->>'handoffId'=s.handoff
where s.projected is null or (
  exists(select from ouf_udp.codelist_visible_object v
    where v.visible_hash=p.visible_hash and v.urban_object_id=s.origin and (v.body->'properties') @> s.projected)
  and not exists(select from ouf_udp.lot_open_link l
    where l.visible_hash=p.visible_hash and l.link_hash=s.link_hash)
);
