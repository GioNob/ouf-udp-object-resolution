set local lock_timeout='30s';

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

-- Check the surviving handoff through the current projection. Neither the raw
-- object nor the private builder input is a source for the serving join.
create or replace view ouf_udp.lot_reference_posting as
select visible_hash,origin,plan,offered,original,canonical,key_hash,link_hash
from ouf_udp.lot_open_link where plan is not null
union all
select p.visible_hash,s.origin,s.plan,s.offered,s.original,s.canonical,s.key_hash,s.link_hash
from ouf_udp.lot_reference_publication p join ouf_udp.lot_reference_staged s using(batch)
join ouf_udp.lot_visible_object o on o.visible_hash=p.visible_hash and o.urban_object_id=s.origin
  and o.body->>'handoffId'=s.handoff;
