create or replace view ouf_udp.codelist_target with (security_barrier=true) as
select s.*,t.bundle_ref target_ref,t.bundle target_bundle,leaf.value target_leaf,
       coalesce(d.payload,h.payload_json)->>'rawObjectRef' original_ref
from ouf_udp.codelist_current s
join ouf_udp.lot_profile origin on origin.bundle_ref=s.bundle_ref
join lateral (
  select p.bundle_ref,p.bundle from ouf_udp.lot_profile p join ouf_udp.lot_installation i using(bundle_ref)
  where p.tenant_id=s.tenant_id and p.source_id=s.source_id
    and p.bundle#>>'{source,unitProfileRef,unitRef}'=s.unit_ref
    and p.bundle#>>'{source,mode}'=origin.bundle#>>'{source,mode}'
    and p.bundle#>>'{scope,typeCode}'=origin.bundle#>>'{scope,typeCode}'
  order by (p.bundle->>'configRevision')::bigint desc,i.installed_at desc,p.bundle_ref limit 1
) t on true
join ouf_udp.lot_authorized a on a.bundle_ref=t.bundle_ref
cross join lateral jsonb_array_elements(t.bundle->'include') leaf
left join ouf_udp.lot_delivery d on s.visible_hash is not null and d.handoff_id=s.handoff_id
left join ouf_udp.handoff_intake h on s.visible_hash is null and h.handoff_id=s.handoff_id
where leaf.value->>'field'=s.field and leaf.value#>>'{target,propertyIri}'=s.iri
  and leaf.value#>>'{codelist,rule,ruleId}'=s.family
  and leaf.value#>>'{codelist,ruleHash}'<>s.checked_hash
  and (t.bundle_ref=s.bundle_ref or (t.bundle->>'configRevision')::bigint>(origin.bundle->>'configRevision')::bigint)
  and exists(select from jsonb_array_elements(origin.bundle->'include') prior
      where prior->>'field'=s.field and prior->'target'=leaf.value->'target'
        and prior->'dataAccessLabel'=leaf.value->'dataAccessLabel'
        and prior->'policyRef' is not distinct from leaf.value->'policyRef'
        and (origin.bundle#>>'{source,mode}'='SCHEMA'
             or coalesce(prior->'dependsOn','[]'::jsonb) @> coalesce(leaf.value->'dependsOn','[]'::jsonb)));

-- The active target and every contributing property must still be authorized.
alter table ouf_udp.codelist_projection add column published_at timestamptz;
alter table ouf_udp.codelist_projection alter column published_at set default clock_timestamp();

create view ouf_udp.codelist_authorized_projection with (security_barrier=true) as
select p.*,coalesce(p.published_at,e.created_at) effective_at
from ouf_udp.codelist_projection p join ouf_udp.codelist_recovery_effect e using(effect_key)
join ouf_udp.codelist_recovery_operation r using(effect_key)
join ouf_udp.lot_authorized a on a.bundle_ref=r.target_ref;

-- Reserve cursor positions even for withdrawn projections. Never renumber a later generation.
create view ouf_udp.codelist_object_history with (security_barrier=true) as
select o.visible_hash,o.urban_object_id,o.canonical_type,coalesce(d.revision_id,o.revision_id) revision_id,
       coalesce(d.effective_at,g.recorded_at) recorded_at,
       g.seq+(select count(*) from ouf_udp.codelist_projection prior
         join ouf_udp.lot_generation pg on pg.visible_hash=prior.visible_hash
         where pg.partition_id=g.partition_id and prior.urban_object_id=o.urban_object_id
           and (pg.seq<g.seq or (pg.seq=g.seq and prior.position<=d.position))) revision,
       case when d.position is null then o.body else
         jsonb_set(o.body,'{properties}',(o.body->'properties')||d.props) end body
from ouf_udp.lot_object o join ouf_udp.lot_generation g using(visible_hash)
cross join lateral (
  select null::uuid revision_id,null::timestamptz effective_at,null::bigint position,null::jsonb props
  union all
  select p.revision_id,p.effective_at,p.position,
         jsonb_object_agg(p.iri,p.concept) over(order by p.position)
  from ouf_udp.codelist_authorized_projection p
  where p.visible_hash=o.visible_hash and p.urban_object_id=o.urban_object_id
) d;

create or replace view ouf_udp.codelist_visible_object with (security_barrier=true) as
select v.urban_object_id,v.canonical_type,h.revision_id,h.revision seq,v.source_id,v.run_id,
       v.visible_hash,h.recorded_at,v.bundle_ref,v.tenant_id,h.body
from ouf_udp.lot_visible_object v cross join lateral (
  select * from ouf_udp.codelist_object_history o
  where o.visible_hash=v.visible_hash and o.urban_object_id=v.urban_object_id
  order by o.revision desc limit 1
) h;

-- A single directed triple serves both traversal directions. The last required
-- projection makes it visible in the very same transaction as the property.
create view ouf_udp.codelist_visible_edge with (security_barrier=true) as
select distinct anchor.h visible_hash,md5(jsonb_build_array(g.visible_hash,x.edge)::text)::uuid relationship_id,
       (x.edge->>0)::uuid source_object_id,x.edge->>1 relation_iri,(x.edge->>2)::uuid target_object_id
from ouf_udp.lot_current g
cross join lateral jsonb_to_recordset(g.document->'suspendedEdges') as x(edge jsonb,requires jsonb)
cross join lateral (values(g.visible_hash),(coalesce(g.document->'dependencies'->>(x.edge->>0),
                                                     g.document->'dependencies'->>(x.edge->>2)))) anchor(h)
where anchor.h is not null and jsonb_array_length(x.requires)>0
  and not exists(select from jsonb_array_elements(x.requires) req
    where not exists(select from ouf_udp.codelist_authorized_projection p
      where p.visible_hash=g.visible_hash and p.urban_object_id=(req->>0)::uuid and p.iri=req->>1))
  and not exists(select from jsonb_array_elements_text(x.edge) with ordinality endpoint(id,n)
    where n in (1,3) and not exists(select from ouf_udp.lot_current live
      where live.visible_hash=coalesce(g.document->'dependencies'->>endpoint.id,g.visible_hash)
        and live.tenant_id=g.tenant_id and live.source_id=g.source_id
        and jsonb_exists(live.document->'objects',endpoint.id)));
