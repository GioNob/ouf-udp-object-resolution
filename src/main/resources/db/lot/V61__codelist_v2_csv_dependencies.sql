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
             or (origin.bundle#>>'{source,mode}'='CSV'
                 and s.proof->>'contract'='ouf.codelist.value.v2'
                 and prior#>>'{codelist,contract}'='ouf.codelist.rule.v2'
                 and leaf.value#>>'{codelist,contract}'='ouf.codelist.rule.v2')
             or coalesce(prior->'dependsOn','[]'::jsonb) @> coalesce(leaf.value->'dependsOn','[]'::jsonb)));
