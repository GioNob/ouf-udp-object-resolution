-- Recovery includes negative decisions. Only doubts have a pending group.
alter table ouf_udp.codelist_pending_occurrence alter column pending_id drop not null;
alter table ouf_udp.codelist_pending_occurrence add column latest_proof jsonb;

create view ouf_udp.codelist_recheckable with (security_barrier=true) as
select s.*,o.id occurrence_id,o.pending_id,o.version,o.reason,o.opened_at,o.checked_hash
from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
join ouf_udp.lot_authorized a on a.bundle_ref=s.bundle_ref
where o.status='OPEN' and
  (exists(select from ouf_udp.lot_current l where l.visible_hash=s.visible_hash)
   or (s.visible_hash is null and exists(select from ouf_udp.api_source_object u
       where u.tenant_id=s.tenant_id and u.source_id=s.source_id and u.urban_object_id=s.urban_id
       and u.current_handoff=s.handoff_id and u.state='ACTIVE' and u.last_revision::text=s.source_revision)));

create or replace view ouf_udp.codelist_current with (security_barrier=true) as
select s.id,s.tenant_id,s.source_id,s.unit_ref,s.bundle_ref,s.partition_id,s.visible_hash,s.urban_id,
       s.source_revision,s.handoff_id,s.field,s.iri,s.family,s.path,s.context,coalesce(o.latest_proof,s.proof) proof,
       s.observation_key,s.code_key,s.created_at,s.occurrence_id,s.pending_id,s.version,s.reason,s.opened_at,s.checked_hash
from ouf_udp.codelist_recheckable s join ouf_udp.codelist_pending_occurrence o on o.id=s.occurrence_id
where s.pending_id is not null;

create or replace view ouf_udp.codelist_target with (security_barrier=true) as
select s.*,t.bundle_ref target_ref,t.bundle target_bundle,leaf.value target_leaf,
       coalesce(d.payload,h.payload_json)->>'rawObjectRef' original_ref
from ouf_udp.codelist_recheckable s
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
             or (origin.bundle#>>'{source,mode}'='CSV'
                 and s.proof->>'contract'='ouf.codelist.value.v3'
                 and prior#>>'{codelist,contract}'='ouf.codelist.rule.v3'
                 and leaf.value#>>'{codelist,contract}'='ouf.codelist.rule.v3')
             or coalesce(prior->'dependsOn','[]'::jsonb) @> coalesce(leaf.value->'dependsOn','[]'::jsonb)));
