-- V71 ordered the result of a join. Even with both primary keys, finding the first
-- installation could read every publication (and every installation of the same unit).
-- Keep the immutable sort keys on the installation itself. They confer no authority.
set local lock_timeout='30s';

create function ouf_udp.codelist_unit(p ouf_udp.lot_profile) returns text[]
language sql immutable strict as $$
  -- As with the five equalities in V71, a missing component never matches another missing one.
  select case when p.bundle#>>'{source,unitProfileRef,unitRef}' is not null
      and p.bundle#>>'{source,mode}' is not null and p.bundle#>>'{scope,typeCode}' is not null
    then array[p.tenant_id,p.source_id,p.bundle#>>'{source,unitProfileRef,unitRef}',
               p.bundle#>>'{source,mode}',p.bundle#>>'{scope,typeCode}'] end
$$;

alter table ouf_udp.lot_installation add column recheck_unit text[], add column recheck_revision bigint;
-- The exclusive table lock is held through commit. Only the two new columns are populated.
alter table ouf_udp.lot_installation disable trigger lot_installation_immutable;
update ouf_udp.lot_installation i
set recheck_unit=ouf_udp.codelist_unit(p),recheck_revision=(p.bundle->>'configRevision')::bigint
from ouf_udp.lot_profile p where p.bundle_ref=i.bundle_ref;
alter table ouf_udp.lot_installation enable trigger lot_installation_immutable;

create function ouf_udp.codelist_install_keys() returns trigger language plpgsql as $$
begin
  select ouf_udp.codelist_unit(p),(p.bundle->>'configRevision')::bigint
    into strict new.recheck_unit,new.recheck_revision
    from ouf_udp.lot_profile p where p.bundle_ref=new.bundle_ref;
  return new;
end $$;
create trigger codelist_install_keys before insert on ouf_udp.lot_installation
  for each row execute function ouf_udp.codelist_install_keys();

create index codelist_install_order on ouf_udp.lot_installation
  (recheck_unit,recheck_revision desc,installed_at desc,bundle_ref);

create or replace view ouf_udp.codelist_latest as
select origin.bundle_ref,i.bundle_ref target_ref,p.bundle target_bundle
from ouf_udp.lot_profile origin
cross join lateral (
  select x.bundle_ref from ouf_udp.lot_installation x
  where x.recheck_unit=ouf_udp.codelist_unit(origin)
  order by x.recheck_revision desc,x.installed_at desc,x.bundle_ref limit 1
) i
cross join lateral (
  select x.bundle from ouf_udp.lot_profile x where x.bundle_ref=i.bundle_ref offset 0
) p;

-- lot_control_ready checks one publication across both producers. The original
-- unique index starts with producer, which this lookup does not constrain.
create index codelist_authority_events on ouf_udp.lot_authority_event(tenant_id,source_id,bundle_ref);

-- V75, with each lookup correlated to its parent. OFFSET 0 prevents flattening the
-- lateral queries into joins that can start with the entire delivery or profile index.
create or replace view ouf_udp.codelist_target with (security_barrier=true) as
select s.id,s.tenant_id,s.source_id,s.unit_ref,s.bundle_ref,s.partition_id,s.visible_hash,s.urban_id,
       s.source_revision,s.handoff_id,s.field,s.iri,s.family,s.path,s.context,s.proof,s.observation_key,s.code_key,s.created_at,
       o.id occurrence_id,o.pending_id,o.version,o.reason,o.opened_at,o.checked_hash,
       t.target_ref,t.target_bundle,leaf.value target_leaf,
       coalesce(d.payload,h.payload_json)->>'rawObjectRef' original_ref
from ouf_udp.codelist_pending_occurrence o
cross join lateral (select * from ouf_udp.codelist_property_state x where x.id=o.property_id offset 0) s
cross join lateral (select x.bundle from ouf_udp.lot_profile x where x.bundle_ref=s.bundle_ref
  and x.tenant_id=s.tenant_id and x.source_id=s.source_id
  and x.bundle#>>'{source,unitProfileRef,unitRef}'=s.unit_ref offset 0) origin
cross join lateral (select * from ouf_udp.codelist_latest x where x.bundle_ref=s.bundle_ref offset 0) t
cross join lateral jsonb_array_elements(t.target_bundle->'include') leaf
cross join lateral (select from ouf_udp.lot_authorized x where x.bundle_ref=s.bundle_ref offset 0) origin_permitted
cross join lateral (select from ouf_udp.lot_authorized x where x.bundle_ref=t.target_ref offset 0) target_permitted
left join lateral (select true visible from ouf_udp.lot_current l where l.visible_hash=s.visible_hash limit 1) live on true
left join lateral (select x.candidate_id from ouf_udp.lot_generation x where x.visible_hash=s.visible_hash offset 0) born on true
left join lateral (select x.payload from ouf_udp.lot_delivery x
  where x.candidate_id=born.candidate_id and x.handoff_id=s.handoff_id offset 0) d on true
left join lateral (select x.payload_json from ouf_udp.handoff_intake x
  where s.visible_hash is null and x.handoff_id=s.handoff_id offset 0) h on true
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
