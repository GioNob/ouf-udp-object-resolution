-- D-212. Only authenticated periodic INSTALLs enter this chain. A closure belongs to
-- the old bundle, including all its historical generations. Never edit a stored original.
set local lock_timeout='30s';
create table ouf_udp.lot_model (
  attestation_ref uuid primary key references ouf_udp.lot_install_request,
  bundle_ref text not null unique,
  tenant_id text not null,
  source_id text not null,
  pins jsonb not null,
  successor text,
  same_identity boolean not null default true,
  columns jsonb,
  links jsonb,
  check ((successor is null)=(columns is null) and (columns is null)=(links is null)),
  check (jsonb_typeof(columns)='array' and jsonb_typeof(links)='array')
);
create index lot_model_source on ouf_udp.lot_model(tenant_id,source_id);
-- No native proof was stored before this migration. On the first change fail closed for those bundles.
insert into ouf_udp.lot_model(attestation_ref,bundle_ref,tenant_id,source_id,pins)
select a.attestation_ref,a.bundle_ref,a.tenant_id,a.source_id,'{}'
from ouf_udp.lot_attestation a join ouf_udp.lot_install_request r using(attestation_ref)
where a.capabilities->'periodicApi'='true'::jsonb and r.mapping#>>'{source,mode}'='SCHEMA';

create function ouf_udp.model_intersection(previous jsonb,allowed jsonb) returns jsonb
language sql immutable parallel safe as $$
  select coalesce(jsonb_agg(iri order by iri),'[]')
  from jsonb_array_elements_text(allowed) x(iri)
  where previous is null or jsonb_exists(previous,iri)
$$;

-- Only for model bundles. A null limit imposes no restriction, an empty array closes everything.
create function ouf_udp.model_allowed(model_limit jsonb,published jsonb) returns jsonb
language sql immutable parallel safe as $$
  select case when published is null then model_limit
              when model_limit is null then published
              else ouf_udp.model_intersection(model_limit,published) end
$$;

create function ouf_udp.narrow_model() returns trigger language plpgsql as $$
begin
  if tg_op='DELETE' or (old.attestation_ref,old.bundle_ref,old.tenant_id,old.source_id,old.pins)
      is distinct from (new.attestation_ref,new.bundle_ref,new.tenant_id,new.source_id,new.pins)
      or (not old.same_identity and new.same_identity)
      or (old.columns is not null and (new.columns is null or not old.columns @> new.columns or not old.links @> new.links)) then
    raise exception 'UDP_MODEL_CANNOT_REOPEN';
  end if;
  return new;
end $$;
create trigger lot_model_narrows before update or delete on ouf_udp.lot_model
  for each row execute function ouf_udp.narrow_model();

-- One aggregate observation for the owner, retained independently of the success of the candidate.
create table ouf_udp.lot_model_warning (
  bundle_ref text primary key references ouf_udp.lot_profile,
  candidate_id text not null references ouf_udp.lot_candidate,
  held bigint not null,
  total bigint not null check(total>0 and held between total-held and total),
  recorded_at timestamptz not null default transaction_timestamp()
);

-- Mask metadata as well as values. Use the same projection at copy time and on reads before that copy.
create function ouf_udp.model_body(body jsonb,allowed jsonb) returns jsonb
language sql immutable parallel safe as $$
  select case when allowed is null then body else body || (
    select jsonb_object_agg(name,coalesce((
      select jsonb_object_agg(k,v) from jsonb_each(body->name) entry(k,v) where jsonb_exists(allowed,k)
    ),'{}')) from unnest(array['properties','decimalLexemes','conceptStatus','datatypes']) x(name)
    where jsonb_exists(body,name)) end
$$;

create function ouf_udp.model_shown(h text,id uuid,body jsonb,allowed jsonb) returns boolean
language sql stable parallel safe as $$
  select case when allowed is null then true else
    exists(select from jsonb_each(body->'properties') x where jsonb_exists(allowed,x.key) and x.value<>'null'::jsonb)
    or exists(select from ouf_udp.codelist_authorized_projection p
      where p.visible_hash=h and p.urban_object_id=id and jsonb_exists(allowed,p.iri)) end
$$;

-- Membership only. An order conflict can be decided at promotion, but can never undo a model closure.
create view ouf_udp.lot_model_object with (security_barrier=true) as
select o.visible_hash,o.urban_object_id
from ouf_udp.lot_object o join ouf_udp.lot_generation g using(visible_hash)
join ouf_udp.lot_candidate c on c.id=g.candidate_id
left join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
where m.bundle_ref is null or ouf_udp.model_shown(o.visible_hash,o.urban_object_id,
  ouf_udp.visible_body(o.body,v.columns,v.links),ouf_udp.model_allowed(m.columns,v.columns));

create or replace view ouf_udp.lot_visible_object with (security_barrier=true) as
  select g.visible_hash,o.urban_object_id,o.revision_id,o.canonical_type,
    ouf_udp.model_body(shown.body,limits.allowed) body,
    g.tenant_id,g.source_id,g.seq,g.recorded_at,c.bundle_ref,c.lot->>'ingestionRunId' as run_id
  from ouf_udp.lot_current g join ouf_udp.lot_object o using(visible_hash)
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  left join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
  left join ouf_udp.lot_build b on b.visible_hash=o.visible_hash
  left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
  cross join lateral (select case when b.visible_hash is null then o.body else o.body||b.shared end body) whole
  cross join lateral (select case when v.columns is null then whole.body else ouf_udp.visible_body(whole.body,v.columns,v.links) end body) shown
  cross join lateral (select case when m.bundle_ref is not null then ouf_udp.model_allowed(m.columns,v.columns) end allowed) limits
  where (limits.allowed is null or ouf_udp.model_shown(o.visible_hash,o.urban_object_id,shown.body,limits.allowed))
    and not exists(select from ouf_udp.lot_hidden x where x.visible_hash=o.visible_hash and x.urban_object_id=o.urban_object_id offset 0);

create or replace view ouf_udp.codelist_object_history with (security_barrier=true) as
select o.visible_hash,o.urban_object_id,o.canonical_type,coalesce(d.revision_id,o.revision_id) revision_id,
       coalesce(d.effective_at,b.published_at,g.recorded_at) recorded_at,
       g.seq+(select count(*) from ouf_udp.codelist_projection prior
         join ouf_udp.lot_generation pg on pg.visible_hash=prior.visible_hash
         where pg.partition_id=g.partition_id and prior.urban_object_id=o.urban_object_id
           and (pg.seq<g.seq or (pg.seq=g.seq and prior.position<=d.position))) revision,
       ouf_udp.model_body(case when d.position is null then whole.body else
         jsonb_set(whole.body,'{properties}',(whole.body->'properties')||d.props) end,limits.allowed) body
from ouf_udp.lot_object o join ouf_udp.lot_generation g using(visible_hash)
join ouf_udp.lot_candidate c on c.id=g.candidate_id
left join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
left join ouf_udp.lot_build b on b.visible_hash=o.visible_hash
left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
cross join lateral (select case when b.visible_hash is null then o.body else o.body||b.shared end body) stored
cross join lateral (select case when v.columns is null then stored.body
  else ouf_udp.visible_body(stored.body,v.columns,v.links) end body) whole
cross join lateral (select case when m.bundle_ref is not null then ouf_udp.model_allowed(m.columns,v.columns) end allowed) limits
cross join lateral (
  select null::uuid revision_id,null::timestamptz effective_at,null::bigint position,null::jsonb props
  union all
  select p.revision_id,p.effective_at,p.position,
         jsonb_object_agg(p.iri,p.concept) over(order by p.position)
  from ouf_udp.codelist_authorized_projection p
  where p.visible_hash=o.visible_hash and p.urban_object_id=o.urban_object_id
) d
where (b.state is null or b.state='PUBLISHED')
  and (limits.allowed is null or ouf_udp.model_shown(o.visible_hash,o.urban_object_id,whole.body,limits.allowed));

-- The columns shown together, each with its label. A column without a label is readable by nobody.
create or replace view ouf_udp.codelist_question_access with (security_barrier=true) as
select p.bundle_ref,leaf.value->>'field' field,leaf.value#>>'{target,propertyIri}' iri,(
    select jsonb_agg(distinct jsonb_build_array(shown.iri,ouf_udp.original_label(shown.label,shown.iri,v.columns)))
    from (
      select coalesce(seen.value#>>'{target,propertyIri}',leaf.value#>>'{target,propertyIri}') iri,seen.value->>'dataAccessLabel' label
      from (select leaf.value->>'field' name union
            select r->>'field' from jsonb_array_elements(leaf.value#>'{codelist,rule,routes}') r) named
      left join lateral (select value from jsonb_array_elements(p.bundle->'include') where value->>'field'=named.name) seen on true) shown) access
from ouf_udp.lot_authorized p
left join lateral (select x.columns from ouf_udp.publication_visibility_current x
  where x.partition_id in (select c.partition_id from ouf_udp.lot_candidate c where c.bundle_ref=p.bundle_ref) limit 1) v on true
cross join lateral jsonb_array_elements(p.bundle->'include') leaf
where leaf.value#>>'{codelist,contract}'='ouf.codelist.rule.v3'
  and not exists(select from ouf_udp.lot_model m where m.bundle_ref=p.bundle_ref and m.successor is not null);

create or replace view ouf_udp.codelist_authorized_projection with (security_barrier=true) as
select p.revision_id,p.visible_hash,p.urban_object_id,p.effect_key,p.iri,p.concept,p.position,p.published_at,
       coalesce(p.published_at,e.created_at) effective_at,a.bundle_ref target_ref,p.decision_id
from ouf_udp.codelist_projection p left join ouf_udp.codelist_recovery_effect e using(effect_key)
left join ouf_udp.codelist_recovery_operation r using(effect_key)
cross join lateral (select x.bundle_ref from ouf_udp.lot_authorized x where x.bundle_ref=coalesce(r.target_ref,p.target_ref) offset 0) a
where not exists(select from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
  join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
  left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
  where g.visible_hash=p.visible_hash and not jsonb_exists(ouf_udp.model_allowed(m.columns,v.columns),p.iri));
