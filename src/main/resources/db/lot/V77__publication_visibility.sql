-- Who may see the columns and the links of a published data set can change without loading the data again. The labels
-- approved with a version are only its start: what is in force belongs to the data set (lot_partition), whatever version
-- it shows, and every reading takes it from here (Visibility holds the rule that writes it).
--
--   no row, number 0: the approved labels of the visible version
--   EVENT       a person closed or opened something; the owner sent it
--   VERSION     another version of the same data took its place
--   WITHDRAWAL  the visible version was withdrawn: everything closed, and nothing can follow
set local lock_timeout='30s';

-- Only grows, in the transaction that changes what can be read. It never leaves this module: see read_hash.
alter table ouf_udp.lot_partition add column read_number bigint not null default 0;

create table ouf_udp.publication_visibility (
  partition_id text not null references ouf_udp.lot_partition,
  number bigint not null check (number>0),
  origin text not null check (origin in ('EVENT','VERSION','WITHDRAWAL')),
  bundle_ref text not null references ouf_udp.lot_profile,
  -- What is open. Everything else is reserved.
  columns jsonb not null check (jsonb_typeof(columns)='array'),
  links jsonb not null check (jsonb_typeof(links)='array'),
  withdrawn boolean not null default false,
  state_hash text not null,
  event_id uuid unique,
  body_hash text,
  receipt_ref uuid,
  decision_ref uuid,
  effective_at timestamptz,
  recorded_at timestamptz not null default clock_timestamp(),
  primary key (partition_id,number),
  check ((origin='EVENT')=(event_id is not null) and (event_id is null)=(body_hash is null)
    and (event_id is null)=(receipt_ref is null) and (event_id is null)=(decision_ref is null)),
  check ((origin='WITHDRAWAL')=withdrawn and (not withdrawn or columns='[]'::jsonb and links='[]'::jsonb))
);
create trigger publication_visibility_immutable before update or delete on ouf_udp.publication_visibility
  for each row execute function ouf_udp.reject_append_only_mutation();
create function ouf_udp.follow_publication_visibility() returns trigger language plpgsql as $$
begin
  if exists(select from ouf_udp.publication_visibility v where v.partition_id=new.partition_id
      and (v.withdrawn or v.number>=new.number)) then
    raise exception 'UDP_VISIBILITY_ORDER';
  end if;
  return new;
end $$;
create trigger publication_visibility_order before insert on ouf_udp.publication_visibility
  for each row execute function ouf_udp.follow_publication_visibility();

create view ouf_udp.publication_visibility_current as
-- The key is that of the data set: asked for one, the view never opens the others.
select s.id partition_id,v.number,v.bundle_ref,v.columns,v.links,v.withdrawn,v.state_hash
from ouf_udp.lot_partition s cross join lateral (
  select * from ouf_udp.publication_visibility x where x.partition_id=s.id order by x.number desc limit 1) v;

-- The one place where the state in force replaces the labels stored with an object. Null columns: nothing to replace.
create function ouf_udp.visible_body(body jsonb,columns jsonb,links jsonb) returns jsonb language sql immutable parallel safe as $$
  select case when columns is null or not jsonb_exists(body,'columnAccess') then body else
    jsonb_set(body,'{columnAccess}',(body->'columnAccess')||jsonb_build_object(
      'labels',(select coalesce(jsonb_object_agg(l.key,case when jsonb_exists(columns,l.key) then 'OPEN' else 'RESTRICTED' end),'{}')
        from jsonb_object_keys(body#>'{columnAccess,labels}') l(key)),
      'relations',(select coalesce(jsonb_object_agg(r.key,r.value||jsonb_build_object('label',
          case when jsonb_exists(links,r.key) then 'OPEN' else 'RESTRICTED' end)),'{}')
        from jsonb_each(body#>'{columnAccess,relations}') r))) end
$$;
-- The label of a value as the source wrote it, not recognised yet. A closure counts here too; an opening does not (D-161).
create function ouf_udp.original_label(approved text,iri text,columns jsonb) returns text language sql immutable parallel safe as $$
  select case when approved is not null and columns is not null and not jsonb_exists(columns,iri) then 'RESTRICTED' else approved end
$$;
-- What a reader receives as visibleHash. It changes with the data, and with who may see them.
create function ouf_udp.read_hash(visible text,number bigint,state text) returns text language sql immutable parallel safe as $$
  select 'sha256:'||encode(sha256(convert_to('ouf.read.v1|'||visible||'|'||number||'|'||coalesce(state,''),'UTF8')),'hex')
$$;

create or replace view ouf_udp.lot_visible_object with (security_barrier=true) as
  select g.visible_hash,o.urban_object_id,o.revision_id,o.canonical_type,
    case when v.columns is null then whole.body else ouf_udp.visible_body(whole.body,v.columns,v.links) end body,
    g.tenant_id,g.source_id,g.seq,g.recorded_at,c.bundle_ref,c.lot->>'ingestionRunId' as run_id
  from ouf_udp.lot_current g join ouf_udp.lot_object o using(visible_hash)
  join ouf_udp.lot_candidate c on c.id=g.candidate_id
  left join ouf_udp.lot_build b on b.visible_hash=o.visible_hash
  left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
  cross join lateral (select case when b.visible_hash is null then o.body else o.body||b.shared end body) whole;

create or replace view ouf_udp.codelist_object_history with (security_barrier=true) as
select o.visible_hash,o.urban_object_id,o.canonical_type,coalesce(d.revision_id,o.revision_id) revision_id,
       coalesce(d.effective_at,b.published_at,g.recorded_at) recorded_at,
       g.seq+(select count(*) from ouf_udp.codelist_projection prior
         join ouf_udp.lot_generation pg on pg.visible_hash=prior.visible_hash
         where pg.partition_id=g.partition_id and prior.urban_object_id=o.urban_object_id
           and (pg.seq<g.seq or (pg.seq=g.seq and prior.position<=d.position))) revision,
       case when d.position is null then whole.body else
         jsonb_set(whole.body,'{properties}',(whole.body->'properties')||d.props) end body
from ouf_udp.lot_object o join ouf_udp.lot_generation g using(visible_hash)
left join ouf_udp.lot_build b on b.visible_hash=o.visible_hash
left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
cross join lateral (select case when b.visible_hash is null then o.body else o.body||b.shared end body) stored
cross join lateral (select case when v.columns is null then stored.body
  else ouf_udp.visible_body(stored.body,v.columns,v.links) end body) whole
cross join lateral (
  select null::uuid revision_id,null::timestamptz effective_at,null::bigint position,null::jsonb props
  union all
  select p.revision_id,p.effective_at,p.position,
         jsonb_object_agg(p.iri,p.concept) over(order by p.position)
  from ouf_udp.codelist_authorized_projection p
  where p.visible_hash=o.visible_hash and p.urban_object_id=o.urban_object_id
) d
where b.state is null or b.state='PUBLISHED';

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
where leaf.value#>>'{codelist,contract}'='ouf.codelist.rule.v3';

-- As V54, and a permission must not be older than the date that the configuration may set. In the configuration, never in
-- the database: a restored copy would bring back its old date together with its old permissions.
create or replace view ouf_udp.lot_control_ready with (security_barrier=true) as
select a.attestation_ref,a.tenant_id,a.source_id,a.bundle_ref
from ouf_udp.lot_attestation a
cross join lateral (
  select count(*) as n,coalesce(max(source_seq),0) as last_seq,
         bool_or(bundle_ref=a.bundle_ref) as withdrawn
  from ouf_udp.lot_control w where w.kind='withdrawal'
    and w.tenant_id=a.tenant_id and w.source_id=a.source_id
) w
where not exists(select from ouf_udp.lot_v62 h where h.tenant_id=a.tenant_id and h.source_id=a.source_id
    and h.withdrawal_head>w.n)
  and w.n=w.last_seq and not coalesce(w.withdrawn,false)
  and not exists(select from ouf_udp.lot_stream_fault f where f.tenant_id=a.tenant_id and f.source_id=a.source_id)
  and not exists(select from ouf_udp.lot_authority_fault f where f.tenant_id=a.tenant_id
    and f.source_id=a.source_id and f.bundle_ref=a.bundle_ref
    and (f.cause='CONFLICT' or 2>(select count(distinct c.producer) from ouf_udp.lot_control c
      where c.kind='authority' and c.tenant_id=f.tenant_id and c.source_id=f.source_id and c.bundle_ref=f.bundle_ref
        and c.received_at>f.first_seen)))
  and not exists(select from ouf_udp.lot_authority_late l where l.tenant_id=a.tenant_id
    and l.source_id=a.source_id and l.bundle_ref=a.bundle_ref
    and not exists(select from ouf_udp.lot_control c where c.kind='authority' and c.producer=l.producer
      and c.tenant_id=l.tenant_id and c.source_id=l.source_id and c.bundle_ref=l.bundle_ref and c.received_at>l.seen_at))
  and 2=(select count(*) from (
    select e.producer from ouf_udp.lot_authority_event e
    left join ouf_udp.lot_control c on c.kind='authority' and c.producer=e.producer and c.event_id=e.event_id
      and c.tenant_id=e.tenant_id and c.source_id=e.source_id and c.bundle_ref=e.bundle_ref and c.authority_seq=e.seq
    left join ouf_udp.lot_v62 v on v.producer=c.producer and v.event_id=c.event_id and v.applies
      and v.body_hash=c.body_hash and v.authority_seq=c.authority_seq and v.authority_version=c.authority_version
      and v.version_id::text=a.capabilities->>'onboardingVersionId'
    where e.tenant_id=a.tenant_id and e.source_id=a.source_id and e.bundle_ref=a.bundle_ref
    group by e.producer having count(*)=max(e.seq) and count(v.event_id)=count(*)
      and max(c.withdrawal_head)<=w.n and bool_and(e.version=a.config_revision and not e.denied)
      and (array_agg(e.effective_at order by e.seq desc))[1]<=clock_timestamp()
      -- After a restored database (connection-init-sql): the decisions taken before then are worth nothing.
      and (array_agg(e.effective_at order by e.seq desc))[1]>=coalesce(
        nullif(current_setting('ouf.permits_not_before',true),'')::timestamptz,'-infinity')
      and (array_agg(e.fresh_until order by e.seq desc))[1]>clock_timestamp()
  ) streams);
