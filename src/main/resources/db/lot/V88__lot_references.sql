-- Owner inputs, never a serving API. List identifiers are LotIntake.Scope.partition
-- (tenant, source, type code, partition key). The owner supplies a new revision for
-- a changed intent. A rule keeps its id across changes of provenance.
set local lock_timeout='30s';
create table ouf_udp.lot_reference_definition (
  tenant_id text not null,
  kind text not null check (kind in ('tipo','regola')),
  name text not null,
  version bigint not null check(version>0),
  definition jsonb not null check(jsonb_typeof(definition)='object'),
  decision_ref text not null check(length(decision_ref)>0),
  primary key(tenant_id,kind,name,version),
  check (case when kind='tipo' then
      (definition->>'tipo' is not null and jsonb_typeof(definition->'chiavi')='object')
    else (definition->>'da' is not null and definition#>>'{a,elenco}' is not null
      and definition->>'provenienza' in ('ouf','ontopia')
      and jsonb_typeof(definition->'attiva')='boolean') end is true)
);
create trigger lot_reference_definition_immutable before update or delete on ouf_udp.lot_reference_definition
  for each row execute function ouf_udp.reject_append_only_mutation();

-- A rejection has neither destination field. The whole original tuple, including
-- whitespace and JSON types, is checked in addition to the indexed digest.
create table ouf_udp.lot_reference_decision (
  tenant_id text not null, rule_id text not null, origin_list text not null, origin uuid not null,
  original jsonb not null check(jsonb_typeof(original)='array'),
  fingerprint text generated always as (md5(original::text)) stored,
  version bigint not null check(version>0),
  target_list text, target uuid,
  actor text not null check(length(actor)>0), decision_ref text not null check(length(decision_ref)>0),
  check ((target_list is null)=(target is null)),
  primary key(tenant_id,rule_id,origin_list,origin,fingerprint,version)
);
create index lot_reference_selected on ouf_udp.lot_reference_decision(tenant_id,rule_id,target_list,target);
create trigger lot_reference_decision_immutable before update or delete on ouf_udp.lot_reference_decision
  for each row execute function ouf_udp.reject_append_only_mutation();

create view ouf_udp.lot_reference_wanted as
with latest as (
  select distinct on (tenant_id,kind,name) * from ouf_udp.lot_reference_definition
  order by tenant_id,kind,name,version desc
)
select r.tenant_id,r.name rule_id,
  jsonb_build_object('tenant',r.tenant_id,'id',r.name,'version',r.version,'rule',r.definition,
    'declaration',t.definition,'typeVersion',t.version) spec
from latest r left join latest t on t.kind='tipo' and t.tenant_id=r.tenant_id and t.name=r.definition#>>'{a,elenco}'
where r.kind='regola';

-- Only a change of definition needs an extra cursor. Publications, including
-- grouped files, keep using lot_candidate, lot_build_part and their fences.
create table ouf_udp.lot_reference_install (
  tenant_id text not null, rule_id text not null, active jsonb, pending jsonb,
  versions jsonb, last_list text, last_object uuid,
  fence bigint not null default 0,
  attempts integer not null default 0, retry_since timestamptz, issue_opened timestamptz,
  reason text, held boolean not null default false, due timestamptz not null default clock_timestamp(),
  primary key(tenant_id,rule_id)
);
create index lot_reference_due on ouf_udp.lot_reference_install(due) where pending is not null and not held;

-- Two postings of one inverted index, not another relationship store. Never
-- insert a cross-file dependency into lot_generation_dependency: a missing
-- target must leave the citing file readable. Original lot links have no plan.
alter table ouf_udp.lot_open_link
  add column plan text,
  add column offered boolean,
  add column original jsonb,
  add column canonical jsonb,
  add check (plan is null or (offered is not null and
    case when offered then canonical is not null else original is not null end));
create index lot_reference_by_object on ouf_udp.lot_open_link(visible_hash,plan,offered,origin)
  where plan is not null;
create index lot_reference_by_key on ouf_udp.lot_open_link(visible_hash,plan,offered,key_hash)
  where plan is not null;
