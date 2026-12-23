-- Doubtful values decided by a person (D-185, D-189, D-190). Empty and unused until the service enables the queue.
-- One sequence orders loads, questions and decisions. All are written under the source lock.
create sequence ouf_udp.codelist_position;

-- Identity of the source row, stable across loads. Rows saved before this version have none and are asked again.
alter table ouf_udp.codelist_property_state add column row_key text, add column position bigint;
alter table ouf_udp.codelist_property_state alter column position set default nextval('ouf_udp.codelist_position');
create index codelist_same_row on ouf_udp.codelist_property_state(row_key,iri,position) where row_key is not null;

create table ouf_udp.codelist_decision (
  id uuid primary key default gen_random_uuid(), doubt_id uuid not null references ouf_udp.codelist_pending,
  position bigint not null unique default nextval('ouf_udp.codelist_position'),
  -- Null means none of the entries offered.
  iri text, row_count bigint not null check(row_count>0),
  tenant_id text not null, source_id text not null, actor_subject text not null,
  authorization_decision_ref text not null, correlation_id text not null,
  list_id uuid not null, page bigint not null, decided_at timestamptz not null default clock_timestamp()
);
create index codelist_decision_doubt on ouf_udp.codelist_decision(doubt_id,position);
create trigger codelist_decision_history before update or delete on ouf_udp.codelist_decision
  for each row execute function ouf_udp.reject_append_only_mutation();
-- A row exists only while links are still to be added.
create table ouf_udp.codelist_decision_work (
  decision_id uuid primary key references ouf_udp.codelist_decision,
  due timestamptz not null default clock_timestamp()
);
create index codelist_decision_due on ouf_udp.codelist_decision_work(due);

alter table ouf_udp.codelist_pending_occurrence
  add column asked bigint, add column closed bigint,
  add column decision_id uuid references ouf_udp.codelist_decision, add column apply_after timestamptz;
create index codelist_pending_group on ouf_udp.codelist_pending_occurrence(pending_id) where pending_id is not null;
create index codelist_pending_asking on ouf_udp.codelist_pending_occurrence(pending_id) where pending_id is not null and status='OPEN';
create function ouf_udp.track_codelist_question() returns trigger language plpgsql as $$
begin
  if new.status='OPEN' and new.pending_id is not null then
    if tg_op='INSERT' or old.status<>'OPEN' or old.pending_id is distinct from new.pending_id
        or old.property_id<>new.property_id then
      new.asked := nextval('ouf_udp.codelist_position');
      new.closed := null;
      new.decision_id := null;
      new.apply_after := null;
    end if;
  elsif tg_op='UPDATE' and old.status='OPEN' and old.pending_id is not null then
    new.closed := nextval('ouf_udp.codelist_position');
  end if;
  return new;
end $$;
create trigger codelist_question_order before insert or update on ouf_udp.codelist_pending_occurrence
  for each row execute function ouf_udp.track_codelist_question();

-- A decision answers the rows that were asking at that moment, or the same row kept by a later load.
create view ouf_udp.codelist_answer as
select o.id occurrence_id,coalesce(o.decision_id,(
  select d.id from ouf_udp.codelist_decision d where d.doubt_id=o.pending_id
    and d.position>coalesce(o.asked,0) and (o.closed is null or d.position<o.closed)
  order by d.position limit 1)) decision_id
from ouf_udp.codelist_pending_occurrence o where o.pending_id is not null;

alter table ouf_udp.codelist_projection alter column effect_key drop not null,
  add column decision_id uuid references ouf_udp.codelist_decision,
  add column target_ref text references ouf_udp.lot_profile,
  add constraint codelist_projection_origin check((effect_key is null)=(decision_id is not null)
    and (decision_id is null)=(target_ref is null)),
  add constraint codelist_projection_decision unique(decision_id,visible_hash,urban_object_id,iri);
create or replace view ouf_udp.codelist_authorized_projection with (security_barrier=true) as
select p.revision_id,p.visible_hash,p.urban_object_id,p.effect_key,p.iri,p.concept,p.position,p.published_at,
       coalesce(p.published_at,e.created_at) effective_at,a.bundle_ref target_ref,p.decision_id
from ouf_udp.codelist_projection p left join ouf_udp.codelist_recovery_effect e using(effect_key)
left join ouf_udp.codelist_recovery_operation r using(effect_key)
join ouf_udp.lot_authorized a on a.bundle_ref=coalesce(r.target_ref,p.target_ref);

-- Live rows of every doubt: still asking, answered, or linked by a decision. No row means no longer current.
-- Authority is one hashed set for the whole scan, never a join: its size is unknown to the planner.
create view ouf_udp.codelist_question with (security_barrier=true) as
select o.id occurrence_id,o.pending_id doubt_id,o.status,o.version,o.opened_at,o.checked_hash,o.apply_after,o.reason,
       a.decision_id,o.status='OPEN' and a.decision_id is null asking,
       s.tenant_id,s.source_id,s.unit_ref,s.bundle_ref,s.visible_hash,s.urban_id,s.handoff_id,s.source_revision,
       s.field,s.iri,s.context,coalesce(o.latest_proof,s.proof) proof
from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
join ouf_udp.codelist_answer a on a.occurrence_id=o.id
where o.pending_id is not null and o.question_version=2
  and (o.status='OPEN' or (o.status='RESOLVED' and o.decision_id is not null))
  -- The reasons that only a doubt can have. Reading the class from every stored proof costs most of a scan.
  and o.reason in ('OUTSIDE_CONTEXT','HOMONYM','PARTIAL','MULTIPLE','WEAK','DAMAGED_NEGATION','CLOSE_RIVAL','CONFLICTING_EVIDENCE')
  and (s.visible_hash in (select visible_hash from ouf_udp.lot_current)
    or (s.visible_hash is null and s.bundle_ref in (select bundle_ref from ouf_udp.lot_authorized)
      and exists(select from ouf_udp.api_source_object u
        where u.tenant_id=s.tenant_id and u.source_id=s.source_id and u.urban_object_id=s.urban_id
        and u.current_handoff=s.handoff_id and u.state='ACTIVE' and u.last_revision::text=s.source_revision)));
-- The columns shown together, each with its label. A column without a label is readable by nobody.
create view ouf_udp.codelist_question_access with (security_barrier=true) as
select p.bundle_ref,leaf.value->>'field' field,leaf.value#>>'{target,propertyIri}' iri,(
    select jsonb_agg(distinct jsonb_build_array(coalesce(seen.value#>>'{target,propertyIri}',leaf.value#>>'{target,propertyIri}'),
      seen.value->>'dataAccessLabel'))
    from (select leaf.value->>'field' name union
          select r->>'field' from jsonb_array_elements(leaf.value#>'{codelist,rule,routes}') r) shown
    left join lateral (select value from jsonb_array_elements(p.bundle->'include') where value->>'field'=shown.name) seen on true) access
from ouf_udp.lot_authorized p cross join lateral jsonb_array_elements(p.bundle->'include') leaf
where leaf.value#>>'{codelist,contract}'='ouf.codelist.rule.v3';

-- A list is a photograph for one person. Only references: values are read again, and authorized again, for every page.
create table ouf_udp.codelist_doubt_list (
  id uuid primary key default gen_random_uuid(), tenant_id text not null, subject text not null,
  size bigint not null, created_at timestamptz not null default clock_timestamp()
);
create index codelist_doubt_person on ouf_udp.codelist_doubt_list(tenant_id,subject,created_at);
create table ouf_udp.codelist_doubt_item (
  list_id uuid not null references ouf_udp.codelist_doubt_list on delete cascade, position bigint not null,
  doubt_id uuid not null references ouf_udp.codelist_pending,
  primary key(list_id,position), unique(list_id,doubt_id)
);
create table ouf_udp.codelist_doubt_page (
  list_id uuid not null references ouf_udp.codelist_doubt_list on delete cascade, page bigint not null,
  approved_at timestamptz not null default clock_timestamp(), primary key(list_id,page)
);
create table ouf_udp.codelist_doubt_command (
  tenant_id text not null, subject text not null, command_key uuid not null, body_hash text not null,
  response jsonb not null, created_at timestamptz not null default clock_timestamp(),
  primary key(tenant_id,subject,command_key)
);
create trigger codelist_doubt_command_history before update or delete on ouf_udp.codelist_doubt_command
  for each row execute function ouf_udp.reject_append_only_mutation();
-- The last day each person was told that something waits. The new day replaces the previous one.
create table ouf_udp.codelist_doubt_notice (
  tenant_id text not null, subject text not null, day date not null, primary key(tenant_id,subject)
);
