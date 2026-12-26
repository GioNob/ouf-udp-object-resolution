package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.ApiObservation.Outcome.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Resolve only bindings touched by a withdrawal, before either graph pass. A row includes all its projections. */
final class LotLifecycle {
  private record Key(String type,String object){}
  private record Event(String candidate,String handoff,long ordinal,UUID urban,String clock,ApiObservation observation,JsonNode labels){
    boolean deleted(){return "TOMBSTONE".equals(observation.operation());}
  }
  record Decision(String handoff,UUID urban,JsonNode labels,ApiObservation.Outcome outcome,String reason,boolean show){}
  private final Map<Long,Decision> rows=new TreeMap<>();
  /** @param candidate the lot that last described the object: its elements say what belongs to the row */
  private record Kept(UUID urban,JsonNode labels,String candidate,String object){}
  private final List<Kept> retained=new ArrayList<>();
  final String fence;
  private LotLifecycle(String fence){this.fence=fence;}

  // Include approvals even before the conclusion comes back from the owner.
  private static final String CLOSED="""
      select distinct d.root_id from ouf_udp.lot_human_approval u
      join ouf_udp.governance_audit a on a.audit_id=u.decision_ref
      cross join lateral (select * from ouf_udp.lot_delivery d
        where d.handoff_id=u.handoff_id and d.handoff_id like 'api:%' offset 0) d
      join ouf_udp.lot_candidate c on c.id=d.candidate_id
      where c.partition_id=:p and a.action='TERMINAL_DISCARD' and a.outcome='APPROVED'
      """;

  // As in Visibility: only the version visible when it was revoked takes its objects with it. The revocation of a version
  // already replaced stops that version alone. Without a proof of the order, the objects stay closed.
  private static final String REVOKED="""
      select c.id from ouf_udp.lot_profile p join ouf_udp.lot_candidate c using(bundle_ref)
      where p.revoked and c.partition_id=:p and c.state='PROMOTED' and not exists(
        select from ouf_udp.lot_generation own
        join ouf_udp.lot_generation later on later.partition_id=own.partition_id and later.seq>own.seq
        join ouf_udp.lot_candidate next on next.id=later.candidate_id and next.state='PROMOTED' and next.bundle_ref<>c.bundle_ref
        left join ouf_udp.lot_build b on b.visible_hash=later.visible_hash
        where own.candidate_id=c.id and coalesce(b.published_at,later.recorded_at)<(
          select min(k.received_at) from ouf_udp.lot_control k left join ouf_udp.lot_authority_event a using(producer,event_id)
          where k.tenant_id=p.tenant_id and k.source_id=p.source_id and k.bundle_ref=p.bundle_ref
            and (k.kind='withdrawal' or a.denied)))
      """;

  static boolean forbidden(JdbcClient db,LotIntake.Scope key){
    return db.sql("""
        select case when exists(select from ouf_udp.lot_tombstone where partition_id=:p) then
          exists(select from ouf_udp.lot_tombstone t join ouf_udp.lot_delivery d on d.candidate_id=:id
            and d.item->>'typeCode'=t.type_code and d.item->>'sourceObjectId'=t.object_id
            where t.partition_id=:p and d.payload->>'operation'='UPSERT') else false end
        """).param("id",key.id()).param("p",key.partition()).query(Boolean.class).single();
  }

  static String fence(JdbcClient db,LotIntake.Scope key){
    return db.sql("""
        select coalesce((select md5(string_agg(jsonb_build_array(type_code,object_id,seq,candidate_id,handoff_id,origin)::text,
          '' order by type_code,object_id)) from ouf_udp.lot_tombstone where partition_id=:p),'')
          || coalesce((select 'D'||md5(string_agg(to_json(root_id)::text,'' order by root_id)) from (%s) closed),'')
          || coalesce((select 'R'||md5(string_agg(id,'' order by id)) from (%s) revoked),'')
        """.formatted(CLOSED,REVOKED)).param("p",key.partition()).query(String.class).single();
  }

  static LotLifecycle plan(JdbcClient db,LotIntake.Scope scope,boolean csv){
    var plan=new LotLifecycle(fence(db,scope));
    if(csv || plan.fence.isEmpty() && !db.sql("""
        select exists(select from ouf_udp.lot_delivery where candidate_id=:id and source_clock is not null
          and payload->>'operation'='TOMBSTONE')
        """).param("id",scope.id()).query(Boolean.class).single())return plan;
    var incoming=new HashMap<Key,List<Event>>();
    var prior=new HashMap<Key,Event>();
    var closed=new HashMap<Key,String>();
    // The candidate and every published predecessor are immutable. Never take identity or order from an unfinished build.
    db.sql("""
        with closed as materialized (%s),
        revoked as materialized (
          select distinct d.root_id from (%s) r join ouf_udp.lot_delivery d on d.candidate_id=r.id
          where d.source_clock is not null),
        affected as materialized (
          select d.root_id,d.item->>'typeCode' as type,
            case when x.root_id is not null then 'TERMINAL_DISCARD'
              when t.origin='AUTHORITY' or r.root_id is not null then 'REVOKED'
              -- Withdrawn by a lot that was then stopped. Only a later event of the source brings the object back.
              when t.candidate_id<>:id and marker.state<>'PROMOTED' and not exists(
                select from ouf_udp.lot_delivery n join ouf_udp.lot_delivery w on w.candidate_id=t.candidate_id and w.handoff_id=t.handoff_id
                where n.candidate_id=:id and n.root_id=d.root_id and n.source_clock=w.source_clock
                  and n.payload#>>'{apiObservation,epoch}' is not distinct from w.payload#>>'{apiObservation,epoch}'
                  and (n.payload#>>'{sourceIdentity,sourceRevision}')::bigint>(w.payload#>>'{sourceIdentity,sourceRevision}')::bigint)
                then 'UNPUBLISHED_WITHDRAWAL' end as blocked
          from ouf_udp.lot_delivery d
          left join ouf_udp.lot_tombstone t on t.partition_id=:p and t.object_id=d.root_id and t.type_code=d.item->>'typeCode'
          left join ouf_udp.lot_candidate marker on marker.id=t.candidate_id
          left join closed x on x.root_id=d.root_id
          left join revoked r on r.root_id=d.root_id
          where d.candidate_id=:id and d.source_clock is not null and
            (t.object_id is not null or x.root_id is not null or r.root_id is not null or d.payload->>'operation'='TOMBSTONE')
          group by 1,2,3),
        -- First which events, then their contents: an object withdrawn once is looked at in every later lot.
        events as materialized (
          select a.*,d.candidate_id,d.handoff_id from affected a join ouf_udp.lot_delivery d
            on d.candidate_id=:id and d.root_id=a.root_id and d.source_clock is not null and d.item->>'typeCode'=a.type
          union all
          select a.*,last.candidate_id,last.handoff_id from affected a cross join lateral (
            select d.candidate_id,d.handoff_id from ouf_udp.lot_delivery d
            join ouf_udp.lot_candidate c on c.id=d.candidate_id and c.partition_id=:p and c.state='PROMOTED'
            left join ouf_udp.lot_source_event e on e.candidate_id=d.candidate_id and e.handoff_id=d.handoff_id
            where d.root_id=a.root_id and d.source_clock is not null and d.item->>'typeCode'=a.type and d.candidate_id<>:id
              and (e.outcome is null or e.outcome not in ('SUPERSEDED','CONFLICT'))
            order by (c.lot->>'sequenceNo')::bigint desc,(d.payload#>>'{sourceIdentity,sourceRevision}')::bigint desc,d.handoff_id
            limit 1) last)
        select x.type,x.root_id,x.blocked,d.candidate_id=:id,d.handoff_id,
          coalesce(e.urban_id,d.urban_id),d.source_clock,d.payload::text,e.labels::text,d.candidate_id
        from events x join ouf_udp.lot_delivery d on d.candidate_id=x.candidate_id and d.handoff_id=x.handoff_id
        left join ouf_udp.lot_source_event e on e.candidate_id=d.candidate_id and e.handoff_id=d.handoff_id
        """.formatted(CLOSED,REVOKED)).param("p",scope.partition()).param("id",scope.id()).query(rs->{
          var key=new Key(rs.getString(1),rs.getString(2));
          if(rs.getString(3)!=null)closed.put(key,rs.getString(3));
          var payload=read(rs.getString(8));
          var event=new Event(rs.getString(10),rs.getString(5),LotOccurrence.parse(payload).ordinal(),rs.getObject(6,UUID.class),
              rs.getString(7),ApiObservation.parse(LotIntake.map(payload)),
              rs.getString(9)==null?payload.get("dataAccessLabels"):read(rs.getString(9)));
          if(rs.getBoolean(4))incoming.computeIfAbsent(key,k->new ArrayList<>()).add(event);
          else prior.put(key,event);
        });
    incoming.forEach((key,events)->plan.resolve(key,prior.get(key),events,closed.get(key)));
    return plan;
  }

  private void resolve(Key key,Event previous,List<Event> events,String closed){
    // A changedAt-only source supplies its verified microseconds as sourceRevision. Never mix the two clocks.
    events.sort(Comparator.comparingLong((Event e)->e.observation().revision()).thenComparing(Event::handoff));
    var first=previous==null?events.getFirst():previous;
    UUID id=first.urban();
    var labels=new LinkedHashSet<JsonNode>();
    first.labels().forEach(labels::add);
    var revisions=new HashMap<Long,ApiObservation>();
    if(previous!=null)revisions.put(previous.observation().revision(),previous.observation());
    boolean ambiguous=false;
    for(var e:events){
      var obs=e.observation();
      var same=revisions.putIfAbsent(obs.revision(),obs);
      if(!first.clock().equals(e.clock()) || !Objects.equals(first.observation().epoch(),obs.epoch())
          || same!=null && (!same.operation().equals(obs.operation()) || !same.hash().equals(obs.hash())))ambiguous=true;
      e.labels().forEach(labels::add);
    }
    JsonNode required=JSON.valueToTree(labels);
    if(closed==null && previous!=null && !previous.deleted()
        && (ambiguous || events.getLast().observation().revision()<previous.observation().revision()))
      retained.add(new Kept(id,required,previous.candidate(),key.object()));
    Event last=previous;
    for(var e:events){
      ApiObservation.Outcome outcome;
      String reason=null;
      boolean show=false;
      if(closed!=null || ambiguous){
        outcome=CONFLICT;
        reason=closed!=null?closed:"SOURCE_ORDER_UNDECIDABLE";
      }else if(last!=null && e.observation().revision()<last.observation().revision()){
        outcome=SUPERSEDED;
        reason="OLDER_SOURCE_REVISION";
      }else if(e!=events.getLast() && !e.deleted()){
        outcome=SUPERSEDED;
      }else{
        outcome=LotResults.decide(e.observation(),last==null?null:last.observation(),id);
        show=!e.deleted();
        last=e;
      }
      check(rows.put(e.ordinal(),new Decision(e.handoff(),id,required,outcome,reason,show))==null);
    }
  }

  LotGraph.Contribution apply(LotGraph.Contribution c){
    if(rows.isEmpty())return c;
    var position=c.payload().get("lotOccurrence");
    var decision=rows.get(position.get("ordinal").longValue());
    if(decision==null)return c;
    return new LotGraph.Contribution(position.get("step").intValue()==0?decision.urban():c.urban(),c.payload(),c.record(),decision);
  }

  /** Some rows bring no object: who refers to them must not stop. */
  boolean missing(){return rows.values().stream().anyMatch(d->!d.show());}

  String digest(){return rows.isEmpty()?fence:hash(List.of(fence,rows.values()));}

  void publish(JdbcClient db,LotIntake.Scope scope,String visible){
    if(rows.isEmpty())return;
    if(!retained.isEmpty())retain(db,scope,visible);
    var events=rows.values();
    db.sql("""
        insert into ouf_udp.lot_source_event(candidate_id,handoff_id,urban_id,labels,outcome,reason)
        select :id,x.h,x.u::uuid,x.labels::jsonb,x.outcome,x.reason from unnest(cast(:h as text[]),cast(:u as text[]),
          cast(:labels as text[]),cast(:outcome as text[]),cast(:reason as text[])) x(h,u,labels,outcome,reason)
        """).param("id",scope.id()).param("h",events.stream().map(Decision::handoff).toArray(String[]::new))
        .param("u",events.stream().map(e->e.urban().toString()).toArray(String[]::new))
        .param("labels",events.stream().map(e->e.labels().toString()).toArray(String[]::new))
        .param("outcome",events.stream().map(e->e.outcome().name()).toArray(String[]::new))
        .param("reason",events.stream().map(Decision::reason).toArray(String[]::new)).update();
  }

  // An undecidable or older change is not a deletion: the object stays as it was, with those that only its row describes.
  // An object shared by its key is linked if this lot still brings it, never copied: it would appear twice.
  // Only the immediately preceding, still authorized generation of this very mapping may survive.
  private void retain(JdbcClient db,LotIntake.Scope scope,String visible){
    db.sql("""
        with recursive kept as materialized (
          select x.id,x.labels::jsonb as labels,x.candidate,x.object,g.visible_hash as base,p.bundle,coalesce(b.shared,'{}'::jsonb) as shared
          from unnest(cast(:ids as uuid[]),cast(:labels as text[]),cast(:candidates as text[]),cast(:objects as text[])) x(id,labels,candidate,object)
          join ouf_udp.lot_partition s on s.id=:p
          join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash and g.partition_id=s.id
          join ouf_udp.lot_candidate c on c.id=g.candidate_id and c.bundle_ref=:ref and c.state='PROMOTED'
          join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
          left join ouf_udp.lot_build b on b.visible_hash=g.visible_hash
          where exists(select from ouf_udp.lot_object o where o.visible_hash=g.visible_hash and o.urban_object_id=x.id)
            and not exists(select from ouf_udp.lot_generation_dependency r where r.visible_hash=g.visible_hash
              and not exists(select from ouf_udp.lot_current live where live.visible_hash=r.dependency_hash))
            and not exists(select from ouf_udp.lot_delivery d join ouf_udp.lake_object l on l.lake_object_id=d.raw_id
              where d.candidate_id=x.candidate and d.root_id=x.object and l.state not in ('VERIFIED','COMPACTED'))),
        member as materialized (
          select k.id as root,f.urban_object_id as id,not exists(select from jsonb_array_elements(k.bundle->'projections') q
              where q->>'typeCode'=d.item->>'typeCode' and q->>'resolutionStrategy'='CANONICAL_KEY') as own
          from kept k join ouf_udp.lot_delivery d on d.candidate_id=k.candidate and d.root_id=k.object
          join ouf_udp.lot_result f on f.candidate_id=d.candidate_id and f.handoff_id=d.handoff_id
          where f.urban_object_id is not null),
        reached(root,base,id) as (
          select id,base,id from kept
          union
          select r.root,r.base,m.id from reached r
          join ouf_udp.lot_edge e on e.visible_hash=r.base and (e.source_object_id=r.id or e.target_object_id=r.id)
          join member m on m.root=r.root and m.id<>r.id and (m.id=e.source_object_id or m.id=e.target_object_id)
          where m.own or exists(select from ouf_udp.lot_object n where n.visible_hash=:v and n.urban_object_id=m.id)),
        copied as (
          insert into ouf_udp.lot_object(visible_hash,urban_object_id,canonical_type,body)
          select distinct on (o.urban_object_id) :v,o.urban_object_id,o.canonical_type,
            case when o.urban_object_id=k.id then jsonb_set(o.body||k.shared,'{labels}',k.labels) else o.body||k.shared end
          from reached r join kept k on k.id=r.root
          join ouf_udp.lot_object o on o.visible_hash=r.base and o.urban_object_id=r.id
          order by o.urban_object_id,(o.urban_object_id=k.id) desc
          on conflict do nothing)
        insert into ouf_udp.lot_edge(visible_hash,source_object_id,relation_iri,target_object_id)
        select distinct :v,e.source_object_id,e.relation_iri,e.target_object_id
        from reached a join ouf_udp.lot_edge e on e.visible_hash=a.base and e.source_object_id=a.id
        join reached z on z.root=a.root and z.id=e.target_object_id
        where not exists(select from ouf_udp.lot_edge n where n.visible_hash=:v and n.source_object_id=e.source_object_id
          and n.relation_iri=e.relation_iri and n.target_object_id=e.target_object_id)
        """).param("v",visible).param("p",scope.partition()).param("ref",scope.ref())
        .param("ids",retained.stream().map(Kept::urban).toArray(UUID[]::new))
        .param("labels",retained.stream().map(k->k.labels().toString()).toArray(String[]::new))
        .param("candidates",retained.stream().map(Kept::candidate).toArray(String[]::new))
        .param("objects",retained.stream().map(Kept::object).toArray(String[]::new)).update();
  }
}
