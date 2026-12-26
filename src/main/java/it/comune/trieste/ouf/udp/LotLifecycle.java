package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.ApiObservation.Outcome.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Resolve only bindings touched by a withdrawal, before either graph pass. A row includes all its projections. */
final class LotLifecycle {
  private record Key(String type,String object){}
  private record Event(String handoff,long ordinal,UUID urban,String clock,ApiObservation observation,JsonNode labels){
    boolean deleted(){return "TOMBSTONE".equals(observation.operation());}
  }
  record Decision(String handoff,UUID urban,JsonNode labels,ApiObservation.Outcome outcome,String reason,boolean show){}
  private final Map<Long,Decision> rows=new TreeMap<>();
  private final Map<UUID,JsonNode> retained=new TreeMap<>();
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

  private static final String REVOKED="""
      select c.id from ouf_udp.lot_profile p join ouf_udp.lot_candidate c using(bundle_ref)
      where p.revoked and c.partition_id=:p and c.state='PROMOTED'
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
              when t.candidate_id<>:id and marker.state<>'PROMOTED' then 'UNPUBLISHED_WITHDRAWAL' end as blocked
          from ouf_udp.lot_delivery d
          left join ouf_udp.lot_tombstone t on t.partition_id=:p and t.object_id=d.root_id and t.type_code=d.item->>'typeCode'
          left join ouf_udp.lot_candidate marker on marker.id=t.candidate_id
          left join closed x on x.root_id=d.root_id
          left join revoked r on r.root_id=d.root_id
          where d.candidate_id=:id and d.source_clock is not null and
            (t.object_id is not null or x.root_id is not null or r.root_id is not null or d.payload->>'operation'='TOMBSTONE')
          group by 1,2,3)
        select distinct on (a.type,a.root_id,event_key)
          a.type,a.root_id,a.blocked,d.candidate_id=:id as incoming,d.handoff_id,
          coalesce(e.urban_id,d.urban_id),d.source_clock,d.payload::text,e.labels::text,
          case when d.candidate_id=:id then d.handoff_id end as event_key
        from affected a join ouf_udp.lot_delivery d on d.root_id=a.root_id and d.source_clock is not null
          and d.item->>'typeCode'=a.type
        join ouf_udp.lot_candidate c on c.id=d.candidate_id and c.partition_id=:p
        left join ouf_udp.lot_source_event e on e.candidate_id=d.candidate_id and e.handoff_id=d.handoff_id
        where c.id=:id or (c.state='PROMOTED' and (e.outcome is null or e.outcome not in ('SUPERSEDED','CONFLICT')))
        order by a.type,a.root_id,event_key,
          (c.lot->>'sequenceNo')::bigint desc,(d.payload#>>'{sourceIdentity,sourceRevision}')::bigint desc,d.handoff_id
        """.formatted(CLOSED,REVOKED)).param("p",scope.partition()).param("id",scope.id()).query(rs->{
          var key=new Key(rs.getString(1),rs.getString(2));
          if(rs.getString(3)!=null)closed.put(key,rs.getString(3));
          var payload=read(rs.getString(8));
          var event=new Event(rs.getString(5),LotOccurrence.parse(payload).ordinal(),rs.getObject(6,UUID.class),
              rs.getString(7),ApiObservation.parse(LotIntake.map(payload)),
              rs.getString(9)==null?payload.get("dataAccessLabels"):read(rs.getString(9)));
          if(rs.getBoolean(4))incoming.computeIfAbsent(key,k->new ArrayList<>()).add(event);
          else prior.put(key,event);
        });
    incoming.forEach((key,events)->plan.resolve(prior.get(key),events,closed.get(key)));
    return plan;
  }

  private void resolve(Event previous,List<Event> events,String closed){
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
      retained.put(id,required);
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

  // An undecidable or older change is not a deletion. Only the immediately preceding, still authorized root
  // of this very mapping may survive it. No retained value is used to assemble a new UPSERT.
  private void retain(JdbcClient db,LotIntake.Scope scope,String visible){
    db.sql("""
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,canonical_type,body)
        select :v,o.urban_object_id,o.canonical_type,
          jsonb_set(o.body||coalesce(b.shared,'{}'::jsonb),'{labels}',x.labels::jsonb)
        from unnest(cast(:ids as uuid[]),cast(:labels as text[])) x(id,labels)
        join ouf_udp.lot_partition s on s.id=:p
        join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash and g.partition_id=s.id
        join ouf_udp.lot_candidate c on c.id=g.candidate_id and c.bundle_ref=:ref and c.state='PROMOTED'
        join ouf_udp.lot_object o on o.visible_hash=g.visible_hash and o.urban_object_id=x.id
        left join ouf_udp.lot_build b on b.visible_hash=g.visible_hash
        where not exists(select from ouf_udp.lot_generation_dependency r where r.visible_hash=g.visible_hash
          and not exists(select from ouf_udp.lot_current live where live.visible_hash=r.dependency_hash))
          and not exists(select from ouf_udp.lot_delivery d join ouf_udp.lake_object l on l.lake_object_id=d.raw_id
            where d.candidate_id=c.id and l.state not in ('VERIFIED','COMPACTED'))
        """).param("v",visible).param("p",scope.partition()).param("ref",scope.ref())
        .param("ids",retained.keySet().toArray(UUID[]::new))
        .param("labels",retained.values().stream().map(JsonNode::toString).toArray(String[]::new)).update();
  }
}
