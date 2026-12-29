package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.ApiObservation.Outcome.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * What becomes of each object of the version in place when a lot of an interface replaces it. Decided before either graph
 * pass, checked again and written at the publication. A row includes all its projections.
 *
 * <pre>
 * closed by a person, revoked, withdrawn by a stopped lot    not shown
 * in the lot                                                 its new contents, with the same public identity
 * withdrawn by the lot                                       retired, even if another row is held
 * absent, its row is held                                    compatible values only, HELD
 * absent, and nobody can tell whether its row is held        compatible values only, UNCONFIRMED
 * absent, excluded by a rule, or for no reason at all        ceases
 * </pre>
 *
 * Kept: copied into the new version, which is where the next lot finds it. A row that is good again replaces the copy.
 */
final class LotLifecycle {
  private static final org.slf4j.Logger LOG=org.slf4j.LoggerFactory.getLogger(LotLifecycle.class);
  enum Cause {HELD,UNCONFIRMED,ORDER}
  private record Key(String type,String object){}
  private record Event(String candidate,String handoff,long ordinal,UUID urban,String clock,ApiObservation observation,JsonNode labels){
    boolean deleted(){return "TOMBSTONE".equals(observation.operation());}
  }
  record Decision(String handoff,UUID urban,JsonNode labels,ApiObservation.Outcome outcome,String reason,boolean show){}
  private final Map<Long,Decision> rows=new TreeMap<>();
  /** @param labels those to add to the ones it has, null when nothing was said about them */
  private record Kept(UUID urban,String object,Cause cause,JsonNode labels){}
  private final List<Kept> kept=new ArrayList<>();
  /** Null columns mean the same bundle. A change requires positive proof from INSTALL. */
  private record Base(String visible,String candidate,boolean identity,String columns,Set<String> links){}
  private Base base;
  // What the version in place shows, by source identifier. Then the public identity of the rows of this lot.
  private final Map<String,UUID> before=new HashMap<>(),identities=new HashMap<>();
  private long heldRows,otherMapping;
  final String fence;
  private LotLifecycle(String fence){this.fence=fence;}

  /** The rows held by Ingestion, by the hash of their identifier: the names stay in the source. */
  private record Held(JsonNode scope,Set<String> ids,Set<String> excluded,boolean all){
    static Held of(JsonNode event,JdbcClient db,String candidate){
      var held=event.path(LotContract.HELD_ROWS);
      var result=new Held(event.at("/lot/scope"),set(held.path("ids")),set(held.path("excludedIds")),
          held.path("withoutId").asLong()>0 || !held.path("complete").asBoolean(true));
      // The rejected declaration cannot supply the identity. Read the original once per row.
      boolean[] unnamed={false};
      db.sql("""
          select r.record,r.record_hash from (select distinct ordinal from ouf_udp.lot_rejection where candidate_id=:id) q
          join ouf_udp.lot_row r on r.candidate_id=:id and r.ordinal=q.ordinal
          """).withFetchSize(1000).param("id",candidate).query(rs->{
            var object=LotRow.read(rs.getString(1),rs.getString(2)).path("id");
            if(!object.isTextual() || object.asText().isBlank())unnamed[0]=true;
            else result.ids.add(result.id(object.textValue()));
          });
      return unnamed[0]?new Held(result.scope,result.ids,result.excluded,true):result;
    }
    private static Set<String> set(JsonNode list){
      var set=new HashSet<String>();
      list.forEach(id->set.add(id.textValue()));
      return set;
    }
    /** Why an object that the lot does not bring stays, null when it ceases. */
    Cause absent(String object){
      if(!all && ids.isEmpty())return null;
      String id=id(object);
      return excluded.contains(id)?null:ids.contains(id)?Cause.HELD:all?Cause.UNCONFIRMED:null;
    }
    private String id(String object){return hash(List.of(str(scope,"tenant"),str(scope,"sourceId"),str(scope,"typeCode"),object));}
  }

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

  /** In a transaction of the caller. The candidate and the version in place are immutable, hence so is what is read here. */
  static LotLifecycle plan(JdbcClient db,LotIntake.Scope scope,JsonNode event,boolean csv){
    var plan=new LotLifecycle(fence(db,scope));
    if(csv)return plan;
    plan.heldRows=LotOccurrence.heldRows(event);
    var held=Held.of(event,db,scope.id());
    var absent=new ArrayList<String>();
    var repeated=plan.roots(db,scope,event.at("/lot/baseVisibleHash").textValue(),absent);
    plan.changes(db,scope,repeated);
    plan.absent(db,scope,held,absent);
    return plan;
  }

  // What the results of the version in place were, by the lot or by the version that has them: never through lot_result,
  // which would open the results of every lot.
  private static final String RESULT="""
      (select handoff_id,urban_object_id from ouf_udp.lot_final where candidate_id=:base
       union all select handoff_id,urban_object_id from ouf_udp.lot_build_result where visible_hash=:h)
      """;

  /**
   * The rows of this lot beside the objects of the version in place.
   * @param absent filled with the objects that the lot does not bring
   * @return the objects that the lot brings more than once
   */
  private List<String> roots(JdbcClient db,LotIntake.Scope scope,String visible,List<String> absent){
    base=visible==null?null:db.sql("""
        select g.candidate_id,c.bundle_ref=:ref or (m.successor=:ref and m.same_identity),
          case when m.bundle_ref is not null then ouf_udp.model_allowed(m.columns,v.columns)::text end,
          case when m.bundle_ref is not null then ouf_udp.model_allowed(m.links,v.links)::text end
        from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        left join ouf_udp.lot_model m on m.bundle_ref=c.bundle_ref
        left join ouf_udp.publication_visibility_current v on v.partition_id=g.partition_id
        where g.visible_hash=:h and g.partition_id=:p and c.state='PROMOTED'
        """).param("ref",scope.ref()).param("h",visible).param("p",scope.partition())
        .query((rs,i)->{
          var links=new TreeSet<String>();
          if(rs.getString(4)!=null)read(rs.getString(4)).forEach(x->links.add(x.asText()));
          return new Base(visible,rs.getString(1),rs.getBoolean(2),rs.getString(3),links);
        }).optional().orElse(null);
    var repeated=new ArrayList<String>();
    var fresh=new ArrayList<String>();
    LotSets.join(db,()->db.sql("""
        with mine as materialized (
          select root_id,count(*) as times from ouf_udp.lot_eligible_delivery where candidate_id=:id and source_clock is not null group by root_id),
        shown as materialized (
          select d.root_id,f.urban_object_id as urban from ouf_udp.lot_delivery d join %s f using(handoff_id)
          where d.candidate_id=:base and d.source_clock is not null and f.urban_object_id is not null
          union select root_id,urban_object_id from ouf_udp.lot_kept where visible_hash=:h)
        select coalesce(m.root_id,s.root_id),m.times,s.urban from mine m full join shown s using(root_id)
        """.formatted(RESULT)).param("id",scope.id()).param("base",base==null?null:base.candidate(),java.sql.Types.VARCHAR)
        .param("h",base==null?null:base.visible(),java.sql.Types.VARCHAR).query(rs->{
          String object=rs.getString(1);
          long times=rs.getLong(2);
          var urban=rs.getObject(3,UUID.class);
          if(urban!=null)before.put(object,urban);
          if(times==0)absent.add(object);
          else if(urban!=null && base.identity())identities.put(object,urban);
          else fresh.add(object);
          if(times>1)repeated.add(object);
        }));
    // An object that ceased, and comes back, is still itself. The first lot has nothing behind it.
    if(base!=null && base.identity() && !fresh.isEmpty())LotSets.look(db,()->db.sql("""
        select i.root_id,last.urban from unnest(cast(:roots as text[])) i(root_id) cross join lateral (
          select coalesce(e.urban_id,f.urban_object_id,r.urban_object_id) as urban
          from ouf_udp.lot_delivery d join ouf_udp.lot_candidate c on c.id=d.candidate_id and c.partition_id=:p and c.state='PROMOTED'
          join ouf_udp.lot_generation g on g.candidate_id=c.id
          left join ouf_udp.lot_source_event e on e.candidate_id=d.candidate_id and e.handoff_id=d.handoff_id
          left join ouf_udp.lot_final f on f.candidate_id=d.candidate_id and f.handoff_id=d.handoff_id
          left join ouf_udp.lot_build_result r on r.visible_hash=g.visible_hash and r.handoff_id=d.handoff_id
          where d.root_id=i.root_id and d.source_clock is not null
            and not exists(select from ouf_udp.lot_model m where m.bundle_ref=c.bundle_ref and not m.same_identity)
            and coalesce(e.urban_id,f.urban_object_id,r.urban_object_id) is not null
          order by g.seq desc,d.handoff_id limit 1) last
        """).param("roots",fresh.toArray(String[]::new)).param("p",scope.partition())
        .query(rs->{identities.put(rs.getString(1),rs.getObject(2,UUID.class));}));
    return repeated;
  }

  private void absent(JdbcClient db,LotIntake.Scope scope,Held held,List<String> absent){
    var causes=new TreeMap<String,Cause>();
    for(var object:absent){
      var cause=held.absent(object);
      if(cause!=null)causes.put(object,cause);
    }
    // Only withdrawals, decisions of a person and revocations close an object, and all of them are in the fence.
    if(!causes.isEmpty() && !fence.isEmpty())db.sql("""
        select root_id from (%s) closed
        union select d.root_id from (%s) r join ouf_udp.lot_delivery d on d.candidate_id=r.id where d.source_clock is not null
        union select t.object_id from ouf_udp.lot_tombstone t join ouf_udp.lot_candidate marker on marker.id=t.candidate_id
          where t.partition_id=:p and (t.origin='AUTHORITY' or marker.state<>'PROMOTED')
        """.formatted(CLOSED,REVOKED)).param("p",scope.partition()).query(rs->{causes.remove(rs.getString(1));});
    causes.forEach((object,cause)->keep(before.get(object),object,cause,null));
    before.clear();
  }

  private void keep(UUID urban,String object,Cause cause,JsonNode labels){
    if(base.identity())kept.add(new Kept(urban,object,cause,labels));
    else otherMapping++;
  }

  /** The rows touched by a withdrawal or by a decision, and those that come more than once. */
  private void changes(JdbcClient db,LotIntake.Scope scope,List<String> repeated){
    if(fence.isEmpty() && repeated.isEmpty() && !db.sql("""
        select exists(select from ouf_udp.lot_delivery where candidate_id=:id and source_clock is not null
          and payload->>'operation'='TOMBSTONE')
        """).param("id",scope.id()).query(Boolean.class).single())return;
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
                select from ouf_udp.lot_eligible_delivery n join ouf_udp.lot_delivery w on w.candidate_id=t.candidate_id and w.handoff_id=t.handoff_id
                where n.candidate_id=:id and n.root_id=d.root_id and n.source_clock=w.source_clock
                  and n.payload#>>'{apiObservation,epoch}' is not distinct from w.payload#>>'{apiObservation,epoch}'
                  and (n.payload#>>'{sourceIdentity,sourceRevision}')::bigint>(w.payload#>>'{sourceIdentity,sourceRevision}')::bigint)
                then 'UNPUBLISHED_WITHDRAWAL' end as blocked
          from ouf_udp.lot_eligible_delivery d
          left join ouf_udp.lot_tombstone t on t.partition_id=:p and t.object_id=d.root_id and t.type_code=d.item->>'typeCode'
          left join ouf_udp.lot_candidate marker on marker.id=t.candidate_id
          left join closed x on x.root_id=d.root_id
          left join revoked r on r.root_id=d.root_id
          where d.candidate_id=:id and d.source_clock is not null and
            (t.object_id is not null or x.root_id is not null or r.root_id is not null or d.payload->>'operation'='TOMBSTONE'
              or d.root_id=any(:repeated))
          group by 1,2,3),
        -- First which events, then their contents: an object withdrawn once is looked at in every later lot.
        events as materialized (
          select a.*,d.candidate_id,d.handoff_id from affected a join ouf_udp.lot_eligible_delivery d
            on d.candidate_id=:id and d.root_id=a.root_id and d.source_clock is not null and d.item->>'typeCode'=a.type
          union all
          select a.*,last.candidate_id,last.handoff_id from affected a cross join lateral (
            select d.candidate_id,d.handoff_id from ouf_udp.lot_eligible_delivery d
            join ouf_udp.lot_candidate c on c.id=d.candidate_id and c.partition_id=:p and c.state='PROMOTED'
            left join ouf_udp.lot_source_event e on e.candidate_id=d.candidate_id and e.handoff_id=d.handoff_id
            where d.root_id=a.root_id and d.source_clock is not null and d.item->>'typeCode'=a.type and d.candidate_id<>:id
              and not exists(select from ouf_udp.lot_model m where m.bundle_ref=c.bundle_ref and not m.same_identity)
              and (e.outcome is null or e.outcome not in ('SUPERSEDED','CONFLICT'))
            order by (c.lot->>'sequenceNo')::bigint desc,(d.payload#>>'{sourceIdentity,sourceRevision}')::bigint desc,d.handoff_id
            limit 1) last)
        select x.type,x.root_id,x.blocked,d.candidate_id=:id,d.handoff_id,
          coalesce(e.urban_id,f.urban_object_id,d.urban_id),d.source_clock,d.payload::text,e.labels::text,d.candidate_id
        from events x join ouf_udp.lot_delivery d on d.candidate_id=x.candidate_id and d.handoff_id=x.handoff_id
        left join ouf_udp.lot_source_event e on e.candidate_id=d.candidate_id and e.handoff_id=d.handoff_id
        left join ouf_udp.lot_result f on f.candidate_id=d.candidate_id and f.handoff_id=d.handoff_id
        """.formatted(CLOSED,REVOKED)).param("p",scope.partition()).param("id",scope.id())
        .param("repeated",repeated.toArray(String[]::new)).query(rs->{
          var key=new Key(rs.getString(1),rs.getString(2));
          if(rs.getString(3)!=null)closed.put(key,rs.getString(3));
          var payload=read(rs.getString(8));
          var event=new Event(rs.getString(10),rs.getString(5),LotOccurrence.parse(payload).ordinal(),rs.getObject(6,UUID.class),
              rs.getString(7),ApiObservation.parse(LotIntake.map(payload)),
              rs.getString(9)==null?payload.get("dataAccessLabels"):read(rs.getString(9)));
          if(rs.getBoolean(4))incoming.computeIfAbsent(key,k->new ArrayList<>()).add(event);
          else prior.put(key,event);
        });
    incoming.forEach((key,events)->resolve(key,prior.get(key),events,closed.get(key)));
  }

  // A held row has no verified operation or clock. Only actual events participate in ordering (C8).
  private void resolve(Key key,Event previous,List<Event> events,String closed){
    // A changedAt-only source supplies its verified microseconds as sourceRevision. Never mix the two clocks.
    events.sort(Comparator.comparingLong((Event e)->e.observation().revision()).thenComparing(Event::handoff));
    var first=previous==null?events.getFirst():previous;
    UUID id=previous==null?identities.getOrDefault(key.object(),first.urban()):first.urban();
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
    if(closed==null && previous!=null && !previous.deleted() && before.containsKey(key.object())
        && (ambiguous || events.getLast().observation().revision()<previous.observation().revision()))
      keep(before.get(key.object()),key.object(),Cause.ORDER,required);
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
    if(rows.isEmpty() && identities.isEmpty())return c;
    var position=c.payload().get("lotOccurrence");
    boolean root=position.get("step").intValue()==0;
    var decision=rows.get(position.get("ordinal").longValue());
    if(decision!=null)return new LotGraph.Contribution(root?decision.urban():c.urban(),c.payload(),c.record(),decision);
    var known=root?identities.get(c.sourceObject()):null;
    return known==null?c:c.resolved(known);
  }

  /** Some rows bring no object: who refers to them must not stop. */
  boolean carries(){return !kept.isEmpty();}
  boolean missing(){return heldRows>0 || rows.values().stream().anyMatch(d->!d.show());}

  String digest(){
    if(base!=null && base.columns()!=null)return hash(List.of(fence,base,rows.values(),kept,identities));
    return rows.isEmpty() && kept.isEmpty() && identities.isEmpty()?fence:hash(List.of(fence,rows.values(),kept,identities));
  }

  void publish(JdbcClient db,LotIntake.Scope scope,String visible){
    if(!kept.isEmpty())LotSets.join(db,()->keep(db,scope,visible));
    long copied=kept.isEmpty()?0:db.sql("select count(*) from ouf_udp.lot_kept where visible_hash=:v").param("v",visible)
        .query(Long.class).single();
    // Only numbers: an identifier of the source, even as a hash, can name a person.
    if(copied!=kept.size() || otherMapping>0)
      LOG.warn("UDP_LOT_NOT_KEPT lot={} expected={} kept={} otherMapping={}",scope.id(),kept.size(),copied,otherMapping);
    if(rows.isEmpty())return;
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

  /**
   * The links that one row can state: what stands at a step of the mapping, and what it hangs from.
   * @param reference another record of the same source: the row only refers to it, and what it is is said by its own row
   */
  private record Hop(String child,String parent,String iri,boolean forward,boolean reference){}
  private static List<Hop> hops(JdbcClient db,String ref){
    var bundle=read(db.sql("select bundle::text from ouf_udp.lot_profile where bundle_ref=:r").param("r",ref).query(String.class).single());
    var nodes=index(bundle.get("nodes"),"id");
    var types=new HashMap<String,String>();
    for(var p:bundle.get("projections"))types.put(str(p,"node")+":"+p.get("step").intValue(),str(p,"typeCode"));
    var hops=new ArrayList<Hop>();
    nodes.forEach((id,node)->{
      String above=str(node,"parent");
      String parent=types.get(above+":"+(nodes.containsKey(above)?nodes.get(above).get("path").size():0));
      int step=0;
      for(var hop:node.get("path")){
        String child=types.get(id+":"+ ++step);
        hops.add(new Hop(child,parent,str(hop,"propertyIri"),"FORWARD".equals(str(hop,"direction")),hop.has("recordGroup")));
        parent=child;
      }
    });
    return hops;
  }

  // Only the links that the row itself states: another row may have linked the same two objects, and have changed since.
  private static final String STATED="""
      hop as materialized (
        select * from unnest(cast(:child as text[]),cast(:parent as text[]),cast(:iri as text[]),cast(:forward as boolean[]))
          x(child,parent,iri,forward)),
      stated as (
        select distinct w.id from ways w join hop on hop.iri=w.iri and hop.forward=w.forward
        join ouf_udp.lot_kept_object c on c.visible_hash=:v and c.urban_object_id=w.child and c.type_code=hop.child
        join ouf_udp.lot_kept_object p on p.visible_hash=:v and p.urban_object_id=w.parent and p.type_code=hop.parent and p.root=c.root)
      """;

  // The object stays as it was, with those that its row describes: the ones shared by a key too, unless this lot brings them.
  // Everything comes from the version in place. The links towards the rest of the lot come back with the row.
  // Not when the original of the row can no longer be read, nor on a version that depends on another already replaced.
  private void keep(JdbcClient db,LotIntake.Scope scope,String visible){
    var hops=hops(db,scope.ref());
    if(base.columns()!=null)hops.removeIf(hop->!base.links().contains(hop.iri()));
    java.util.function.UnaryOperator<JdbcClient.StatementSpec> versions=q->q.param("v",visible).param("h",base.visible());
    java.util.function.UnaryOperator<JdbcClient.StatementSpec> links=q->versions.apply(q)
        .param("child",hops.stream().map(Hop::child).toArray(String[]::new)).param("parent",hops.stream().map(Hop::parent).toArray(String[]::new))
        .param("iri",hops.stream().map(Hop::iri).toArray(String[]::new)).param("forward",hops.stream().map(Hop::forward).toArray(Boolean[]::new));
    String[] ids=kept.stream().map(k->k.urban().toString()).toArray(String[]::new);
    versions.apply(db.sql("""
        with wanted as materialized (
          select x.id::uuid as id,x.object,x.cause,k.candidate_id,k.since_candidate,k.since
          from unnest(cast(:ids as text[]),cast(:objects as text[]),cast(:causes as text[])) x(id,object,cause)
          left join ouf_udp.lot_kept k on k.visible_hash=:h and k.root_id=x.object
          where not exists(select from ouf_udp.lot_generation_dependency r where r.visible_hash=:h
            and not exists(select from ouf_udp.lot_current live where live.visible_hash=r.dependency_hash))),
        member as materialized (
          select w.id as root,f.urban_object_id as id,d.item->>'typeCode' as type,d.item->>'typeCode'=any(:references) as reference,d.raw_id
          from wanted w join ouf_udp.lot_delivery d on d.candidate_id=:base and d.root_id=w.object
          join %s f using(handoff_id) where w.candidate_id is null and f.urban_object_id is not null
          union
          select m.root,m.urban_object_id,m.type_code,m.reference,m.raw_id from wanted w
          join ouf_udp.lot_kept_object m on m.visible_hash=:h and m.root=w.id),
        good as materialized (
          select w.* from wanted w join ouf_udp.lot_model_object o on o.visible_hash=:h and o.urban_object_id=w.id
          -- Actual contradictory events can disprove a provisional withdrawal. A held row alone never can.
          where (w.cause='ORDER' or not ouf_udp.hidden(:h,w.id))
            and w.id not in (select m.root from member m where exists(select from ouf_udp.lake_object l
            where l.lake_object_id=m.raw_id and l.state not in ('VERIFIED','COMPACTED') offset 0))),
        described as (
          insert into ouf_udp.lot_kept_object(visible_hash,root,urban_object_id,type_code,reference,raw_id)
          select :v,m.root,m.id,m.type,m.reference,m.raw_id from member m join good g on g.id=m.root
          where m.id=m.root or (:children and (g.cause='ORDER' or not ouf_udp.hidden(:h,m.id))
            and (m.reference or exists(select from ouf_udp.lot_model_object child
              where child.visible_hash=:h and child.urban_object_id=m.id))))
        insert into ouf_udp.lot_kept(visible_hash,root_id,urban_object_id,candidate_id,cause,since_candidate,since)
        select :v,object,id,coalesce(candidate_id,:base),cause,coalesce(since_candidate,:id),coalesce(since,transaction_timestamp()) from good
        """.formatted(RESULT))).param("ids",ids).param("objects",kept.stream().map(Kept::object).toArray(String[]::new))
        .param("causes",kept.stream().map(k->k.cause().name()).toArray(String[]::new))
        .param("references",hops.stream().filter(Hop::reference).map(Hop::child).toArray(String[]::new))
        .param("children",base.columns()==null || !base.links().isEmpty())
        .param("base",base.candidate()).param("id",scope.id()).update();
    versions.apply(db.sql("""
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,canonical_type,body)
        select :v,o.urban_object_id,o.canonical_type,
          ouf_udp.retained_body(o.body||coalesce((select shared from ouf_udp.lot_build where visible_hash=:h),'{}'),cast(:cols as jsonb))
          ||jsonb_build_object('lastValidAt',coalesce(o.body->>'lastValidAt',d.payload->>'acquiredAt'))
          ||case when x.labels is null then '{}' else jsonb_build_object('labels',x.labels::jsonb) end
        from (select distinct urban_object_id as id from ouf_udp.lot_kept_object where visible_hash=:v and not reference) m
        join ouf_udp.lot_object o on o.visible_hash=:h and o.urban_object_id=m.id
        join ouf_udp.lot_delivery d on d.handoff_id=o.body->>'handoffId' and d.handoff_id like 'api:%'
        left join unnest(cast(:ids as text[]),cast(:labels as text[])) x(id,labels) on x.id::uuid=m.id
        on conflict do nothing
        """)).param("cols",base.columns(),java.sql.Types.VARCHAR)
        .param("ids",ids).param("labels",kept.stream().map(k->k.labels()==null?null:k.labels().toString()).toArray(String[]::new)).update();
    links.apply(db.sql("""
        with old as materialized (
          select row_number() over () as id,source_object_id as source,relation_iri as iri,target_object_id as target
          from ouf_udp.lot_edge where visible_hash=:h),
        ways as (select id,iri,true as forward,source as parent,target as child from old
          union all select id,iri,false,target,source from old),
        %s
        insert into ouf_udp.lot_edge(visible_hash,source_object_id,relation_iri,target_object_id)
        select :v,e.source,e.iri,e.target from old e join stated using(id)
        join ouf_udp.lot_object x on x.visible_hash=:v and x.urban_object_id=e.source
        join ouf_udp.lot_object y on y.visible_hash=:v and y.urban_object_id=e.target
        left join ouf_udp.lot_edge n on n.visible_hash=:v and n.source_object_id=e.source
          and n.relation_iri=e.iri and n.target_object_id=e.target
        where n.visible_hash is null
        """.formatted(STATED))).update();
    links.apply(db.sql("""
        with old as materialized (
          select md5(edge::text||requires::text)::uuid as id,edge,requires,(edge->>0)::uuid as source,edge->>1 as iri,(edge->>2)::uuid as target
          from ouf_udp.lot_waiting_edge where visible_hash=:h and source_hash is null and target_hash is null),
        ways as (select id,iri,true as forward,source as parent,target as child from old
          union all select id,iri,false,target,source from old),
        %s
        insert into ouf_udp.lot_suspended_edge(visible_hash,id,edge,requires)
        select :v,e.id,e.edge,e.requires from old e join stated using(id)
        join ouf_udp.lot_object x on x.visible_hash=:v and x.urban_object_id=e.source
        join ouf_udp.lot_object y on y.visible_hash=:v and y.urban_object_id=e.target
        on conflict do nothing
        """.formatted(STATED))).update();
    // Cross-bundle lookup keys are not evidence of an equivalent binding.
    if(base.columns()==null)versions.apply(db.sql("""
        insert into ouf_udp.lot_open_link(visible_hash,origin,relation_iri,direction,key_hash,link_hash)
        select :v,l.origin,l.relation_iri,l.direction,l.key_hash,l.link_hash from ouf_udp.lot_open_link l
        where l.visible_hash=:h and l.plan is null and l.origin in (
          select urban_object_id from ouf_udp.lot_kept_object where visible_hash=:v and not reference)
        on conflict do nothing
        """)).update();
    if(base.columns()==null)versions.apply(db.sql("""
        insert into ouf_udp.lot_stable_key(visible_hash,key_digest,binding,urban_object_id)
        select :v,k.key_digest,k.binding,k.urban_object_id from ouf_udp.lot_known_key k
        left join ouf_udp.lot_known_key n on n.visible_hash=:v and n.key_digest=k.key_digest
        where k.visible_hash=:h and n.visible_hash is null and k.urban_object_id in (
          select urban_object_id from ouf_udp.lot_kept_object where visible_hash=:v and not reference)
        on conflict do nothing
        """)).update();
    // A value found after the publication is not in the object: it stays beside it, with the proof of who found it.
    versions.apply(db.sql("""
        insert into ouf_udp.codelist_projection(visible_hash,urban_object_id,effect_key,decision_id,target_ref,iri,concept,published_at)
        select :v,p.urban_object_id,p.effect_key,p.decision_id,p.target_ref,p.iri,p.concept,p.published_at
        from ouf_udp.codelist_projection p
        join ouf_udp.lot_object o on o.visible_hash=:h and o.urban_object_id=p.urban_object_id
        join ouf_udp.lot_object n on n.visible_hash=:v and n.urban_object_id=p.urban_object_id and n.body->'handoffId'=o.body->'handoffId'
        where p.visible_hash=:h and (cast(:cols as jsonb) is null or jsonb_exists(cast(:cols as jsonb),p.iri))
          and p.urban_object_id in (
          select urban_object_id from ouf_udp.lot_kept_object where visible_hash=:v and not reference)
        order by p.position on conflict do nothing
        """)).param("cols",base.columns(),java.sql.Types.VARCHAR).update();
  }
}
