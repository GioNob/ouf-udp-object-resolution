package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import java.util.function.*;
import java.util.stream.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** A row of an interface that is held is not a row that disappeared: its object stays as it was (contract of task 620). */
class LotHeldRowsTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  LotBulkPromotionTest lots;
  LotRuntimeTest runtime;
  private ObjectNode mapping;

  @BeforeEach void setup() throws Exception {
    lots=new LotBulkPromotionTest();
    beans.autowireBean(lots);
    lots.setup();
    runtime=lots.runtime;
    mapping=BUNDLE.deepCopy();
  }

  // --- The lots ---

  /** @param body null for a deletion */
  record Row(String id,int revision,String body){}
  /** The object as it is at a revision, with an office of its own unless another one is given: its code, its name, the name of the row. */
  static Row row(String id,int revision){return row(id,revision,"office of "+id);}
  static Row row(String id,int revision,String office){return new Row(id,revision,office);}
  static Row gone(String id,int revision){return new Row(id,revision,null);}

  /** What Ingestion says of the rows it held. */
  record Held(int rows,int withoutId,boolean complete,List<String> ids,List<String> excluded){
    static final Held NONE=new Held(0,0,true,List.of(),List.of());
    static Held of(String... ids){return new Held(ids.length,0,true,List.of(ids),List.of());}
    static Held unnamed(String... excluded){return new Held(1,1,true,List.of(),List.of(excluded));}
    ObjectNode json(){
      var held=JSON.createObjectNode().put("contract","ouf.held-rows.v1").put("rows",rows).put("withoutId",withoutId).put("complete",complete);
      ids.stream().map(LotHeldRowsTest::print).sorted().forEach(held.putArray("ids")::add);
      excluded.stream().map(LotHeldRowsTest::print).sorted().forEach(held.putArray("excludedIds")::add);
      return held;
    }
  }
  private static String print(String id){
    return hash(List.of(TENANT,SOURCE,str(BUNDLE.get("scope"),"typeCode"),id));
  }

  record Lot(ObjectNode outcome,List<ObjectNode> deliveries){}

  Lot lot(int sequence,Held held,Row... rows){
    var outcome=lots.sequence(sequence);
    ((ObjectNode)outcome.get("lot")).set("bundleHash",mapping.get("bundleHash"));
    ((ObjectNode)outcome.get("lot")).set("scope",mapping.get("scope"));
    outcome.put("rows",rows.length+held.rows()).put("represented",rows.length);
    var excluded=outcome.putArray("excluded");
    if(held.rows()>0)excluded.addObject().put("reason","QUARANTINE_SCHEMA").put("count",held.rows());
    outcome.set("heldRows",held.json());
    outcome.putArray("anomalies");
    outcome.putArray("reviews");
    var values=new ArrayList<ObjectNode>();
    var deliveries=new ArrayList<ObjectNode>();
    var templates=runtime.deliveries(outcome);
    for(int n=0;n<rows.length;n++){
      var row=rows[n];
      var original=JSON.createObjectNode().put("id",row.id()).put("op",row.body()==null?"DELETE":"UPSERT")
          .put("changedAt",Instant.parse("2026-01-02T00:00:00Z").plusSeconds(86400L*row.revision()).toString()).put("revision",row.revision());
      if(row.body()!=null){
        var office=row.body().split("\\|");
        var record=JSON.createObjectNode().put("sigla",office.length>2?office[2]:row.id()+" at "+row.revision()).put("tono","B").put("codice",office[0])
            .put("nome",office.length>1?office[1]:"Name of "+office[0]);
        original.set("properties",record);
        values.add(record);
      }
      for(var template:templates){
        var at=template.at("/payload/lotOccurrence");
        if(at.get("ordinal").asInt()!=0 || row.body()==null && at.get("step").asInt()!=0)continue;
        deliveries.add(delivery(template.deepCopy(),outcome,original,n));
      }
    }
    for(var metric:outcome.get("measures")){
      var buckets=new TreeMap<String,Integer>();
      for(var record:values)buckets.merge(hash(record.at(str(metric,"field"))),1,Integer::sum);
      var measured=((ObjectNode)metric).put("observations",values.size()).put("missing",0).put("distinct",buckets.size());
      var distribution=measured.putArray("distribution");
      buckets.forEach((bucket,count)->distribution.addObject().put("bucketHash",bucket).put("count",count));
      ((ObjectNode)metric.get("coverage")).put("matched",buckets.size()).put("unmatched",0).put("ambiguous",0)
          .put("matchedRows",values.size()).put("unmatchedRows",0).put("ambiguousRows",0);
    }
    return new Lot(outcome,deliveries);
  }

  private ObjectNode delivery(ObjectNode message,ObjectNode outcome,ObjectNode original,int ordinal){
    var payload=(ObjectNode)message.get("payload");
    var item=(ObjectNode)message.get("item");
    boolean deletion=!original.has("properties");
    ((ObjectNode)payload.get("lotOccurrence")).put("ordinal",ordinal);
    var at=LotOccurrence.parse(payload);
    var identity=(ObjectNode)payload.get("sourceIdentity");
    identity.put("sourceObjectId",at.step()==0?str(original,"id"):at.key(at.row(outcome.get("lot"),mapping)))
        .put("sourceRevision",original.get("revision").asText()).put("observedAt",str(original,"changedAt"));
    String lineage=UUID.randomUUID().toString();
    var raw=runtime.lake.store(original.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),TENANT,SOURCE,str(identity,"typeCode"),
        "RAW","application/json","AUDIT","OPEN",OffsetDateTime.now().plusDays(365),lineage);
    ((ObjectNode)payload.get("apiObservation")).put("itemSha256",ApiObservation.itemHash(original));
    ((ObjectNode)payload.get("contractRefs")).set("bundleRef",mapping.at("/scope/bundleRef"));
    if(deletion)payload.put("operation","TOMBSTONE").remove("canonicalPayload");
    else{
      var projection=index(mapping.get("projections"),"typeCode").get(str(identity,"typeCode"));
      var values=JSON.createObjectNode();
      for(var leaf:mapping.get("include"))if(leaf.at("/target/node").equals(projection.get("node"))){
        var value=original.get("properties").at(str(leaf,"field"));
        values.set(str(leaf.get("target"),"propertyIri"),"VALUE_MAP_V2".equals(str(leaf,"reader"))
            ?mapping.at("/valueMaps/0/definition/entries/0/concept"):value);
      }
      payload.set("canonicalPayload",values);
      payload.put("contentHash",hash(values));
      ((ObjectNode)payload.get("changeRepresentation")).put("canonicalContentHash",hash(values));
    }
    String handoff="api:"+hash(List.of(str(outcome.at("/lot"),"lotId"),str(identity,"sourceObjectId"),ordinal,at.step())).substring(7);
    payload.put("lineageId",lineage).put("handoffId",handoff).put("rawObjectRef","lake://"+raw.id()).put("acquiredAt",str(original,"changedAt"));
    item.put("lineageId",lineage).put("handoffId",handoff).put("payloadHash",hash(payload)).set("sourceObjectId",identity.get("sourceObjectId"));
    return message;
  }

  Lot publish(int sequence,boolean grouped,Held held,Row... rows) throws Exception {
    var lot=lot(sequence,held,rows);
    lots.load(lot.outcome(),lot.deliveries(),grouped);
    assertThat(db.sql("select held_rows from ouf_udp.lot_generation where visible_hash=:h").param("h",lots.current())
        .query(Integer.class).single()).isEqualTo(held.rows());
    return lot;
  }
  void first(boolean grouped) throws Exception {publish(1,grouped,Held.NONE,row("A-1",1),row("A-2",1),row("A-3",1));}

  /** Another way of describing the offices, installed in place of the first one. */
  void mapping(Consumer<ObjectNode> change){
    String before=str(mapping,"bundleHash");
    change.accept(mapping);
    mapping.put("bundleHash",unsigned(mapping,"bundleHash"));
    runtime.contract.verifyStoredMapping(mapping);
    org.mockito.Mockito.doReturn(runtime.owner.lotPublication(BUNDLE)).when(runtime.owner).lotPublication(mapping);
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("update ouf_udp.lot_profile set bundle=cast(:b as jsonb)").param("b",mapping.toString()).update();
      assertThat(db.sql("update ouf_udp.lot_attestation set bundle_hash=:h where bundle_hash=:old").param("h",str(mapping,"bundleHash"))
          .param("old",before).update()).isPositive();
    });
  }
  /** The offices have a key. @param across whether it holds from one lot to the next */
  void offices(boolean across){
    mapping(b->{
      var hop=(ObjectNode)b.at("/nodes/0/path/0");
      hop.putArray("key").add("/codice");
      if(across)hop.put("identityScope","offices");
      ((ObjectNode)b.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    });
  }

  /** An office is another record, named by its code. */
  void records(){
    mapping(b->{
      var hop=(ObjectNode)b.at("/nodes/0/path/0");
      hop.put("recordGroup","all").put("classIri",str(b.get("roots"),"record")).putArray("key").add("/codice");
      ((ObjectNode)b.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION")
          .put("classIri",str(b.get("roots"),"record"));
      ((ObjectNode)b.at("/include/2/target")).put("node","record");
      // What a row says of the one it names must be what that one says of itself.
      ((ObjectNode)b.at("/include/3/target")).set("propertyIri",b.at("/include/0/target/propertyIri"));
    });
  }

  // --- What is visible ---

  /** @param office its links, each with what it links to */
  record Seen(UUID id,String body,List<String> office){}
  Map<String,Seen> visible(){
    var out=new TreeMap<String,Seen>();
    db.sql("""
        select coalesce(d.root_id,k.root_id) code,o.urban_object_id id,(o.body-'columnAccess'-'datatypes'-'lastValidAt')::text body,(
          select coalesce(array_agg(e.relation_iri||' '||e.target_object_id||' '||(t.body->'properties')::text order by e.target_object_id),'{}')
          from ouf_udp.lot_edge e join ouf_udp.lot_object t on t.visible_hash=e.visible_hash and t.urban_object_id=e.target_object_id
          where e.visible_hash=o.visible_hash and e.source_object_id=o.urban_object_id) links
        from ouf_udp.lot_visible_object o join ouf_udp.lot_generation g on g.visible_hash=o.visible_hash
        left join (ouf_udp.lot_result f join ouf_udp.lot_delivery d on d.candidate_id=f.candidate_id and d.handoff_id=f.handoff_id
          and d.source_clock is not null) on f.candidate_id=g.candidate_id and f.urban_object_id=o.urban_object_id
        left join ouf_udp.lot_kept k on k.visible_hash=o.visible_hash and k.urban_object_id=o.urban_object_id
        where o.body->>'typeCode'='MOD'
        """).query(rs->{
          var links=List.of((String[])rs.getArray(4).getArray());
          assertThat(out.put(rs.getString(1),new Seen(rs.getObject(2,UUID.class),rs.getString(3),links))).isNull();
        });
    return out;
  }
  Set<String> names(){return visible().keySet();}
  void assertNew(Map<String,Seen> before,Map<String,Seen> after,String... names){
    for(String name:names){
      assertThat(after.get(name).id()).as(name).isEqualTo(before.get(name).id());
      assertThat(after.get(name).body()).as(name).isNotEqualTo(before.get(name).body());
    }
  }
  String cause(String id){
    return db.sql("select cause from ouf_udp.lot_kept join ouf_udp.lot_current using(visible_hash) where root_id=:r").param("r",id)
        .query(String.class).optional().orElse(null);
  }
  private OffsetDateTime since(String id){
    return db.sql("select since from ouf_udp.lot_kept join ouf_udp.lot_current using(visible_hash) where root_id=:r").param("r",id)
        .query(OffsetDateTime.class).single();
  }
  long objects(){return db.sql("select count(*) from ouf_udp.lot_visible_object").query(Long.class).single();}

  // --- The cases of the contract ---

  @ParameterizedTest @ValueSource(booleans={false,true})
  void theSameRecordKeepsItsPublicIdentityFromOneLotToTheNext(boolean grouped) throws Exception {
    first(grouped);
    var before=visible();
    assertThat(before).hasSize(3);
    for(int n=2;n<=3;n++){
      publish(n,grouped==(n==2),Held.NONE,row("A-1",n),row("A-2",n),row("A-3",n));
      assertNew(before,visible(),"A-1","A-2","A-3");
      assertThat(objects()).isEqualTo(6);
    }
  }

  /** C1, C2, C3 and C4, C10: one held row, for some days, then good, or no longer there. */
  @ParameterizedTest @CsvSource({"false,GOOD","true,GOOD","false,GONE","true,GONE"})
  void aHeldRowKeepsItsObjectAsItWasUntilItIsGoodOrGone(boolean grouped,String then) throws Exception {
    first(grouped);
    var before=visible();
    OffsetDateTime since=null;
    for(int n=2;n<=4;n++){
      // The third day the same object has three held rows.
      var held=n==4?new Held(3,0,true,List.of("A-3"),List.of()):Held.of("A-3");
      publish(n,grouped==(n!=3),held,row("A-1",n),row("A-2",n));
      var after=visible();
      assertThat(after.keySet()).containsExactly("A-1","A-2","A-3");
      assertNew(before,after,"A-1","A-2");
      assertThat(after.get("A-3")).isEqualTo(before.get("A-3"));
      assertThat(cause("A-3")).isEqualTo("HELD");
      assertThat(cause("A-1")).isNull();
      if(since==null)since=since("A-3");
      assertThat(since("A-3")).isEqualTo(since);
      assertThat(objects()).isEqualTo(6);
    }
    if(then.equals("GOOD")){
      publish(5,grouped,Held.NONE,row("A-1",5),row("A-2",5),row("A-3",5));
      assertNew(before,visible(),"A-1","A-2","A-3");
      assertThat(cause("A-3")).isNull();
      return;
    }
    publish(5,grouped,Held.NONE,row("A-1",5),row("A-2",5));
    assertThat(names()).containsExactly("A-1","A-2");
    assertThat(objects()).isEqualTo(4);
    // Days later it comes back: it is still itself.
    publish(6,grouped,Held.NONE,row("A-1",6),row("A-2",6));
    publish(7,!grouped,Held.NONE,row("A-1",7),row("A-3",7));
    assertNew(before,visible(),"A-1","A-3");
  }

  /** C5 to C7, C9, C11 and C12. */
  @ParameterizedTest @CsvSource({"C5,false","C5,true","C6,false","C6,true","C7,false","C7,true","C9,false","C9,true",
      "C11,false","C11,true","C12,false","C12,true"})
  void eachObjectOfTheVersionInPlaceFollowsItsRule(String name,boolean grouped) throws Exception {
    first(grouped);
    var before=visible();
    var unnamed=Map.of("A-2","UNCONFIRMED","A-3","UNCONFIRMED");
    var good=List.of(row("A-1",5),row("A-2",5));
    record Case(Held held,List<Row> rows,Map<String,String> kept,Set<String> renewed){}
    var test=switch(name){
      case "C5" -> new Case(Held.unnamed(),List.of(row("A-1",5)),unnamed,Set.of("A-1"));
      case "C6" -> new Case(Held.unnamed("A-2"),List.of(row("A-1",5)),Map.of("A-3","UNCONFIRMED"),Set.of("A-1"));
      case "C7" -> new Case(Held.unnamed(),List.of(row("A-1",5),gone("A-2",6)),Map.of("A-3","UNCONFIRMED"),Set.of("A-1"));
      case "C9" -> new Case(new Held(1,0,true,List.of(),List.of()),both(good,gone("A-3",6)),Map.of(),Set.of("A-1","A-2"));
      case "C11" -> new Case(Held.of("A-4"),both(good,row("A-3",5)),Map.of(),Set.of("A-1","A-2","A-3"));
      default -> new Case(new Held(10_001,0,false,List.of(),List.of()),List.of(row("A-1",5)),unnamed,Set.of("A-1"));
    };
    var lot=publish(2,grouped,test.held(),test.rows().toArray(Row[]::new));
    var after=visible();
    assertThat(after.keySet()).containsExactlyInAnyOrderElementsOf(Stream.concat(test.kept().keySet().stream(),test.renewed().stream()).toList());
    assertNew(before,after,test.renewed().toArray(String[]::new));
    test.kept().forEach((id,cause)->{
      assertThat(cause(id)).isEqualTo(cause);
      assertThat(after.get(id)).isEqualTo(before.get(id));
    });
    assertThat(objects()).isEqualTo(2*after.size());
    lots.understood(lot.outcome());
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void c8HeldWithoutAnUpsertCannotUndoACertainWithdrawal(boolean grouped) throws Exception {
    first(grouped);
    var before=visible();
    publish(2,grouped,Held.of("A-3"),row("A-1",5),row("A-2",5),gone("A-3",6));
    assertThat(names()).containsExactly("A-1","A-2");
    assertThat(objects()).isEqualTo(4);
    assertThat(cause("A-3")).isNull();
    assertThat(db.sql("select outcome from ouf_udp.lot_source_event").query(String.class).list()).containsExactly("RETIRED");
    publish(3,!grouped,Held.of("A-3"),row("A-1",6),row("A-2",6));
    assertThat(names()).containsExactly("A-1","A-2");
    assertThat(cause("A-3")).isNull();
    assertThat(objects()).isEqualTo(4);
    publish(4,grouped,Held.NONE,row("A-1",7),row("A-2",7),row("A-3",7));
    assertNew(before,visible(),"A-3");
  }
  /** In the same lot good at 5, withdrawn at 6 and held at 7: the last thing that can be read is the withdrawal. */
  @ParameterizedTest @CsvSource({"false,false","true,false","false,true","true,true"})
  void aWithdrawalThatFollowsAGoodRowOfTheSameLotCounts(boolean grouped,boolean named) throws Exception {
    first(grouped);
    // Ingestion does not name the object, because the lot has a good row of it. The outcome must not depend on that.
    publish(2,grouped,new Held(1,0,true,named?List.of("A-3"):List.of(),List.of()),row("A-1",5),row("A-2",5),row("A-3",5),gone("A-3",6));
    assertThat(names()).containsExactly("A-1","A-2");
    assertThat(cause("A-3")).isNull();
    assertThat(db.sql("select outcome from ouf_udp.lot_source_event where outcome<>'SUPERSEDED'").query(String.class).list())
        .containsExactly("RETIRED");
  }
  private static List<Row> both(List<Row> rows,Row other){return Stream.concat(rows.stream(),Stream.of(other)).toList();}

  /** C13: closed by a person, before the held row or after it. */
  @ParameterizedTest @CsvSource({"false,false","true,false","false,true","true,true"})
  void whatAPersonClosedDoesNotStayBecauseItsRowIsHeld(boolean grouped,boolean later) throws Exception {
    first(grouped);
    if(later){
      publish(2,grouped,Held.of("A-3"),row("A-1",2),row("A-2",2));
      assertThat(names()).contains("A-3");
    }
    closed("A-3");
    int n=later?3:2;
    publish(n,grouped,Held.of("A-3"),row("A-1",n),row("A-2",n));
    assertThat(names()).containsExactly("A-1","A-2");
  }
  private void closed(String id){
    var decision=UUID.randomUUID();
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          insert into ouf_udp.governance_audit select (jsonb_populate_record(null::ouf_udp.governance_audit,
            jsonb_build_object('audit_id',:a,'action','TERMINAL_DISCARD','outcome','APPROVED','actor_type','HUMAN','actor_subject','fixture',
              'tenant_id','fixture','capability','fixture','authorization_decision_ref','fixture','correlation_id','fixture',
              'evidence_hash','fixture','occurred_at',now()))).*
          """).param("a",decision.toString()).update();
      db.sql("""
          insert into ouf_udp.lot_human_approval select (jsonb_populate_record(null::ouf_udp.lot_human_approval,
            jsonb_build_object('decision_ref',:a,'handoff_id',d.handoff_id,'occurrence_ref','fixture'))).* from ouf_udp.lot_delivery d
          where d.root_id=:r and d.source_clock is not null order by d.handoff_id limit 1
          """).param("a",decision.toString()).param("r",id).update();
    });
  }

  // --- Between the preparation and the publication ---

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aClosureThatArrivesDuringThePreparationIsNotOvertaken(boolean grouped) throws Exception {
    first(grouped);
    var lot=lot(2,Held.of("A-3"),row("A-1",2),row("A-2",2));
    lots.receive(lot.outcome(),lot.deliveries(),grouped);
    var claim=runtime.worker.claim();
    var prepared=runtime.worker.prepare(claim);
    closed("A-3");
    assertThatThrownBy(()->tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared))).hasMessageContaining("UDP_LOT_WITHDRAWALS_CHANGED");
    lots.due();
    lots.promoted(LotIntake.Scope.of(lot.outcome().get("lot")).id());
    assertThat(names()).containsExactly("A-1","A-2");
  }

  /** An original that can no longer be read: nobody could show where the object comes from. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void anObjectWithoutItsOriginalIsNotKeptAndItIsSaid(boolean grouped) throws Exception {
    first(grouped);
    publish(2,grouped,Held.of("A-2","A-3"),row("A-1",2));
    assertThat(names()).containsExactly("A-1","A-2","A-3");
    assertThat(db.sql("""
        update ouf_udp.lake_object set state='QUARANTINED',state_version=state_version+1 where lake_object_id in (
          select raw_id from ouf_udp.lot_kept_object m join ouf_udp.lot_kept k on k.visible_hash=m.visible_hash and k.urban_object_id=m.root
          where k.root_id='A-3')
        """).update()).isPositive();
    if(grouped)return; // The rows of a grouped lot share their original: the version in place is closed as a whole.
    var log=logged(()->publish(3,false,Held.of("A-2","A-3"),row("A-1",3)));
    assertThat(names()).containsExactly("A-1","A-2");
    assertThat(log).anyMatch(line->line.startsWith("UDP_LOT_NOT_KEPT") && line.contains("expected=2 kept=1"));
    assertThat(log).noneMatch(line->line.contains("A-3") || line.contains(print("A-3")));
  }
  private interface Work{void run() throws Exception;}
  private static List<String> logged(Work work) throws Exception {
    var root=(ch.qos.logback.classic.Logger)org.slf4j.LoggerFactory.getLogger("it.comune.trieste.ouf");
    var lines=new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
    lines.start();
    root.addAppender(lines);
    try{work.run();}finally{root.detachAppender(lines);}
    return lines.list.stream().map(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage).toList();
  }

  /** A different reference with no authenticated comparison is insufficient even for reuse of an identifier. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void anotherMappingWithoutProofCannotReuseTheObjectsOrTheirIdentity(boolean grouped) throws Exception {
    first(grouped);
    var before=visible();
    var lot=lot(2,Held.of("A-3"),row("A-1",2),row("A-2",2));
    // The version in place becomes one of another mapping, as after a new publication.
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          insert into ouf_udp.lot_profile select (jsonb_populate_record(p,jsonb_build_object('bundle_ref','old',
            'bundle',jsonb_set(p.bundle,'{scope,bundleRef}','"old"')))).* from ouf_udp.lot_profile p
          """).update();
      db.sql("update ouf_udp.lot_candidate set bundle_ref='old'").update();
    });
    var plan=tx.execute(status->{
      try{lots.receive(lot.outcome(),lot.deliveries(),grouped);}catch(Exception failure){throw new AssertionError(failure);}
      return LotLifecycle.plan(db,LotIntake.Scope.of(lot.outcome().get("lot")),lot.outcome(),false);
    });
    for(var d:lot.deliveries())if(d.at("/payload/lotOccurrence/step").asInt()==0){
      var c=plan.apply(new LotGraph.Contribution(UUID.randomUUID(),d.get("payload"),JSON.createObjectNode()));
      assertThat(c.urban()).isNotEqualTo(before.get(c.sourceObject()).id());
    }
    var log=logged(()->tx.executeWithoutResult(status->{
      plan.publish(db,LotIntake.Scope.of(lot.outcome().get("lot")),"none");
      status.setRollbackOnly();
    }));
    assertThat(log).anyMatch(line->line.startsWith("UDP_LOT_NOT_KEPT") && line.contains("otherMapping=1"));
  }

  /** Model transitions in isolation. Keep the real first installation and supply just the checked pins
   * of its successors. No network, authority or publication is simulated by the production code. */
  private void approve(ObjectNode next){
    var id=UUID.randomUUID();
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          insert into ouf_udp.lot_install_request(attestation_ref,candidate_hash,mapping,attestations)
          values(:id,'fixture',cast(:mapping as jsonb),'[]')
          """).param("id",id).param("mapping",next.toString()).update();
      db.sql("set local session_replication_role=origin").update();
      db.sql("""
          insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
          values(:r,:t,:s,cast(:b as jsonb),'ouf.lot-outcome.v1')
          """).param("r",str(next.get("scope"),"bundleRef")).param("t",TENANT).param("s",SOURCE)
          .param("b",next.toString()).update();
      ApiQuarantineService.lockSource(db,TENANT,SOURCE);
      LotModel.approve(db,id,next,runtime.checkedCandidate.get("publication"));
    });
  }
  private ObjectNode successor(int revision){
    var next=mapping.deepCopy().put("configRevision",revision);
    ((ObjectNode)next.get("scope")).put("bundleRef","model-"+revision);
    return next;
  }
  private void trackOriginal(){
    var attestation=db.sql("select attestation_ref from ouf_udp.lot_install_request").query(UUID.class).single();
    tx.executeWithoutResult(status->LotModel.approve(db,attestation,mapping,runtime.checkedCandidate.get("publication")));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void publicationAndModelMustAllowTheSameValue(boolean grouped) throws Exception {
    first(grouped);
    trackOriginal();
    var id=visible().get("A-3").id();
    addDecision(id,"urn:fixture:prisma:nomeEnte");
    approve(successor(4));
    assertThat(db.sql("select count(*) from ouf_udp.codelist_authorized_projection where urban_object_id=:id")
        .param("id",id).query(Long.class).single()).isOne();
    // A partition can retain a previous publication state. Only the colour is open.
    assertThat(db.sql("""
        insert into ouf_udp.publication_visibility(partition_id,number,origin,bundle_ref,columns,links,state_hash)
        select g.partition_id,1,'VERSION',c.bundle_ref,'["urn:fixture:prisma:tono"]','[]','fixture'
        from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        """).update()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.codelist_authorized_projection where urban_object_id=:id")
        .param("id",id).query(Long.class).single()).isZero();
    for(String view:List.of("lot_visible_object","codelist_object_history","codelist_visible_object")){
      var props=db.sql("select (body->'properties')::text from ouf_udp."+view+" where urban_object_id=:id")
          .param("id",id).query(String.class).single();
      assertThat(props).as(view).contains("urn:fixture:prisma:tono").doesNotContain("urn:fixture:prisma:sigla");
    }
    var restricted=successor(5);
    ((com.fasterxml.jackson.databind.node.ArrayNode)restricted.get("include")).remove(1);
    approve(restricted);
    for(String view:List.of("lot_model_object","lot_visible_object","codelist_object_history","codelist_visible_object"))
      assertThat(db.sql("select count(*) from ouf_udp."+view+" where urban_object_id=:id")
          .param("id",id).query(Long.class).single()).as(view).isZero();
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void approvalClosesImmediatelyAndAnotherApprovalCannotReopenTheRetainedValue(boolean grouped) throws Exception {
    first(grouped);
    trackOriginal();
    var serving=new LotServing(db);
    var reader=LotVisible.READER;
    var id=visible().get("A-3").id();
    var stale=serving.current(id,reader).orElseThrow();
    var lot=lot(2,Held.of("A-2","A-3"),row("A-1",2));
    lots.receive(lot.outcome(),lot.deliveries(),grouped);
    var key=LotIntake.Scope.of(lot.outcome().get("lot"));
    var restricted=successor(4);
    ((com.fasterxml.jackson.databind.node.ArrayNode)restricted.get("include")).remove(1);
    approve(restricted);
    String color="urn:fixture:prisma:tono",title="urn:fixture:prisma:sigla";
    assertThat(serving.project(stale,"urban.object.read",reader)).isNull();
    for(int revision:List.of(4,5,6)){
      if(revision>4)approve(successor(revision));
      var current=new LotServing(db).current(id,reader).orElseThrow();
      assertThat((String)current.get("lot_body")).doesNotContain(color,"referenceOriginals");
      assertThat(current.toString()).doesNotContain(color);
      assertThat(db.sql("select body::text from ouf_udp.codelist_object_history where urban_object_id=:id")
          .param("id",id).query(String.class).list()).isNotEmpty()
          .allSatisfy(body->assertThat(body).doesNotContain(color,"referenceOriginals"));
      var view=serving.project(current,"urban.object.read",reader);
      assertThat(JSON.valueToTree(view.get("properties")).has(title)).isTrue();
      assertThat(view.toString()).doesNotContain(color,"urn:fixture:toni:blu");
      assertThat(serving.history(current,Long.MAX_VALUE,null,10,reader).items().toString()).doesNotContain(color);
      assertThat(serving.lineage(current,color,reader)).isEmpty();
      assertThatThrownBy(()->OpenDataSource.current(serving,key.partition(),TENANT))
          .isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    }
    // Exercise the real decision and set copy before commit. No forged grant is needed to read the private result.
    var next=new LotIntake.Scope(TENANT,SOURCE,key.partition(),key.id(),"model-6");
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      LotModel.observe(db,next,lot.outcome());
      LotModel.observe(db,next,lot.outcome());
      assertThat(db.sql("select held from ouf_udp.lot_model_warning").query(Long.class).list()).containsExactly(2L);
      var plan=LotLifecycle.plan(db,next,lot.outcome(),false);
      db.sql("set local session_replication_role=replica").update();
      plan.publish(db,next,"fixture");
      var body=read(db.sql("select body::text from ouf_udp.lot_object where visible_hash='fixture' and urban_object_id=:id")
          .param("id",id).query(String.class).single());
      assertThat(body.get("properties").has(title)).isTrue();
      assertThat(body.toString()).doesNotContain(color,"urn:fixture:toni:blu");
      assertThat(str(body,"lastValidAt")).isEqualTo("2026-01-03T00:00:00Z");
    });
    var different=successor(7);
    ((ObjectNode)different.at("/groups/0")).putArray("key").add("/nome");
    approve(different);
    assertThat(serving.current(id,reader)).isEmpty();
    assertThat(objects()).isZero();
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void consecutiveCopiesKeepTheDateOfTheLastGoodDelivery(boolean grouped) throws Exception {
    first(grouped);
    var id=visible().get("A-3").id();
    var serving=new LotServing(db);
    for(int seq=2;seq<=3;seq++){
      publish(seq,seq==2?grouped:!grouped,Held.of("A-3"),row("A-1",seq));
      var view=serving.project(serving.current(id,LotVisible.READER).orElseThrow(),"urban.object.read",LotVisible.READER);
      assertThat(view).containsEntry("warning","Oggetto non aggiornato").containsEntry("lastValidAt","2026-01-03T00:00:00Z");
    }
    publish(4,grouped,Held.NONE,row("A-3",4));
    assertThat(serving.project(serving.current(id,LotVisible.READER).orElseThrow(),"urban.object.read",LotVisible.READER))
        .doesNotContainKeys("warning","lastValidAt");
  }

  // --- What the row describes with its object ---

  @ParameterizedTest @ValueSource(ints={0,1})
  void rejectionInAnotherGroupKeepsTheWholeRowAndOpensItsIncomingLink(int step) throws Exception {
    records();
    publish(1,false,Held.NONE,row("A-1",1,"A-3 at 1|A-3 at 1"),row("A-3",1,"A-1 at 1|A-1 at 1"));
    var before=visible();
    var next=lot(2,Held.of("A-4"),row("A-1",2,"A-3 at 2|A-3 at 2|A-1 at 1"),row("A-3",2,"A-1 at 1|A-1 at 1"));
    var bulk=BulkLot.api(runtime,next.outcome(),next.deliveries(),List.of(List.of(0L,1L)));
    var groups=bulk.groups(1);
    var bad=groups.stream().filter(g->g.at("/elements/0/row").asLong()==1
        && g.at("/elements/0/payload/lotOccurrence/step").asInt()==step).findFirst().orElseThrow();
    ((ObjectNode)bad.at("/elements/0")).put("idempotencyKey","handoff:"+hash("different").substring(7));
    assertThat(runtime.intake.outcome(bulk.outcome,List.of(str(bulk.outcome,"outcomeHash"))).ref()).isNotNull();
    assertThat(bulk.announce(lots.api,bulk.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups)if(group!=bad)assertThat(bulk.send(lots.api,group).body().get("rejected")).isEmpty();
    var receipt=bulk.send(lots.api,bad).body();
    assertThat(receipt.path("rejectionPolicy").asText()).isEqualTo("ouf.lot-quarantine.v1");
    lots.promoted(bulk.id());
    // Stored numbers may return with another Java width. The wire document is the contract.
    assertThat(hash(bulk.send(lots.api,bad).body())).isEqualTo(hash(((ObjectNode)receipt).deepCopy().put("duplicate",true)));
    var after=visible();
    assertThat(after.get("A-3").id()).isEqualTo(before.get("A-3").id());
    assertThat(after.get("A-3").body()).isEqualTo(before.get("A-3").body());
    assertThat(after.get("A-3").office()).singleElement().asString().contains(before.get("A-1").id().toString());
    assertThat(after.get("A-1").body()).contains("A-3 at 2");
    assertThat(after.get("A-1").office()).isEmpty();
    assertThat(db.sql("select count(*) from ouf_udp.lot_open_link join ouf_udp.lot_current using(visible_hash)").query(Integer.class).single()).isOne();
    assertThat(db.sql("select held_rows from ouf_udp.lot_generation where candidate_id=:id")
        .param("id",bulk.id()).query(Integer.class).single()).isEqualTo(2);
    assertThat(db.sql("select count(*) from ouf_udp.lot_result where candidate_id=:id")
        .param("id",bulk.id()).query(Integer.class).single()).isEqualTo(2);
    publish(3,true,Held.NONE,row("A-1",3,"A-3 at 3|A-3 at 3|A-1 at 1"),row("A-3",3,"A-1 at 1|A-1 at 1"));
    assertThat(visible().get("A-1").office()).singleElement().asString().contains(before.get("A-3").id().toString());
  }

  /** An office named only by the held row stays with it. One that another row brings is not doubled when its key says so. */
  @ParameterizedTest @CsvSource({"false,false","true,false","false,true","true,true"})
  void theOfficeOfAHeldRowStaysWithIt(boolean grouped,boolean across) throws Exception {
    offices(across);
    publish(1,grouped,Held.NONE,row("A-1",1,"shared"),row("A-2",1,"alone"),row("A-3",1,"shared"));
    var before=visible();
    assertThat(objects()).isEqualTo(5);
    assertThat(before.get("A-1").office()).isEqualTo(before.get("A-3").office());
    for(int n=2;n<=3;n++){
      publish(n,grouped==(n==2),Held.of("A-2","A-3"),row("A-1",n,"shared"));
      var after=visible();
      assertNew(before,after,"A-1");
      assertThat(after.get("A-2")).isEqualTo(before.get("A-2"));
      assertThat(after.get("A-3")).isEqualTo(before.get("A-3"));
      assertThat(after.get("A-1").office().equals(after.get("A-3").office())).isEqualTo(across);
      assertThat(objects()).isEqualTo(across?5:6);
    }
    // The office named only by a held row is still itself when a new row names it.
    publish(4,grouped,Held.of("A-2","A-3"),row("A-1",4,"alone"));
    var after=visible();
    assertThat(after.get("A-1").office().equals(after.get("A-2").office())).isEqualTo(across);
    assertThat(after.get("A-3")).isEqualTo(before.get("A-3"));
    publish(5,!grouped,Held.NONE,row("A-1",5,"shared"),row("A-2",5,"alone"),row("A-3",5,"shared"));
    after=visible();
    assertNew(before,after,"A-1","A-2","A-3");
    if(across)for(String id:after.keySet())assertThat(after.get(id).office()).isEqualTo(before.get(id).office());
    assertThat(objects()).isEqualTo(5);
  }

  /** The new contents of an office are those of the good row, and the kept object is linked to them. */
  @Test void theOfficeOfAGoodRowIsNeverReplacedByTheOldOne() throws Exception {
    offices(true);
    publish(1,false,Held.NONE,row("A-1",1,"shared|Old name"),row("A-3",1,"shared|Old name"));
    publish(2,true,Held.of("A-3"),row("A-1",2,"shared|New name"));
    var after=visible();
    assertThat(after.get("A-3").office()).isEqualTo(after.get("A-1").office()).singleElement().asString().contains("New name");
    assertThat(objects()).isEqualTo(3);
  }

  /** A value that a person decided after the publication is not in the row: the kept object keeps it too, with its proof. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aValueDecidedByAPersonStaysInTheKeptObject(boolean grouped) throws Exception {
    first(grouped);
    var decision=addDecision(visible().get("A-3").id(),"urn:fixture:decided");
    var before=decided();
    assertThat(before).singleElement().asString().contains("urn:fixture:concept",decision.toString());
    for(int n=2;n<=3;n++){
      publish(n,grouped==(n==2),Held.of("A-3"),row("A-1",n),row("A-2",n));
      assertThat(decided()).isEqualTo(before);
    }
    publish(4,grouped,Held.NONE,row("A-1",4),row("A-2",4),row("A-3",4));
    assertThat(decided()).isEmpty();
  }
  @Test void carriedReferencePagesResumeBeforeTheFinalAttestation() throws Exception {
    first(false);
    String old=lots.current(),iri="urn:fixture:decided";
    var kept=visible().get("A-3").id();
    addDecision(kept,iri);
    addDecision(visible().get("A-1").id(),iri);
    // Two pages of predecessor inputs. The padding has no surviving handoff.
    db.sql("""
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,canonical_type,body)
        select :h,gen_random_uuid(),'fixture',jsonb_build_object('handoffId','fixture-'||i,'properties','{}'::jsonb)
        from generate_series(1,2000) i
        """).param("h",old).update();
    var lot=lot(2,Held.of("A-3"),row("A-1",2),row("A-2",2));
    lots.receive(lot.outcome(),lot.deliveries(),false);
    var scope=LotIntake.Scope.of(lot.outcome().get("lot"));
    var spec=LotReferencesIndexTest.spec();
    ((ObjectNode)spec.get("rule")).put("da",scope.partition()).putArray("colonne").add(iri);
    db.sql("insert into ouf_udp.lot_reference_install(tenant_id,rule_id,active) values(:t,'r',cast(:spec as jsonb))")
        .param("t",TENANT).param("spec",spec.toString()).update();
    db.sql("update ouf_udp.lot_candidate set retry_since=clock_timestamp()-interval '30 hours' where id=:id")
        .param("id",scope.id()).update();
    runtime.event.set("outcomeHash",lot.outcome().get("outcomeHash"));
    runtime.recheck("APPROVED");
    var pages=new java.util.concurrent.atomic.AtomicInteger();
    // Charge 31 seconds to each completed projection page, without sleeping
    // in the database transaction. Even one after resolve exceeds the TTL.
    var elapsed=new java.util.concurrent.atomic.AtomicLong();
    var asked=new java.util.concurrent.atomic.AtomicLong(-1);
    Consumer<String> meter=sql->{
      if(sql.contains("select a.attestation_ref,a.candidate_hash,a.publication_hash,a.bundle_hash"))
        asked.set(elapsed.get());
      if(sql.contains("jsonb_agg(distinct concept)")){
        if(pages.incrementAndGet()==2)throw new SimulatedStop();
        elapsed.addAndGet(31);
      }
    };
    var firstWorker=lots.worker(meter,1);
    var firstClaim=firstWorker.claim();
    assertThatThrownBy(()->firstWorker.prepare(firstClaim)).isInstanceOf(SimulatedStop.class);
    assertThat(db.sql("select last_kept from ouf_udp.lot_reference_batch where candidate_id=:c and not complete")
        .param("c",scope.id()).query(UUID.class).single()).isNotNull();
    assertThat(lots.current()).isEqualTo(old);
    assertThat(asked.get()).isEqualTo(-1);
    lots.due();
    var next=lots.worker(meter,1);
    var claim=next.claim();
    var prepared=next.prepare(claim);
    assertThat(pages.get()).isEqualTo(3);
    assertThat(prepared.renewal()).isNotNull();
    tx.executeWithoutResult(status->next.publish(claim,prepared));
    assertThat(asked.get()).isEqualTo(62);
    assertThat(elapsed.get()).isEqualTo(asked.get());
    assertThat(db.sql("select state from ouf_udp.lot_candidate where id=:c").param("c",scope.id()).query(String.class).single())
        .isEqualTo("PROMOTED");
    assertThat(db.sql("select origin from ouf_udp.lot_reference_posting where visible_hash=:h and not offered")
        .param("h",lots.current()).query(UUID.class).list()).containsExactly(kept);
  }
  private static final class SimulatedStop extends Error {}

  @Test void recoveryAfterTheLastPageInvalidatesOnlyThatBatch() throws Exception {
    first(false);
    String old=lots.current(),iri="urn:fixture:decided";
    var kept=visible().get("A-3").id();
    var lot=lot(2,Held.of("A-3"),row("A-1",2),row("A-2",2));
    lots.receive(lot.outcome(),lot.deliveries(),true);
    var scope=LotIntake.Scope.of(lot.outcome().get("lot"));
    var spec=LotReferencesIndexTest.spec();
    ((ObjectNode)spec.get("rule")).put("da",scope.partition()).putArray("colonne").add(iri);
    db.sql("insert into ouf_udp.lot_reference_install(tenant_id,rule_id,active) values(:t,'r',cast(:spec as jsonb))")
        .param("t",TENANT).param("spec",spec.toString()).update();
    var worker=lots.worker(sql->{},1);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    addDecision(kept,iri);
    tx.executeWithoutResult(status->LotReferenceIndex.recovered(db,old,Set.of(kept)));
    assertThatThrownBy(()->tx.executeWithoutResult(status->worker.publish(claim,prepared)))
        .isInstanceOfSatisfying(RuntimeException.class,failure->{
          assertThat(LotRetry.of(failure).temporary()).isTrue();
          assertThat(failure).hasMessageContaining("UDP_LOT_REFERENCE_CHANGED");
        });
    assertThat(lots.current()).isEqualTo(old);
    lots.due();
    lots.promoted(scope.id());
    assertThat(db.sql("select origin from ouf_udp.lot_reference_posting where visible_hash=:h and not offered")
        .param("h",lots.current()).query(UUID.class).list()).containsExactly(kept);
  }

  private UUID addDecision(UUID id,String iri){
    var decision=UUID.randomUUID();
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          insert into ouf_udp.codelist_decision(id,doubt_id,row_count,tenant_id,source_id,actor_subject,authorization_decision_ref,
            correlation_id,list_id,page) values(:d,:d,1,'fixture','fixture','fixture','fixture','fixture',:d,1)
          """).param("d",decision).update();
      assertThat(db.sql("""
          insert into ouf_udp.codelist_projection(visible_hash,urban_object_id,decision_id,target_ref,iri,concept)
          select visible_hash,:id,:decision,bundle_ref,:iri,'urn:fixture:concept' from ouf_udp.lot_visible_object
          where urban_object_id=:id
          """).param("id",id).param("iri",iri).param("decision",decision).update()).isOne();
    });
    return decision;
  }
  private List<String> decided(){
    return db.sql("""
        select o.urban_object_id||' '||(o.body#>>'{properties,urn:fixture:decided}')||' '||p.decision_id||' '||p.effective_at
        from ouf_udp.codelist_visible_object o join ouf_udp.codelist_authorized_projection p using(visible_hash,urban_object_id)
        """).query(String.class).list();
  }

  /** A record that names another one. The one named is held, then the one that names. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aLinkTowardsAHeldRowWaitsAndComesBackByItself(boolean grouped) throws Exception {
    records();
    publish(1,grouped,Held.NONE,row("A-1",1,"A-3 at 1|A-3 at 1"),row("A-3",1,"A-1 at 1|A-1 at 1"));
    var before=visible();
    assertThat(before.get("A-1").office()).singleElement().asString().contains(before.get("A-3").id().toString());
    publish(2,grouped,Held.of("A-3"),row("A-1",1,"A-3 at 1|A-3 at 1"));
    var after=visible();
    assertThat(after.get("A-1").office()).isEmpty();
    assertThat(db.sql("select count(*) from ouf_udp.lot_open_link join ouf_udp.lot_current using(visible_hash)").query(Integer.class).single()).isOne();
    // The held one still names the other, which is there with the same identity.
    assertThat(after.get("A-3").office()).singleElement().asString().contains(before.get("A-1").id().toString());
    // It names another one now: what it said before does not come back with the kept object.
    publish(3,grouped,Held.of("A-3"),row("A-1",2,"nobody|nobody|A-1 at 1"),row("A-2",1,"A-1 at 1|A-1 at 1"));
    assertThat(visible().get("A-1").office()).isEmpty();
    publish(4,!grouped,Held.of("A-1","A-3"),row("A-2",1,"A-1 at 1|A-1 at 1"));
    assertThat(names()).containsExactly("A-1","A-2","A-3");
    publish(5,grouped,Held.NONE,row("A-1",3,"A-3 at 1|A-3 at 1|A-1 at 1"),row("A-3",1,"A-1 at 1|A-1 at 1"));
    after=visible();
    assertThat(after.get("A-1").office()).singleElement().asString().contains(before.get("A-3").id().toString());
    assertThat(after.get("A-3").office()).singleElement().asString().contains(before.get("A-1").id().toString());
  }

  /** Ingestion sends an object once. Should it come twice, the last change counts and the lot does not stop. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void anObjectThatComesTwiceIsShownOnce(boolean grouped) throws Exception {
    first(grouped);
    var before=visible();
    publish(2,grouped,Held.NONE,row("A-1",2),row("A-1",3),row("A-2",2),row("A-3",2));
    var after=visible();
    assertThat(after.keySet()).containsExactly("A-1","A-2","A-3");
    assertNew(before,after,"A-1");
    assertThat(after.get("A-1").body()).contains("A-1 at 3");
  }

  // --- C14: a stop at any statement ---

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aStopAtAnyStatementLeavesTheOldVersionAndResumesAlone(boolean grouped) throws Exception {
    first(grouped);
    publish(2,grouped,Held.of("A-3"),row("A-1",2),row("A-2",2));
    var before=visible();
    String base=lots.current();
    var lot=lot(3,Held.of("A-3"),row("A-1",3),row("A-2",3));
    lots.receive(lot.outcome(),lot.deliveries(),grouped);
    // Repeated, with the same content: it is the same lot.
    lots.receive(lot.outcome(),lot.deliveries(),grouped);
    String id=LotIntake.Scope.of(lot.outcome().get("lot")).id();
    lots.stopsEverywhere(id,1);
    var after=visible();
    assertNew(before,after,"A-1","A-2");
    assertThat(after.get("A-3")).isEqualTo(before.get("A-3"));
    assertThat(db.sql("select count(*) from ouf_udp.lot_kept where root_id='A-3'").query(Integer.class).single()).isEqualTo(2);
    assertThat(objects()).isEqualTo(6);
  }

  // --- The size of a real source ---

  /** The rows that the database reads grow with the lot, never with its square, also with plans made on empty tables. */
  @ParameterizedTest @CsvSource({"400,360"})
  void theWorkGrowsWithTheRows(int size,int held) throws Exception {
    int rows=Integer.getInteger("lot.held.rows",size),kept=Integer.getInteger("lot.held.kept",held);
    var all=IntStream.range(0,rows).mapToObj(n->"B-%06d".formatted(n)).toList();
    long start=System.nanoTime();
    publish(1,true,Held.NONE,all.stream().map(id->row(id,1)).toArray(Row[]::new));
    System.out.println("LOT_HELD first_ms="+(System.nanoTime()-start)/1_000_000);
    var ids=all.subList(rows-kept,rows);
    for(int n=2;n<=3;n++){
      int at=n;
      var lot=lot(n,new Held(kept,0,true,ids,List.of()),all.subList(0,rows-kept).stream().map(id->row(id,at)).toArray(Row[]::new));
      lots.receive(lot.outcome(),lot.deliveries(),true);
      var reads=new LinkedHashMap<String,Long>();
      var last=new Object[]{null,0L};
      java.util.function.LongSupplier count=()->db.sql("""
          select sum(coalesce(seq_tup_read,0)+coalesce(idx_tup_fetch,0))::bigint from pg_stat_xact_user_tables where schemaname='ouf_udp'
          """).query(Long.class).single();
      Consumer<String> statement=sql->{
        long now=count.getAsLong();
        if(last[0]!=null)reads.merge((String)last[0],now-(Long)last[1],Long::sum);
        last[0]=sql;
        last[1]=now;
      };
      var worker=lots.worker(sql->{if(org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive())
        statement.accept(sql);},1);
      var claim=worker.claim();
      start=System.nanoTime();
      var prepared=worker.prepare(claim);
      long ready=System.nanoTime();
      reads.clear();
      last[0]=null;
      tx.executeWithoutResult(status->{
        worker.publish(claim,prepared);
        statement.accept("end");
      });
      long read=reads.values().stream().mapToLong(Long::longValue).sum();
      System.out.println("LOT_HELD rows="+rows+" kept="+kept+" prepare_ms="+(ready-start)/1_000_000
          +" publish_ms="+(System.nanoTime()-ready)/1_000_000+" read="+read);
      reads.entrySet().stream().sorted(Map.Entry.<String,Long>comparingByValue().reversed()).limit(6)
          .forEach(e->System.out.println("LOT_HELD "+e.getValue()+" "+e.getKey().replaceAll("\\s+"," ").substring(0,Math.min(160,e.getKey().replaceAll("\\s+"," ").length()))));
      assertThat(objects()).isEqualTo(2L*rows);
      assertThat(read).isLessThan(120L*rows);
    }
  }

  /** Beyond what a lot can bring today, with nothing known about the tables: only the decision and the copy, never promoted. */
  @ParameterizedTest @ValueSource(ints=5_000)
  void theDecisionAndTheCopyAreMadeOnWholeSets(int size) throws Exception {
    int rows=Integer.getInteger("lot.held.set",size);
    publish(1,false,Held.NONE,row("A-1",1));
    String base=lots.current();
    var lot=lot(2,Held.unnamed(),row("A-1",2));
    lots.receive(lot.outcome(),lot.deliveries(),false);
    var scope=LotIntake.Scope.of(lot.outcome().get("lot"));
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      db.sql("set local session_replication_role=replica").update();
      String copy="md5(%s||'-'||i)::uuid",handoff="'api:'||encode(sha256(convert_to(%s||i,'UTF8')),'hex')";
      // One object in ten is in the new lot too.
      for(String candidate:List.of(LotIntake.Scope.of(lot1()).id(),scope.id()))db.sql("""
          insert into ouf_udp.lot_delivery select r.* from ouf_udp.lot_delivery d cross join lateral generate_series(1,:n) i
          cross join lateral jsonb_populate_record(null::ouf_udp.lot_delivery,to_jsonb(d)||jsonb_build_object('root_id','key-'||i,
            'handoff_id',%s,'idempotency_key',%s,'receipt',gen_random_uuid(),'urban_id',gen_random_uuid(),
            'key_digest',gen_random_uuid()::text,'occurrence_key',gen_random_uuid()::text,'row_ref',gen_random_uuid()::text)) r
          where d.candidate_id=:id
          """.formatted(handoff.formatted("d.handoff_id"),handoff.formatted("d.handoff_id"))).param("id",candidate)
          .param("n",candidate.equals(scope.id())?rows/10:rows).update();
      db.sql("""
          insert into ouf_udp.lot_final(candidate_id,handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,revision,outcome,urban_object_id)
          select candidate_id,%s,tenant_id,source_id,ingestion_run_id,'key-'||i,revision,outcome,%s
          from ouf_udp.lot_final cross join generate_series(1,:n) i
          """.formatted(handoff.formatted("handoff_id"),copy.formatted("urban_object_id"))).param("n",rows).update();
      db.sql("""
          insert into ouf_udp.lot_object(visible_hash,urban_object_id,canonical_type,body)
          select visible_hash,%s,canonical_type,body from ouf_udp.lot_object cross join generate_series(1,:n) i where visible_hash=:h
          """.formatted(copy.formatted("urban_object_id"))).param("n",rows).param("h",base).update();
      db.sql("""
          insert into ouf_udp.lot_edge(visible_hash,source_object_id,relation_iri,target_object_id)
          select visible_hash,%s,relation_iri,%s from ouf_udp.lot_edge cross join generate_series(1,:n) i where visible_hash=:h
          """.formatted(copy.formatted("source_object_id"),copy.formatted("target_object_id"))).param("n",rows).param("h",base).update();
      java.util.function.LongSupplier count=()->db.sql("""
          select sum(coalesce(seq_tup_read,0)+coalesce(idx_tup_fetch,0))::bigint from pg_stat_xact_user_tables where schemaname='ouf_udp'
          """).query(Long.class).single();
      long before=count.getAsLong(),start=System.nanoTime();
      var plan=LotLifecycle.plan(db,scope,lot.outcome(),false);
      long decided=System.nanoTime();
      plan.publish(db,scope,LotBuild.visible(lot.outcome()));
      long copied=System.nanoTime(),read=count.getAsLong()-before;
      System.out.println("LOT_HELD set="+rows+" plan_ms="+(decided-start)/1_000_000+" copy_ms="+(copied-decided)/1_000_000+" read="+read);
      for(String table:List.of("lot_kept","lot_object","lot_edge"))
        assertThat(db.sql("select count(*) from ouf_udp."+table+" where visible_hash=:v").param("v",LotBuild.visible(lot.outcome()))
            .query(Long.class).single()).as(table).isEqualTo((rows-rows/10)*(table.equals("lot_object")?2L:1L));
      assertThat(read).isLessThan(120L*rows);
    });
  }
  private JsonNode lot1(){
    return read(db.sql("select c.lot::text from ouf_udp.lot_candidate c join ouf_udp.lot_generation g on g.candidate_id=c.id").query(String.class).single());
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void retiredObjectRemainsReadableAcrossCompatibleApproval(boolean grouped) throws Exception {
    first(grouped);
    trackOriginal();
    var id=visible().get("A-3").id();
    publish(2,grouped,Held.NONE,row("A-1",5),row("A-2",5),gone("A-3",6));
    var serving=LotHeadPostgresTest.serving(db);
    for(boolean successor:List.of(false,true)){
      if(successor)approve(successor(4));
      var retired=serving.current(id,LotVisible.READER).orElseThrow();
      assertThat(serving.project(retired,"urban.object.read",LotVisible.READER)).containsEntry("status","RETIRED");
      assertThat(serving.relationships(retired,false,null,10,LotVisible.READER).items()).isEmpty();
    }
  }
}
