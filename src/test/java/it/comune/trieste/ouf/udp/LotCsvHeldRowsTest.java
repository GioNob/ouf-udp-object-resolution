package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

class LotCsvHeldRowsTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  private final LotHeadPostgresTest owner=new LotHeadPostgresTest();
  private LotRuntimeTest runtime;
  private LotServing lots;

  @BeforeEach void setup() throws Exception {
    beans.autowireBean(owner);
    owner.setup();
    runtime=owner.fixture;
    runtime.contract.linksChoice=true;
    lots=LotHeadPostgresTest.serving(db);
    lots.linksChoice=true;
  }

  private void receive(CsvLotFixture csv,boolean grouped) throws Exception {
    receive(csv,grouped,-1);
  }

  private void receive(CsvLotFixture csv,boolean grouped,int reject) throws Exception {
    if(!grouped){
      owner.completeOwner(csv);
      return;
    }
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(LotRuntimeTest.TENANT);
    var api=new LotGroupApi(runtime.authorization,new LotGroupIntake(db,owner.tx,runtime.intake,runtime.contract,
        runtime.nativeIntake,owner.lakes,BulkLot.originals(runtime),runtime.validator),16);
    var lot=BulkLot.csv(csv);
    if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
    runtime.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var groups=lot.groups(37);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups){
      int refusals=0;
      for(var element:group.get("elements")){
        int n=element.path("row").asInt();
        if(n==reject){
          ((ObjectNode)element).put("idempotencyKey","handoff:"+hash("different").substring(7));
          refusals++;
        }else if(csv.rows.get(n).path("titolo").isObject())refusals++;
      }
      var result=lot.send(api,group);
      assertThat(result.status()).isEqualTo(200);
      assertThat(result.body().get("rejected")).hasSize(refusals);
      assertThat(result.body().has("rejectionPolicy")).isEqualTo(refusals>0);
    }
    new LotClosure(db,owner.tx).run();
    runtime.worker.partSize=csv.rows.size()>10?17:1;
  }

  private void publish(){
    var claim=Objects.requireNonNull(runtime.worker.claim());
    var prepared=runtime.worker.prepare(claim);
    owner.tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
  }

  private JsonNode readings(CsvLotFixture csv,int rows,int held){
    var auth=LotVisible.READER;
    var pinned=lots.generation(csv.search,auth.tenantId());
    assertThat(pinned.heldRows()).isEqualTo(held);
    assertThat(db.sql("select count(*) from ouf_udp.lot_model where bundle_ref=:r")
        .param("r",csv.ref).query(Integer.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_kept").query(Integer.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_model_warning").query(Integer.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_visible_object where jsonb_exists(body,'lastValidAt')")
        .query(Integer.class).single()).isZero();
    var overview=LotOverview.of(lots,csv.search,pinned,auth);
    assertThat(overview).isNotNull();
    assertThat(overview.rows("urban.object.search")).isEqualTo(rows);
    var request=csv.search.deepCopy().put("pageSize",50).put("contract","ouf.published-data.v1");
    request.remove("limit");
    JsonNode receipt=JSON.valueToTree(lots.csvReceipt(csv.search,auth));
    JsonNode page=JSON.valueToTree(lots.published(request,auth));
    var linked=lots.publishedV2(request.put("contract",CsvLinks.CONTRACT),auth);
    assertThat(receipt.size()).isEqualTo(7);
    assertThat(linked.size()).isEqualTo(8);
    for(var result:List.of(receipt,page,linked)){
      assertThat(result.path("count").asInt(-1)).isEqualTo(rows);
      assertThat(result.path("heldRows").isIntegralNumber()).isTrue();
      assertThat(result.get("heldRows").intValue()).isEqualTo(held);
      assertThat(str(result,"visibleHash")).isEqualTo(pinned.shown());
    }
    return linked;
  }

  @Test void oversizedOutsideKeyPublishesAndReportsOnlyTheHeldRow() throws Exception {
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,3,true,(mapping,plan,rows)->
        ((ObjectNode)rows.get(1)).putNull("titolo"));
    // Onboarding attests the marker. Ingestion computes the projections and measures with null.
    var row=(ObjectNode)csv.rows.get(1);
    var marker=JSON.createObjectNode().put("cellType","OVERSIZED_TEXT");
    csv.asset.withArray("rowHashes").set(1,hash(row.deepCopy().set("titolo",marker)));
    csv.candidate.set("asset",csv.asset.deepCopy());
    owner.installOwner(csv,owner.configureOwner());
    row.set("titolo",marker);
    receive(csv,true);
    publish();
    readings(csv,2,1);
    var result=owner.head.quarantine(csv.query);
    assertThat(result.path("contract").asText()).isEqualTo("ouf.lot-quarantine.v1");
    assertThat(result.get("groups")).hasSize(1);
    var group=result.at("/groups/0");
    assertThat(group.size()).isEqualTo(4);
    assertThat(group.get("sourceId")).isEqualTo(csv.query.at("/scope/sourceId"));
    assertThat(group.path("reason").asText()).isEqualTo("UDP_CSV_CELL_TOO_LARGE");
    assertThat(group.path("count").asLong()).isOne();
    java.time.Instant.parse(str(group,"oldestAt"));
  }

  @Test void mixedFilePublishesOnlyTheAttestedRootsAndTheirChildren() throws Exception {
    // Same positions as the 301-row example, with fixed codes instead of extra plan groups.
    var csv=CsvLotFixture.manyLinked(runtime,owner.head.partitionKey,301,1);
    csv.codes(Map.of(40,"!KEY_MISSING",60,"!KEY_REPEATED",61,"!KEY_REPEATED",70,"!COLUMN_COUNT",
        80,"!COLUMN_COUNT",90,"!HEADER_REPEATED",99,"!KEY_REPEATED",300,"!KEY_MISSING"));
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,true);
    publish();
    assertThat(db.sql("select count(*) from ouf_udp.lot_visible_object").query(Integer.class).single()).isEqualTo(586);
    assertThat(readings(csv,293,8).get("items")).hasSize(50);
    assertThat(lots.relatedCount(csv.search,LotVisible.READER).get("count").asInt()).isEqualTo(293);
    var request=csv.search.deepCopy().put("contract",CsvLinks.CONTRACT).put("pageSize",50);
    request.remove("limit");
    int seen=0;
    for(;;){
      var page=lots.publishedV2(request,LotVisible.READER);
      assertThat(page.get("heldRows").asInt()).isEqualTo(8);
      seen+=page.get("items").size();
      if(!page.path("nextCursor").isTextual())break;
      request.set("cursor",page.get("nextCursor"));
    }
    assertThat(seen).isEqualTo(293);
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void onlyTheSixHeldReasonsContributeToTheCount(boolean codes) throws Exception {
    var csv=CsvLotFixture.manyLinked(runtime,owner.head.partitionKey,10,1);
    if(codes)csv.codes(Map.of(0,"!IDENTICAL_COPY",1,"!NOT_A_RECORD",2,"!COLUMN_COUNT",3,"!HEADER_REPEATED",
        4,"!KEY_REPEATED",5,"!KEY_MISSING",6,"!NODE_KEY_MISSING",7,"!NO_GROUP"));
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,false);
    publish();
    readings(csv,codes?2:10,codes?6:0);
    if(codes)assertThat(LotReadings.same(db,owner.tx,csv.search,"held rows and ordinary links")).isPositive();
  }

  private static void composite(ObjectNode mapping,ObjectNode plan,JsonNode rows){
    var first=str(mapping.at("/include/0"),"field");
    var second=str(mapping.at("/include/1"),"field");
    for(var group:List.of(mapping.at("/groups/0"),plan.at("/groups/0")))
      ((ObjectNode)group).putArray("key").add(first).add(second);
    for(var target:List.of(mapping.at("/include/1/target"),plan.at("/leaves/1/target")))
      ((ObjectNode)target).put("role","IDENTITY");
    for(int i=0;i<rows.size();i++){
      boolean last=i==rows.size()-1;
      ((ObjectNode)rows.get(i)).put(first,last?"B":"A").put(second,i==0 || last?"1":"2");
    }
  }

  @ParameterizedTest @CsvSource({"false,false","false,true","true,false","true,true"})
  void aPartialSampleCannotProveAKeyRedundant(boolean grouped,boolean technical) throws Exception {
    var csv=technical?owner.localCsv(2,2,4):new CsvLotFixture(runtime,owner.head.partitionKey,4,false,LotCsvHeldRowsTest::composite);
    if(!technical){
      csv.codes(Map.of(1,"!KEY_REPEATED",2,"!KEY_REPEATED"));
      owner.installOwner(csv,owner.configureOwner());
    }
    receive(csv,grouped);
    publish();
    readings(csv,2,2);
  }

  @ParameterizedTest @CsvSource({"false,false","false,true","true,false","true,true"})
  void theWholeSampleStillProvesRedundancy(boolean grouped,boolean technical) throws Exception {
    var csv=technical?owner.localCsv(2,2,2):owner.installOwner(
        new CsvLotFixture(runtime,owner.head.partitionKey,2,false,LotCsvHeldRowsTest::composite),owner.configureOwner());
    receive(csv,grouped);
    var claim=Objects.requireNonNull(runtime.worker.claim());
    assertThatThrownBy(()->runtime.worker.prepare(claim)).hasMessage(technical?CsvLocalKey.NOT_MINIMAL:"UDP_LOT_INVALID");
    invisible();
  }

  private void invisible(){
    assertThat(db.sql("select count(*) from ouf_udp.lot_visible_object").query(Integer.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_current").query(Integer.class).single()).isZero();
  }

  @ParameterizedTest @ValueSource(strings={"lost","twice","changed","unknown","swapped"})
  void disagreementWithTheOwnerNeverPublishes(String change) throws Exception {
    var csv=CsvLotFixture.manyRows(runtime,owner.head.partitionKey,8);
    csv.codes(Map.of(0,"!COLUMN_COUNT",2,"!KEY_MISSING"));
    owner.head.enabled=false;
    csv.checkAndGrant();
    csv.enqueue();
    runtime.gate.installNext();
    var sent=csv.asset.withArray("rowGroups").deepCopy();
    switch(change){
      case "lost" -> sent.set(0,csv.mapping.at("/groups/0/id"));
      case "twice" -> sent.set(1,sent.get(0));
      case "changed" -> sent.set(0,sent.get(2));
      case "unknown" -> sent.set(0,JSON.getNodeFactory().textNode("!OTHER"));
      case "swapped" -> {
        sent.set(1,sent.get(0));
        sent.set(0,csv.mapping.at("/groups/0/id"));
      }
    }
    csv.prepare(1,null,sent);
    var headers=List.of(str(csv.outcome,"outcomeHash"));
    if(change.equals("swapped")){
      runtime.intake.outcome(csv.outcome,headers);
      var first=csv.deliveries.getFirst();
      assertThat(first.at("/payload/lotOccurrence/ordinal").asInt(-1)).isZero();
      assertThatThrownBy(()->csv.accept(first)).hasMessage("UDP_LOT_INVALID");
      assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Integer.class).single()).isZero();
    }else assertThatThrownBy(()->runtime.intake.outcome(csv.outcome,headers)).hasMessage("UDP_LOT_INVALID");
    runtime.worker.tick();
    invisible();
  }

  static void reference(ObjectNode mapping,ObjectNode plan,JsonNode rows){
    var group=mapping.at("/groups/0");
    String key=str(mapping.at("/include/0"),"field"),ref=str(mapping.at("/include/1"),"field");
    for(var hop:List.of(mapping.at("/nodes/0/path/0"),plan.at("/nodes/0/path/0"))){
      ((ObjectNode)hop).put("recordGroup",str(group,"id")).put("classIri",str(group,"classIri")).putArray("key").add(ref);
    }
    ((ObjectNode)mapping.at("/projections/1")).put("classIri",str(group,"classIri"))
        .put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    for(var row:rows)((ObjectNode)row).put(ref,"absent-target");
    if(rows.size()==3)((ObjectNode)rows.get(2)).put(key,"absent-target");
  }

  @Test void rejectedTargetLeavesTwoOpenLinksAndOneHeldRow() throws Exception {
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,3,true,LotCsvHeldRowsTest::reference);
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,true,2);
    publish();
    assertThat(owner.head.quarantine(csv.query).at("/groups/0/count").asLong()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.lot_open_link").query(Integer.class).single()).isEqualTo(2);
    assertThat(db.sql("select count(*) from ouf_udp.lot_edge").query(Integer.class).single()).isZero();
    for(var item:readings(csv,2,1).get("items"))assertThat(item.get("groups")).isEmpty();
  }

  @ParameterizedTest @CsvSource({"false,false","false,true","true,false","true,true"})
  void missingDestinationIsPrivateEvenWithoutCodes(boolean grouped,boolean coded) throws Exception {
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,coded?3:2,true,(mapping,plan,rows)->{
      reference(mapping,plan,rows);
      if(!coded){
        ((ObjectNode)rows.get(0)).set(str(mapping.at("/include/1"),"field"),rows.get(1).get(str(mapping.at("/include/0"),"field")));
        // What a reference says of its target is the target's own key.
        for(var leaves:List.of(mapping.get("include"),plan.get("leaves")))
          ((ObjectNode)leaves.at("/1/target")).set("propertyIri",leaves.at("/0/target/propertyIri"));
      }
    });
    if(coded)csv.codes(Map.of(2,"!NODE_KEY_MISSING"));
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,grouped);
    if(!coded){
      publish();
      assertThat(db.sql("select count(*) from ouf_udp.lot_object").query(Integer.class).single()).isEqualTo(2);
      assertThat(db.sql("select count(*) from ouf_udp.lot_edge").query(Integer.class).single()).isOne();
      assertThat(db.sql("select count(*) from ouf_udp.lot_open_link").query(Integer.class).single()).isOne();
      return;
    }
    publish();
    var fingerprints=db.sql("""
        select key_hash from ouf_udp.lot_open_link l join ouf_udp.lot_visible_object o
          on o.visible_hash=l.visible_hash and o.urban_object_id=l.origin where relation_iri=:iri and direction='INVERSE'
        """).param("iri",str(csv.mapping.at("/nodes/0/path/0"),"propertyIri")).query(String.class).list();
    assertThat(fingerprints).hasSize(2).containsOnly(fingerprints.getFirst());
    assertThat(fingerprints.getFirst()).matches("sha256:[0-9a-f]{64}");
    assertThat(db.sql("select count(*) from ouf_udp.lot_object").query(Integer.class).single()).isEqualTo(2);
    assertThat(lots.relatedCount(csv.search,LotVisible.READER).get("count").asInt()).isZero();
    var page=readings(csv,2,1);
    for(var item:page.get("items"))assertThat(item.get("groups")).isEmpty();
    assertThat(LotReadings.of(db,csv.search,LotVisible.READER).toString())
        .doesNotContain("absent-target",fingerprints.getFirst(),"openLinks");
    assertThat(LotReadings.same(db,owner.tx,csv.search,"open references")).isPositive();
  }

  /** Below the record met by its key there is one more object, described by the row that refers to it. */
  static void further(ObjectNode mapping,ObjectNode plan,JsonNode rows){
    var node=(ObjectNode)mapping.at("/nodes/0").deepCopy();
    node.put("id","below").put("parent",str(mapping.at("/nodes/0"),"id"));
    reference(mapping,plan,rows);
    mapping.withArray("nodes").add(node);
    ((ObjectNode)plan).set("nodes",mapping.get("nodes").deepCopy());
    mapping.withArray("projections").addObject().put("typeCode","BELOW").put("node","below").put("step",1)
        .put("classIri","urn:linked").put("resolutionStrategy","OCCURRENCE").put("onNoMatch","NONE");
    for(var target:List.of(mapping.at("/include/1/target"),plan.at("/leaves/1/target")))((ObjectNode)target).put("node","below");
    // The last row is the one looked for. It refers to the first.
    ((ObjectNode)rows.get(2)).put(str(mapping.at("/include/1"),"field"),rows.get(0).get(str(mapping.at("/include/0"),"field")).asText());
  }

  /** The key is read as it is, the reference in normal form: one type, one value. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aReferenceReadInAnotherFormatFindsItsRow(boolean grouped) throws Exception {
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,3,true,(mapping,plan,rows)->{
      further(mapping,plan,rows);
      for(var leaf:List.of(mapping.at("/include/1"),plan.at("/leaves/1")))((ObjectNode)leaf).put("reader","TEXT_NFC_TRIM_V1");
    });
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,grouped);
    publish();
    assertThat(db.sql("select count(*) from ouf_udp.lot_open_link").query(Integer.class).single()).isZero();
    assertThat(lots.relatedCount(csv.search,LotVisible.READER).get("count").asInt()).isEqualTo(6);
  }

  @ParameterizedTest @CsvSource({"false,false","false,true","true,false","true,true"})
  void whatIsBelowAMissingRecordDoesNotStopTheFile(boolean grouped,boolean held) throws Exception {
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,3,true,LotCsvHeldRowsTest::further);
    if(held)csv.codes(Map.of(2,"!COLUMN_COUNT"));
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,grouped);
    publish();
    int rows=held?2:3;
    assertThat(db.sql("select count(*) from ouf_udp.lot_object").query(Integer.class).single()).isEqualTo(2*rows);
    assertThat(db.sql("select count(*) from ouf_udp.lot_open_link").query(Integer.class).single()).isEqualTo(held?2:0);
    assertThat(lots.relatedCount(csv.search,LotVisible.READER).get("count").asInt()).isEqualTo(held?0:6);
    readings(csv,rows,held?1:0);
    assertThat(LotReadings.same(db,owner.tx,csv.search,"below a missing record")).isPositive();
  }
}
