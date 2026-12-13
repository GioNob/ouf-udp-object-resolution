package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotDeltaFixture.*;
import static it.comune.trieste.ouf.udp.LotDeltaGraph.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Inherited by the database-gated nested suite of LotDeltaGraphTest. */
@SpringBootTest(classes={UdpApplication.class,LotRuntimeTest.Config.class})
abstract class LotDeltaPostgres {
  @DynamicPropertySource static void properties(DynamicPropertyRegistry registry){LotRuntimeTest.properties(registry);}
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  private LotRuntimeTest fixture;
  private LotHead head;
  private ObjectNode query;
  private Run delta,snapshot;
  private String visible,nativeGraph;
  private final MockEnvironment settings=new MockEnvironment()
      .withProperty("ouf.udp.deferred-visibility.enabled","true")
      .withProperty("ouf.udp.deferred-visibility.periodic-enabled","true")
      .withProperty("OUF_PERIODIC_V_QUALIFICATION","true")
      .withProperty("ouf.udp.deferred-visibility.delta-proof-enabled","true");

  @BeforeEach void setup() throws Exception {
    assertTrue(db.sql("select postgis_full_version()").query(String.class).single().contains("POSTGIS"));
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.periodicIdentityConfigured()).thenReturn(true);
    when(auth.periodicTenant(TENANT)).thenReturn(true);
    head=new LotHead(db,tx,auth);
    head.enabled=true;
    fixture=new LotRuntimeTest();
    beans.autowireBean(fixture);
    head.partitionKey=str(fixture.event.get("lot"),"partitionKey");
    fixture.setup(head);
    query=JSON.createObjectNode().put("partitionKey",head.partitionKey);
    query.set("scope",BUNDLE.get("scope"));
    var deliveries=fixture.deliveries(fixture.event,1);
    var promoted=promote(fixture.event,deliveries);
    visible=str(head.readHead(query),"visibleHash");
    var roots=new HashMap<Long,String>();
    for(var c:promoted.items())if(c.position().step()==0)roots.put(c.position().ordinal(),c.sourceObject());
    nativeGraph=LotDeltaProjection.project(promoted.document(),promoted.items(),roots,List.of()).get("graphHash");
    var base=inputs(deliveries);
    var full=successor();
    var next=inputs(fixture.deliveries(full,Math.toIntExact(PROFILE.snapshotGeneration())));
    delta=evidence(PROFILE,BUNDLE,successor(),List.of(),base,true);
    snapshot=evidence(PROFILE,BUNDLE,full,next,next,false);
  }

  private ObjectNode successor(){
    var event=fixture.event.deepCopy();
    ((ObjectNode)event.get("lot")).put("sequenceNo",2).put("baseVisibleHash",visible)
        .put("lotId",UUID.randomUUID().toString()).put("ingestionRunId",UUID.randomUUID().toString());
    return event;
  }

  private List<Input> inputs(List<ObjectNode> deliveries){
    var inputs=new ArrayList<Input>();
    for(var d:deliveries){
      var p=d.get("payload");
      var raw=fixture.nativeIntake.sourceRaw(LotIntake.map(p),LotIntake.map(p.get("sourceIdentity")));
      inputs.add(new Input(p,fixture.nativeIntake.lotRaw(raw)));
    }
    return inputs;
  }

  private LotPromotion.Prepared promote(ObjectNode event,List<ObjectNode> deliveries){
    fixture.intake.accept(event,false,null);
    for(var d:deliveries)fixture.intake.accept(d,true,str(d.get("item"),"handoffId"));
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    return prepared;
  }

  private Receipt prove(){
    return new LotDeltaProof(db,tx,head,fixture.worker,fixture.nativeIntake,settings).qualify(query,PROFILE,delta,snapshot);
  }

  private void unchanged(){
    assertEquals(visible,str(head.readHead(query),"visibleHash"));
    assertEquals(1L,db.sql("select count(*) from ouf_udp.lot_current").query(Long.class).single().longValue());
    assertEquals(1L,db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single().longValue());
    assertEquals(fixture.event.path("handoffCount").asLong(),
        db.sql("select count(*) from ouf_udp.lot_final").query(Long.class).single().longValue());
  }

  @Test void crashDuringReadAndConcurrentReplaysLeaveOneNativeGeneration() throws Exception {
    var profiles=fixture.owner.lotPublication(BUNDLE);
    doThrow(new AssertionError("synthetic crash")).doReturn(profiles).when(fixture.owner).lotPublication(BUNDLE);
    assertThrows(AssertionError.class,this::prove);
    unchanged();
    try(var pool=Executors.newFixedThreadPool(2)){
      var first=pool.submit(this::prove);
      var second=pool.submit(this::prove);
      var receipt=first.get(20,TimeUnit.SECONDS);
      assertEquals("EQUIVALENT",receipt.status());
      assertEquals(nativeGraph,str(receipt.indexes().getFirst(),"graphHash"));
      assertEquals(receipt,second.get(20,TimeUnit.SECONDS));
      assertEquals(receipt,prove());
    }
    unchanged();
  }

  @Test void nativePromotionBetweenLockedReadsInvalidatesLateProof() throws Exception {
    var entered=new CountDownLatch(1);
    var resume=new CountDownLatch(1);
    var profiles=fixture.owner.lotPublication(BUNDLE);
    doAnswer(call->{
      assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
      entered.countDown();
      assertTrue(resume.await(20,TimeUnit.SECONDS));
      return profiles;
    }).doReturn(profiles).when(fixture.owner).lotPublication(BUNDLE);
    try(var pool=Executors.newSingleThreadExecutor()){
      var late=pool.submit(this::prove);
      try{
        assertTrue(entered.await(10,TimeUnit.SECONDS));
        var event=successor();
        promote(event,fixture.deliveries(event));
        assertNotEquals(visible,str(head.readHead(query),"visibleHash"));
      }finally{resume.countDown();}
      assertEquals("HELD",late.get(20,TimeUnit.SECONDS).status());
      assertEquals("HELD",prove().status());
    }
    assertEquals(1L,db.sql("select count(*) from ouf_udp.lot_current").query(Long.class).single().longValue());
  }

  @Test void waitingCandidateCannotReturnCachedSuccess(){
    assertEquals("EQUIVALENT",prove().status());
    var next=successor();
    fixture.deliveries(next);
    fixture.intake.accept(next,false,null);
    assertEquals("HELD",prove().status());
    unchanged();
  }

  @Test void vetoDuringProofInvalidatesSuccessWithoutWaitingCandidate(){
    assertEquals("EQUIVALENT",prove().status());
    var profiles=fixture.owner.lotPublication(BUNDLE);
    var veto=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT)
        .put("sourceId",SOURCE).put("bundleRef",str(BUNDLE.get("scope"),"bundleRef")).put("sequence",1)
        .put("version",UUID.randomUUID().toString()).put("effectiveAt",Instant.now().toString());
    doAnswer(call->{
      assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
      assertEquals(200,fixture.deliver("onboarding","withdrawals",veto).getStatusCode().value());
      return profiles;
    }).doReturn(profiles).when(fixture.owner).lotPublication(BUNDLE);
    var inFlight=prove();
    assertEquals("HELD",inFlight.status());
    assertEquals("HELD",prove().status());
    assertEquals(0L,db.sql("select count(*) from ouf_udp.lot_visible_object").query(Long.class).single().longValue());
    assertEquals(1L,db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single().longValue());
  }

  @Test void externalVersionIsFencedEvenWithIdenticalLocalObjectCount(){
    var profiles=fixture.owner.lotPublication(BUNDLE);
    doAnswer(call->{
      db.sql("update ouf_udp.lot_availability set generation=generation+1").update();
      return profiles;
    }).doReturn(profiles).when(fixture.owner).lotPublication(BUNDLE);
    var receipt=prove();
    assertEquals("HELD",receipt.status());
    assertTrue(receipt.snapshotRequired());
    assertEquals("EQUIVALENT",prove().status());
    unchanged();
  }

  @Test void pendingExplicitDeleteHidesTheOldGenerationEvenOnReplay(){
    assertEquals("EQUIVALENT",prove().status());
    var next=successor();
    var delivery=fixture.deliveries(next).stream().filter(d->d.at("/payload/lotOccurrence/step").asInt()==0)
        .findFirst().orElseThrow();
    var payload=(ObjectNode)delivery.get("payload");
    var identity=(ObjectNode)payload.get("sourceIdentity");
    var raw=JSON.createObjectNode().put("id",str(identity,"sourceObjectId")).put("revision",2)
        .put("changedAt","2026-01-03T00:00:00Z").put("op","DELETE");
    identity.put("sourceRevision","2").put("observedAt",str(raw,"changedAt"));
    ((ObjectNode)payload.get("apiObservation")).put("itemSha256",ApiObservation.itemHash(raw));
    var stored=fixture.lake.store(raw.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),
        TENANT,SOURCE,str(identity,"typeCode"),"RAW","application/json","AUDIT","OPEN",
        java.time.OffsetDateTime.now().plusDays(365),str(payload,"lineageId"));
    payload.put("operation","TOMBSTONE").put("rawObjectRef","lake://"+stored.id()).remove("canonicalPayload");
    ((ObjectNode)delivery.get("item")).put("payloadHash",hash(payload));
    for(boolean replay:List.of(false,true)){
      var ack=fixture.intake.accept(delivery,true,str(payload,"handoffId"));
      assertEquals(replay,ack.duplicate());
      assertEquals("HELD",prove().status());
      assertEquals(0L,db.sql("select count(*) from ouf_udp.lot_current").query(Long.class).single().longValue());
      assertEquals(1L,db.sql("select count(*) from ouf_udp.lot_tombstone").query(Long.class).single().longValue());
    }
  }
}
