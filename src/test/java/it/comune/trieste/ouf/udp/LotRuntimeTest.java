package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotContractTest.vector;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.OffsetDateTime;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/** Real Flyway, lake catalog and transaction boundaries. O and the I outbox are local doubles. */
@SpringBootTest
class LotRuntimeTest {
  static final ObjectNode BUNDLE=vector("esempi/bundle-attesa");
  static final String TENANT=str(BUNDLE.get("scope"),"tenant"), SOURCE=str(BUNDLE.get("scope"),"sourceId");
  @DynamicPropertySource static void properties(DynamicPropertyRegistry r){
    r.add("spring.datasource.url",()->System.getenv("OUF_UDP_DB_URL"));
    r.add("spring.datasource.username",()->System.getenv("OUF_UDP_DB_USER"));
    r.add("spring.datasource.password",()->System.getenv("OUF_UDP_DB_PASSWORD"));
    r.add("ouf.udp.lake.required",()->false);
    r.add("ouf.udp.lake.tenant-id",()->TENANT);
  }
  @TestConfiguration static class Config {
    @Bean HandoffLakeCommitRuntimeTest.Storage storage(){return new HandoffLakeCommitRuntimeTest.Storage();}
  }
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired HandoffIntakeService nativeIntake;
  @Autowired CanonicalMaterializer materializer;
  @Autowired LakeLifecycleService lake;
  @Autowired FrozenContractValidator validator;
  private LotIntake intake;
  private LotContract contract;
  private PublishedRuntimeConfiguration owner;
  private LotPromotion worker;
  private final List<ObjectNode> messages=new ArrayList<>();
  private final ObjectNode event=vector("esempi/esito");

  @BeforeEach void setup() throws Exception {
    db.sql("truncate ouf_udp.lot_profile,ouf_udp.lot_partition cascade").update();
    db.sql("""
        insert into ouf_udp.lot_profile(tenant_id,source_id,bundle_ref,bundle,enabled,outcome_contract)
        values(:t,:s,:r,cast(:b as jsonb),true,'ouf.lot-outcome.v1')
        """).param("t",TENANT).param("s",SOURCE).param("r",str(BUNDLE.get("scope"),"bundleRef"))
        .param("b",BUNDLE.toString()).update();
    contract=new LotContract(validator);
    intake=new LotIntake(db,tx,nativeIntake,contract);
    owner=mock(PublishedRuntimeConfiguration.class);
    worker=new LotPromotion(db,tx,contract,owner,nativeIntake,materializer);
    var refs=Map.of("sourceSchemaRef",str(BUNDLE.get("source"),"sourceSchemaRef"),
        "bundleRef",str(BUNDLE.get("scope"),"bundleRef"),"adapterProfileRef","synthetic:adapter",
        "authorityPolicyRef",str(BUNDLE,"authorityPolicyRef"),
        "semanticPublicationSetRef",str(BUNDLE.at("/model/catalog"),"publicationSetId"));
    var rules=new ArrayList<UdpPorts.PropertyRule>();
    for(var leaf:BUNDLE.get("include")){
      String iri=str(leaf.get("target"),"propertyIri");
      rules.add(new UdpPorts.PropertyRule(iri,iri,CanonicalValueType.XSD+
          ("CONCEPT".equals(str(leaf.get("target"),"role"))?"anyURI":"string"),"OPEN",List.of(SOURCE),null));
    }
    var profiles=new PublishedRuntimeConfiguration.Profiles(
        Map.of("extractionProfile",Map.of("runtime",Map.of("execution",refs)),
            "dataAccessPolicies",List.of(Map.of("scope","RELATIONSHIP","label","OPEN",
                "target",str(BUNDLE.at("/nodes/0/path/0"),"propertyIri")))),null,
        new UdpPorts.MaterializationProfile(str(BUNDLE,"authorityPolicyRef"),rules),null);
    when(owner.lotPublication(BUNDLE)).thenReturn(profiles);
    when(owner.resolveActiveForSource(refs.get("bundleRef"),str(BUNDLE.get("scope"),"typeCode"),SOURCE)).thenReturn(profiles);
    var data=vector("lotto-sintetico");
    var manifest=JSON.createArrayNode();
    for(var entry:data.get("manifest")){
      var item=(ObjectNode)entry;
      String type=str(item,"typeCode");
      var row=data.get("records").get(Integer.parseInt(str(item,"sourceObjectId").substring(0,1)));
      var raw=lake.store(JSON.writeValueAsBytes(row),TENANT,SOURCE,type,"RAW","application/json","AUDIT",
          "OPEN",OffsetDateTime.now().plusDays(365),str(item,"lineageId"));
      var values=JSON.createObjectNode();
      var projection=index(BUNDLE.get("projections"),"typeCode").get(type);
      for(var leaf:BUNDLE.get("include")){
        if(!leaf.at("/target/node").equals(projection.get("node")))continue;
        String iri=str(leaf.get("target"),"propertyIri");
        if("VALUE_MAP_V2".equals(str(leaf,"reader"))){
          if("B".equals(row.get("tono").asText()))values.set(iri,BUNDLE.at("/valueMaps/0/definition/entries/0/concept"));
        }else values.set(iri,row.at(str(leaf,"field")));
      }
      var payload=JSON.createObjectNode().put("handoffId",str(item,"handoffId"))
          .put("ingestionRunId",str(event.get("lot"),"ingestionRunId")).put("ingestionId",UUID.randomUUID().toString())
          .put("lineageId",str(item,"lineageId")).put("acquiredAt","2026-01-02T00:00:00Z").put("operation","UPSERT")
          .put("contentHash",hash(values)).put("rawObjectRef","lake://"+raw.id());
      payload.putObject("sourceIdentity").put("typeCode",type).put("sourceId",SOURCE).put("sourceObjectId",str(item,"sourceObjectId"));
      payload.putObject("changeRepresentation").put("mode","FULL_SNAPSHOT").put("canonicalContentHash",hash(values));
      payload.putArray("dataAccessLabels").addObject().put("labelId","OPEN");
      payload.set("contractRefs",JSON.valueToTree(refs));
      payload.set("canonicalPayload",values);
      item.put("payloadHash",hash(payload));
      manifest.add(item);
      var msg=JSON.createObjectNode().put("contract","ouf.lot-handoff.v1");
      msg.set("lot",event.get("lot"));
      msg.set("item",item);
      msg.set("payload",payload);
      contract.envelope(msg,true);
      messages.add(msg);
    }
    event.put("handoffsHash",hash(manifest));
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    contract.envelope(event,false);
  }

  private long current(){return db.sql("select count(*) from ouf_udp.lot_current").query(Long.class).single();}
  private void stage(){
    var receipt=intake.accept(event,false);
    assertThat(receipt.duplicate()).isFalse();
    assertThat(intake.accept(event,false)).isEqualTo(new LotIntake.Ack(receipt.ref(),true));
    for(var message:messages.reversed()){
      assertThat(worker.claim()).isNull();
      var ack=intake.accept(message,true);
      assertThat(intake.accept(message,true)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
      assertThat(current()).isZero();
    }
    verifyNoInteractions(owner);
  }
  @Test void crashBeforeSwitchFencesOldWorkerAndReplayDoesNotPublishTwice(){
    stage();
    var first=worker.claim();
    var plan=worker.prepare(first);
    tx.executeWithoutResult(status->{worker.publish(first,plan);status.setRollbackOnly();});
    assertThat(current()).isZero();
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()").update();
    var restarted=new LotPromotion(db,tx,contract,owner,nativeIntake,materializer);
    var next=restarted.claim();
    tx.executeWithoutResult(status->worker.publish(first,plan));
    assertThat(current()).isZero();
    var prepared=restarted.prepare(next);
    tx.executeWithoutResult(status->restarted.publish(next,prepared));
    assertThat(current()).isOne();
    assertThat(prepared.document().get("objects").size()).isEqualTo(4);
    assertThat(prepared.document().get("edges").size()).isEqualTo(2);
    assertThat(prepared.document().get("proofs").size()).isOne();
    assertThat(prepared.document().toString()).doesNotContain(" Z ");
    var serving=new LotServing(db);
    var reader=new ServingAuthorizationContext("HUMAN","reviewer",TENANT,
        Set.of("urban.object.read","urban.object.search","urban.object.history.read","urban.relationship.read"),
        Set.of("OPEN"),"decision","request");
    var results=serving.search(str(BUNDLE.get("roots"),"record"),null,10,null,reader);
    assertThat(results).hasSize(2);
    var root=results.getFirst();
    assertThat(serving.project(root,"urban.object.read",reader)).containsKey("properties");
    assertThat(serving.relationships(root,false,null,10,reader).items()).hasSize(1);
    assertThat(serving.history(root,Long.MAX_VALUE,null,10,reader).items()).hasSize(1);
    var restricted=new ServingAuthorizationContext("HUMAN","reviewer",TENANT,
        reader.capabilities(),Set.of(),"decision","request");
    assertThat(serving.project(root,"urban.object.read",restricted)).isNull();
    assertThat(intake.accept(event,false).duplicate()).isTrue();
    var other=vector("esempi/esito-list_changed");
    assertThat(intake.accept(other,false)).isNull();
    assertThat(current()).isOne();
    var blocked=vector("esempi/esito-bloccato");
    ((ObjectNode)blocked.get("lot")).put("baseVisibleHash",hash(List.of("visible",str(event,"outcomeHash"))));
    blocked.put("outcomeHash",unsigned(blocked,"outcomeHash"));
    intake.accept(blocked,false);
    assertThat(worker.claim()).isNull();
    assertThat(current()).isOne();
    var deletion=messages.getFirst().deepCopy();
    deletion.set("lot",blocked.get("lot"));
    var payload=(ObjectNode)deletion.get("payload");
    payload.put("operation","TOMBSTONE").put("handoffId",UUID.randomUUID().toString())
        .put("ingestionRunId",str(blocked.get("lot"),"ingestionRunId")).remove("canonicalPayload");
    ((ObjectNode)deletion.get("item")).put("handoffId",str(payload,"handoffId")).put("payloadHash",hash(payload));
    contract.envelope(deletion,true);
    intake.accept(deletion,true);
    assertThat(current()).isZero();
    assertThat(intake.accept(event,false).duplicate()).isTrue();
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  @Test void canonicalKeyFromSameLotIsOrderIndependentAndNeverPicksTheFirst(){
    stage();
    var prepared=worker.prepare(worker.claim());
    var keyed=BUNDLE.deepCopy();
    ((ObjectNode)keyed.at("/nodes/0/path/0")).putArray("key").add("/codice");
    ((ObjectNode)keyed.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY")
        .put("onNoMatch","QUARANTINE_RELATION");
    var early=new ArrayList<>(prepared.items());
    early.removeFirst();
    var incomplete=event.deepCopy().put("handoffCount",early.size());
    assertThatThrownBy(()->new LotGraph(keyed,incomplete).build(early)).hasMessage("NO_MATCH");
    assertThat(new LotGraph(keyed,event).build(prepared.items().reversed()).get("edges").size()).isEqualTo(2);
    String codeProperty=str(keyed.at("/include/2/target"),"propertyIri");
    for(var item:prepared.items()){
      ((ObjectNode)item.record()).put("codice","E01");
      var values=(ObjectNode)item.payload().get("canonicalPayload");
      if(values.has(codeProperty))values.put(codeProperty,"E01");
    }
    assertThatThrownBy(()->new LotGraph(keyed,event).build(prepared.items())).hasMessage("MULTIPLE_MATCHES");
    assertThat(current()).isZero();
  }

  @Test void durableAckOrderAndRouteCapabilities() throws Exception {
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.require(any(),anyString(),eq(SOURCE),eq(str(event.get("lot"),"ingestionRunId")))).thenReturn(TENANT);
    var api=new LotApi(auth,intake,contract);
    var request=new org.springframework.mock.web.MockHttpServletRequest();
    var outcome=api.outcome(JSON.writeValueAsBytes(event),request);
    assertThat(outcome.getStatusCode().value()).isEqualTo(200);
    assertThat(LotIntake.map(JSON.valueToTree(outcome.getBody()))).containsOnlyKeys("receiptRef","duplicate","outcomeHash");
    var bytes=JSON.writeValueAsBytes(messages.getFirst());
    var ack=api.handoff(bytes,request);
    assertThat(ack.getStatusCode().value()).isEqualTo(201);
    var receipt=LotIntake.map(JSON.valueToTree(ack.getBody()));
    assertThat(receipt).containsOnlyKeys("receiptRef","duplicate","durable").containsEntry("durable",true);
    assertThat(LotIntake.map(JSON.valueToTree(api.handoff(bytes,request).getBody())))
        .containsEntry("duplicate",true).containsEntry("receiptRef",receipt.get("receiptRef"));
    verify(auth).require(request,LotApi.WRITE,SOURCE,str(event.get("lot"),"ingestionRunId"));
    verify(auth,times(2)).require(request,"udp.candidate.write",SOURCE,str(event.get("lot"),"ingestionRunId"));
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_final").query(Long.class).single()).isZero();
  }

  @Test void reportDurableReplayP99(){
    stage();
    var samples=new long[100];
    for(int i=0;i<samples.length;i++){
      long start=System.nanoTime();
      var receipt=intake.accept(messages.get(i%messages.size()),true);
      samples[i]=System.nanoTime()-start;
      assertThat(receipt.duplicate()).isTrue();
    }
    Arrays.sort(samples);
    System.out.println("UDP_LOT_LOCAL_POSTGRES_DUPLICATE_ACK_P99_NS="+samples[98]);
  }

  @Test void hoursLongPauseAndRecoveryRecheckTheFence(){
    stage();
    when(owner.lotPublication(BUNDLE)).thenThrow(PublicationAccessFailure.status(503,"14400",java.time.Instant.now()));
    worker.tick();
    assertThat(db.sql("select due>=clock_timestamp()+interval '3 hours' from ouf_udp.lot_candidate")
        .query(Boolean.class).single()).isTrue();
    assertThat(worker.claim()).isNull();
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp(),deadline=deadline-interval '4 hours'").update();
    var newClaim=worker.claim();
    assertThat(newClaim.attempt()).isEqualTo(2);
    db.sql("update ouf_udp.lot_candidate set deadline=clock_timestamp()-interval '1 second'").update();
    assertThat(worker.claim()).isNull();
    assertThat(db.sql("select reason from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("EXHAUSTED");
  }

  @Test void revokedBetweenPreparationAndCommit(){
    stage();
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    db.sql("update ouf_udp.lot_profile set revoked=true").update();
    tx.executeWithoutResult(status->worker.publish(claim,prepared));
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isZero();
  }

  @Test void pausedSourceRevocationSurvivesReplay(){
    stage();
    when(owner.lotPublication(BUNDLE)).thenThrow(PublicationAccessFailure.network());
    worker.tick();
    assertThat(worker.claim()).isNull();
    db.sql("update ouf_udp.lot_profile set revoked=true").update();
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()").update();
    assertThat(worker.claim()).isNull();
    assertThatThrownBy(()->intake.accept(event,false)).isInstanceOf(ResponseStatusException.class);
    assertThat(current()).isZero();
  }

  @Test void finiteBudgetAndSourceMismatch(){
    var other=event.deepCopy();
    ((ObjectNode)other.at("/lot/scope")).put("sourceId","unauthorized");
    other.put("outcomeHash",unsigned(other,"outcomeHash"));
    assertThatThrownBy(()->intake.accept(other,false)).isInstanceOf(ResponseStatusException.class);
    stage();
    db.sql("update ouf_udp.lot_candidate set attempts=127").update();
    when(owner.lotPublication(BUNDLE)).thenThrow(PublicationAccessFailure.network());
    worker.tick();
    assertThat(intake.accept(event,false).duplicate()).isTrue();
    assertThat(db.sql("select reason from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("EXHAUSTED");
    assertThat(current()).isZero();
  }
}
