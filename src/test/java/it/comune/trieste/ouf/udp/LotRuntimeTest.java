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
    db.sql("truncate ouf_udp.lot_profile,ouf_udp.lot_partition,ouf_udp.lot_attestation,ouf_udp.lot_authority_event,ouf_udp.lot_authority_fault cascade").update();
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
        Map.of("bundleVersion","1","objectTypes",List.of(Map.of("schemaRef",refs.get("sourceSchemaRef"))),
            "extractionProfile",Map.of("runtime",Map.of("execution",refs),
                "projection",Map.of("MOD",List.of("/sigla","/tono","/codice","/nome"))),
            "dataAccessPolicies",List.of(Map.of("scope","RELATIONSHIP","label","OPEN",
                "target",str(BUNDLE.at("/nodes/0/path/0"),"propertyIri")))),null,
        new UdpPorts.MaterializationProfile(str(BUNDLE,"authorityPolicyRef"),rules),null);
    LotCompatibility.nativePins(BUNDLE,profiles);
    for(String key:List.of("sourceSchemaRef","authorityPolicyRef")){
      ObjectNode bad=JSON.valueToTree(profiles.bundle());
      ((ObjectNode)bad.at("/extractionProfile/runtime/execution")).put(key,"synthetic:drift");
      var drifted=new PublishedRuntimeConfiguration.Profiles(LotIntake.map(bad),null,profiles.materialization(),null);
      assertThatThrownBy(()->LotCompatibility.nativePins(BUNDLE,drifted)).isInstanceOf(IllegalArgumentException.class);
    }
    when(owner.lotPublication(BUNDLE)).thenReturn(profiles);
    var candidate=JSON.createObjectNode();
    candidate.set("mapping",BUNDLE);
    candidate.putObject("publication").put("tenantId",TENANT).put("sourceId",SOURCE).set("bundle",JSON.valueToTree(profiles.bundle()));
    var evidence=candidate.putObject("evidence").put("receiptRef",str(BUNDLE.at("/model/approval"),"receiptRef"))
        .put("decisionRef","synthetic:approval").put("historyAvailable",true);
    evidence.set("contracts",JSON.valueToTree(LotCompatibility.CONTRACTS));
    evidence.set("contractRefs",JSON.valueToTree(refs));
    for(String k:List.of("configurationHash","configRevision","onboardingVersionId","generation","bundleHash"))
      evidence.set(k,BUNDLE.get(k));
    when(owner.lotCandidate(eq(BUNDLE),any())).thenReturn(profiles);
    var authorization=mock(RuntimeIntakeAuthorization.class);
    when(authorization.require(any(),eq(LotCompatibility.CHECK),eq(SOURCE),isNull())).thenReturn(TENANT);
    var gate=new LotCompatibility(authorization,contract,owner,db,tx);
    var response=gate.checkMapping(JSON.writeValueAsBytes(candidate),new org.springframework.mock.web.MockHttpServletRequest());
    assertThat(response.getStatusCode().value()).isEqualTo(200);
    assertThat(db.sql("select count(*) from ouf_udp.lot_profile").query(Long.class).single()).isZero();
    var udp=JSON.createObjectNode();
    ((Map<?,?>)response.getBody()).forEach((key,value)->{
      if(value instanceof Number number)udp.put(key.toString(),number.intValue());
      else if(value instanceof Boolean bool)udp.put(key.toString(),bool);
      else if(value instanceof java.sql.Timestamp ts)udp.put(key.toString(),ts.toInstant().toString());
      else udp.put(key.toString(),value.toString());
    });
    var ingestion=udp.deepCopy().put("consumer","INGESTION_RUNTIME").put("attestationRef",UUID.randomUUID().toString());
    for(String producer:List.of("ONBOARDING","AUTHORIZATION"))authority(producer,1,false);
    gate.installNext();
    assertThat(db.sql("select count(*) from ouf_udp.lot_profile").query(Long.class).single()).isZero();
    db.sql("""
        insert into ouf_udp.lot_install_request(attestation_ref,candidate_hash,mapping,attestations)
        values(:ref,:hash,cast(:b as jsonb),cast(:pair as jsonb))
        """).param("ref",UUID.fromString(str(udp,"attestationRef"))).param("hash",hash(candidate))
        .param("b",BUNDLE.toString()).param("pair",JSON.createArrayNode().add(udp).add(ingestion).toString()).update();
    gate.installNext();
    assertThat(db.sql("select state from ouf_udp.lot_install_job").query(String.class).single()).isEqualTo("INSTALLED");
    clearInvocations(owner);
    var data=vector("lotto-sintetico");
    var manifest=JSON.createArrayNode();
    for(var entry:data.get("manifest")){
      var item=(ObjectNode)entry;
      String type=str(item,"typeCode");
      var row=data.get("records").get(Integer.parseInt(str(item,"sourceObjectId").substring(0,1)));
      int ordinal=Integer.parseInt(str(item,"sourceObjectId").substring(0,1));
      var original=JSON.createObjectNode().put("id","r"+ordinal).put("op","UPSERT")
          .put("changedAt","2026-01-02T00:00:00Z").put("revision",1);
      original.set("properties",row);
      item.put("handoffId","api:"+hash(str(item,"handoffId")).substring(7));
      var raw=lake.store(JSON.writeValueAsBytes(original),TENANT,SOURCE,type,"RAW","application/json","AUDIT",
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
      payload.putObject("lotOccurrence").put("ordinal",ordinal).put("group","all").put("node",str(projection,"node"))
          .put("step",projection.path("step").intValue()).putArray("indices");
      var pos=LotOccurrence.parse(payload);
      item.put("sourceObjectId",pos.step()==0?str(original,"id"):pos.key(pos.row(event.get("lot"),BUNDLE)));
      payload.putObject("sourceIdentity").put("typeCode",type).put("sourceId",SOURCE).put("sourceObjectId",str(item,"sourceObjectId"))
          .put("sourceRevision","1").put("observedAt",str(original,"changedAt"));
      payload.putObject("apiObservation").put("schema","ouf.api-observation.v1").put("kind","EVENT")
          .put("epoch","synthetic").put("renderedSchemaVersion","1").put("itemSha256",ApiObservation.itemHash(original))
          .putNull("generation").putNull("snapshotAt");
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
    var sorted=new ArrayList<JsonNode>();
    manifest.forEach(sorted::add);
    sorted.sort(Comparator.comparing(i->str(i,"handoffId")));
    event.put("handoffsHash",hash(sorted));
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    contract.envelope(event,false);
  }

  private void authority(String producer,long sequence,boolean denied){
    db.sql("""
        insert into ouf_udp.lot_authority_event(producer,event_id,tenant_id,source_id,bundle_ref,version,seq,
          effective_at,fresh_until,denied) values(:owner,gen_random_uuid(),:t,:s,:r,3,:n,clock_timestamp(),
          clock_timestamp()+interval '24 hours',:deny)
        """).param("owner",producer).param("t",TENANT).param("s",SOURCE).param("r",str(BUNDLE.get("scope"),"bundleRef"))
        .param("n",sequence).param("deny",denied).update();
  }
  private LotIntake.Ack accept(JsonNode body,boolean delivery){
    return intake.accept(body,delivery,delivery?str(body.get("item"),"handoffId"):null);
  }
  private long current(){return db.sql("select count(*) from ouf_udp.lot_current").query(Long.class).single();}
  private void stage(){
    var receipt=accept(event,false);
    assertThat(receipt.duplicate()).isFalse();
    assertThat(accept(event,false)).isEqualTo(new LotIntake.Ack(receipt.ref(),true));
    for(var message:messages.reversed()){
      assertThat(worker.claim()).isNull();
      var ack=accept(message,true);
      assertThat(accept(message,true)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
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
    assertThat(accept(event,false).duplicate()).isTrue();
    var other=vector("esempi/esito-list_changed");
    assertThat(accept(other,false)).isNull();
    assertThat(current()).isOne();
    var blocked=vector("esempi/esito-bloccato");
    ((ObjectNode)blocked.get("lot")).put("baseVisibleHash",hash(List.of("visible",str(event,"outcomeHash"))));
    blocked.put("outcomeHash",unsigned(blocked,"outcomeHash"));
    accept(blocked,false);
    assertThat(worker.claim()).isNull();
    assertThat(current()).isOne();
    var deletion=messages.stream().filter(m->m.at("/payload/lotOccurrence/step").asInt()==0).findFirst().orElseThrow().deepCopy();
    deletion.set("lot",blocked.get("lot"));
    var payload=(ObjectNode)deletion.get("payload");
    var original=JSON.createObjectNode().put("id",str(payload.get("sourceIdentity"),"sourceObjectId"))
        .put("changedAt","2026-01-03T00:00:00Z").put("op","DELETE").put("revision",2);
    ((ObjectNode)payload.get("sourceIdentity")).put("sourceRevision","2").put("observedAt",str(original,"changedAt"));
    ((ObjectNode)payload.get("apiObservation")).put("itemSha256",ApiObservation.itemHash(original));
    var retired=lake.store(original.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),TENANT,SOURCE,"MOD","RAW",
        "application/json","AUDIT","OPEN",OffsetDateTime.now().plusDays(365),str(payload,"lineageId"));
    payload.put("rawObjectRef","lake://"+retired.id()).put("operation","TOMBSTONE").put("handoffId","api:"+hash(original).substring(7))
        .put("ingestionRunId",str(blocked.get("lot"),"ingestionRunId")).remove("canonicalPayload");
    ((ObjectNode)deletion.get("item")).put("handoffId",str(payload,"handoffId")).put("payloadHash",hash(payload));
    contract.envelope(deletion,true);
    accept(deletion,true);
    assertThat(current()).isZero();
    assertThat(accept(event,false).duplicate()).isTrue();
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
    early.remove(early.stream().filter(c->c.position().step()>0).findFirst().orElseThrow());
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
    assertThatThrownBy(()->api.handoff(bytes,request)).isInstanceOf(ResponseStatusException.class);
    request.addHeader("Idempotency-Key","synthetic:key");
    var ack=api.handoff(bytes,request);
    assertThat(ack.getStatusCode().value()).isEqualTo(201);
    var receipt=LotIntake.map(JSON.valueToTree(ack.getBody()));
    assertThat(receipt).containsOnlyKeys("receiptRef","duplicate","durable").containsEntry("durable",true);
    assertThat(LotIntake.map(JSON.valueToTree(api.handoff(bytes,request).getBody())))
        .containsEntry("duplicate",true).containsEntry("receiptRef",receipt.get("receiptRef"));
    verify(auth).require(request,LotApi.WRITE,SOURCE,str(event.get("lot"),"ingestionRunId"));
    verify(auth,times(3)).require(request,"udp.candidate.write",SOURCE,str(event.get("lot"),"ingestionRunId"));
    assertThat(intake.accept(messages.getFirst(),true,"another-key")).isNull();
    assertThat(intake.accept(messages.getLast(),true,"synthetic:key")).isNull();
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_final").query(Long.class).single()).isZero();
  }

  @Test void reportDurableReplayP99(){
    stage();
    var samples=new long[100];
    for(int i=0;i<samples.length;i++){
      long start=System.nanoTime();
      var receipt=accept(messages.get(i%messages.size()),true);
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
    assertThatThrownBy(()->accept(event,false)).isInstanceOf(ResponseStatusException.class);
    assertThat(current()).isZero();
  }

  @Test void finiteBudgetAndSourceMismatch(){
    var other=event.deepCopy();
    ((ObjectNode)other.at("/lot/scope")).put("sourceId","unauthorized");
    other.put("outcomeHash",unsigned(other,"outcomeHash"));
    assertThatThrownBy(()->accept(other,false)).isInstanceOf(ResponseStatusException.class);
    stage();
    db.sql("update ouf_udp.lot_candidate set attempts=127").update();
    when(owner.lotPublication(BUNDLE)).thenThrow(PublicationAccessFailure.network());
    worker.tick();
    assertThat(accept(event,false).duplicate()).isTrue();
    assertThat(db.sql("select reason from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("EXHAUSTED");
    assertThat(current()).isZero();
  }

  @Test void authorityGapAndWithdrawalDenyServingFeedAndReplay(){
    stage();
    worker.tick();
    assertThat(current()).isOne();
    var serving=new LotServing(db);
    var reader=new ServingAuthorizationContext("HUMAN","reviewer",TENANT,
        Set.of("urban.object.read","urban.object.search"),Set.of("OPEN"),"decision","request");
    var cached=serving.search(str(BUNDLE.get("roots"),"record"),null,10,null,reader).getFirst();
    String handoff=str(messages.getFirst().get("item"),"handoffId"),run=str(event.get("lot"),"ingestionRunId");
    org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",true);
    try{
      var page=nativeIntake.outcomes(TENANT,SOURCE,run,0,2);
      assertThat(page).containsOnlyKeys("schema","items","hasMore","nextAfter").containsEntry("hasMore",true);
      assertThat(((List<?>)page.get("items")).size()).isEqualTo(2);
      assertThat(nativeIntake.handoff(handoff)).containsEntry("source_id",SOURCE)
          .containsEntry("ingestion_run_id",run).containsEntry("conclusions",List.of());
      authority("ONBOARDING",3,false);
      assertThat(current()).isZero();
      assertThat(serving.project(cached,"urban.object.read",reader)).isNull();
      assertThatThrownBy(()->accept(event,false)).isInstanceOf(ResponseStatusException.class);
      authority("ONBOARDING",2,false);
      assertThat(current()).isOne();
      authority("AUTHORIZATION",2,true);
      assertThat(current()).isZero();
      assertThat(nativeIntake.outcomes(TENANT,SOURCE,run,0,100)).containsEntry("items",List.of());
      assertThatThrownBy(()->nativeIntake.handoff(handoff)).isInstanceOf(ResponseStatusException.class);
      assertThatThrownBy(()->accept(messages.getFirst(),true)).isInstanceOf(ResponseStatusException.class);
    }finally{org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",false);}
  }

  @Test void concurrentHumanSessionsHaveOneWinnerAndPreserveExhaustedHistory() throws Exception {
    stage();
    var stale=worker.claim();
    var prepared=worker.prepare(stale);
    db.sql("update ouf_udp.lot_candidate set deadline=clock_timestamp()-interval '1 second'").update();
    assertThat(worker.claim()).isNull();
    var recovery=new LotRecovery(db,tx,mock(HumanReviewBrowserGuard.class));
    var human=new TrustedHumanContext("HUMAN","reviewer",TENANT,Set.of(MaterializationRecoveryService.CAPABILITY),
        "synthetic:decision","synthetic:request");
    var command=new LotRecovery.Renewal(UUID.randomUUID(),1,"Dependency restored",3,3600);
    var service=new TrustedHumanContext("SERVICE","worker",TENANT,human.capabilities(),"decision","request");
    assertThatThrownBy(()->recovery.apply(stale.scope().id(),command,service,r->{})).isInstanceOf(SecurityException.class);
    try(var pool=java.util.concurrent.Executors.newFixedThreadPool(2)){
      java.util.concurrent.Callable<Integer> attempt=()->{
        try{
          recovery.apply(stale.scope().id(),new LotRecovery.Renewal(UUID.randomUUID(),1,"Dependency restored",3,3600),human,r->{});
          return 1;
        }catch(ResponseStatusException conflict){
          assertThat(conflict.getStatusCode().value()).isEqualTo(409);
          return 0;
        }
      };
      var first=pool.submit(attempt);
      var other=pool.submit(attempt);
      assertThat(first.get()+other.get()).isOne();
    }
    tx.executeWithoutResult(status->worker.publish(stale,prepared));
    assertThat(current()).isZero();
    assertThat(db.sql("select cumulative_attempts from ouf_udp.lot_renewal").query(Long.class).single()).isOne();
    worker.tick();
    assertThat(current()).isOne();
    assertThat(db.sql("select total_attempts from ouf_udp.lot_candidate").query(Long.class).single()).isEqualTo(2);
  }

  @Test void availabilityWakesOnlyWaitingRelationsWithinTheirBudget(){
    stage();
    var first=worker.claim();
    db.sql("update ouf_udp.lot_candidate set state='WAITING',reason='NO_MATCH',due=clock_timestamp()").update();
    assertThat(worker.claim()).isNull();
    db.sql("insert into ouf_udp.lot_availability values(:r,1)").param("r",first.scope().ref()).update();
    var resumed=worker.claim();
    assertThat(resumed.attempt()).isEqualTo(2);
    assertThat(resumed.fence()).isGreaterThan(first.fence());
    assertThat(worker.claim()).isNull();
  }
}
