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
  static final ObjectNode BUNDLE=(ObjectNode)vector("onboarding").get("mapping");
  static final String TENANT=str(BUNDLE.get("scope"),"tenant"), SOURCE=str(BUNDLE.get("scope"),"sourceId");
  @DynamicPropertySource static void properties(DynamicPropertyRegistry r){
    r.add("spring.flyway.locations",()->"classpath:db/migration,classpath:db/lot");
    r.add("spring.datasource.url",()->System.getenv("OUF_UDP_DB_URL"));
    r.add("spring.datasource.username",()->System.getenv("OUF_UDP_DB_USER"));
    r.add("spring.datasource.password",()->System.getenv("OUF_UDP_DB_PASSWORD"));
    r.add("ouf.udp.lake.required",()->false);
    r.add("ouf.udp.lake.tenant-id",()->TENANT);
    // BulkLot keeps its originals in a storage of its own: here the periodic check would find them all missing.
    r.add("ouf.udp.lake.maintenance.initial-delay-ms",()->"86400000");
  }
  @TestConfiguration static class Config {
    // Both lot contexts reuse VERIFIED locators in the same PostgreSQL catalog.
    private static final HandoffLakeCommitRuntimeTest.Storage LOT_STORAGE=new HandoffLakeCommitRuntimeTest.Storage();
    @Bean HandoffLakeCommitRuntimeTest.Storage storage(){return LOT_STORAGE;}
  }
  @Autowired JdbcClient db;
  @Autowired ApiQuarantineService quarantine;
  @Autowired org.flywaydb.core.Flyway flyway;
  @Autowired TransactionTemplate tx;
  @Autowired HandoffIntakeService nativeIntake;
  @Autowired CanonicalMaterializer materializer;
  @Autowired LakeLifecycleService lake;
  @Autowired LakeCatalogRepository catalog;
  @Autowired FrozenContractValidator validator;
  LotIntake intake;
  LotContract contract;
  PublishedRuntimeConfiguration owner;
  LotPromotion worker;
  RuntimeIntakeAuthorization authorization;
  LotControl control;
  LotCompatibility gate;
  ObjectNode installedQuery;
  ObjectNode checkedCandidate;
  private final List<ObjectNode> messages=new ArrayList<>();
  final ObjectNode event=outcome("esito");

  private static ObjectNode outcome(String name){
    var event=LotContractTest.outcome(name);
    var lot=(ObjectNode)event.get("lot");
    lot.set("scope",BUNDLE.get("scope").deepCopy());
    lot.set("bundleHash",BUNDLE.get("bundleHash"));
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    return event;
  }

  @BeforeEach void setup() throws Exception {setup(new LotHead(db,tx,new RuntimeIntakeAuthorization(TENANT)));}

  void setup(LotHead head) throws Exception {
    setupPending(head);
    if(!head.enabled)assertThatThrownBy(()->gate.installed("ONBOARDING",request(installedQuery)))
        .isInstanceOf(ResponseStatusException.class);
    gate.installNext();
    if(!head.enabled)for(String issuer:List.of("ONBOARDING","AUTHORIZATION")){
      JsonNode proof=JSON.valueToTree(gate.installed(issuer,request(installedQuery)).getBody());
      assertThat(proof).isEqualTo(installedQuery.deepCopy().put("state","INSTALLED"));
      assertThatThrownBy(()->gate.installed(issuer,request(installedQuery.deepCopy().put("candidateHash",hash("other")))))
          .isInstanceOf(ResponseStatusException.class);
    }
    assertThat(db.sql("select state from ouf_udp.lot_install_job").query(String.class).single()).isEqualTo("INSTALLED");
    clearInvocations(owner);
    prepareMessages();
  }

  void setupPending(LotHead head) throws Exception {
    setupPending(head,false);
  }

  void setupPending(LotHead head,boolean renewCheck) throws Exception {
    // V84 membership has no FK to lot_generation. CASCADE alone leaves old members behind.
    db.sql("truncate ouf_udp.lot_kept_object,ouf_udp.lot_reference_definition,ouf_udp.lot_reference_decision,ouf_udp.lot_reference_install").update();
    db.sql("truncate ouf_udp.lot_object,ouf_udp.lot_edge,ouf_udp.lot_stable_key,ouf_udp.lot_external_edge,ouf_udp.codelist_property_state,ouf_udp.codelist_recheck,ouf_udp.lot_profile,ouf_udp.lot_partition,ouf_udp.lot_attestation,ouf_udp.lot_authority_event,ouf_udp.lot_authority_late,ouf_udp.lot_authority_fault,ouf_udp.lot_control,ouf_udp.lot_v62,ouf_udp.lot_stream_fault cascade").update();
    contract=new LotContract(validator);
    intake=new LotIntake(db,tx,nativeIntake,contract);
    intake.head=head;
    owner=mock(PublishedRuntimeConfiguration.class);
    worker=new LotPromotion(db,tx,contract,owner,nativeIntake,materializer);
    worker.head=head;
    var rules=new ArrayList<UdpPorts.PropertyRule>();
    for(var leaf:BUNDLE.get("include")){
      String iri=str(leaf.get("target"),"propertyIri");
      rules.add(new UdpPorts.PropertyRule(iri,iri,CanonicalValueType.XSD+
          ("CONCEPT".equals(str(leaf.get("target"),"role"))?"anyURI":"string"),"OPEN",List.of(SOURCE),null));
    }
    var candidate=vector("onboarding");
    if(head.enabled){
      ((ObjectNode)candidate.at("/publication/source")).put("sourceKind","EXTERNAL_API").put("acquisitionMode","PULL");
      ((ObjectNode)candidate.at("/publication/syncProfile")).put("pollInterval","PT1M");
    }
    var evidence=(ObjectNode)candidate.get("evidence");
    evidence.remove("attestations");
    checkedCandidate=candidate.deepCopy();
    String digest=hash(candidate);
    var profiles=new PublishedRuntimeConfiguration.Profiles(LotIntake.map(candidate.get("publication")),null,
        new UdpPorts.MaterializationProfile(str(BUNDLE,"authorityPolicyRef"),rules),null);
    LotCompatibility.nativePins(BUNDLE,profiles);
    for(String key:List.of("sourceSchemaRef","authorityPolicyRef")){
      ObjectNode bad=JSON.valueToTree(profiles.bundle());
      ((ObjectNode)bad.at("/extractionProfile/runtime/execution")).put(key,"synthetic:drift");
      var drifted=new PublishedRuntimeConfiguration.Profiles(LotIntake.map(bad),null,profiles.materialization(),null);
      assertThatThrownBy(()->LotCompatibility.nativePins(BUNDLE,drifted)).isInstanceOf(IllegalArgumentException.class);
    }
    when(owner.lotPublication(BUNDLE)).thenReturn(profiles);
    when(owner.lotCandidate(BUNDLE,candidate.get("publication"))).thenReturn(profiles);
    authorization=mock(RuntimeIntakeAuthorization.class);
    when(authorization.require(any(),anyString(),eq(SOURCE),nullable(String.class))).thenReturn(TENANT);
    control=new LotControl(authorization,contract,db,tx);
    control.udpReader="synthetic-u";
    control.ingestionReader="synthetic-i";
    control.afterSingletonsInstantiated();
    gate=new LotCompatibility(authorization,contract,owner,db,tx);
    gate.head=head;
    var response=gate.checkMapping(JSON.writeValueAsBytes(candidate),new org.springframework.mock.web.MockHttpServletRequest());
    if(renewCheck){
      ObjectNode first=JSON.valueToTree(response.getBody());
      ageAttestation();
      first.put("expiresAt",OffsetDateTime.parse(str(first,"expiresAt")).minusHours(30).toString());
      var lost=ownerEvent();
      var original=checkedCandidate.deepCopy();
      ObjectNode runtime=first.deepCopy();
      ((ObjectNode)original.get("evidence")).putArray("attestations")
          .add(runtime.put("consumer","INGESTION_RUNTIME").put("attestationRef","ingestion:"+digest.substring(7))).add(first);
      lost.set("candidate",original);
      if(head.enabled){
        for(String producer:List.of("ONBOARDING","AUTHORIZATION"))authority(producer,1,false);
        var stale=deliver("ONBOARDING","install",lost);
        assertThat(stale.getStatusCode().value()).isEqualTo(503);
        assertThat(stale.getHeaders().getFirst("Retry-After")).isEqualTo("5");
        assertThat(count("lot_install_request")).isZero();
      }
      assertThat(lookup("ONBOARDING","install",lost)).isEqualTo(JSON.createObjectNode()
          .put("status","ABSENT").put("eventId",str(lost,"eventId")).put("bodyHash",hash(lost)));
      response=gate.checkMapping(JSON.writeValueAsBytes(candidate),new org.springframework.mock.web.MockHttpServletRequest());
      JsonNode renewed=JSON.valueToTree(response.getBody());
      assertThat(renewed.get("attestationRef")).isEqualTo(first.get("attestationRef"));
      assertThat(OffsetDateTime.parse(str(renewed,"expiresAt")).isAfter(OffsetDateTime.now())).isTrue();
      assertThat(gate.checkMapping(JSON.writeValueAsBytes(candidate),new org.springframework.mock.web.MockHttpServletRequest())
          .getBody()).isEqualTo(response.getBody());
      assertThat(count("lot_check_generation")).isOne();
      assertThat(db.sql("select expires_at<clock_timestamp() from ouf_udp.lot_attestation").query(Boolean.class).single()).isTrue();
    }
    assertThat(response.getStatusCode().value()).isEqualTo(200);
    assertThat(db.sql("select count(*) from ouf_udp.lot_profile").query(Long.class).single()).isZero();
    var udp=JSON.createObjectNode();
    ((Map<?,?>)response.getBody()).forEach((key,value)->{
      if(value instanceof Number number)udp.put(key.toString(),number.intValue());
      else if(value instanceof Boolean bool)udp.put(key.toString(),bool);
      else if(value instanceof java.sql.Timestamp ts)udp.put(key.toString(),ts.toInstant().toString());
      else udp.put(key.toString(),value.toString());
    });
    var ingestion=udp.deepCopy().put("consumer","INGESTION_RUNTIME").put("attestationRef","ingestion:"+digest.substring(7));
    var receipts=evidence.putArray("attestations").add(ingestion).add(udp);
    assertThat(LotCompatibility.candidateHash(candidate)).isEqualTo(digest);
    assertThat(db.sql("select candidate_hash from ouf_udp.lot_attestation").query(String.class).single()).isEqualTo(digest);
    if(!renewCheck || !head.enabled)
      for(String producer:List.of("ONBOARDING","AUTHORIZATION"))authority(producer,1,false);
    gate.installNext();
    assertThat(db.sql("select count(*) from ouf_udp.lot_profile").query(Long.class).single()).isZero();
    ObjectNode install=ownerEvent();
    install.set("candidate",candidate);
    var requestReceipt=send("ONBOARDING","install",install);
    assertThat(requestReceipt.path("duplicate").asBoolean()).isFalse();
    assertThat(send("ONBOARDING","install",install).path("receiptRef")).isEqualTo(requestReceipt.get("receiptRef"));
    assertThat(lookup("ONBOARDING","install",install)).isEqualTo(send("ONBOARDING","install",install));
    installedQuery=ownerEvent().put("candidateHash",digest);
    installedQuery.remove("eventId");
    installedQuery.set("attestationRef",udp.get("attestationRef"));
  }

  private void prepareMessages() throws Exception {
    var refs=Map.of("sourceSchemaRef",str(BUNDLE.get("source"),"sourceSchemaRef"),
        "bundleRef",str(BUNDLE.get("scope"),"bundleRef"),"adapterProfileRef","synthetic:adapter",
        "authorityPolicyRef",str(BUNDLE,"authorityPolicyRef"),
        "semanticPublicationSetRef",str(BUNDLE.at("/model/catalog"),"publicationSetId"));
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

  List<ObjectNode> deliveries(ObjectNode closing){
    return deliveries(closing,null);
  }

  List<ObjectNode> deliveries(ObjectNode closing,Integer generation){
    var lot=closing.get("lot");
    var deliveries=new ArrayList<ObjectNode>();
    var manifest=new ArrayList<JsonNode>();
    for(var original:messages){
      var delivery=original.deepCopy();
      delivery.set("lot",lot);
      var payload=(ObjectNode)delivery.get("payload");
      var item=(ObjectNode)delivery.get("item");
      String handoff="api:"+hash(List.of(str(lot,"lotId"),str(item,"handoffId"))).substring(7);
      var pos=LotOccurrence.parse(payload);
      var identity=(ObjectNode)payload.get("sourceIdentity");
      if(pos.step()!=0)identity.put("sourceObjectId",pos.key(pos.row(lot,BUNDLE)));
      if(generation!=null){
        var snapshot=OffsetDateTime.parse(str(identity,"observedAt")).plusMinutes(generation);
        ((ObjectNode)payload.get("apiObservation")).put("kind","PRESENCE").put("generation",generation)
            .put("snapshotAt",snapshot.toInstant().toString());
        ((ObjectNode)payload.get("changeRepresentation")).put("eventSequence",generation);
        payload.put("acquiredAt",snapshot.toInstant().toString());
      }
      payload.put("ingestionRunId",str(lot,"ingestionRunId")).put("handoffId",handoff);
      item.put("handoffId",handoff).put("payloadHash",hash(payload)).set("sourceObjectId",identity.get("sourceObjectId"));
      manifest.add(item);
      deliveries.add(delivery);
    }
    manifest.sort(Comparator.comparing(i->str(i,"handoffId")));
    closing.put("handoffsHash",hash(manifest));
    closing.put("outcomeHash",unsigned(closing,"outcomeHash"));
    return deliveries;
  }

  private static ObjectNode ownerEvent(){
    return JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT)
        .put("sourceId",SOURCE).put("bundleRef",str(BUNDLE.get("scope"),"bundleRef"));
  }
  private static org.springframework.mock.web.MockHttpServletRequest request(JsonNode body){
    var request=new org.springframework.mock.web.MockHttpServletRequest();
    request.setContent(body.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    return request;
  }
  org.springframework.http.ResponseEntity<?> deliver(String producer,String kind,ObjectNode body){
    var request=request(body);
    request.addHeader("Idempotency-Key",str(body,"eventId"));
    return control.receive(producer,kind,request);
  }
  private JsonNode send(String producer,String kind,ObjectNode body){
    var response=deliver(producer,kind,body);
    assertThat(response.getStatusCode().value()).isEqualTo(200);
    JsonNode ack=JSON.valueToTree(response.getBody());
    assertThat(ack.get("eventId")).isEqualTo(body.get("eventId"));
    assertThat(str(ack,"bodyHash")).isEqualTo(hash(body));
    return ack;
  }
  private JsonNode lookup(String producer,String kind,ObjectNode body){
    var query=body.deepCopy().retain("eventId","tenant","sourceId").put("bodyHash",hash(body));
    var request=request(query);
    request.addHeader("Idempotency-Key",str(body,"eventId"));
    var response=control.lookup(producer,kind,request);
    assertThat(response.getStatusCode().value()).isEqualTo(200);
    return JSON.valueToTree(response.getBody());
  }

  ObjectNode grant(String producer,long sequence,boolean denied,String reader){
    var now=OffsetDateTime.now();
    String ref=str(BUNDLE.get("scope"),"bundleRef");
    boolean publish="ONBOARDING".equals(producer);
    return ownerEvent().put("sequence",sequence).put("version",str(BUNDLE,"onboardingVersionId"))
        .put("producer",producer).put("operation",publish?"PUBLISH":"MAPPING_READ")
        .put("scope",publish?"PUBLISH:"+ref:"[\"MAPPING_READ\", \""+ref+"\", \""+reader+"\"]")
        .put("authorityVersion",sequence+100).put("configRevision",3).put("decisionRef","synthetic:audit:"+sequence)
        .put("effectiveAt",now.minusMinutes(1).toString()).put("freshUntil",now.plusHours(12).toString())
        .put("withdrawalHead",0).put("allowed",!denied);
  }

  private void authority(String producer,long sequence,boolean denied){
    var event=grant(producer,sequence,denied,"UDP");
    var channel=producer.toLowerCase(Locale.ROOT);
    var ack=send(channel,"decisions",event);
    assertThat(lookup(channel,"decisions",event)).isEqualTo(((ObjectNode)ack).put("duplicate",true));
  }

  @Test void independentReaderDenialDoesNotRevokeUdpAndLateAllowCannotRestoreIt(){
    stage();
    worker.tick();
    var deny=grant("AUTHORIZATION",2,true,"INGESTION_RUNTIME");
    send("authorization","decisions",deny);
    assertThat(current()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.lot_authority_event").query(Long.class).single()).isEqualTo(2);
    assertThat(db.sql("select wire_body from ouf_udp.lot_v62 where not applies").query(String.class).single())
        .isEqualTo(deny.toString());
    assertThatThrownBy(()->send("authorization","decisions",grant("AUTHORIZATION",3,false,"other")))
        .isInstanceOf(ResponseStatusException.class);
    authority("AUTHORIZATION",3,true);
    assertThat(current()).isZero();
    var obsolete=grant("AUTHORIZATION",2,false,"UDP");
    assertThat(str(lookup("authorization","decisions",obsolete),"status")).isEqualTo("ABSENT");
    assertThat(deliver("authorization","decisions",obsolete).getStatusCode().value()).isEqualTo(409);
    assertThat(str(lookup("authorization","decisions",obsolete),"status")).isEqualTo("ABSENT");
    assertThat(current()).isZero();
    assertThat(lookup("authorization","decisions",deny).path("duplicate").asBoolean()).isTrue();
  }

  @Test void excessiveTtlAndUnknownHeadNeverGrant(){
    stage();
    worker.tick();
    var unknown=grant("ONBOARDING",2,false,"").putNull("withdrawalHead");
    assertThatThrownBy(()->deliver("onboarding","decisions",unknown)).isInstanceOf(IllegalArgumentException.class);
    var future=grant("ONBOARDING",2,false,"").put("withdrawalHead",2);
    send("onboarding","decisions",future);
    assertThat(current()).isZero();
    var ttl=grant("AUTHORIZATION",2,false,"UDP").put("freshUntil",OffsetDateTime.now().plusHours(25).toString());
    assertThat(deliver("authorization","decisions",ttl).getStatusCode().value()).isEqualTo(409);
    assertThat(db.sql("select count(*) from ouf_udp.lot_authority_fault").query(Long.class).single()).isOne();
  }

  private ObjectNode timed(String producer,long sequence,int fromSeconds,int untilSeconds){
    var now=OffsetDateTime.now();
    return grant(producer,sequence,false,"UDP").put("effectiveAt",now.plusSeconds(fromSeconds).toString())
        .put("freshUntil",now.plusSeconds(untilSeconds).toString());
  }
  private void refused(String producer,ObjectNode event){
    var channel=producer.toLowerCase(Locale.ROOT);
    var answer=deliver(channel,"decisions",event);
    assertThat(answer.getStatusCode().value()).isEqualTo(409);
    assertThat(answer.getBody()).isEqualTo(Map.of("code","UDP_AUTHORITY_NOT_CURRENT"));
    assertThat(str(lookup(channel,"decisions",event),"status")).isEqualTo("ABSENT");
    assertThat(faults()).isZero();
  }
  private long faults(){
    return db.sql("select count(*) from ouf_udp.lot_authority_fault").query(Long.class).single();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"ONBOARDING,-35,-5","AUTHORIZATION,-35,-5","ONBOARDING,20,50","AUTHORIZATION,20,50"})
  void expiredDecisionHidesAtOnceAndAnEarlyOneOnlyWaits(String producer,int from,int until){
    stage();
    worker.tick();
    assertThat(current()).isOne();
    var late=timed(producer,2,from,until);
    refused(producer,late);
    if(from>0){
      assertThat(current()).as("the previous decision is still valid").isOne();
      refused(producer,late);
      authority(producer,2,false);
      assertThat(current()).isOne();
      return;
    }
    assertThat(current()).isZero();
    refused(producer,late);
    authority(producer.equals("ONBOARDING")?"AUTHORIZATION":"ONBOARDING",2,false);
    assertThat(current()).as("only the same producer can show the data again").isZero();
    authority(producer,2,false);
    assertThat(current()).isOne();
    // The delayed original arrives after its replacement.
    refused(producer,late);
    assertThat(current()).isOne();
    authority(producer,3,false);
    assertThat(current()).isOne();
  }

  @Test void lateDecisionOfAnotherReaderOrWithAnIncoherenceIsTreatedAsSuch(){
    stage();
    worker.tick();
    refused("AUTHORIZATION",timed("AUTHORIZATION",2,-35,-5).put("scope",
        str(grant("AUTHORIZATION",2,false,"INGESTION_RUNTIME"),"scope")));
    assertThat(current()).isOne();
    var other=timed("AUTHORIZATION",2,-35,-5).put("version",UUID.randomUUID().toString());
    assertThat(deliver("authorization","decisions",other).getBody()).isNull();
    assertThat(faults()).isOne();
    authority("AUTHORIZATION",2,false);
    authority("ONBOARDING",2,false);
    assertThat(current()).as("a true incoherence is permanent").isZero();
  }

  @Test void faultOfThePreviousVersionEndsWithNewDecisionsOfBothProducers(){
    stage();
    worker.tick();
    // The statement of the previous version, also after a rollback on this schema.
    Runnable previous=()->db.sql("""
        insert into ouf_udp.lot_authority_fault(tenant_id,source_id,bundle_ref) values(:t,:s,:r) on conflict do nothing
        """).param("t",TENANT).param("s",SOURCE).param("r",str(BUNDLE.get("scope"),"bundleRef")).update();
    for(int sequence:new int[]{2,3}){
      previous.run();
      assertThat(current()).as("fault before "+sequence).isZero();
      authority("AUTHORIZATION",sequence,false);
      assertThat(current()).isZero();
      authority("ONBOARDING",sequence,false);
      assertThat(current()).isOne();
    }
    var reused=grant("ONBOARDING",3,false,"");
    assertThat(deliver("onboarding","decisions",reused).getStatusCode().value()).isEqualTo(409);
    previous.run();
    authority("AUTHORIZATION",4,false);
    authority("ONBOARDING",4,false);
    assertThat(current()).as("a conflict on top of it is permanent").isZero();
  }

  @Test void bothFlywayLocationsValidateAgainOnPopulatedDatabase(){
    var next=org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration())
        .locations("classpath:db/migration","classpath:db/lot").load();
    next.validate();
    assertThat(next.migrate().migrationsExecuted).isZero();
    assertThat(db.sql("select checksum from ouf_udp.flyway_schema_history where version='59' and success")
        .query(Integer.class).single()).isEqualTo(347291376);
    assertThat(db.sql("select checksum from ouf_udp.flyway_schema_history where version='49' and success")
        .query(Integer.class).single()).isEqualTo(989364107);
    assertThat(db.sql("select count(*) from ouf_udp.lot_authorized").query(Long.class).single()).isOne();
    control.afterSingletonsInstantiated();
    control.udpReader="another-reader";
    control.afterSingletonsInstantiated();
    control.ingestionReader=control.udpReader;
    assertThatThrownBy(control::afterSingletonsInstantiated).hasMessage("UDP_MAPPING_READER_INVALID");
    control.ingestionReader=" ";
    assertThatThrownBy(control::afterSingletonsInstantiated).hasMessage("UDP_MAPPING_READER_INVALID");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"C","A"})
  void oneStreamPerRoleAcrossRestartsAndLostReceipts(String last){
    stage();
    worker.tick();
    var pending=new LinkedHashMap<ObjectNode,JsonNode>();
    int n=1;
    for(String client:List.of("A","B",last)){
      control=new LotControl(authorization,contract,db,tx);
      control.udpReader="udp-"+client;
      control.ingestionReader="ingestion-"+client;
      control.afterSingletonsInstantiated();
      pending.forEach((event,ack)->{
        var found=lookup("authorization","decisions",event);
        assertThat(found.get("receiptRef")).isEqualTo(ack.get("receiptRef"));
        assertThat(found.path("duplicate").asBoolean()).isTrue();
        assertThat(send("authorization","decisions",event)).isEqualTo(found);
      });
      for(String id:List.of(control.udpReader,control.ingestionReader))
        assertThatThrownBy(()->deliver("authorization","decisions",grant("AUTHORIZATION",9,false,id)))
            .isInstanceOf(ResponseStatusException.class);
      ++n;
      for(String role:List.of("UDP","INGESTION_RUNTIME")){
        var event=grant("AUTHORIZATION",role.equals("UDP")?n:n-1,false,role);
        if(n%2==0)event.put("scope",read(str(event,"scope")).toString());
        assertThat(str(lookup("authorization","decisions",event),"status")).isEqualTo("ABSENT");
        pending.put(event,send("authorization","decisions",event));
      }
      assertThat(current()).isOne();
      assertThat(faults()).isZero();
    }
    for(boolean applies:List.of(true,false))
      assertThat(db.sql("""
          select authority_seq from ouf_udp.lot_v62 where producer='AUTHORIZATION' and applies=:applies
          order by authority_seq
          """).param("applies",applies).query(Long.class).list())
          .containsExactlyElementsOf(applies?List.of(1L,2L,3L,4L):List.of(1L,2L,3L));
  }

  @Test void gatewayWithdrawalVectorReconcilesThroughPostWithSameKey() throws Exception {
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(control).build();
    var example=LotGiro25Test.exchange("withdrawals").at("/withdrawals/0");
    var body=example.get("body");
    String uri="/api/internal/v1/udp/row-model/onboarding/withdrawals";
    String receipt=null;
    for(int i=0;i<4;i++){
      boolean lookup=i%2==0;
      var req=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(uri+(lookup?"/lookup":""))
          .contentType("application/json").header("Idempotency-Key",str(body,"eventId"))
          .content(JSON.writeValueAsBytes(lookup?example.get("lookup"):body));
      var response=mvc.perform(req).andReturn().getResponse();
      assertThat(response.getStatus()).isEqualTo(200);
      var ack=decode(response.getContentAsByteArray());
      if(i==0)assertThat(ack).isEqualTo(example.get("absent"));
      else{
        assertThat(ack.get("bodyHash")).isEqualTo(example.get("bodyHash"));
        if(i==1)receipt=str(ack,"receiptRef");
        assertThat(str(ack,"receiptRef")).isEqualTo(receipt);
        assertThat(ack.get("duplicate").booleanValue()).isEqualTo(i>1);
      }
    }
    assertThatThrownBy(()->deliver("ONBOARDING","withdrawal",(ObjectNode)body)).isInstanceOf(ResponseStatusException.class);
    var req=request(example.get("lookup"));
    req.addHeader("Idempotency-Key",UUID.randomUUID().toString());
    assertThatThrownBy(()->control.lookup("onboarding","withdrawals",req))
        .isInstanceOf(IllegalArgumentException.class);
    req.setContent(new byte[4097]);
    assertThatThrownBy(()->control.lookup("onboarding","withdrawals",req))
        .isInstanceOf(ResponseStatusException.class);
  }

  @Test void sourceStreamIsSharedAcrossBundlesAndAnAcknowledgementIsRecoverable(){
    stage();
    worker.tick();
    assertThat(current()).isOne();
    var second=ownerEvent().put("bundleRef","synthetic:second").put("sequence",2)
        .put("version",UUID.randomUUID().toString()).put("effectiveAt",OffsetDateTime.now().toString());
    assertThat(str(lookup("onboarding","withdrawals",second),"status")).isEqualTo("ABSENT");
    control.draining=true;
    var ack=send("onboarding","withdrawals",second);
    var found=lookup("onboarding","withdrawals",second);
    assertThat(found.get("receiptRef")).isEqualTo(ack.get("receiptRef"));
    assertThat(found.path("duplicate").asBoolean()).isTrue();
    assertThatThrownBy(()->lookup("onboarding","withdrawals",second.deepCopy().put("sourceId","other")))
        .isInstanceOf(ResponseStatusException.class);
    assertThatThrownBy(()->lookup("onboarding","withdrawals",second.deepCopy().put("tenant","other")))
        .isInstanceOf(ResponseStatusException.class);
    control.draining=false;
    assertThat(current()).isZero();
    var replay=send("onboarding","withdrawals",second);
    assertThat(replay.path("duplicate").asBoolean()).isTrue();
    assertThat(replay.get("receiptRef")).isEqualTo(ack.get("receiptRef"));
    var first=ownerEvent().put("sequence",1).put("version",UUID.randomUUID().toString())
        .put("effectiveAt",OffsetDateTime.now().minusMinutes(1).toString());
    send("onboarding","withdrawals",first);
    assertThat(deliver("onboarding","decisions",grant("ONBOARDING",2,false,"")).getStatusCode().value()).isEqualTo(409);
    assertThat(current()).isZero();
    assertThatThrownBy(()->accept(event,false)).isInstanceOf(ResponseStatusException.class);
    assertThat(deliver("onboarding","withdrawals",second.put("sequence",3)).getStatusCode().value()).isEqualTo(409);
    assertThat(db.sql("select count(*) from ouf_udp.lot_stream_fault").query(Long.class).single()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.lot_control where kind='withdrawal'").query(Long.class).single()).isEqualTo(2);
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
  @Test void simultaneousDeliveryAndOutcomeReplayTheirCommittedReceipts() throws Exception {
    for(var body:List.of(event,messages.getFirst())){
      boolean delivery=body!=event;
      var start=new java.util.concurrent.CyclicBarrier(2);
      java.util.concurrent.Callable<LotIntake.Ack> retry=()->{start.await();return accept(body,delivery);};
      try(var pool=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()){
        var a=pool.submit(retry);
        var b=pool.submit(retry);
        assertThat(a.get().ref()).isEqualTo(b.get().ref()).isEqualTo(accept(body,delivery).ref());
        assertThat(a.get().duplicate()).isNotEqualTo(b.get().duplicate());
      }
    }
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Long.class).single()).isOne();
  }

  @Test void typedStoredEdgesSeekInBothDirections(){
    stage();
    worker.tick();
    var edge=db.sql("""
        select e.*,a.canonical_type as origin,b.canonical_type as destination from ouf_udp.lot_edge e
        join ouf_udp.lot_visible_object a on a.urban_object_id=e.source_object_id
        join ouf_udp.lot_visible_object b on b.urban_object_id=e.target_object_id limit 1
        """).query().singleRow();
    var lots=new LotServing(db);
    lots.linksChoice=true;
    for(var direction:RelatedSearchService.Direction.values()){
      boolean inbound=direction==RelatedSearchService.Direction.INBOUND;
      var anchor=(UUID)edge.get(inbound?"target_object_id":"source_object_id");
      var type=(String)edge.get(inbound?"destination":"origin");
      var other=(String)edge.get(inbound?"origin":"destination");
      var plan=new RelatedSearchService.LogicalQueryPlan(anchor,type,(String)edge.get("relation_iri"),
          direction,List.of(other),1,"FIXED_RELATIONSHIP_JOIN");
      var row=lots.linkAnchor(anchor,LotVisible.READER).orElseThrow();
      var page=lots.links(row,inbound,null,1,LotVisible.READER,plan);
      assertThat(page.matches()).hasSize(1);
      var hit=page.matches().getFirst();
      var after=new RelatedSearchService.Hit(hit.id(),hit.other(inbound),hit.type());
      var tail=lots.links(row,inbound,after,1,LotVisible.READER,plan);
      assertThat(tail.matches()).doesNotContain(hit);
      assertThat(tail.matches().isEmpty()).isEqualTo(!page.more());
      assertThat(tail.projection()).isEqualTo(page.projection());
    }
  }

  @Test void committedRevocationAfterAnchorInvalidatesPreparedRelationships(){
    stage();
    worker.tick();
    var origin=db.sql("select source_object_id from ouf_udp.lot_edge limit 1").query(UUID.class).single();
    var lots=org.mockito.Mockito.spy(new LotServing(db));
    var other=new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager()));
    other.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    var revoked=new java.util.concurrent.atomic.AtomicBoolean();
    doAnswer(call->{
      var anchor=call.callRealMethod();
      if(revoked.compareAndSet(false,true))
        other.executeWithoutResult(status->assertThat(db.sql("update ouf_udp.lot_profile set revoked=true").update()).isPositive());
      return anchor;
    }).when(lots).linkAnchor(eq(origin),any());
    var service=new GovernedServingService(db,JSON,null);
    org.springframework.test.util.ReflectionTestUtils.setField(service,"lots",lots);

    org.springframework.test.util.ReflectionTestUtils.setField(service,"snapshots",new ServingSnapshot(tx));
    assertThatThrownBy(()->service.relationships(origin,1,null,LotVisible.READER)).hasMessageContaining("404");
    assertThat(revoked).isTrue();
  }

  @Test void concurrentReaderCannotSeeAnUncommittedGraphOrFinals() throws Exception {
    stage();
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    var independent=new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager()));
    independent.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    independent.setReadOnly(true);
    String snapshot="""
        select (select count(*) from ouf_udp.lot_visible_object)::text || '/' ||
               (select count(*) from ouf_udp.lot_edge join ouf_udp.lot_current using(visible_hash))::text || '/' ||
               (select count(*) from ouf_udp.lot_final)::text
        """;
    tx.executeWithoutResult(status->{
      worker.publish(claim,prepared);
      // A second connection observes committed state only, without sleeps or test locks.
      String before=independent.execute(ignored->db.sql(snapshot).query(String.class).single());
      assertThat(before).isEqualTo("0/0/0");
    });
    assertThat(db.sql(snapshot).query(String.class).single()).isEqualTo("4/2/4");
    new LotPromotion(db,tx,contract,owner,nativeIntake,materializer).tick();
    assertThat(current()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  @Test void profiledPostingsUseCurrentProjectionAndCheckBothDirections(){
    stage();
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    var doc=prepared.document().deepCopy();
    var objects=doc.get("objects");
    String list=claim.scope().partition();
    String who=doc.at("/typeIndex/MOD/0").asText(),cited=doc.at("/typeIndex/MOD/1").asText();
    ((ObjectNode)objects.get(who).get("properties")).put("x","an. Ori Lume").put("c","u7").put("n","07");
    ((ObjectNode)objects.get(cited).get("properties")).put("k","Lume Ori").put("c","u7").put("g","Lungo").put("m","07");
    String type=str(objects.get(cited),"classIri");
    var spec=LotReferenceProfileTest.spec();
    var rule=(ObjectNode)spec.path("rule");
    rule.put("da",list).put("provenienza","ouf").withArray("colonne").add("n");
    ((ObjectNode)rule.get("a")).put("elenco",list).put("tipo",type);
    ((ObjectNode)spec.get("declaration")).put("tipo",type);
    ((ObjectNode)spec.at("/declaration/chiavi/K")).withArray("campi").add("m");
    var profile=(ObjectNode)rule.get("profilo");
    profile.put("verifiche",1).withArray("modi").add("identico");
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      db.sql("""
          insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
          values(:t,'regola','r',1,cast(:rule as jsonb),'d'),(:t,'tipo',:list,1,cast(:type as jsonb),'d')
          """).param("t",TENANT).param("rule",rule.toString()).param("list",list)
          .param("type",spec.get("declaration").toString()).update();
      new LotReferenceInstallation(db,tx).advance();
      var changed=new LotPromotion.Prepared(doc,prepared.items(),HistoricalContractCatalog.hash(doc.toString()),
          prepared.proof(),prepared.renewal(),null,prepared.lifecycle(),prepared.version());
      new LotReferencePreparation(db,tx).prepare(claim,changed,()->{});
      worker.publish(claim,changed);
      var lots=new LotServing(db);
      var auth=LotVisible.READER;
      var a=lots.current(UUID.fromString(who),auth).orElseThrow();
      var b=lots.current(UUID.fromString(cited),auth).orElseThrow();
      assertThat(lots.relationships(a,false,null,10,auth).items()).noneMatch(e->"p".equals(e.get("relation_iri")));
      assertThat(lots.relationships(b,true,null,10,auth).items()).noneMatch(e->"q".equals(e.get("relation_iri")));
      profile.put("precisioneConfermata",true);
      db.sql("""
          insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
          values(:t,'regola','r',2,cast(:rule as jsonb),'d2')
          """).param("t",TENANT).param("rule",rule.toString()).update();
      new LotReferenceInstallation(db,tx).advance();
      assertThat(lots.relationships(a,false,null,10,auth).items()).anyMatch(e->"p".equals(e.get("relation_iri")));
      assertThat(lots.relationships(b,true,null,10,auth).items()).anyMatch(e->"q".equals(e.get("relation_iri")));
      assertThat(new LotReferenceReader(lots,auth,"urban.relationship.read").inspect(a))
          .anyMatch(f->"MATCH".equals(f.state()) && f.corrected().size()==1);
    });
  }

  @Test void referencePublicationLateRuleAndDecisionShareOneVisibleGeneration(){
    stage();
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    String list=claim.scope().partition();
    var doc=prepared.document().deepCopy();
    var objects=doc.get("objects");
    // Isolate the computed edge from the fixture's stored MOD -> office edges.
    String who=doc.at("/typeIndex/MOD/0").asText(),cited=doc.at("/typeIndex/MOD/1").asText();
    ((ObjectNode)objects.get(who).get("properties")).put("x"," 01 ;??;02");
    ((ObjectNode)objects.get(cited).get("properties")).put("k","01");
    var type=str(objects.get(cited),"classIri");
    var spec=LotReferencesIndexTest.spec();
    var rule=(ObjectNode)spec.path("rule");
    rule.put("da",list).remove("max_a");
    ((ObjectNode)rule.get("a")).put("elenco",list).put("tipo",type);
    ((ObjectNode)spec.path("declaration")).put("tipo",type);
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      db.sql("""
          insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
          values(:t,'regola','r',1,cast(:rule as jsonb),'d'),(:t,'tipo',:list,1,cast(:type as jsonb),'d')
          """).param("t",TENANT).param("rule",rule.toString()).param("list",list)
          .param("type",spec.get("declaration").toString()).update();
      new LotReferenceInstallation(db,tx).advance();
      // The rule arrived after preparation. A stale plan cannot publish. Re-prepare
      // the synthetic document under the same reservation, then replay its checkpoint.
      var changed=new LotPromotion.Prepared(doc,prepared.items(),HistoricalContractCatalog.hash(doc.toString()),
          prepared.proof(),prepared.renewal(),null,prepared.lifecycle(),prepared.version());
      new LotReferencePreparation(db,tx).prepare(claim,changed,()->{});
      new LotReferencePreparation(BulkLot.tapped(db,sql->{
        if(sql.contains("insert into ouf_udp.lot_reference_staged"))throw new AssertionError("committed page replay");
      }),tx).prepare(claim,changed,()->{});
      worker.publish(claim,changed);
      assertThat(db.sql("select count(*) from ouf_udp.lot_reference_posting where plan is not null").query(Integer.class).single())
          .isGreaterThanOrEqualTo(3);
      var lots=new LotServing(db);
      var auth=LotVisible.READER;
      var a=lots.current(UUID.fromString(who),auth).orElseThrow();
      var b=lots.current(UUID.fromString(cited),auth).orElseThrow();
      assertThat(lots.relationships(a,false,null,10,auth).items()).anyMatch(e->"p".equals(e.get("relation_iri")));
      assertThat(lots.relationships(b,true,null,10,auth).items()).anyMatch(e->"q".equals(e.get("relation_iri")));
      // Hidden versus missing: even a second authorized-looking key must have
      // no effect on a page or on a typed result when the object is denied.
      var before=lots.relationships(a,false,null,1,auth);
      var blocked=org.mockito.Mockito.spy(auth);
      org.mockito.Mockito.doReturn(false).when(blocked).permits(anyString(),eq("object"),eq(UUID.fromString(cited)),anyString(),anyMap());
      var hidden=lots.relationships(a,false,null,1,blocked);
      var query=new RelatedSearchService.LogicalQueryPlan(UUID.fromString(who),str(objects.get(who),"classIri"),
          "p",RelatedSearchService.Direction.OUTBOUND,List.of(type),1,"FIXED_RELATIONSHIP_JOIN");
      var filtered=lots.links(a,false,null,1,blocked,query);
      assertThat(filtered.matches()).isEmpty();
      assertThat(filtered.partial()).isFalse();
      assertThat(filtered.more()).isFalse();
      assertThat(lots.links(a,false,null,1,auth,query).matches()).hasSize(1);
      var storedOnly=new LotServing(db);
      storedOnly.references=false;
      assertThat(hidden).isEqualTo(storedOnly.relationships(a,false,null,1,blocked));
      assertThat(hidden.partial()).isFalse();
      assertThat(hidden.items()).noneMatch(e->UUID.fromString(cited).equals(e.get("target_object_id")));
      assertThat(lots.relationships(a,false,null,1,auth)).isEqualTo(before);
      rule.put("provenienza","ontopia").put("relazione","p2").put("verso","inverso");
      db.sql("""
          insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
          values(:t,'regola','r',3,cast(:rule as jsonb),'d3'),(:t,'regola','r',2,cast(:old as jsonb),'d2')
          """).param("t",TENANT).param("rule",rule.toString()).param("old",rule.deepCopy().put("attiva",false).toString()).update();
      new LotReferenceInstallation(db,tx).advance();
      assertThat(lots.relationships(a,false,null,10,auth).items()).noneMatch(e->"p".equals(e.get("relation_iri")));
      assertThat(lots.relationships(b,false,null,10,auth).items()).anyMatch(e->"p2".equals(e.get("relation_iri")));
      db.sql("""
          insert into ouf_udp.lot_reference_decision(tenant_id,rule_id,origin_list,origin,original,version,actor,decision_ref)
          values(:t,'r',:list,:who,'[" 01 "]',2,'a','d')
          """).param("t",TENANT).param("list",list).param("who",UUID.fromString(who)).update();
      assertThat(lots.relationships(b,false,null,10,auth).items()).noneMatch(e->"p2".equals(e.get("relation_iri")));
    });
  }

  @Test void threeConfiguredSourcesUseTheRealFeedAndReplayIdentically(){
    var input=JSON.createObjectNode().put("tenant",TENANT);
    var lists=input.putArray("lists");
    var events=input.putArray("events");
    for(String name:List.of("a","b","c")){
      lists.addObject().put("ente",TENANT).put("elenco",name).put("typeCode","T").put("sourceId",name).put("partitionKey","p");
      var type=(ObjectNode)LotReferencesIndexTest.spec().get("declaration");
      events.add(type.put("e","tipo").put("ente",TENANT).put("elenco",name).put("versione",1).put("decisionRef","fixture"));
      if(name.equals("a"))continue;
      var r=(ObjectNode)LotReferencesIndexTest.spec().get("rule");
      r.putObject("da").put("ente",TENANT).put("elenco","a");
      ((ObjectNode)r.get("a")).put("ente",TENANT).put("elenco",name);
      events.add(r.put("e","regola").put("id",name).put("versione",1).put("decisionRef","fixture"));
    }
    var env=new org.springframework.mock.env.MockEnvironment().withProperty("ouf.udp.deferred-visibility.enabled","true")
        .withProperty("ouf.udp.references.configuration",input.toString());
    for(int restart=0;restart<2;restart++){
      new LotReferenceFeed(db,tx,env).tick();
      assertThat(db.sql("select count(*) from ouf_udp.lot_reference_definition").query(Integer.class).single()).isEqualTo(5);
      assertThat(db.sql("select count(*) from ouf_udp.lot_reference_install where active is not null and pending is null")
          .query(Integer.class).single()).isEqualTo(2);
    }
  }

  @Test void withdrawalDoesNotDependOnABrokenPeer(){
    var spec=LotReferencesIndexTest.spec();
    var rule=(ObjectNode)spec.get("rule");
    var insert="""
        insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
        values(:t,:k,:name,:v,cast(:def as jsonb),'fixture')
        """;
    db.sql(insert).param("t",TENANT).param("k","tipo").param("name","b").param("v",1)
        .param("def",spec.get("declaration").toString()).update();
    db.sql(insert).param("t",TENANT).param("k","regola").param("name","r").param("v",1)
        .param("def",rule.toString()).update();
    new LotReferenceInstallation(db,tx).advance();
    assertThat(LotReferenceIndex.active(db,TENANT,"b")).hasSize(1);
    db.sql(insert).param("t",TENANT).param("k","regola").param("name","r").param("v",2)
        .param("def",rule.deepCopy().put("attiva",false).toString()).update();
    // Even an invalid definition reaching installation without the feed must be isolated.
    ((ObjectNode)rule.path("a")).remove("chiave");
    db.sql(insert).param("t",TENANT).param("k","regola").param("name","s").param("v",1)
        .param("def",rule.toString()).update();
    for(int step=0;step<4;step++)new LotReferenceInstallation(db,tx).advance();
    assertThat(LotReferenceIndex.active(db,TENANT,"b")).isEmpty();
    assertThat(db.sql("select rule_id from ouf_udp.lot_reference_install where held").query(String.class).list()).containsExactly("s");
    assertThat(db.sql("select active#>>'{rule,attiva}' from ouf_udp.lot_reference_install where rule_id='r' and pending is null")
        .query(String.class).single()).isEqualTo("false");
  }

  @Test void sharedTypeNeverActivatesJustOneRule(){
    stage();
    worker.tick();
    var list=LotIntake.Scope.of(event.get("lot")).partition();
    var spec=LotReferencesIndexTest.spec();
    var rule=(ObjectNode)spec.get("rule");
    rule.put("da",list);
    ((ObjectNode)rule.path("a")).put("elenco",list);
    String type="""
        insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
        values(:t,'tipo',:list,:v,cast(:definition as jsonb),'type-change')
        """;
    for(int v=1;v<=2;v++){
      if(v==1)for(String name:List.of("r","s"))db.sql("""
          insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
          values(:t,'regola',:name,1,cast(:rule as jsonb),'rule')
          """).param("t",TENANT).param("name",name).param("rule",rule.toString()).update();
      db.sql(type).param("t",TENANT).param("list",list).param("v",v)
          .param("definition",spec.get("declaration").toString()).update();
      for(int i=0;i<8;i++){
        new LotReferenceInstallation(db,tx).advance(1);
        assertThat(db.sql("select count(distinct coalesce(active->>'typeVersion','missing')) from ouf_udp.lot_reference_install")
            .query(Integer.class).single()).isOne();
      }
      assertThat(db.sql("select active->>'typeVersion' from ouf_udp.lot_reference_install").query(String.class).list())
          .containsExactly(""+v,""+v);
    }
  }

  @Test void concurrentInstallationFencesLateWorkerAndResumesWithoutReplayingCommittedPages() throws Exception {
    stage();
    worker.tick();
    var list=LotIntake.Scope.of(event.get("lot")).partition();
    var rule=(ObjectNode)LotReferencesIndexTest.spec().get("rule");
    rule.put("da",list);
    ((ObjectNode)rule.path("a")).put("elenco",list);
    String insert="""
        insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
        values(:t,'regola','r',:v,cast(:rule as jsonb),'d')
        """;
    db.sql(insert).param("t",TENANT).param("v",1).param("rule",rule.toString()).update();
    var reached=new java.util.concurrent.CountDownLatch(1);
    var release=new java.util.concurrent.CountDownLatch(1);
    var delayed=BulkLot.tapped(db,sql->{
      // Pause the final tenant switch, after the separate short queue reservation.
      if(sql.contains(LotReferenceInstallation.LOCK)){
        reached.countDown();
        try{assertThat(release.await(30,java.util.concurrent.TimeUnit.SECONDS)).isTrue();}
        catch(InterruptedException stopped){throw new AssertionError(stopped);}
      }
    });
    try(var pool=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()){
      var first=pool.submit(()->new LotReferenceInstallation(delayed,tx).advance());
      try{
        assertThat(reached.await(30,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(db.sql("select last_list from ouf_udp.lot_reference_install where active is null")
            .query(String.class).single()).isEqualTo(list);
        // Simulate the death of the process that claimed the switch. No data page is repeated.
        db.sql("update ouf_udp.lot_reference_install set due=clock_timestamp() where rule_id='r'").update();
        new LotReferenceInstallation(BulkLot.tapped(db,sql->{
          if(sql.contains("from ouf_udp.lot_reference_input"))throw new AssertionError("page replay");
        }),tx).advance();
        db.sql(insert).param("t",TENANT).param("v",2).param("rule",rule.put("attiva",false).toString()).update();
        new LotReferenceInstallation(db,tx).advance();
      }finally{release.countDown();}
      first.get();
    }
    assertThat(db.sql("select active->>'version' from ouf_udp.lot_reference_install where pending is null")
        .query(String.class).single()).isEqualTo("2");
    assertThat(LotReferenceIndex.active(db,TENANT,list)).isEmpty();
  }

  private record Suspended(UUID from,UUID to,String iri,JsonNode request){}
  private void suspended(JsonNode request,java.util.function.Consumer<Suspended> verify){
    suspended(request,null,verify);
  }
  private void suspended(JsonNode request,JsonNode v2,java.util.function.Consumer<Suspended> verify){
    suspended(request,v2,(doc,from)->{},verify);
  }
  private void suspended(JsonNode request,JsonNode v2,java.util.function.BiConsumer<ObjectNode,String> arrange,
                         java.util.function.Consumer<Suspended> verify){
    stage();
    var claim=worker.claim();
    var plan=worker.prepare(claim);
    ObjectNode doc=plan.document().deepCopy();
    var edge=((com.fasterxml.jackson.databind.node.ArrayNode)doc.get("edges")).remove(0);
    ((com.fasterxml.jackson.databind.node.ArrayNode)doc.get("inverse")).remove(0);
    String from=edge.get(0).asText(),iri=str(request,"propertyIri");
    ((ObjectNode)doc.get("datatypes")).put(iri,CanonicalValueType.XSD+"anyURI");
    arrange.accept(doc,from);
    doc.putArray("suspendedEdges").addObject().set("edge",edge);
    ((ObjectNode)doc.at("/suspendedEdges/0")).putArray("requires").addArray().add(from).add(iri);
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      worker.publish(claim,new LotPromotion.Prepared(doc,plan.items(),HistoricalContractCatalog.hash(doc.toString()),plan.proof(),plan.renewal(),null,plan.lifecycle(),plan.version()));
      // Synthetic installed rule, scoped to this rolled-back fixture.
      var bundle=BUNDLE.deepCopy().put("generation",request.at("/target/generation").asText());
      var leaf=bundle.withArray("include").addObject().put("field",str(request,"field")).put("dataAccessLabel","OPEN");
      leaf.putObject("target").put("propertyIri",iri);
      var published=leaf.putObject("codelist").put("ruleHash",request.at("/target/ruleHash").asText());
      published.putObject("approval").put("receiptRef",request.at("/target/approvalRef").asText());
      published.putObject("rule").put("field",str(request,"field")).put("propertyIri",iri)
          .put("ruleId",request.at("/target/ruleId").asText()).put("ruleVersion",request.at("/target/ruleVersion").asLong())
          .putObject("vocabulary").put("indexHash",request.at("/target/indexHash").asText());
      var context=JSON.createObjectNode();
      if(v2!=null){
        leaf.setAll((ObjectNode)v2.at("/mapping/include/0"));
        bundle.set("valueMaps",v2.at("/mapping/valueMaps"));
        context.set("originals",request.at("/origin/originals"));
      }
      db.sql("alter table ouf_udp.lot_profile disable trigger lot_pin").update();
      db.sql("update ouf_udp.lot_profile set bundle=cast(:b as jsonb)").param("b",bundle.toString()).update();
      db.sql("alter table ouf_udp.lot_profile enable trigger lot_pin").update();
      db.sql("""
          insert into ouf_udp.codelist_property_state(tenant_id,source_id,unit_ref,bundle_ref,partition_id,visible_hash,
            urban_id,source_revision,handoff_id,field,iri,family,path,context,proof,observation_key)
          select v.tenant_id,v.source_id,:unit,v.bundle_ref,g.partition_id,v.visible_hash,v.urban_object_id,
            :revision,v.body->>'handoffId',:field,:iri,:family,'[]',cast(:context as jsonb),cast(:proof as jsonb),'observation'
          from ouf_udp.lot_visible_object v join ouf_udp.lot_generation g using(visible_hash) where v.urban_object_id=:id
          """).param("unit",BUNDLE.at("/source/unitProfileRef/unitRef").asText()).param("id",UUID.fromString(from))
          .param("revision",str(request,"expectedSourceRevision")).param("field",str(request,"field")).param("iri",iri)
          .param("context",context.toString()).param("family",request.at(v2==null?"/target/ruleId":"/origin/ruleId").asText())
          .param("proof",request.get("origin").toString()).update();
      db.sql("insert into ouf_udp.codelist_pending(code_key) values(:k) on conflict do nothing")
          .param("k",str(request,"pendingId")).update();
      db.sql("""
          insert into ouf_udp.codelist_pending_occurrence(id,pending_id,property_id,observation_key,reason,checked_hash)
          select :id,p.id,s.id,s.observation_key,'NO_MATCH',:old from ouf_udp.codelist_property_state s
          join ouf_udp.codelist_pending p on p.code_key=:k
          """).param("id",UUID.fromString(str(request,"occurrenceId"))).param("k",str(request,"pendingId"))
          .param("old",hash("prior")).update();
      verify.accept(new Suspended(UUID.fromString(from),UUID.fromString(edge.get(2).asText()),iri,request));
    });
  }

  @Test void v2PendingResolvesOnceUnderCurrentTargetWithoutV1Recheck()throws Exception{
    recheckAfterPublication("UNRESOLVED",false);
  }

  @Test void v2MissingOnRecheckLeavesPendingGroup()throws Exception{
    recheckAfterPublication("UNRESOLVED",true);
  }

  @Test void v3NegativeRechecksWithoutPendingGroup()throws Exception{
    recheckAfterPublication("NEGATIVE",false);
  }

  @Test void v3DoubtResolvesOnceAfterPublication()throws Exception{
    recheckAfterPublication("DOUBT",false);
  }

  @Test void v3DoubtWithOtherEntriesOfferedBecomesAnotherQuestion()throws Exception{
    recheckAfterPublication("DOUBT",true);
  }

  private void recheckAfterPublication(String kind,boolean missing)throws Exception{
    boolean third=!"UNRESOLVED".equals(kind);
    var vector=third?CodelistV3Test.vector(missing?"08-intersection":"01-lexical"):CodelistV2Test.vector(missing?"08-intersection":"01-lexical");
    var reader=new CodelistValueVerifier(third?CodelistV3Test.reader(vector):CodelistV2Test.reader(vector));
    var fixture=CodelistV2FlowTest.candidate(vector);
    var rule=vector.at("/published/rule");
    ObjectNode request=CodelistValueVerifierTest.vector("13-").get("request").deepCopy();
    request.set("field",rule.get("field"));
    request.set("propertyIri",rule.at("/target/propertyIri"));
    var target=(ObjectNode)request.get("target");
    for(String k:List.of("ruleId","ruleVersion","generation","indexHash"))target.set(k,rule.get(k));
    target.set("ruleHash",vector.at("/published/ruleHash"));
    ObjectNode prior=vector.at(!missing?"/cases/0/expected":third?"/cases/1/expected":"/cases/2/expected").deepCopy();
    if(missing && !third)prior.set("failedField",rule.get("field"));
    prior.remove("iri");
    prior.put("ruleId","urn:rule:previous").put("ruleHash",hash("prior")).putArray("routesUsed");
    if(third){
      prior.put("class",kind).put("reason","NONE");
      if("DOUBT".equals(kind))prior.put("reason","HOMONYM").putArray("alternatives").add("urn:first").add("urn:second");
    }else prior.put("status","UNRESOLVED").put("reason","NOT_FOUND");
    request.set("origin",prior);
    suspended(request,fixture,s->{
      boolean negative="NEGATIVE".equals(kind);
      if(negative)db.sql("update ouf_udp.codelist_pending_occurrence set pending_id=null").update();
      assertThat(count("codelist_current")).isEqualTo(negative?0:1);
      assertThat(count("codelist_target")).isOne();
      assertThat(count("codelist_projection")).isZero();
      var verified=mock(LotContract.class);
      verified.codes=mock(CodelistIndexCache.class);
      when(verified.codes.load(any(),any(),any())).thenReturn(reader);
      verified.pending=new CodelistPendingRepository(db,Base64.getEncoder().encodeToString(new byte[32]));
      for(int restart=0;restart<2;restart++){
        var outbox=new CodelistRecoveryOutbox(db,tx,owner,verified,materializer,CodelistExchange.RECHECK.path());
        outbox.v1Enabled=false;
        outbox.v2Enabled=!third;
        outbox.v3Enabled=third;
        outbox.tick();
      }
      verify(owner,never()).codelist(any(),any());
      if(missing && third){
        assertThat(count("codelist_projection")).isZero();
        assertThat(db.sql("""
            select count(*) from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_pending p on p.id=o.pending_id
            where o.status='OPEN' and o.version=2 and o.question_version=2 and o.latest_proof->>'class'='DOUBT'
              and p.code_key<>:old
            """).param("old",str(request,"pendingId")).query(Integer.class).single()).isOne();
        return;
      }
      if(missing){
        assertThat(count("codelist_current")).isZero();
        assertThat(count("codelist_projection")).isZero();
        assertThat(db.sql("""
            select count(*) from ouf_udp.codelist_recovery_operation r
            join ouf_udp.codelist_recovery_effect e using(effect_key)
            join ouf_udp.codelist_pending_occurrence o on o.id=r.occurrence_id
            where r.state='STILL_UNRESOLVED' and o.status='OPEN' and o.version=2
              and o.pending_id is null and o.reason='FIELD_MISSING'
              and e.receipt#>>'{value,reason}'=o.reason
            """).query(Integer.class).single()).isOne();
        return;
      }
      assertThat(db.sql("""
          select count(*) from ouf_udp.codelist_recovery_operation r
          join ouf_udp.codelist_recovery_effect e using(effect_key)
          join ouf_udp.codelist_projection p using(effect_key)
          join ouf_udp.codelist_pending_occurrence o on o.id=r.occurrence_id
          where r.state='RESOLVED' and o.status='RESOLVED' and o.version=2
            and e.receipt#>>'{value,contract}'=:profile and p.concept=e.receipt#>>'{value,iri}'
          """).param("profile",str(prior,"contract")).query(Integer.class).single()).isOne();
    });
  }

  @Test void discordantProofTargetsInstalledOrigin()throws Exception{
    var request=CodelistValueVerifierTest.vector("13-").get("request");
    suspended(request,s->{
      assertThat(db.sql("select target_ref=bundle_ref from ouf_udp.codelist_target").query(Boolean.class).list())
          .containsExactly(true);
    });
  }

  private void operation(JsonNode request,String ref){
    db.sql("""
        insert into ouf_udp.codelist_recovery_operation(id,occurrence_id,expected_version,target_ref,effect_key,incident_key,state,fence)
        select :id,id,version,:ref,:key,'dependency','RUNNING',7 from ouf_udp.codelist_pending_occurrence
        """).param("id",UUID.fromString(str(request,"operationId"))).param("ref",ref)
        .param("key",CodelistRecoveryApi.key(request)).update();
    db.sql("insert into ouf_udp.codelist_recovery_outbox(operation_id,request) select id,cast(:q as jsonb) from ouf_udp.codelist_recovery_operation")
        .param("q",request.toString()).update();
  }

  @Test void authorityRequiresTheExactAuthorizedProfile(){
    CodelistPendingRepository.authorize(db,BUNDLE);
    var changed=BUNDLE.deepCopy().put("bundleHash",hash("different"));
    var failure=catchThrowableOfType(PublicationAccessFailure.class,
        ()->CodelistPendingRepository.authorize(db,changed));
    assertThat(failure.failedRead).isEqualTo(CodelistPendingRepository.authority(changed))
        .isNotEqualTo(CodelistPendingRepository.authority(BUNDLE));
  }

  @Test void firstLotAndInstallWaitForTheirOwnArtifact()throws Exception{
    for(boolean install:List.of(false,true)){
      if(install)setupPending(new LotHead(db,tx,new RuntimeIntakeAuthorization(TENANT)));
      tx.executeWithoutResult(status->{
        status.setRollbackOnly();
        var checks=mock(LotContract.class);
        checks.codes=mock(CodelistIndexCache.class);
        var recovery=new CodelistLotRecovery(db,tx,checks);
        var store=new CodelistRecoveryStore(db);
        var attestation=install?db.sql("select attestation_ref from ouf_udp.lot_install_job").query(UUID.class).single():null;
        var id=store.create(install?"INSTALL":"LOT",install?null:BUNDLE.at("/scope/bundleRef").asText(),
            hash(UUID.randomUUID().toString()),attestation);
        var digest=hash(id.toString());
        var pin=new CodelistRetry.Cause(digest,"READ_ARTIFACT");
        assertThat(store.reserve(id,pin).dispatch()).isTrue();
        db.sql("update ouf_udp.codelist_recovery_session set started=clock_timestamp()-interval '48 hours' where operation_id=:id")
            .param("id",id).update();
        db.sql("update ouf_udp.codelist_recovery_operation set due=clock_timestamp()-interval '1 second' where id=:id")
            .param("id",id).update();
        recovery.tick();
        if(install)gate.installNext();
        assertThat(store.lock(id,pin).retry().state()).isEqualTo(CodelistRetry.State.PROBE);
        verifyNoInteractions(checks.codes);
        db.sql("update ouf_udp.codelist_recovery_operation set due=clock_timestamp()-interval '1 second' where id=:id")
            .param("id",id).update();
        recovery.tick();
        verify(checks.codes).probe(digest);
        verify(checks,never()).verifyStoredMapping(any(),any(CodelistProgress.class));
        assertThat(store.lock(id,pin).retry().number()).isEqualTo(2);
        recovery.tick();
        verify(checks).verifyStoredMapping(any(),any(CodelistProgress.class));
        assertThat(db.sql("select state from ouf_udp.codelist_recovery_operation where id=:id")
            .param("id",id).query(String.class).single()).isEqualTo("VERIFIED");
      });
    }
  }

  @Test void exhaustedOccurrenceProbesOnlyItsFileAndRevocationFencesReply()throws Exception{
    var request=CodelistValueVerifierTest.vector("13-").get("request");
    suspended(request,s->{
      var id=UUID.fromString(str(request,"operationId"));
      var digest=request.at("/target/indexHash").asText();
      operation(request,BUNDLE.at("/scope/bundleRef").asText());
      db.sql("""
          update ouf_udp.codelist_recovery_operation set attempts=128,due=clock_timestamp()-interval '1 minute',
            failed_operation='READ_ARTIFACT',failed_dependency=:digest where id=:id
          """).param("id",id).param("digest",digest).update();
      db.sql("""
          insert into ouf_udp.codelist_recovery_session(operation_id,number,started,attempts)
          values(:id,1,clock_timestamp()-interval '8 hours',128)
          """).param("id",id).update();
      var cache=mock(CodelistIndexCache.class);
      contract.codes=cache;
      var outbox=new CodelistRecoveryOutbox(db,tx,owner,contract,materializer,CodelistExchange.RECHECK.path());
      outbox.tick();
      assertThat(db.sql("select state from ouf_udp.codelist_recovery_operation where id=:id")
          .param("id",id).query(String.class).single()).isEqualTo("PROBE");
      verifyNoInteractions(cache);
      db.sql("update ouf_udp.codelist_recovery_operation set due=clock_timestamp()-interval '1 second' where id=:id")
          .param("id",id).update();
      var restarted=new CodelistRecoveryOutbox(db,tx,owner,contract,materializer,CodelistExchange.RECHECK.path());
      doAnswer(call->{
        db.sql("update ouf_udp.codelist_pending_occurrence set status='REVOKED',version=version+1").update();
        return null;
      }).when(cache).probe(digest);
      restarted.tick();
      restarted.tick();
      verify(cache).probe(digest);
      verifyNoMoreInteractions(cache);
      verify(owner,never()).codelist(any(),any());
      assertThat(db.sql("""
          select state from ouf_udp.codelist_recovery_operation
          where id=:id and attempts=128 and probes=1 and session_no=1
          """).param("id",id).query(String.class).single()).isEqualTo("STALE_TARGET");
    });
  }

  private String uninstalledTarget(JsonNode request){
    String old=request.at("/target/bundleRef").asText();
    db.sql("""
        insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
        select :old,tenant_id,source_id,jsonb_set(bundle,'{scope,bundleRef}',to_jsonb(cast(:old as text))),outcome_contract
        from ouf_udp.lot_profile
        """).param("old",old).update();
    return old;
  }

  @Test void replacementFencesAndReusesSameRuleOperation()throws Exception{
    var request=CodelistValueVerifierTest.vector("13-").get("request");
    suspended(request,s->{
      String old=uninstalledTarget(request);
      operation(request,old);
      var outbox=new CodelistRecoveryOutbox(db,tx,owner,contract,materializer,CodelistExchange.RECHECK.path());
      ((CodelistRecheck)org.springframework.test.util.ReflectionTestUtils.getField(outbox,"recheck")).cycle();
      assertThat(db.sql("""
          select r.target_ref from ouf_udp.codelist_recovery_operation r join ouf_udp.codelist_recovery_outbox b
          on b.operation_id=r.id where r.state='READY' and r.fence>7 and r.effect_key=:key
          and b.request#>>'{target,bundleRef}'=r.target_ref and b.request->>'operationId'=r.id::text
          """).param("key",CodelistRecoveryApi.key(request)).query(String.class).list())
          .containsExactly(BUNDLE.at("/scope/bundleRef").asText());
    });
  }

  @Test void recoveredInputsChangeBothSidesOfTheReferenceIndexAndWithdrawTogether() throws Exception {
    var request=CodelistValueVerifierTest.vector("13-").get("request");
    String iri=str(request,"propertyIri"),concept="urn:test:concept";
    var ids=new HashMap<String,UUID>();
    suspended(request,null,(doc,from)->{
      ((ObjectNode)doc.get("datatypes")).put("x",CanonicalValueType.XSD+"anyURI");
      var objects=doc.get("objects");
      for(var entry:objects.properties()){
        if(entry.getKey().equals(from))continue;
        boolean same=entry.getValue().get("classIri").equals(objects.get(from).get("classIri"));
        if(ids.putIfAbsent(same?"b":"a",UUID.fromString(entry.getKey()))!=null)continue;
        ((ObjectNode)entry.getValue().get("properties")).put(same?iri:"x",concept);
      }
    },s->{
      var lots=new LotServing(db);
      var auth=LotVisible.READER;
      var a=lots.current(ids.get("a"),auth).orElseThrow();
      var b=lots.current(ids.get("b"),auth).orElseThrow();
      var list=LotIntake.Scope.of(event.get("lot")).partition();
      var spec=LotReferencesIndexTest.spec();
      var rule=(ObjectNode)spec.get("rule");
      rule.put("da",list).remove("max_a");
      String type=b.get("canonical_type").toString();
      ((ObjectNode)rule.get("a")).put("elenco",list).put("tipo",type);
      ((ObjectNode)spec.get("declaration")).put("tipo",type);
      ((ObjectNode)spec.at("/declaration/chiavi/K")).putArray("campi").add(iri);
      var cite=rule.deepCopy().put("relazione","recovered").put("inversa","recovered-inverse");
      cite.putArray("colonne").add(iri);
      db.sql("""
          insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
          values(:t,'regola','r',1,cast(:r as jsonb),'d'),(:t,'tipo',:list,1,cast(:type as jsonb),'d'),
            (:t,'regola','cite',1,cast(:cite as jsonb),'d')
          """).param("t",TENANT).param("list",list).param("r",rule.toString()).param("cite",cite.toString())
          .param("type",spec.get("declaration").toString()).update();
      new LotReferenceInstallation(db,tx).advance();
      var query=new RelatedSearchService.LogicalQueryPlan(ids.get("a"),a.get("canonical_type").toString(),
          "p",RelatedSearchService.Direction.OUTBOUND,List.of(type),1,"FIXED_RELATIONSHIP_JOIN");
      java.util.function.Consumer<Boolean> checkLinks=unique->{
        var current=lots.current(s.from(),auth).orElseThrow();
        assertThat(LotServing.stored((String)current.get("lot_body")).path("properties").hasNonNull(iri)).isEqualTo(!unique);
        assertThat(lots.relationships(a,false,null,10,auth).items().stream().anyMatch(e->"p".equals(e.get("relation_iri")))).isEqualTo(unique);
        assertThat(lots.relationships(b,true,null,10,auth).items().stream().anyMatch(e->"q".equals(e.get("relation_iri")))).isEqualTo(unique);
        assertThat(lots.links(a,false,null,1,auth,query).matches()).hasSize(unique?1:0);
        assertThat(db.sql("select count(*) from ouf_udp.lot_reference_posting where origin=:id and not offered and original=cast(:value as jsonb)")
            .param("id",s.from()).param("value",JSON.valueToTree(List.of(concept)).toString()).query(Integer.class).single())
            .isEqualTo(unique?0:1);
      };
      checkLinks.accept(true);
      operation(request,BUNDLE.at("/scope/bundleRef").asText());
      db.sql("insert into ouf_udp.codelist_recovery_effect(effect_key,receipt) select effect_key,'{}' from ouf_udp.codelist_recovery_operation").update();
      var work=new CodelistRecoveryOutbox.Claim(UUID.fromString(str(request,"operationId")),7,request,BUNDLE,null,null,null);
      CodelistRecoveryProjection.publish(db,materializer,work,db.sql("select * from ouf_udp.codelist_property_state").query().singleRow(),concept);
      checkLinks.accept(false);
      // A late installation must see the same effective values.
      db.sql("""
          insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
          values(:t,'regola','r',2,cast(:r as jsonb),'d2')
          """).param("t",TENANT).param("r",rule.toString()).update();
      new LotReferenceInstallation(db,tx).advance();
      assertThat(db.sql("select active->>'version' from ouf_udp.lot_reference_install where rule_id='r'")
          .query(String.class).single()).isEqualTo("2");
      checkLinks.accept(false);
      // Withdraw only the authority for the projection, leaving its immutable input in place.
      db.sql("update ouf_udp.codelist_recovery_operation set target_ref=:old where effect_key=:key")
          .param("old",uninstalledTarget(request)).param("key",CodelistRecoveryApi.key(request)).update();
      checkLinks.accept(true);
    });
  }

  private void recovered(boolean history)throws Exception{
    var request=CodelistValueVerifierTest.vector("13-").get("request");
    suspended(request,s->{
      operation(request,BUNDLE.at("/scope/bundleRef").asText());
      db.sql("insert into ouf_udp.codelist_recovery_effect(effect_key,receipt) select effect_key,'{}' from ouf_udp.codelist_recovery_operation").update();
      var serving=new LotServing(db);
      var reader=new ServingAuthorizationContext("HUMAN","reviewer",TENANT,
          Set.of("urban.object.read","urban.object.history.read","urban.relationship.read"),Set.of("OPEN"),"decision","request");
      var before=serving.current(s.from(),reader).orElseThrow();
      assertThat(serving.relationships(before,false,null,10,reader).items()).isEmpty();
      var work=new CodelistRecoveryOutbox.Claim(UUID.fromString(str(request,"operationId")),7,request,BUNDLE,
          null,null,null);
      CodelistRecoveryProjection.publish(db,materializer,work,db.sql("select * from ouf_udp.codelist_property_state").query().singleRow(),"urn:test:concept");
      var after=serving.current(s.from(),reader).orElseThrow();
      if(history){
        var page=serving.history(after,Long.MAX_VALUE,null,1,reader).items().getFirst();
        assertThat(page.get("revision_id")).isEqualTo(after.get("current_revision_id"));
        assertThat(page.get("recorded_at")).isNotEqualTo(before.get("recorded_at"));
        assertThat(((Map<?,?>)page.get("properties")).get(s.iri())).isEqualTo("urn:test:concept");
        assertThat(serving.history(after,((Number)page.get("revision_no")).longValue(),null,1,reader).items()
            .getFirst().get("revision_id")).isEqualTo(before.get("current_revision_id"));
      }else{
        var direct=serving.relationships(after,false,null,10,reader).items();
        assertThat(direct).hasSize(1);
        assertThat(serving.relationships(serving.current(s.to(),reader).orElseThrow(),true,null,10,reader).items())
            .isEqualTo(direct);
      }
    });
  }
  @Test void recoveredEdgeInBothDirections()throws Exception{recovered(false);}
  @Test void recoveredHistoryIncludesBaseAndEffectiveRevision()throws Exception{recovered(true);}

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
    assertThat(prepared.document().at("/aggregates/MOD").asLong()).isEqualTo(2);
    assertThat(prepared.document().at("/typeIndex/MOD").size()).isEqualTo(2);
    assertThat(prepared.document().get("inverse").size()).isEqualTo(2);
    assertThat(db.sql("select count(*) from ouf_udp.lot_visible_object").query(Long.class).single()).isEqualTo(4);
    assertThat(db.sql("select count(*) from ouf_udp.lot_edge join ouf_udp.lot_current using(visible_hash)")
        .query(Long.class).single()).isEqualTo(2);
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
    var other=outcome("esito-list_changed");
    assertThat(accept(other,false)).isNull();
    assertThat(current()).isOne();
    var duplicate=vector("lotto-duplicato");
    var repeated=new ArrayList<LotGraph.Contribution>();
    for(var contribution:prepared.items()){
      var raw=duplicate.get("records").get((int)contribution.position().ordinal());
      ObjectNode payload=contribution.payload().deepCopy();
      if(contribution.position().step()==0)
        ((ObjectNode)payload.get("canonicalPayload")).set(str(BUNDLE.at("/include/0/target"),"propertyIri"),raw.get("sigla"));
      repeated.add(new LotGraph.Contribution(contribution.urban(),payload,raw));
    }
    assertThatThrownBy(()->LotParts.build(repeated,Map.of(),BUNDLE,event)).hasMessage("MULTIPLE_MATCHES");
    var blocked=outcome("esito-bloccato");
    ((ObjectNode)blocked.get("lot")).put("baseVisibleHash",hash(List.of("visible",str(event,"outcomeHash"))));
    blocked.put("outcomeHash",unsigned(blocked,"outcomeHash"));
    accept(blocked,false);
    assertThat(worker.claim()).isNull();
    assertThat(current()).isOne();
    var gone=tombstone(blocked);
    accept(gone,true);
    assertThat(current()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.lot_visible_object").query(Long.class).single()).isPositive();
    assertThat(db.sql("select count(*) from ouf_udp.lot_readable_delivery where root_id=:r and candidate_id<>:id")
        .param("r",gone.at("/item/sourceObjectId").asText()).param("id",LotIntake.Scope.of(blocked.get("lot")).id()).query(Long.class).single()).isZero();
    assertThat(accept(event,false).duplicate()).isTrue();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  ObjectNode tombstone(ObjectNode closing){
    var deletion=messages.stream().filter(m->m.at("/payload/lotOccurrence/step").asInt()==0).findFirst().orElseThrow().deepCopy();
    deletion.set("lot",closing.get("lot"));
    var payload=(ObjectNode)deletion.get("payload");
    var original=JSON.createObjectNode().put("id",str(payload.get("sourceIdentity"),"sourceObjectId"))
        .put("changedAt","2026-01-03T00:00:00Z").put("op","DELETE").put("revision",2);
    ((ObjectNode)payload.get("sourceIdentity")).put("sourceRevision","2").put("observedAt",str(original,"changedAt"));
    ((ObjectNode)payload.get("apiObservation")).put("itemSha256",ApiObservation.itemHash(original));
    var retired=lake.store(original.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),TENANT,SOURCE,"MOD","RAW",
        "application/json","AUDIT","OPEN",OffsetDateTime.now().plusDays(365),str(payload,"lineageId"));
    payload.put("rawObjectRef","lake://"+retired.id()).put("operation","TOMBSTONE").put("handoffId","api:"+hash(original).substring(7))
        .put("ingestionRunId",str(closing.get("lot"),"ingestionRunId")).remove("canonicalPayload");
    ((ObjectNode)deletion.get("item")).put("handoffId",str(payload,"handoffId")).put("payloadHash",hash(payload));
    contract.envelope(deletion,true);
    return deletion;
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
    assertThatThrownBy(()->LotParts.build(early,Map.of(),keyed,incomplete)).hasMessage("NO_MATCH");
    assertThat(LotParts.build(prepared.items().reversed(),Map.of(),keyed,event).get("edges").size()).isEqualTo(2);
    String codeProperty=str(keyed.at("/include/2/target"),"propertyIri");
    for(var item:prepared.items()){
      ((ObjectNode)item.record()).put("codice","E01");
      var values=(ObjectNode)item.payload().get("canonicalPayload");
      if(values.has(codeProperty))values.put(codeProperty,"E01");
    }
    assertThatThrownBy(()->LotParts.build(prepared.items(),Map.of(),keyed,event)).hasMessage("MULTIPLE_MATCHES");
    assertThat(current()).isZero();
  }

  @Test void lostResponseAndFailureBeforeCommitRetainOneEffect(){
    var first=messages.getFirst();
    tx.executeWithoutResult(status->{
      accept(first,true);
      status.setRollbackOnly();
    });
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Long.class).single()).isZero();
    var lost=accept(first,true);
    intake=new LotIntake(db,tx,nativeIntake,contract);
    assertThat(accept(first,true)).isEqualTo(new LotIntake.Ack(lost.ref(),true));
    var different=first.deepCopy();
    ((ObjectNode)different.get("payload")).put("ingestionId",UUID.randomUUID().toString());
    ((ObjectNode)different.get("item")).put("payloadHash",hash(different.get("payload")));
    contract.envelope(different,true);
    assertThat(accept(different,true)).isNull();
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Long.class).single()).isOne();
    assertThat(current()).isZero();
  }

  @Test void originalApiItemAndOccurrenceAreIndependent(){
    var child=messages.stream().filter(m->m.at("/payload/lotOccurrence/step").asInt()>0).findFirst().orElseThrow();
    var p=child.get("payload");
    var raw=nativeIntake.sourceRaw(LotIntake.map(p),LotIntake.map(p.get("sourceIdentity")));
    var item=nativeIntake.lotRaw(raw);
    var proof=LotOccurrence.verify(BUNDLE,event.get("lot"),p,item,raw);
    assertThat(proof.root()).isEqualTo(str(item,"id"));
    assertThat(proof.key()).startsWith("sha256:").isEqualTo(str(p.get("sourceIdentity"),"sourceObjectId"));
    assertThat(str(p.get("apiObservation"),"itemSha256")).matches("[a-f0-9]{64}");
    ObjectNode forged=p.deepCopy();
    ((ObjectNode)forged.get("sourceIdentity")).put("sourceObjectId",proof.root());
    assertThatThrownBy(()->LotOccurrence.verify(BUNDLE,event.get("lot"),forged,item,raw)).isInstanceOf(IllegalArgumentException.class);
    ObjectNode indexed=p.deepCopy();
    ((ObjectNode)indexed.get("lotOccurrence")).putArray("indices").add(7);
    var at=LotOccurrence.parse(indexed);
    ((ObjectNode)indexed.get("sourceIdentity")).put("sourceObjectId",at.key(proof.row()));
    assertThatThrownBy(()->LotOccurrence.verify(BUNDLE,event.get("lot"),indexed,item,raw)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void csvHeaderAndSubstitutedAdapterFailBeforeAndAfterApiReceipt(){
    var first=messages.getFirst();
    var drift=first.deepCopy();
    ((ObjectNode)drift.at("/payload/contractRefs")).put("adapterProfileRef","synthetic:other");
    ((ObjectNode)drift.get("item")).put("payloadHash",hash(drift.get("payload")));
    for(boolean replay:List.of(false,true)){
      assertThatThrownBy(()->intake.accept(first,true,str(first.get("item"),"handoffId"),hash("file")))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(()->accept(drift,true)).isInstanceOf(IllegalArgumentException.class);
      assertThat(accept(first,true).duplicate()).isEqualTo(replay);
    }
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
    // The key of an observation is its handoff: any other one is not a delivery.
    String key=str(messages.getFirst().get("item"),"handoffId");
    request.addHeader("Idempotency-Key",key);
    var ack=api.handoff(bytes,request);
    assertThat(ack.getStatusCode().value()).isEqualTo(201);
    var receipt=LotIntake.map(JSON.valueToTree(ack.getBody()));
    assertThat(receipt).containsOnlyKeys("receiptRef","duplicate","durable").containsEntry("durable",true);
    assertThat(LotIntake.map(JSON.valueToTree(api.handoff(bytes,request).getBody())))
        .containsEntry("duplicate",true).containsEntry("receiptRef",receipt.get("receiptRef"));
    verify(auth).require(request,LotApi.WRITE,SOURCE,str(event.get("lot"),"ingestionRunId"));
    verify(auth,times(3)).require(request,"udp.candidate.write",SOURCE,str(event.get("lot"),"ingestionRunId"));
    assertThatThrownBy(()->intake.accept(messages.getFirst(),true,"another-key")).isInstanceOf(IllegalArgumentException.class);
    assertThat(api.handoff(JSON.writeValueAsBytes(messages.getLast()),request).getStatusCode().value()).isEqualTo(409);
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_final").query(Long.class).single()).isZero();
  }

  private ObjectNode occurrence(JsonNode p,String disposition,String ref){
    return ownerEvent().put("decisionRef",UUID.randomUUID().toString()).put("disposition",disposition)
        .put("ingestionRunId",str(p,"ingestionRunId")).put("handoffId",str(p,"handoffId"))
        .put("occurrenceRef",ref).put("itemSha256",str(p.get("apiObservation"),"itemSha256"));
  }
  private void report(ObjectNode body){
    var report=new ApiConflictOccurrences.Report(str(body,"handoffId"),SOURCE,str(body,"ingestionRunId"),
        str(body,"occurrenceRef"),str(body,"itemSha256"));
    assertThat(nativeIntake.recordLotPage(TENANT,report)).isTrue();
  }
  private void approve(ObjectNode decision){
    var human=new TrustedHumanContext("HUMAN","fixture",TENANT,Set.of(ApiQuarantineService.APPROVE),
        "synthetic:approval","synthetic:decision");
    var body=decision.deepCopy();
    body.remove("eventId");
    assertThat(quarantine.approveLot(body,human,r->{}).toString()).isEqualTo(str(decision,"decisionRef"));
  }

  @Test void occurrenceDecisionRequiresExactHumanAuditAndAnActualFinal(){
    stage();
    worker.tick();
    var p=messages.getFirst().get("payload");
    var decision=occurrence(p,"APPLIED","api-page:"+str(p,"ingestionRunId")+"/1/0");
    org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",true);
    try{
      assertThatThrownBy(()->approve(decision)).isInstanceOf(ResponseStatusException.class);
      report(decision);
      report(decision);
      assertThatThrownBy(()->report(decision.deepCopy().put("itemSha256","0".repeat(64))))
          .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(409));
      assertThatThrownBy(()->send("AUTHORIZATION","decision",decision)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(()->approve(decision.deepCopy().put("occurrenceRef","api-page:"+str(p,"ingestionRunId")+"/2/0")))
          .isInstanceOf(ResponseStatusException.class);
      approve(decision);
      approve(decision);
      var wrong=decision.deepCopy().put("itemSha256","a".repeat(64));
      assertThatThrownBy(()->send("AUTHORIZATION","decision",wrong)).isInstanceOf(IllegalArgumentException.class);
      send("AUTHORIZATION","decision",decision);
      assertThat(lookup("AUTHORIZATION","decision",decision)).isEqualTo(send("AUTHORIZATION","decision",decision));
      assertThat(db.sql("select count(*) from ouf_udp.lot_conclusion").query(Long.class).single()).isOne();
      authority("AUTHORIZATION",2,true);
      assertThatThrownBy(()->send("AUTHORIZATION","decision",decision)).isInstanceOf(ResponseStatusException.class);
      assertThatThrownBy(()->lookup("AUTHORIZATION","decision",decision)).isInstanceOf(ResponseStatusException.class);
    }finally{org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",false);}
  }

  @Test void heldSiblingsShareAPageButNotATerminalOrAnOutcome(){
    stage();
    LotIntake.hold(db,LotIntake.Scope.of(event.get("lot")).id(),"CONFLICT");
    var first=messages.getFirst().get("payload");
    var run=str(first,"ingestionRunId");
    var ref="api-page:"+run+"/1/0";
    org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",true);
    try{
      assertThat(nativeIntake.outcomes(TENANT,SOURCE,run,0,20)).containsEntry("items",List.of());
      var siblings=messages.stream().map(m->m.get("payload"))
          .filter(p->p.at("/lotOccurrence/ordinal").equals(first.at("/lotOccurrence/ordinal"))).toList();
      assertThat(siblings.size()).isGreaterThan(1);
      for(var p:siblings){
        var retry=occurrence(p,"RETRY_AUTHORIZED",ref);
        report(retry);
        assertThatThrownBy(()->approve(occurrence(p,"APPLIED",ref))).isInstanceOf(ResponseStatusException.class);
        approve(retry);
        send("AUTHORIZATION","decision",retry);
        var discard=occurrence(p,"TERMINAL_DISCARD",ref);
        var rival=occurrence(p,"TERMINAL_DISCARD",ref);
        approve(discard);
        approve(rival);
        send("AUTHORIZATION","decision",discard);
        assertThatThrownBy(()->send("AUTHORIZATION","decision",rival)).isInstanceOf(IllegalArgumentException.class);
        var row=nativeIntake.handoff(str(p,"handoffId"));
        assertThat(row).containsEntry("state","QUARANTINED").doesNotContainKey("outcome");
        JsonNode entries=JSON.valueToTree(row.get("conclusions"));
        assertThat(entries.size()).isEqualTo(2);
        assertThat(str(entries.get(0),"disposition")).isEqualTo("RETRY_AUTHORIZED");
        assertThat(str(entries.get(1),"disposition")).isEqualTo("TERMINAL_DISCARD");
      }
      assertThat(current()).isZero();
      assertThat(db.sql("select count(*) from ouf_udp.lot_final").query(Long.class).single()).isZero();
    }finally{org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",false);}
  }

  @Test void independentFileOwnerBindsOrdinalAndProjection() throws Exception {
    var bundle=vector("esempi/bundle-liste");
    var model=LotGiro25Test.verifiedExample("esempi/liste.json");
    var candidate=JSON.createObjectNode();
    candidate.set("mapping",bundle);
    candidate.putObject("evidence").set("model",model);
    var exchange=LotGiro25Test.exchange("lot-control");
    ObjectNode asset=exchange.get("asset").deepCopy();
    var a=exchange.at("/csvInclude/0");
    var b=exchange.at("/csvInclude/1");
    assertThat(asset.get("fileHash")).isEqualTo(exchange.at("/csvHeaders/X-OUF-File-Hash"));
    LotOccurrence.verifyAsset(candidate,asset);
    String file=str(asset,"fileHash");
    assertThatThrownBy(()->LotOccurrence.verifyAsset(candidate,asset.deepCopy().put("fileHash",hash("substitution"))))
        .isInstanceOf(IllegalArgumentException.class);
    // Isolate the lookup on the synthetic installation created in setup.
    ((ObjectNode)bundle.get("scope")).set("bundleRef",BUNDLE.at("/scope/bundleRef"));
    db.sql("""
        insert into ouf_udp.lot_asset(attestation_ref,file_hash,unit_hash,row_hashes)
        select attestation_ref,:file,:unit,cast(:rows as jsonb) from ouf_udp.lot_installation
        """).param("file",file).param("unit",hash(asset.get("unitProfileRef"))).param("rows",asset.get("rowHashes").toString()).update();
    var payload=JSON.createObjectNode().put("operation","UPSERT");
    var pos=payload.putObject("lotOccurrence").put("step",0).put("ordinal",0).put("node","record").put("group","all");
    pos.putArray("indices");
    var at=LotOccurrence.parse(payload);
    String root=at.key(at.row(event.get("lot"),bundle));
    payload.putObject("sourceIdentity").put("typeCode","MOD").put("sourceObjectId",root);
    LotOccurrence.verify(bundle,event.get("lot"),payload,a,null);
    LotOccurrence.verifyRow(db,bundle,payload,a,file);
    assertThatThrownBy(()->LotOccurrence.verifyRow(db,bundle,payload,a,null)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(()->LotOccurrence.verifyRow(db,bundle,payload,b,file)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(()->LotOccurrence.verifyRow(db,bundle,payload,a,hash("substitution"))).isInstanceOf(IllegalArgumentException.class);
    pos.put("ordinal",1);
    LotOccurrence.verifyRow(db,bundle,payload,b,file);
    var other=LotOccurrence.parse(payload);
    assertThat(other.key(other.row(event.get("lot"),bundle))).startsWith("sha256:").isNotEqualTo(root);
    assertThatThrownBy(()->LotOccurrence.verify(bundle,event.get("lot"),payload,a,null)).isInstanceOf(IllegalArgumentException.class);
    pos.putArray("indices").add(1);
    assertThatThrownBy(()->LotOccurrence.parse(payload)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void timeDurableReceiptSeparatelyFromAuthorizedRead() throws Exception {
    var reader=new ServingAuthorizationContext("HUMAN","reviewer",TENANT,
        Set.of("urban.object.read","urban.object.search"),Set.of("OPEN"),"decision","request");
    var serving=new LotServing(db);
    var times=JSON.createArrayNode();
    accept(event,false);
    long started=System.nanoTime();
    for(var message:messages){
      long sent=System.nanoTime();
      var ack=accept(message,true);
      long committed=System.nanoTime();
      var item=message.get("item");
      times.addObject().put("runId",str(event.get("lot"),"ingestionRunId")).put("receiptRef",ack.ref())
          .put("handoffId",str(item,"handoffId")).put("lineageId",str(item,"lineageId")).put("ackNs",committed-sent);
      assertThat(current()).isZero();
    }
    worker.tick();
    var rows=serving.search(str(BUNDLE.get("roots"),"record"),null,10,null,reader);
    assertThat(serving.project(rows.getFirst(),"urban.object.read",reader)).isNotNull();
    long visible=System.nanoTime()-started;
    var sample=JSON.createObjectNode().put("startToFirstAuthorizedReadNs",visible)
        .put("visibleHash",rows.getFirst().get("visible_hash").toString());
    sample.set("deliveries",times);
    var dir=java.nio.file.Files.createDirectories(java.nio.file.Path.of("target","lot-exchange"));
    java.nio.file.Files.writeString(dir.resolve("timing.json"),sample.toPrettyString());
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

  @Test void gatewayCapCannotAdvanceAPromotionAfterRestart(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
    stage();
    var gateway=PublicationWaitTest.gateway(dir,503,"3600",null);
    var before=OffsetDateTime.now();
    var failure=catchThrowableOfType(PublicationAccessFailure.class,()->gateway.exchange(PublicationWaitTest.PATH,null));
    when(owner.lotPublication(BUNDLE)).thenThrow(failure);
    worker.tick();
    restart();
    assertThat(worker.claim()).isNull();
    assertThat(db.sql("select due from ouf_udp.lot_candidate where state='READY'").query(OffsetDateTime.class).single())
        .isAfterOrEqualTo(before.plusHours(1));
  }

  @Test void longRetryAfterReportsOnceWithoutAdvancingTheAttempt(){
    stage();
    when(owner.lotPublication(BUNDLE)).thenThrow(PublicationAccessFailure.status(503,"172800",java.time.Instant.now()));
    worker.tick();
    var due=db.sql("select due from ouf_udp.lot_candidate where state='READY'").query(OffsetDateTime.class).single();
    assertThat(due).isAfter(OffsetDateTime.now().plusHours(47));
    db.sql("update ouf_udp.lot_candidate set deadline=now()-interval '1 minute',retry_since=now()-interval '25 hours'").update();
    assertThat(worker.claim()).isNull();
    assertThat(worker.claim()).isNull();
    assertThat(db.sql("select due from ouf_udp.lot_candidate where attempts=1").query(OffsetDateTime.class).single()).isEqualTo(due);
    assertThat(db.sql("select count(*) from ouf_udp.lot_issue where resolved_at is null").query(Integer.class).single()).isOne();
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
    assertThat(worker.claim()).isNull();
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp(),deadline=clock_timestamp()-interval '30 hours'").update();
    var late=worker.claim();
    assertThat(late.attempt()).isEqualTo(3);
    reset(owner);
    assertThatThrownBy(()->worker.prepare(newClaim)).isInstanceOf(RuntimeException.class);
    assertThat(current()).isZero();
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

  @Test void attemptLimitOnlyReportsAndSourceMismatchIsDenied(){
    var other=event.deepCopy();
    ((ObjectNode)other.at("/lot/scope")).put("sourceId","unauthorized");
    other.put("outcomeHash",unsigned(other,"outcomeHash"));
    assertThatThrownBy(()->accept(other,false)).isInstanceOf(ResponseStatusException.class);
    stage();
    db.sql("update ouf_udp.lot_candidate set attempts=127").update();
    when(owner.lotPublication(BUNDLE)).thenThrow(PublicationAccessFailure.network());
    worker.tick();
    assertThat(accept(event,false).duplicate()).isTrue();
    assertThat(db.sql("""
        select c.state='READY' and c.reason='PUBLICATION_UNAVAILABLE' and c.retry_since is not null
          and c.due between clock_timestamp()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
          and i.reason=c.reason and i.resolved_at is null
        from ouf_udp.lot_candidate c join ouf_udp.lot_issue i on i.candidate_id=c.id
        """).query(Boolean.class).single()).isTrue();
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
    // Only earlier versions write this state. The person may still act before the worker does.
    db.sql("update ouf_udp.lot_candidate set state='HELD',reason='EXHAUSTED',fence=fence+1").update();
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

  // Simulated passage of time: only the schedule of the durable row moves.
  private void due(){
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()-interval '1 second',retry_after=null where state='READY'").update();
    db.sql("update ouf_udp.lot_install_job set due=clock_timestamp()-interval '1 second' where state='READY'").update();
  }
  private void restart(){
    var head=worker.head;
    worker=new LotPromotion(db,tx,contract,owner,nativeIntake,materializer);
    worker.head=head;
    gate=new LotCompatibility(authorization,contract,owner,db,tx);
    gate.head=head;
  }
  private String state(String id){
    return db.sql("select state||coalesce(' '||reason,'') from ouf_udp.lot_candidate where id=:id").param("id",id)
        .query(String.class).single();
  }
  private String state(){return state(LotIntake.Scope.of(event.get("lot")).id());}
  private long count(String table){return db.sql("select count(*) from ouf_udp."+table).query(Long.class).single();}
  private void assertPromotedOnce(){
    assertThat(state()).isEqualTo("PROMOTED");
    assertThat(current()).isOne();
    assertThat(count("lot_generation")).isOne();
    assertThat(count("lot_final")).isEqualTo(messages.size());
    worker.tick();
    assertThat(count("lot_generation")).isOne();
  }

  // Every insert of the matching generation or profile fails inside PostgreSQL with this SQLSTATE.
  private void fail(String table,String column,String value,String sqlState){
    repair(table);
    db.sql("""
        create function ouf_udp.fixture_failure() returns trigger language plpgsql as $$
        begin raise exception 'fixture' using errcode='%s'; end $$
        """.formatted(sqlState)).update();
    db.sql("create trigger fixture_failure before insert on ouf_udp.%s for each row when (new.%s='%s') execute function ouf_udp.fixture_failure()"
        .formatted(table,column,value)).update();
  }
  private void repair(String table){
    db.sql("drop trigger if exists fixture_failure on ouf_udp."+table).update();
    db.sql("drop function if exists ouf_udp.fixture_failure()").update();
  }

  @Test void defectiveLotDoesNotStopAHealthyOne(){
    stage();
    String defective=LotIntake.Scope.of(event.get("lot")).id();
    var other=event.deepCopy();
    ((ObjectNode)other.get("lot")).put("partitionKey","healthy").put("lotId",UUID.randomUUID().toString())
        .put("ingestionRunId",UUID.randomUUID().toString());
    for(var delivery:deliveries(other))accept(delivery,true);
    accept(other,false);
    String healthy=LotIntake.Scope.of(other.get("lot")).id();
    assertThat(state(healthy)).isEqualTo("READY");
    fail("lot_generation","candidate_id",defective,"23514");
    try{
      for(int i=0;i<3;i++)worker.tick();
      assertThat(state(healthy)).isEqualTo("PROMOTED");
      assertThat(state(defective)).startsWith("HELD");
      assertThat(count("lot_generation")).isOne();
      int attempts=db.sql("select attempts from ouf_udp.lot_candidate where id=:id").param("id",defective).query(Integer.class).single();
      restart();
      worker.tick();
      assertThat(db.sql("select attempts from ouf_udp.lot_candidate where id=:id").param("id",defective)
          .query(Integer.class).single()).isEqualTo(attempts);
    }finally{repair("lot_generation");}
  }

  @Test void heldRowThatCannotResumeStopsNeitherTheOthersNorNewLots() throws Exception {
    stage();
    var stuck=LotIntake.Scope.of(event.get("lot")).id();
    var ids=new ArrayList<String>();
    for(String name:List.of("held","fresh")){
      var other=event.deepCopy();
      ((ObjectNode)other.get("lot")).put("partitionKey",name).put("lotId",UUID.randomUUID().toString())
          .put("ingestionRunId",UUID.randomUUID().toString());
      for(var delivery:deliveries(other))accept(delivery,true);
      accept(other,false);
      ids.add(LotIntake.Scope.of(other.get("lot")).id());
    }
    db.sql("update ouf_udp.lot_candidate set state='HELD',reason='EXHAUSTED' where id in (:ids)")
        .param("ids",List.of(stuck,ids.getFirst())).update();
    for(String sqlState:List.of("XX000","23514")){
      db.sql("""
          create function ouf_udp.fixture_failure() returns trigger language plpgsql as $$
          begin raise exception 'fixture' using errcode='%s'; end $$
          """.formatted(sqlState)).update();
      db.sql("""
          create trigger fixture_failure before update on ouf_udp.lot_candidate for each row
            when (old.id='%s' and old.state='HELD' and new.state<>'HELD') execute function ouf_udp.fixture_failure()
          """.formatted(stuck)).update();
      try{
        restart();
        for(int i=0;i<3;i++)worker.tick();
        for(String id:ids)assertThat(state(id)).isEqualTo("PROMOTED");
        assertThat(state(stuck)).startsWith("HELD");
      }finally{repair("lot_candidate");}
    }
    assertThat(db.sql("select reason from ouf_udp.lot_candidate where id=:id").param("id",stuck).query(String.class).single())
        .isEqualTo("UDP_LOT_DATA_REJECTED");
  }

  @Test void countsBeyondIntegerDoNotStopTheCycle() throws Exception {
    var large=outcome("esito-bloccato");
    ((ObjectNode)large.get("lot")).put("partitionKey","large").put("lotId",UUID.randomUUID().toString())
        .put("ingestionRunId",UUID.randomUUID().toString());
    large.put("handoffCount",3000000000L);
    large.put("outcomeHash",unsigned(large,"outcomeHash"));
    accept(deliveries(large.deepCopy()).getFirst(),true);
    // The outcome arrives after an earlier version has closed the wait.
    db.sql("update ouf_udp.lot_candidate set state='HELD',reason='EXHAUSTED',fence=fence+1").update();
    accept(large,false);
    stage();
    for(int i=0;i<3;i++)worker.tick();
    assertThat(state()).isEqualTo("PROMOTED");
    assertThat(state(LotIntake.Scope.of(large.get("lot")).id())).isEqualTo("WAITING");
  }

  static java.util.stream.Stream<RuntimeException> temporaryCauses(){
    var now=java.time.Instant.now();
    return java.util.stream.Stream.of(PublicationAccessFailure.status(401,null,now),PublicationAccessFailure.status(403,null,now),
        PublicationAccessFailure.status(404,null,now),PublicationAccessFailure.status(500,null,now),
        PublicationAccessFailure.credential(),PublicationAccessFailure.invalid(),PublicationAccessFailure.network(),
        new ResponseStatusException(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE),LotHead.denied(),
        new IllegalArgumentException("UDP_SEMANTIC_REGISTRY_VERSION_UNSTABLE"),
        software.amazon.awssdk.core.exception.SdkClientException.create("fixture"),
        new org.springframework.jdbc.BadSqlGrammarException("read","select",new java.sql.SQLException("fixture","42P01")),
        new org.springframework.dao.PermissionDeniedDataAccessException("read",new java.sql.SQLException("fixture","42501")));
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.MethodSource("temporaryCauses")
  void promotionResumesAloneAfterATemporaryCause(RuntimeException cause){
    stage();
    var healthy=owner.lotPublication(BUNDLE);
    doThrow(cause).when(owner).lotPublication(BUNDLE);
    worker.tick();
    assertThat(state()).startsWith("READY").doesNotContain("fixture");
    assertThat(current()).isZero();
    assertThat(count("lot_final")).isZero();
    restart();
    assertThat(worker.claim()).isNull();
    due();
    doReturn(healthy).when(owner).lotPublication(BUNDLE);
    worker.tick();
    assertPromotedOnce();
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.MethodSource("temporaryCauses")
  void installationResumesAloneAfterATemporaryCause(RuntimeException cause) throws Exception {
    setupPending(new LotHead(db,tx,new RuntimeIntakeAuthorization(TENANT)));
    var healthy=owner.lotPublication(BUNDLE);
    doThrow(cause).when(owner).lotPublication(BUNDLE);
    for(int i=0;i<130;i++){
      gate.installNext();
      due();
    }
    assertThat(db.sql("select state from ouf_udp.lot_install_job").query(String.class).single()).isEqualTo("READY");
    assertThat(count("lot_installation")).isZero();
    assertThat(db.sql("select issue_opened_at is not null and issue_resolved_at is null from ouf_udp.lot_install_job")
        .query(Boolean.class).single()).isTrue();
    restart();
    doReturn(healthy).when(owner).lotPublication(BUNDLE);
    gate.installNext();
    gate.installNext();
    assertThat(db.sql("select state from ouf_udp.lot_install_job").query(String.class).single()).isEqualTo("INSTALLED");
    assertThat(count("lot_installation")).isOne();
    assertThat(db.sql("select issue_resolved_at is not null from ouf_udp.lot_install_job").query(Boolean.class).single()).isTrue();
  }

  @Test void outageLongerThanADayDoesNotCloseTheLot(){
    stage();
    var healthy=owner.lotPublication(BUNDLE);
    doThrow(PublicationAccessFailure.status(401,null,java.time.Instant.now())).when(owner).lotPublication(BUNDLE);
    db.sql("update ouf_udp.lot_candidate set deadline=clock_timestamp()-interval '30 hours'").update();
    for(int i=0;i<200;i++){
      worker.tick();
      due();
      if(i%50==0)restart();
    }
    assertThat(state()).startsWith("READY");
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_issue where resolved_at is null").query(Long.class).single()).isOne();
    doReturn(healthy).when(owner).lotPublication(BUNDLE);
    worker.tick();
    assertPromotedOnce();
    assertThat(db.sql("select count(*) from ouf_udp.lot_issue where resolved_at is null").query(Long.class).single()).isZero();
  }

  @Test void deliveriesArrivingAfterADayStillPromote(){
    accept(event,false);
    db.sql("update ouf_udp.lot_candidate set deadline=clock_timestamp()-interval '1 hour'").update();
    worker.tick();
    worker.tick();
    assertThat(state()).isEqualTo("WAITING DELIVERIES_OVERDUE");
    assertThat(db.sql("select reason from ouf_udp.lot_issue").query(String.class).single()).isEqualTo("DELIVERIES_OVERDUE");
    for(var message:messages)accept(message,true);
    worker.tick();
    assertPromotedOnce();
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings={"EXHAUSTED",
      "UDP_LOT_PROOF_FAILED","UDP_PUBLICATION_ACCESS_DENIED","UDP_PUBLICATION_CREDENTIAL_UNAVAILABLE",
      "UDP_PUBLICATION_RESPONSE_INVALID","UDP_PUBLICATION_REFERENCE_NOT_FOUND","UDP_PUBLICATION_HTTP_PERMANENT"})
  void rowsHeldByTheEarlierVersionResume(String reason){
    stage();
    var late=worker.claim();
    var prepared=worker.prepare(late);
    LotIntake.hold(db,late.scope().id(),reason);
    db.sql("update ouf_udp.lot_candidate set attempts=128,deadline=clock_timestamp()-interval '3 days'").update();
    assertThat(current()).isZero();
    var next=worker.claim();
    tx.executeWithoutResult(status->worker.publish(late,prepared));
    assertThat(current()).isZero();
    assertThat(next.fence()).isGreaterThan(late.fence());
    due();
    worker.tick();
    assertPromotedOnce();
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings={"CONFLICT","BLOCKED",
      "CAPACITY","DRAINING","STALE_BASE","RETIRED_OR_REVOKED","REVOKED","MULTIPLE_MATCHES","CSV_ROW_NUMBER_REPLACEMENT","UDP_LOT_INVALID","UDP_LOT_DATA_REJECTED"})
  void definitiveReasonsStayClosed(String reason){
    stage();
    LotIntake.hold(db,LotIntake.Scope.of(event.get("lot")).id(),reason);
    worker.tick();
    worker.tick();
    assertThat(state()).isEqualTo("HELD "+reason);
    assertThat(current()).isZero();
    verifyNoInteractions(owner);
  }

  @Test void ambiguousOldReasonIsVerifiedOnceWhenTheDataIsReallyInvalid(){
    stage();
    var changed=new PublishedRuntimeConfiguration.Profiles(Map.of("dataAccessPolicies",List.of()),null,
        owner.lotPublication(BUNDLE).materialization(),null);
    doReturn(changed).when(owner).lotPublication(BUNDLE);
    LotIntake.hold(db,LotIntake.Scope.of(event.get("lot")).id(),"UDP_LOT_PROOF_FAILED");
    for(int i=0;i<3;i++)worker.tick();
    assertThat(state()).startsWith("HELD").isNotEqualTo("HELD UDP_LOT_PROOF_FAILED");
    assertThat(db.sql("select attempts from ouf_udp.lot_candidate").query(Integer.class).single()).isOne();
    assertThat(current()).isZero();
  }

  @Test void explicitRevocationClosesOpenAndHeldLotsForever(){
    stage();
    doThrow(PublicationAccessFailure.status(403,null,java.time.Instant.now())).when(owner).lotPublication(BUNDLE);
    worker.tick();
    authority("ONBOARDING",2,true);
    worker.tick();
    assertThat(state()).isEqualTo("HELD REVOKED");
    assertThat(deliver("onboarding","decisions",grant("ONBOARDING",3,false,"")).getStatusCode().value()).isEqualTo(409);
    for(String reason:List.of("EXHAUSTED","UDP_PUBLICATION_ACCESS_DENIED")){
      db.sql("update ouf_udp.lot_candidate set reason=:r").param("r",reason).update();
      restart();
      worker.tick();
      assertThat(state()).isEqualTo("HELD "+reason);
    }
    assertThat(current()).isZero();
  }

  @Test void missingPermissionHasNoEffectUntilItReturns(){
    stage();
    db.sql("alter table ouf_udp.lot_authority_event disable trigger lot_authority_immutable").update();
    try{
      db.sql("update ouf_udp.lot_authority_event set fresh_until=clock_timestamp()-interval '1 second' where producer='ONBOARDING'").update();
    }finally{db.sql("alter table ouf_udp.lot_authority_event enable trigger lot_authority_immutable").update();}
    db.sql("update ouf_udp.lot_candidate set deadline=clock_timestamp()-interval '1 hour'").update();
    for(int i=0;i<3;i++)worker.tick();
    assertThat(state()).isEqualTo("READY");
    assertThat(current()).isZero();
    verifyNoInteractions(owner);
    authority("ONBOARDING",2,false);
    worker.tick();
    assertPromotedOnce();
  }

  @Test void aDifferentHandoffCannotReopenADiscardedSourceRow(){
    stage();
    LotIntake.hold(db,LotIntake.Scope.of(event.get("lot")).id(),"EXHAUSTED");
    var root=messages.stream().filter(d->d.at("/payload/lotOccurrence/step").asInt()==0).findFirst().orElseThrow().get("payload");
    var discard=occurrence(root,"TERMINAL_DISCARD","api-page:"+str(root,"ingestionRunId")+"/1/0");
    org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",true);
    try{
      report(discard);
      approve(discard);
    }finally{org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",false);}
    var next=event.deepCopy();
    ((ObjectNode)next.get("lot")).put("lotId",UUID.randomUUID().toString()).put("ingestionRunId",UUID.randomUUID().toString());
    var rows=deliveries(next);
    for(var row:rows)accept(row,true);
    accept(next,false);
    worker.tick();
    assertThat(current()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.lot_visible_object").query(Integer.class).single()).isEqualTo(2);
    assertThat(db.sql("select reason from ouf_udp.lot_source_event").query(String.class).single()).isEqualTo("TERMINAL_DISCARD");
  }

  @Test void humanDiscardIsNeverResumedOrPublished(){
    stage();
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    LotIntake.hold(db,claim.scope().id(),"EXHAUSTED");
    var p=messages.getFirst().get("payload");
    var discard=occurrence(p,"TERMINAL_DISCARD","api-page:"+str(p,"ingestionRunId")+"/1/0");
    org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",true);
    try{
      report(discard);
      approve(discard);
    }finally{org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",false);}
    worker.tick();
    assertThat(state()).isEqualTo("HELD EXHAUSTED");
    // Even if the row had been reopened while the person was approving.
    db.sql("update ouf_udp.lot_candidate set state='READY',fence=:f,due=clock_timestamp()+interval '5 minutes'")
        .param("f",claim.fence()).update();
    tx.executeWithoutResult(status->worker.publish(claim,prepared));
    assertThat(state()).isEqualTo("HELD RETIRED_OR_REVOKED");
    assertThat(current()).isZero();
  }

  // Another connection records the denial and still holds the row when the worker reopens it.
  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.CsvSource({
      "CONFLICT,HELD CONFLICT","DISCARD,HELD RETIRED_OR_REVOKED","RETIREMENT,HELD RETIRED_OR_REVOKED",
      "WITHDRAWAL,HELD REVOKED","REVOCATION,HELD REVOKED","SOURCE_BLOCK,READY"})
  void denialRecordedWhileTheRowIsReopenedPreventsPublication(String denial,String expected) throws Exception {
    stage();
    String id=LotIntake.Scope.of(event.get("lot")).id();
    LotIntake.hold(db,id,"EXHAUSTED");
    long fence=db.sql("select fence from ouf_udp.lot_candidate").query(Long.class).single();
    var discard=occurrence(messages.getFirst().get("payload"),"TERMINAL_DISCARD",
        "api-page:"+messages.getFirst().at("/payload/ingestionRunId").asText()+"/1/0");
    if("DISCARD".equals(denial)){
      org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",true);
      report(discard);
    }
    try(var pool=java.util.concurrent.Executors.newSingleThreadExecutor()){
      var cycle=tx.execute(status->{
        db.sql("select 1 from ouf_udp.lot_candidate where id=:id for update").param("id",id).query().singleRow();
        int pid=db.sql("select pg_backend_pid()").query(Integer.class).single();
        switch(denial){
          case "CONFLICT" -> {
            var changed=event.deepCopy().put("handoffCount",messages.size()+1);
            changed.put("outcomeHash",unsigned(changed,"outcomeHash"));
            assertThat(accept(changed,false)).isNull();
          }
          case "DISCARD" -> approve(discard);
          case "RETIREMENT" -> db.sql("""
              insert into ouf_udp.lot_tombstone(partition_id,type_code,object_id,seq,candidate_id,handoff_id)
              select c.partition_id,'other','other',(c.lot->>'sequenceNo')::bigint+1,c.id,
                (select min(handoff_id) from ouf_udp.lot_delivery where candidate_id=c.id) from ouf_udp.lot_candidate c
              """).update();
          case "WITHDRAWAL" -> send("onboarding","withdrawals",ownerEvent().put("sequence",1)
              .put("version",UUID.randomUUID().toString()).put("effectiveAt",OffsetDateTime.now().toString()));
          case "REVOCATION" -> send("onboarding","decisions",grant("ONBOARDING",2,true,""));
          case "SOURCE_BLOCK" -> {
            db.sql("set local session_replication_role=replica").update(); // The evidence row is not needed here.
            db.sql("insert into ouf_udp.api_source_block values(:t,:s,:h)").param("t",TENANT)
              .param("s",SOURCE).param("h",str(messages.getFirst().get("item"),"handoffId")).update();
          }
        }
        var running=pool.submit(worker::tick);
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(20)).until(()->db.sql(
            "select exists(select from pg_stat_activity where :pid=any(pg_blocking_pids(pid)))")
            .param("pid",pid).query(Boolean.class).single());
        return running;
      });
      cycle.get(30,java.util.concurrent.TimeUnit.SECONDS);
      for(int i=0;i<2;i++)worker.tick();
      assertThat(db.sql("select fence from ouf_udp.lot_candidate").query(Long.class).single()).isGreaterThan(fence);
      assertThat(count("lot_generation")).isZero();
      assertThat(current()).isZero();
      assertThat(state()).isEqualTo(expected);
    }finally{
      org.springframework.test.util.ReflectionTestUtils.setField(nativeIntake,"deferred",false);
      db.sql("truncate ouf_udp.api_source_block").update();
    }
  }

  @Test void lostCommitAnswerDoesNotPublishTwice(){
    stage();
    var lossy=new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager())){
      @Override public <T> T execute(org.springframework.transaction.support.TransactionCallback<T> action){
        var result=super.execute(action);
        // The answer that is lost is that of the publication.
        if(current()==0)return result;
        throw new org.springframework.dao.DataAccessResourceFailureException("commit",new java.sql.SQLException("fixture","08006"));
      }
    };
    worker=new LotPromotion(db,lossy,contract,owner,nativeIntake,materializer);
    worker.tick();
    assertPromotedOnce();
  }

  private void ageAttestation(){
    db.sql("alter table ouf_udp.lot_attestation disable trigger lot_attestation_immutable").update();
    try{
      db.sql("update ouf_udp.lot_attestation set expires_at=expires_at-interval '30 hours'").update();
    }finally{db.sql("alter table ouf_udp.lot_attestation enable trigger lot_attestation_immutable").update();}
  }

  private void expiredInstallation() throws Exception {
    setupPending(new LotHead(db,tx,new RuntimeIntakeAuthorization(TENANT)));
    ageAttestation();
    db.sql("""
        update ouf_udp.lot_install_job set state='HELD',reason='EXHAUSTED',attempts=128,
          retry_since=clock_timestamp()-interval '30 hours'
        """).update();
  }

  void recheck(String state){
    recheck(state,null);
  }

  private void recheck(String state,String consent){
    doAnswer(call->{
      JsonNode request=call.getArgument(1);
      var expected=JSON.createObjectNode().put("contract","ouf.lot-recheck.v1")
          .put("effect",count("lot_installation")==0?"INSTALL":"PROMOTE:"+str(event,"outcomeHash"))
          .put("attestationRef",str(installedQuery,"attestationRef")).put("candidateHash",str(installedQuery,"candidateHash"))
          .put("publicationHash",hash(checkedCandidate.get("publication")));
      for(String key:List.of("scope","onboardingVersionId","configurationHash","configRevision","bundleHash"))
        expected.set(key,BUNDLE.get(key));
      assertThat(request).isEqualTo(expected);
      var answer=JSON.createObjectNode().put("state","APPROVED").put("proofRef",UUID.randomUUID().toString())
          .put("validUntil",System.currentTimeMillis()+25000).put("consentExpiresAt",consent);
      answer.set("request",expected);
      switch(state){
        case "APPROVED" -> {}
        case "EXPIRED" -> answer.put("consentExpiresAt",java.time.Instant.now().minusSeconds(1).toString());
        case "STALE" -> answer.put("validUntil",System.currentTimeMillis()-1);
        case "AHEAD" -> answer.put("validUntil",System.currentTimeMillis()+32000);
        case "LONG" -> answer.put("validUntil",System.currentTimeMillis()+60000);
        case "MISSING" -> answer.remove("consentExpiresAt");
        case "NUMERIC" -> answer.put("consentExpiresAt",System.currentTimeMillis()+60000);
        case "EXTRA" -> answer.put("unexpected",true);
        case "MISMATCH" -> expected.put("effect","OTHER");
        default -> answer.put("state",state);
      }
      return JSON.writeValueAsBytes(answer);
    }).when(owner).ownerRead(eq("lot-candidates"),any());
  }

  @Test void renewedCheckKeepsOneIdentityAndOneProofPerEffect() throws Exception {
    setupPending(new LotHead(db,tx,new RuntimeIntakeAuthorization(TENANT)),true);
    long limit=System.currentTimeMillis()+600000;
    recheck("APPROVED",java.time.Instant.ofEpochMilli(limit).toString());
    gate.installNext();
    restart();
    gate.installNext();
    assertThat(count("lot_installation")).isOne();
    clearInvocations(owner);
    stage();
    recheck("STALE");
    worker.tick();
    assertThat(count("lot_generation")).isZero();
    assertThat(count("lot_recheck")).isOne();
    restart();
    due();
    recheck("APPROVED");
    worker.tick();
    assertPromotedOnce();
    assertThat(db.sql("select effect from ouf_udp.lot_recheck where consent_until=:limit")
        .param("limit",limit).query(String.class).list()).containsExactlyInAnyOrder("INSTALL","PROMOTE:"+str(event,"outcomeHash"));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"MISSING","NUMERIC","EXTRA","MISMATCH","LONG"})
  void incompleteRecheckCannotInstall(String scenario) throws Exception {
    expiredInstallation();
    recheck(scenario);
    gate.installNext();
    assertThat(count("lot_installation")).isZero();
    assertThat(count("lot_recheck")).isZero();
  }

  @Test void aRecheckFromAClockALittleAheadIsUsed() throws Exception {
    expiredInstallation();
    var tolerance=org.springframework.util.ReflectionUtils.findField(PublishedRuntimeConfiguration.class,"ownerClockToleranceMs");
    if(tolerance!=null)tolerance.setLong(owner,5000);
    recheck("AHEAD");
    gate.installNext();
    assertThat(count("lot_installation")).isOne();
  }

  @Test void promotionVetoAfterRenewedInstallIsPermanent() throws Exception {
    expiredInstallation();
    recheck("APPROVED");
    gate.installNext();
    clearInvocations(owner);
    stage();
    recheck("VETO");
    worker.tick();
    restart();
    recheck("APPROVED");
    worker.tick();
    assertThat(state()).isEqualTo("HELD UDP_LOT_VETO");
    assertThat(count("lot_generation")).isZero();
    assertThat(count("lot_recheck")).isOne();
  }

  @Test void expiredInstallationRequiresFreshEffectProofAfterThirtyHours() throws Exception {
    expiredInstallation();
    recheck("STALE");
    gate.installNext();
    assertThat(count("lot_installation")).isZero();
    assertThat(count("lot_recheck")).isZero();
    restart();
    recheck("APPROVED");
    due();
    gate.installNext();
    gate.installNext();
    assertThat(count("lot_installation")).isOne();
    assertThat(count("lot_authorized")).isOne();
    assertThat(db.sql("select effect from ouf_udp.lot_recheck").query(String.class).single()).isEqualTo("INSTALL");
    assertThat(db.sql("select expires_at<installed_at from ouf_udp.lot_attestation join ouf_udp.lot_installation using(attestation_ref)")
        .query(Boolean.class).single()).isTrue();
  }

  @Test void promotionRechecksOnlyThePendingEffectAfterThirtyHours() throws Exception {
    stage();
    var healthy=owner.lotPublication(BUNDLE);
    doThrow(PublicationAccessFailure.network()).when(owner).lotPublication(BUNDLE);
    worker.tick();
    db.sql("update ouf_udp.lot_candidate set state='HELD',reason='EXHAUSTED',retry_since=clock_timestamp()-interval '30 hours',retry_after=null").update();
    restart();
    doReturn(healthy).when(owner).lotPublication(BUNDLE);
    recheck("APPROVED");
    worker.tick();
    assertPromotedOnce();
    assertThat(count("lot_installation")).isOne();
    assertThat(db.sql("select effect from ouf_udp.lot_recheck").query(String.class).single()).isEqualTo("PROMOTE:"+str(event,"outcomeHash"));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"EXPIRED,CONSENT_EXPIRED","VETO,VETO","REVOKED,REVOKED",
      "CONTENT_CHANGED,CONTENT_CHANGED","CONFLICT,CONFLICT","SUPERSEDED,SUPERSEDED"})
  void permanentRecheckDenialSurvivesRestart(String state,String reason) throws Exception {
    expiredInstallation();
    recheck(state);
    gate.installNext();
    restart();
    recheck("APPROVED");
    gate.installNext();
    assertThat(db.sql("select state||' '||reason from ouf_udp.lot_install_job").query(String.class).single())
        .isEqualTo("HELD UDP_LOT_"+reason);
    assertThat(count("lot_installation")).isZero();
    assertThat(count("lot_recheck")).isZero();
  }

  @Test void installationsHeldByTheEarlierVersionResumeUnlessRevoked() throws Exception {
    for(String reason:List.of("INVALID","EXHAUSTED","UDP_PUBLICATION_ACCESS_DENIED")){
      setupPending(new LotHead(db,tx,new RuntimeIntakeAuthorization(TENANT)));
      db.sql("update ouf_udp.lot_install_job set state='HELD',attempts=128,reason=:r").param("r",reason).update();
      gate.installNext();
      assertThat(db.sql("select state from ouf_udp.lot_install_job").query(String.class).single()).as(reason).isEqualTo("INSTALLED");
    }
    setupPending(new LotHead(db,tx,new RuntimeIntakeAuthorization(TENANT)));
    authority("AUTHORIZATION",2,true);
    gate.installNext();
    assertThat(db.sql("select state||' '||reason from ouf_udp.lot_install_job").query(String.class).single()).isEqualTo("HELD REVOKED");
    db.sql("update ouf_udp.lot_install_job set reason='INVALID'").update();
    gate.installNext();
    assertThat(db.sql("select state||' '||reason from ouf_udp.lot_install_job").query(String.class).single()).isEqualTo("HELD INVALID");
    assertThat(count("lot_installation")).isZero();
  }
}
