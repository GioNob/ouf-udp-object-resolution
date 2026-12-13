package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.nio.charset.StandardCharsets;
import java.security.cert.X509Certificate;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@SpringBootTest(classes={UdpApplication.class,LotRuntimeTest.Config.class})
@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
class LotHeadPostgresTest {
  @DynamicPropertySource static void properties(DynamicPropertyRegistry registry){LotRuntimeTest.properties(registry);}
  @Autowired org.springframework.beans.factory.config.AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  private LotRuntimeTest fixture;
  private LotHead head;
  private LotHeadApi api;
  private LotCompatibility compatibility;
  private RuntimeIntakeAuthorization auth;
  private ObjectNode query;

  @BeforeEach void setup() throws Exception {
    assertThat(db.sql("select postgis_full_version()").query(String.class).single()).contains("POSTGIS");
    auth=new RuntimeIntakeAuthorization(TENANT,client("INGESTION"));
    auth.onboardingWorkload=client("ONBOARDING");
    auth.authorizationWorkload=client("AUTHORIZATION");
    auth.issuer="https://issuer.example.invalid";
    auth.audience="udp-synthetic";
    auth.onboardingCertificate=RuntimeIntakeAuthorization.fingerprint(certificate("ONBOARDING"));
    auth.authorizationCertificate=RuntimeIntakeAuthorization.fingerprint(certificate("AUTHORIZATION"));
    auth.ingestionCertificate=RuntimeIntakeAuthorization.fingerprint(certificate("INGESTION"));
    head=new LotHead(db,tx,auth);
    head.enabled=true;
    head.partitionKey=str(LotContractTest.vector("esempi/esito").get("lot"),"partitionKey");
    fixture=new LotRuntimeTest();
    beans.autowireBean(fixture);
    fixture.setup(head);
    compatibility=new LotCompatibility(auth,fixture.contract,fixture.owner,db,tx);
    compatibility.head=head;
    api=new LotHeadApi(auth,head);
    query=JSON.createObjectNode().put("partitionKey",head.partitionKey);
    query.set("scope",BUNDLE.get("scope"));
  }

  @Test void originAndThreePromotionsWithEarlyCompleteAndUnchangedRevision() throws Exception {
    for(String reader:List.of("INGESTION","ONBOARDING","AUTHORIZATION")){
      var response=readHead(reader,query);
      assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
      assertThat(proof(response)).isEqualTo(query.deepCopy().put("sequenceNo",0)
          .putNull("lotId").putNull("ingestionRunId").putNull("outcomeHash").putNull("visibleHash"));
    }

    String base=null;
    for(int sequence=1;sequence<=3;sequence++){
      var outcome=outcome(sequence,base);
      var deliveries=sequence==3?empty(outcome):fixture.deliveries(outcome);
      var first=fixture.intake.accept(outcome,false,null);
      assertThat(first.duplicate()).isFalse();
      assertThat(fixture.intake.accept(outcome,false,null)).isEqualTo(new LotIntake.Ack(first.ref(),true));
      assertThat(current()).isEqualTo(sequence==1?0:1);
      if(sequence==1)assertThat(status(readHead("INGESTION",query))).isEqualTo(503);
      else assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(base);
      if(!deliveries.isEmpty())assertThat(fixture.worker.claim()).isNull();
      for(var delivery:deliveries){
        String key=str(delivery.get("item"),"handoffId");
        var ack=fixture.intake.accept(delivery,true,key);
        assertThat(fixture.intake.accept(delivery,true,key)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
      }
      if(sequence==1)promoteWithTwoWorkers();
      else fixture.worker.tick();
      base=visible(outcome);
      var result=proof(readHead("INGESTION",query));
      assertThat(result).isEqualTo(query.deepCopy().put("sequenceNo",(long)sequence)
          .put("lotId",str(outcome.get("lot"),"lotId")).put("ingestionRunId",str(outcome.get("lot"),"ingestionRunId"))
          .put("outcomeHash",str(outcome,"outcomeHash")).put("visibleHash",base));
      assertThat(current()).isOne();
      assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isEqualTo(sequence);
      long finals=db.sql("select count(*) from ouf_udp.lot_final where ingestion_run_id=:run")
          .param("run",str(outcome.get("lot"),"ingestionRunId")).query(Long.class).single();
      assertThat(finals).isEqualTo(deliveries.size());
      if(sequence==2)assertThat(db.sql("select count(*) from ouf_udp.lot_final where ingestion_run_id=:run and outcome='DUPLICATE'")
          .param("run",str(outcome.get("lot"),"ingestionRunId")).query(Long.class).single()).isPositive();
    }
  }

  @Test void falseBaseAndSupersededCandidateNeverReplaceTheHead() throws Exception {
    var first=promoteEmpty();
    var old=outcome(1,null);
    empty(old);
    assertThat(fixture.intake.accept(old,false,null)).isNull();
    var falseBase=outcome(2,hash("false base"));
    empty(falseBase);
    assertThat(fixture.intake.accept(falseBase,false,null)).isNotNull();
    fixture.worker.tick();
    assertThat(reason(falseBase)).isEqualTo("STALE_BASE");
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(first));
    assertThat(current()).isOne();
  }

  @Test void blockedWithoutBaseAndCollisionDoNotAttestOrigin() throws Exception {
    var blocked=LotContractTest.vector("esempi/esito-bloccato");
    blocked.set("lot",outcome(1,null).get("lot"));
    blocked.put("outcomeHash",unsigned(blocked,"outcomeHash"));
    assertThat(fixture.intake.accept(blocked,false,null)).isNotNull();
    assertThat(fixture.worker.claim()).isNull();
    var contender=outcome(1,null);
    empty(contender);
    assertThat(fixture.intake.accept(contender,false,null)).isNull();
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    assertThat(current()).isZero();
  }

  @Test void changedDependencyAndIncompleteGraphCannotCommit() throws Exception {
    var base=promoteEmpty();
    var candidate=outcome(2,visible(base));
    empty(candidate);
    fixture.intake.accept(candidate,false,null);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    db.sql("update ouf_udp.lot_availability set generation=generation+1").update();
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    assertThat(reason(candidate)).isEqualTo("NO_MATCH");
    var next=Objects.requireNonNull(fixture.worker.claim());
    var updated=fixture.worker.prepare(next);
    ((ObjectNode)updated.document()).remove("inverse");
    assertThatThrownBy(()->tx.executeWithoutResult(status->fixture.worker.publish(next,updated)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(current()).isOne();
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(base));
  }

  @Test void withdrawalAfterPreparationFencesWorkerAndPreventsReplay() throws Exception {
    var base=promoteEmpty();
    var candidate=outcome(2,visible(base));
    empty(candidate);
    fixture.intake.accept(candidate,false,null);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    var veto=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT)
        .put("sourceId",SOURCE).put("bundleRef",str(BUNDLE.get("scope"),"bundleRef")).put("sequence",1)
        .put("version",UUID.randomUUID().toString()).put("effectiveAt",Instant.now().toString());
    assertThat(status(fixture.deliver("onboarding","withdrawals",veto))).isEqualTo(200);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    assertThat(status(installed("ONBOARDING",fixture.installedQuery))).isEqualTo(403);
    assertThatThrownBy(()->fixture.intake.accept(base,false,null)).isInstanceOf(ResponseStatusException.class);
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  @Test void ingestionOnlyVetoStopsPeriodicProofWithoutChangingNativeVisibility() throws Exception {
    var base=promoteEmpty();
    var candidate=outcome(2,visible(base));
    empty(candidate);
    fixture.intake.accept(candidate,false,null);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    var deny=fixture.grant("AUTHORIZATION",1,true,"synthetic-i");
    assertThat(status(fixture.deliver("authorization","decisions",deny))).isEqualTo(200);
    assertThatThrownBy(()->tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared)))
        .isInstanceOf(ResponseStatusException.class);
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    assertThat(current()).isOne();
  }

  @Test void installedSeparatesBothOwnersFromExpiredProofAndOffProfile() throws Exception {
    int attempts=db.sql("select attempts from ouf_udp.lot_install_job").query(Integer.class).single();
    for(String reader:List.of("ONBOARDING","AUTHORIZATION")){
      var reply=installed(reader,fixture.installedQuery);
      assertThat(reply.getHeaders().getCacheControl()).isEqualTo("no-store");
      assertThat(proof(reply)).isEqualTo(fixture.installedQuery.deepCopy().put("state","INSTALLED"));
      assertThat(status(installed(reader,fixture.installedQuery.deepCopy().put("candidateHash",hash("other"))))).isEqualTo(403);
    }
    assertThat(db.sql("select attempts from ouf_udp.lot_install_job").query(Integer.class).single()).isEqualTo(attempts);
    assertThat(status(installed("INGESTION",fixture.installedQuery))).isEqualTo(403);
    var malformed=fixture.installedQuery.deepCopy().put("attestationRef","invalid");
    assertThat(status(installed("INGESTION",malformed))).isEqualTo(403);
    assertThat(status(installed("ONBOARDING",malformed))).isEqualTo(400);
    assertThat(status(installed("ONBOARDING",malformed.deepCopy().put("sourceId","other-source")))).isEqualTo(403);
    // Change only the stored synthetic receipt under a rollback to model the instant following expiry.
    var expiredProofRequest=request("ONBOARDING",scope("ONBOARDING","installed"),fixture.installedQuery);
    tx.executeWithoutResult(status->{
      db.sql("alter table ouf_udp.lot_install_request disable trigger lot_install_request_immutable").update();
      db.sql("""
          update ouf_udp.lot_install_request set attestations=jsonb_set(attestations,'{0,expiresAt}',
            to_jsonb('2000-01-01T00:00:00Z'::text))
          """).update();
      assertThat(status(compatibility.installed("ONBOARDING",expiredProofRequest))).isEqualTo(403);
      status.setRollbackOnly();
    });
    var readyJobRequest=request("ONBOARDING",scope("ONBOARDING","installed"),fixture.installedQuery);
    tx.executeWithoutResult(status->{
      db.sql("update ouf_udp.lot_install_job set state='READY',due=clock_timestamp()-interval '1 hour'").update();
      assertThat(status(compatibility.installed("ONBOARDING",readyJobRequest))).isEqualTo(403);
      assertThat(db.sql("select attempts from ouf_udp.lot_install_job").query(Integer.class).single()).isEqualTo(attempts);
      status.setRollbackOnly();
    });
    head.enabled=false;
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    assertThat(status(installed("ONBOARDING",fixture.installedQuery))).isEqualTo(403);
    var candidate=outcome(1,null);
    empty(candidate);
    assertThatThrownBy(()->fixture.intake.accept(candidate,false,null)).isInstanceOf(ResponseStatusException.class);
    head.enabled=true;
    head.partitionKey="";
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
  }

  @Test void wrongClientCertificateSourceScopeOrShapeAreRejectedAtOrigin() throws Exception {
    String scope=scope("INGESTION","head");
    assertThat(status(api.read("INGESTION",request("ONBOARDING",scope,query)))).isEqualTo(403);
    var wrongCertificate=request("INGESTION",scope,query);
    wrongCertificate.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{certificate("AUTHORIZATION")});
    assertThat(status(api.read("INGESTION",wrongCertificate))).isEqualTo(403);
    var wrongSource=query.deepCopy();
    ((ObjectNode)wrongSource.get("scope")).put("sourceId","other-source");
    assertThat(status(readHead("INGESTION",wrongSource))).isEqualTo(403);
    assertThat(status(readHead("INGESTION",query.deepCopy().put("partitionKey","other")))).isEqualTo(403);
    assertThat(status(readHead("INGESTION",query.deepCopy().put("sequenceNo",0)))).isEqualTo(400);
    assertThat(status(readHead("INGESTION",query.deepCopy().put("partitionKey","x".repeat(4096))))).isEqualTo(413);
    var keyed=request("INGESTION",scope,query);
    keyed.addHeader("Idempotency-Key",hash(query));
    assertThat(status(api.read("INGESTION",keyed))).isEqualTo(400);
    assertThat(current()).isZero();
  }

  private void promoteWithTwoWorkers() throws Exception {
    var start=new CountDownLatch(1);
    var contenders=Executors.newFixedThreadPool(2);
    try{
      Callable<Boolean> promote=()->{
        start.await();
        var claim=fixture.worker.claim();
        if(claim==null)return false;
        var plan=fixture.worker.prepare(claim);
        tx.executeWithoutResult(status->fixture.worker.publish(claim,plan));
        return true;
      };
      var first=contenders.submit(promote);
      var second=contenders.submit(promote);
      start.countDown();
      assertThat(List.of(first.get(15,TimeUnit.SECONDS),second.get(15,TimeUnit.SECONDS))).containsExactlyInAnyOrder(true,false);
    }finally{
      contenders.shutdownNow();
    }
  }

  private ObjectNode promoteEmpty(){
    var first=outcome(1,null);
    empty(first);
    assertThat(fixture.intake.accept(first,false,null)).isNotNull();
    var claim=fixture.worker.claim();
    assertThat(claim).isNotNull();
    var prepared=fixture.worker.prepare(claim);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    assertThat(current()).isOne();
    return first;
  }

  private ObjectNode outcome(int sequence,String base){
    var result=fixture.event.deepCopy();
    var lot=(ObjectNode)result.get("lot");
    lot.put("sequenceNo",sequence).put("baseVisibleHash",base).put("lotId",UUID.randomUUID().toString())
        .put("ingestionRunId",UUID.randomUUID().toString());
    result.put("outcomeHash",unsigned(result,"outcomeHash"));
    return result;
  }

  private static List<ObjectNode> empty(ObjectNode closing){
    closing.put("handoffCount",0).put("rows",0).put("represented",0).put("handoffsHash",hash(List.of()));
    closing.putArray("anomalies");
    closing.putArray("reviews");
    for(var entry:closing.get("measures")){
      var measure=(ObjectNode)entry;
      measure.put("observations",0).put("missing",0).put("distinct",0).putArray("distribution");
      var coverage=(ObjectNode)measure.get("coverage");
      for(String field:List.of("matched","unmatched","ambiguous","matchedRows","unmatchedRows"))coverage.put(field,0);
    }
    closing.put("outcomeHash",unsigned(closing,"outcomeHash"));
    return List.of();
  }

  private long current(){return db.sql("select count(*) from ouf_udp.lot_current").query(Long.class).single();}
  private String reason(JsonNode closing){
    return db.sql("select reason from ouf_udp.lot_candidate where id=:id")
        .param("id",LotIntake.Scope.of(closing.get("lot")).id()).query(String.class).single();
  }
  private static String visible(JsonNode outcome){return hash(List.of("visible",str(outcome,"outcomeHash")));}
  private static int status(ResponseEntity<?> response){return response.getStatusCode().value();}
  private static JsonNode proof(ResponseEntity<?> response){
    assertThat(status(response)).isEqualTo(200);
    return JSON.valueToTree(response.getBody());
  }
  private ResponseEntity<?> readHead(String reader,JsonNode body) throws Exception {
    return api.read(reader,request(reader,scope(reader,"head"),body));
  }
  private ResponseEntity<?> installed(String reader,JsonNode body) throws Exception {
    return compatibility.installed(reader,request(reader,scope(reader,"installed"),body));
  }
  private static String client(String role){return "client-synthetic-"+role.toLowerCase(Locale.ROOT);}
  private static String scope(String role,String route){return "ouf.udp.lot."+role.toLowerCase(Locale.ROOT)+"."+route+".read";}
  private static X509Certificate certificate(String role) throws Exception {
    var certificate=mock(X509Certificate.class);
    when(certificate.getEncoded()).thenReturn(role.getBytes(StandardCharsets.UTF_8));
    when(certificate.getExtendedKeyUsage()).thenReturn(List.of("1.3.6.1.5.5.7.3.2"));
    return certificate;
  }
  private MockHttpServletRequest request(String reader,String scope,JsonNode body) throws Exception {
    var request=new MockHttpServletRequest();
    request.setSecure(true);
    request.setContent(JSON.writeValueAsBytes(body));
    request.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{certificate(reader)});
    var actor=PrincipalContext.ActorType.SERVICE;
    var client=client(reader);
    request.setUserPrincipal(new TrustedPrincipal(new PrincipalContext(client,TENANT,actor,client,"synthetic",auth.issuer,
        auth.audience,Set.of(scope))));
    var now=Instant.now();
    var runtime=new LocalAuthorization(Clock.systemUTC(),Duration.ofHours(1));
    var constraints=new GrantConstraints("ALLOW",null,"ingestion-intake",SOURCE,Map.of("sourceRef",SOURCE),
        Set.of(),Set.of(),null,Set.of(),null);
    TestAuthorization.install(runtime,new PolicyBundle("synthetic",1,now,
        List.of(new CapabilityDescriptor(scope,"EXECUTE",scope,Set.of(actor))),
        List.of(new Grant("grant",scope,TENANT,client,client,null,now.minusSeconds(30),now.plusSeconds(60),constraints))));
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,runtime);
    return request;
  }
}
