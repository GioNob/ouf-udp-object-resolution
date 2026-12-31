package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import it.comune.trieste.ouf.authorization.*;
import java.time.Instant;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.junit.jupiter.api.AfterEach;
import java.security.cert.X509Certificate;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.web.server.ResponseStatusException;

class CsvOwnerBoundaryTest {
  private final RuntimeIntakeAuthorization auth=new RuntimeIntakeAuthorization("tenant-a","ingestion");
  private final LakeLifecycleService lake=mock(LakeLifecycleService.class);
  private final RuntimeLakeApi api=new RuntimeLakeApi(auth,lake,1,"AUDIT","OPEN");
  private final RuntimeLakeApi.Write raw=new RuntimeLakeApi.Write(UUID.randomUUID().toString(),"roads","record","object",
      "RAW","e30=",RuntimeLakeApi.hash(new byte[]{123,125}),"raw:synthetic");

  private MockHttpServletRequest request(String... headers){
    var r=new MockHttpServletRequest();
    TestAuthorization.bind(r,"ingestion","SERVICE",Set.of("datalake.write"));
    for(String h:headers)r.addHeader("X-OUF-Source-Binding",h);
    return r;
  }

  @Test void a15MissingProofAndForgedOwnerCannotEvenStageRaw(){
    for(var r:List.of(request("OWNER"),request("owner"),request("OWNER","OWNER"),request("OWNER,OWNER"))){
      assertThatThrownBy(()->api.store(raw,r)).isInstanceOfSatisfying(ResponseStatusException.class,
          e->assertThat(e.getStatusCode().value()).isEqualTo(403));
    }
    verifyNoInteractions(lake);
  }

  @Test void arbitraryClientCertificateCannotChooseOwner() throws Exception {
    var r=request("OWNER");
    r.setSecure(true);
    var cert=mock(X509Certificate.class);
    when(cert.getExtendedKeyUsage()).thenReturn(null);
    when(cert.getEncoded()).thenReturn(new byte[]{1,2});
    r.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{cert});
    auth.deferred=true;
    auth.issuer="fixture-issuer";
    auth.audience="fixture-audience";
    assertThatThrownBy(()->auth.admitIngestion(r,"datalake.write")).isInstanceOf(ResponseStatusException.class);
  }

  @AfterEach void clear(){SecurityContextHolder.clearContext();}

  @Test void missingPolicyPausesOnlyAuthenticatedOwnerUntilFreshProof() throws Exception {
    var request=ownerRequest();
    var context=request.getServletContext();
    var runtime=context.getAttribute(ServletAuthorization.RUNTIME);
    context.removeAttribute(ServletAuthorization.RUNTIME);
    assertThatThrownBy(()->auth.admit(request,"datalake.write")).isInstanceOf(PublicationAccessFailure.class);
    assertThatThrownBy(()->auth.require(request,"datalake.write","roads",null)).isInstanceOf(PublicationAccessFailure.class);
    context.setAttribute(ServletAuthorization.RUNTIME,runtime);
    auth.admit(request,"datalake.write");
  }

  @Test void missingPolicyDelaysTheReadBeforeTheFirstRow(){
    var request=new MockHttpServletRequest();
    request.setUserPrincipal(TestAuthorization.principal("reader","HUMAN",Set.of("urban.object.read")));
    assertThatThrownBy(()->ServingApi.context(request)).isInstanceOfSatisfying(ResponseStatusException.class,error->{
      assertThat(error.getStatusCode().value()).isEqualTo(503);
      assertThat(error.getHeaders().getFirst("Retry-After")).isEqualTo("5");
    });
    TestAuthorization.bind(request,"reader","HUMAN",Set.of("urban.object.read"));
    ServingApi.context(request).require("urban.object.read");
  }

  private void bearer(MockHttpServletRequest request,Instant expires){
    var jwt=Jwt.withTokenValue("fixture").header("alg","RS256").expiresAt(expires).build();
    SecurityContextHolder.getContext().setAuthentication(new UdpIamSecurityConfiguration.TrustedJwtToken(
        jwt,(TrustedPrincipal)request.getUserPrincipal(),List.of()));
  }

  private MockHttpServletRequest ownerRequest() throws Exception {
    return ownerRequest("ingestion");
  }

  private MockHttpServletRequest ownerRequest(String client) throws Exception {
    var request=request("OWNER");
    request.setUserPrincipal(TestAuthorization.principal(client,"SERVICE",Set.of("datalake.write")));
    var runtime=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    ingestionPolicy(runtime,2,"ingestion","next");
    request.setSecure(true);
    var cert=mock(X509Certificate.class);
    when(cert.getEncoded()).thenReturn(new byte[]{1,2});
    when(cert.getExtendedKeyUsage()).thenReturn(null);
    request.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{cert});
    auth.deferred=true;
    auth.gatewayCertificate=RuntimeIntakeAuthorization.fingerprint(cert);
    auth.issuer="fixture-issuer";
    auth.audience="fixture-audience";
    request.addHeader("Idempotency-Key",raw.idempotencyKey());
    bearer(request,Instant.now().plusSeconds(120));
    return request;
  }

  static final String CONFIG="ouf.onboarding.configuration.read";

  static AuthorizationPolicy.Grant reader(String tenant,String role,String client,String suffix){
    var member=executionGrant(tenant,role,client,CONFIG);
    return new AuthorizationPolicy.Grant(member.grantId()+suffix,CONFIG,tenant,null,client,null,
        member.validFrom(),member.validUntil(),new AuthorizationPolicy.GrantConstraints("ALLOW",null,
            "published-configuration",null,Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null));
  }

  static AuthorizationPolicy.CapabilityDescriptor configuration(){
    return new AuthorizationPolicy.CapabilityDescriptor(CONFIG,"READ",CONFIG,Set.of(PrincipalContext.ActorType.SERVICE));
  }

  private static void ingestionPolicy(LocalAuthorization runtime,int version,String... clients) throws Exception {
    var now=Instant.now();
    var grants=new ArrayList<AuthorizationPolicy.Grant>();
    for(int i=0;i<clients.length;i++)
      grants.add(reader("tenant-a","ingestion",clients[i],i==0?"":":2"));
    grants.add(reader("tenant-a","udp","reader",""));
    // Even the wrong module and a client outside both roles have the ordinary write grant.
    for(String id:List.of("ingestion","next","reader","other"))
      grants.add(new AuthorizationPolicy.Grant("write-"+id,"datalake.write","tenant-a",null,id,null,
          now.minusSeconds(30),now.plusSeconds(120)));
    TestAuthorization.install(runtime,new AuthorizationPolicy.PolicyBundle("fixture",version,now,List.of(configuration(),
        new AuthorizationPolicy.CapabilityDescriptor("datalake.write","EXECUTE","datalake.write",
            Set.of(PrincipalContext.ActorType.SERVICE))),grants));
  }

  @Test void rotationNeedsTheCurrentIngestionRoleEvenWithAnOrdinaryWriteGrant() throws Exception {
    for(String client:List.of("ingestion","next")){
      var r=ownerRequest(client);
      auth.admitIngestion(r,"datalake.write");
      assertThat(auth.require(r,"datalake.write","roads",raw.runId())).isEqualTo("tenant-a");
    }
    for(String client:List.of("reader","other")){
      var r=ownerRequest(client);
      assertThatThrownBy(()->auth.admitIngestion(r,"datalake.write")).isInstanceOf(ResponseStatusException.class);
      assertThatThrownBy(()->auth.require(r,"datalake.write","roads",raw.runId())).isInstanceOf(ResponseStatusException.class);
    }
  }

  @Test void deliveryChecksAtCommitAndWaitsForVerifiablePolicy() throws Exception {
    var r=ownerRequest();
    var engine=(LocalAuthorization)r.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    Runnable check=()->auth.require(r,"datalake.write","roads",raw.runId());
    check.run();
    engine.refreshFailure("POLICY_REFRESH_FAILURE");
    assertThatThrownBy(check::run).isInstanceOfSatisfying(PublicationAccessFailure.class,
        failure->assertThat(failure.retryable()).isTrue());
    ingestionPolicy(engine,3,"ingestion","next");
    check.run();
    TransactionSynchronizationManager.initSynchronization();
    try{
      RuntimeIntakeAuthorization.beforeCommit(check);
      ingestionPolicy(engine,4,"next");
      assertThatThrownBy(()->TransactionSynchronizationManager
          .getSynchronizations().forEach(sync->sync.beforeCommit(false))).isInstanceOf(ResponseStatusException.class);
    }finally{TransactionSynchronizationManager.clearSynchronization();}
  }

  @Test void rawKeyMustBePresentAndMatchTheSingleHeader() throws Exception {
    var request=ownerRequest();
    api.runs=mock(CsvRunAuthority.class);
    for(var headers:List.of(List.<String>of(),List.of("raw:other"),List.of(raw.idempotencyKey(),raw.idempotencyKey()))){
      request.removeHeader("Idempotency-Key");
      headers.forEach(value->request.addHeader("Idempotency-Key",value));
      assertThatThrownBy(()->api.store(raw,request)).isInstanceOfSatisfying(ResponseStatusException.class,
          e->assertThat(e.getStatusCode().value()).isEqualTo(400));
    }
    verifyNoInteractions(lake);
  }

  @Test void ownerRejectsPolicyReplacementDuringConfirmation() throws Exception {
    var request=ownerRequest();
    auth.require(request,"datalake.write","roads",raw.runId());
    var engine=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    var bundle=engine.currentSnapshot().bundle();
    TestAuthorization.install(engine,new AuthorizationPolicy.PolicyBundle(bundle.bundleId(),bundle.version()+1,Instant.now(),
        bundle.capabilities(),List.of()));
    assertThatThrownBy(()->auth.require(request,"datalake.write","roads",raw.runId()))
        .isInstanceOf(ResponseStatusException.class);
  }

  @Test void ownerRejectsExpiredOrMissingBearerAfterConfirmation() throws Exception {
    var request=ownerRequest();
    auth.require(request,"datalake.write","roads",raw.runId());
    bearer(request,Instant.now().minusSeconds(1));
    assertThatThrownBy(()->auth.require(request,"datalake.write","roads",raw.runId()))
        .isInstanceOf(ResponseStatusException.class);
    clear();
    assertThatThrownBy(()->auth.require(request,"datalake.write","roads",raw.runId()))
        .isInstanceOf(ResponseStatusException.class);
  }

  @Test void a15PinnedGatewayRequiresOneScopeAndCurrentOwnerBeforeRaw() throws Exception {
    var request=ownerRequest();
    var client=mock(CsvOwnerClient.class);
    api.runs=new CsvRunAuthority(null,null,null,client);
    doThrow(PublicationAccessFailure.status(403,null,java.time.Instant.now())).when(client).run(any(),any(),any(),any());
    assertThatThrownBy(()->api.store(raw,request)).isInstanceOf(PublicationAccessFailure.class);
    verify(client).run("tenant-a","roads",raw.runId(),CsvOwnerClient.Operation.RAW);
    TestAuthorization.bind(request,"ingestion","SERVICE",Set.of("datalake.write","other"));
    assertThatThrownBy(()->api.store(raw,request)).isInstanceOf(ResponseStatusException.class);
    verifyNoMoreInteractions(client);
    verifyNoInteractions(lake);
  }

  // The exact grants compiled by Onboarding's CsvExecutionRule. No unconstrained stand-in.
  static AuthorizationPolicy.Grant executionGrant(String tenant,String role,String client,String capability){
    var now=Instant.now();
    String id="csv-execution-v2:"+UUID.nameUUIDFromBytes(tenant.getBytes(java.nio.charset.StandardCharsets.UTF_8))+":"+role+":"+capability;
    return new AuthorizationPolicy.Grant(id,capability,tenant,null,client,null,now.minusSeconds(30),now.plusSeconds(60),
        new AuthorizationPolicy.GrantConstraints("ALLOW",null,"source",null,
            Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null));
  }

  static void policy(MockHttpServletRequest request,String capability,AuthorizationPolicy.Grant... grants) throws Exception {
    var runtime=new LocalAuthorization(java.time.Clock.systemUTC(),java.time.Duration.ofHours(1));
    TestAuthorization.install(runtime,new AuthorizationPolicy.PolicyBundle("synthetic",1,Instant.now(),
        List.of(new AuthorizationPolicy.CapabilityDescriptor(capability,"EXECUTE",capability,
            Set.of(PrincipalContext.ActorType.SERVICE))),List.of(grants)));
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,runtime);
    request.removeAttribute(OwnerAuthorization.class.getName());
  }

  @org.junit.jupiter.api.io.TempDir java.nio.file.Path dir;

  @Test void referenceRoutesWithOnlyTheCompiledServiceGrant() throws Exception {
    for(String op:List.of("keys","lookup","install","revoke")){
      var response=reference(op,null);
      assertThat(response.getStatusCode().value()).as(op).isEqualTo(200);
    }
  }

  @Test void pointReadConflictIsNotAnAuthorityDenial() throws Exception {
    for(int status:List.of(409,422,403,503)){
      var response=reference("preview",PublicationAccessFailure.status(status,"31",Instant.now()));
      assertThat(response.getStatusCode().value()).isEqualTo(status);
      assertThat(((Map<?,?>)response.getBody()).get("code")).isEqualTo(switch(status){
        case 409 -> "REFERENCE_VERSION_CONFLICT";
        case 422 -> "REFERENCE_DEFINITION_INVALID";
        case 503 -> "REFERENCE_INSTALL_WAIT";
        default -> "REFERENCE_AUTHORITY";
      });
    }
  }

  private org.springframework.http.ResponseEntity<?> reference(String op,PublicationAccessFailure failure) throws Exception {
    boolean lookup=op.equals("lookup"),preview=op.equals("keys") || op.equals("preview");
    var q=ReferenceIngressTest.fixture(lookup || preview?op:"discovery-install");
    if(op.equals("revoke"))q.put("action","REVOKE");
    if(op.equals("preview"))q.putArray("samples");
    var request=ownerRequest();
    request.setMethod("POST");
    request.setRequestURI(ReferenceApi.PATH+(lookup?"/lookup":preview?"/preview":""));
    String cap=preview?ReferenceApi.PREVIEW:ReferenceApi.WRITE,client="onboarding-test",tenant="tenant-a";
    auth.onboardingWorkload=client;
    auth.authorizationWorkload="authorization-client";
    request.setUserPrincipal(new TrustedPrincipal(new PrincipalContext(client,tenant,PrincipalContext.ActorType.SERVICE,
        client,"synthetic",auth.issuer,auth.audience,Set.of(cap))));
    bearer(request,Instant.now().plusSeconds(120));
    var grant=executionGrant(tenant,"onboarding",client,cap);
    var runtime=new LocalAuthorization(java.time.Clock.systemUTC(),java.time.Duration.ofHours(1));
    var human=preview?CsvDifferences.PREPARE:ReferenceRules.CONFIG;
    TestAuthorization.install(runtime,new AuthorizationPolicy.PolicyBundle("synthetic",1,Instant.now(),List.of(
        new AuthorizationPolicy.CapabilityDescriptor(cap,"EXECUTE",cap,Set.of(PrincipalContext.ActorType.SERVICE)),
        new AuthorizationPolicy.CapabilityDescriptor(human,preview?"READ":"WRITE",human,Set.of(PrincipalContext.ActorType.HUMAN))),
        List.of(grant,new AuthorizationPolicy.Grant("human",human,tenant,"person-test",null,null,
                grant.validFrom(),grant.validUntil(),grant.constraints()))));
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,runtime);
    request.removeAttribute(OwnerAuthorization.class.getName());
    String key="ab".repeat(32);
    var env=new org.springframework.mock.env.MockEnvironment()
        .withProperty("ouf.udp.search.owner-key-file",java.nio.file.Files.writeString(dir.resolve("owner"),key).toString())
        .withProperty("ouf.udp.search.tenant-id",tenant).withProperty("ouf.udp.search.issuer","https://iam.invalid")
        .withProperty("ouf.udp.search.audience","api-test").withProperty("ouf.udp.onboarding-workload",client);
    if(lookup)request.setContent(LotContract.JSON.writeValueAsBytes(q.put("tenant",tenant)));
    else{
      q.withObject("/binding").put("tenant",tenant);
      String id=op.equals("install")?ReferenceIngressTest.fixture("keys-page").at("/items/0/keyId").asText():null;
      ReferenceIngressTest.sign(request,q,preview,key,Instant.now(),id);
    }
    var gateway=new org.springframework.beans.factory.support.StaticListableBeanFactory();
    var semantic=mock(PublishedRuntimeConfiguration.class);
    gateway.addBean("client",semantic);
    if(failure!=null)when(semantic.referenceDefinition(any())).thenThrow(failure);
    else when(semantic.referenceDefinition(any())).thenReturn(ReferenceIngressTest.fixture("active-definition"));
    try(var rules=mockConstruction(ReferenceRules.class,(mock,context)->{
      if(lookup)when(mock.lookupSource(q)).thenReturn(q.path("sourceId").asText());
    })){
      var response=new ReferenceApi(auth,env,null,null,null,null,null,gateway.getBeanProvider(PublishedRuntimeConfiguration.class))
          .receive(request);
      if(failure!=null)verify(semantic).referenceDefinition(q.at("/binding/spec"));
      if(response.getStatusCode().is2xxSuccessful()){
        var store=rules.constructed().getFirst();
        if(lookup)verify(store).receipt(q,null,true);
        else if(!preview)verify(store).accept(eq(q),nullable(com.fasterxml.jackson.databind.JsonNode.class),
            any(),any(),any(),argThat(s->op.equals("revoke")?s==null:s!=null && s.keyId()!=null));
      }
      return response;
    }
  }

  @Test void publishedExecutionRuleCoversEveryOwnerCallAndNothingElse() throws Exception {
    auth.onboardingWorkload="onboarding-client";
    auth.authorizationWorkload="authorization-client";
    for(String cap:List.of(ReferenceApi.PREVIEW,ReferenceApi.WRITE,"ouf.udp.mapping.check","ouf.udp.onboarding.decisions.write","ouf.udp.onboarding.withdrawals.write",
        "ouf.udp.lot.onboarding.install","ouf.udp.lot.onboarding.installed.read","ouf.udp.lot.onboarding.head.read",
        "ouf.udp.authorization.decisions.write","ouf.udp.lot.authorization.installed.read","ouf.udp.lot.authorization.head.read")){
      String role=cap.contains(".authorization.")?"authorization":"onboarding",client=role+"-client";
      var exact=executionGrant("tenant-a",role,client,cap);
      assertThat(executionCall(cap,client,"OWNER",exact).get()).as(cap).isEqualTo("tenant-a");
      var other=executionGrant("tenant-a","ingestion",client,cap);
      var open=new AuthorizationPolicy.Grant("generic",cap,"tenant-a",null,client,null,exact.validFrom(),exact.validUntil(),null);
      for(var wrong:List.of(other,open))
        assertThatThrownBy(()->executionCall(cap,client,"OWNER",wrong).get()).as(cap+" "+wrong.grantId())
            .isInstanceOf(ResponseStatusException.class);
      // The rule never opens the historical path of an API source.
      assertThatThrownBy(()->executionCall(cap,client,null,exact).get()).as(cap).isInstanceOf(ResponseStatusException.class);
    }
  }

  private java.util.function.Supplier<String> executionCall(String cap,String client,String binding,
      AuthorizationPolicy.Grant grant) throws Exception {
    var request=ownerRequest();
    if(binding==null)request.removeHeader("X-OUF-Source-Binding");
    request.setUserPrincipal(new TrustedPrincipal(new PrincipalContext(client,"tenant-a",PrincipalContext.ActorType.SERVICE,
        client,"synthetic",auth.issuer,auth.audience,Set.of(cap))));
    policy(request,cap,grant);
    bearer(request,Instant.now().plusSeconds(120));
    return ()->auth.require(request,cap,"roads",null);
  }

  @Test void withoutBindingTheHistoricalRawPathRemainsAvailable(){
    var stop=new IllegalStateException("entered legacy store");
    when(lake.store(any(),eq("tenant-a"),eq("roads"),eq("record"),eq("RAW"),any(),any(),any(),any(),eq(raw.runId())))
        .thenThrow(stop);
    var unkeyed=new RuntimeLakeApi.Write(raw.runId(),raw.sourceId(),raw.typeCode(),raw.sourceObjectId(),
        raw.zone(),raw.contentBase64(),raw.contentHash(),null);
    assertThatThrownBy(()->api.store(unkeyed,request())).isSameAs(stop);
    var keyed=new IllegalStateException("entered keyed store");
    when(lake.receive(eq(LotContract.hash(List.of("lake","tenant-a",raw.runId(),raw.idempotencyKey()))),
        eq(LotContract.hash(raw)),any(),eq("tenant-a"),eq("roads"),eq("record"),eq("RAW"),any(),any(),any(),eq(raw.runId())))
        .thenThrow(keyed);
    assertThatThrownBy(()->api.store(raw,request())).isSameAs(keyed);
  }
}
