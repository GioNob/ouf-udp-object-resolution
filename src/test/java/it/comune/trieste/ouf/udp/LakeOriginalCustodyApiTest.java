package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.udp.LakeOriginals.*;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.*;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

class LakeOriginalCustodyApiTest {
  private static final String CAPABILITY="ouf.udp.original-custody.read";
  private static final String HASH="sha256:"+"a".repeat(64);
  private final String run=UUID.randomUUID().toString();
  private final RuntimeIntakeAuthorization auth=mock(RuntimeIntakeAuthorization.class);
  private final LakeOriginals originals=mock(LakeOriginals.class);
  private final MockMvc http=MockMvcBuilders.standaloneSetup(new LakeOriginalCustodyApi(auth,originals))
      .setControllerAdvice(new CsvOwnerFailures()).build();
  private final String question=question("ouf.original-custody.v1","roads",run);

  private static String question(String contract,String source,String run){
    return "{\"contract\":\""+contract+"\",\"sourceId\":\""+source+"\",\"ingestionRunId\":\""+run+"\"}";
  }

  @BeforeEach void setup(){
    when(auth.requireGranted(any(),eq(CAPABILITY),eq("roads"))).thenReturn("tenant");
    when(originals.custody("tenant","roads",run)).thenReturn(new Custody(true,List.of(new Held(1,HASH,3,true))));
  }

  @AfterEach void clear(){SecurityContextHolder.clearContext();}

  private MockHttpServletResponse ask(String body) throws Exception {
    return http.perform(post(LakeOriginalCustodyApi.PATH).contentType("application/json").content(body)).andReturn().getResponse();
  }

  @Test void saysWhichBytesAreSafeAndNeverShowsThem() throws Exception {
    var response=ask(question);
    assertThat(response.getStatus()).isEqualTo(200);
    assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
    assertThat(LotContract.JSON.readTree(response.getContentAsByteArray())).isEqualTo(LotContract.JSON.readTree(
        "{\"contract\":\"ouf.original-custody.v1\",\"sourceId\":\"roads\",\"ingestionRunId\":\""+run+"\",\"state\":\"SAFE\","
        +"\"originals\":[{\"part\":1,\"contentHash\":\""+HASH+"\",\"bytes\":3}]}"));
    var order=inOrder(auth,originals);
    order.verify(auth).admitPeriodic(any(),eq("ONBOARDING"),eq(CAPABILITY));
    order.verify(auth).requireGranted(any(),eq(CAPABILITY),eq("roads"));
    order.verify(originals).custody("tenant","roads",run);
  }

  @Test void everythingElseIsPending() throws Exception {
    for(var custody:List.of(new Custody(false,List.of()),new Custody(false,List.of(new Held(1,HASH,3,true),new Held(2,HASH,3,false))))){
      when(originals.custody("tenant","roads",run)).thenReturn(custody);
      var body=LotContract.JSON.readTree(ask(question).getContentAsByteArray());
      assertThat(body.get("state").textValue()).isEqualTo("PENDING");
      assertThat(body.get("originals")).hasSize(custody.parts().size());
    }
  }

  @Test void aWrongQuestionIsRefused() throws Exception {
    for(String body:List.of("","{}","[]",question("ouf.original-custody.v2","roads",run),question("ouf.original-custody.v1"," ",run),
        question("ouf.original-custody.v1","roads","x"),question("ouf.original-custody.v1","roads",run.toUpperCase(Locale.ROOT)+"A"),
        question.replace("}",",\"tenant\":\"tenant\"}"),question+question))
      assertThat(ask(body).getStatus()).as(body).isEqualTo(400);
    verifyNoInteractions(originals);
  }

  @Test void permissionComesBeforeTheQuestion() throws Exception {
    doThrow(LotHead.denied()).when(auth).admitPeriodic(any(),any(),any());
    assertThat(ask("{").getStatus()).isEqualTo(403);
    doNothing().when(auth).admitPeriodic(any(),any(),any());
    when(auth.requireGranted(any(),any(),any())).thenThrow(LotHead.denied());
    assertThat(ask(question).getStatus()).isEqualTo(403);
    verifyNoInteractions(originals);
  }

  @Test void aFailureIsAWaitAndNeverAnAnswer() throws Exception {
    for(var failure:List.of(PublicationAccessFailure.network(),new org.springframework.dao.QueryTimeoutException("slow"))){
      reset(originals);
      when(originals.custody(any(),any(),any())).thenThrow(failure);
      var response=ask(question);
      assertThat(response.getStatus()).isEqualTo(503);
      assertThat(response.getHeader("Retry-After")).isEqualTo("5");
      assertThat(response.getContentAsString()).isEmpty();
    }
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void anOrdinaryPermissionOfOnboardingIsEnoughAndNecessary(boolean owner) throws Exception {
    var real=new RuntimeIntakeAuthorization("tenant-a","ingestion-client");
    real.onboardingWorkload="onboarding-client";
    real.authorizationWorkload="authorization-client";
    real.issuer="fixture-issuer";
    real.audience="fixture-audience";
    real.deferred=true;
    var now=Instant.now();
    var open=new AuthorizationPolicy.Grant("custody",CAPABILITY,"tenant-a",null,"onboarding-client",null,now.minusSeconds(30),
        now.plusSeconds(60),null);
    var other=new AuthorizationPolicy.Grant("custody",CAPABILITY,"tenant-a",null,"onboarding-client",null,now.minusSeconds(30),
        now.plusSeconds(60),new AuthorizationPolicy.GrantConstraints("ALLOW",null,"source","other",Map.of(),null,null,null,null,null));
    assertThat(granted(real,"onboarding-client",owner,open)).isEqualTo("tenant-a");
    assertThatThrownBy(()->granted(real,"onboarding-client",owner)).isInstanceOf(ResponseStatusException.class);
    assertThatThrownBy(()->granted(real,"onboarding-client",owner,other)).isInstanceOf(ResponseStatusException.class);
    // The grant follows the workload: nobody else enters, whatever the policy says.
    for(String client:List.of("ingestion-client","authorization-client","other"))
      assertThatThrownBy(()->granted(real,client,owner,new AuthorizationPolicy.Grant("custody",CAPABILITY,"tenant-a",null,client,
          null,now.minusSeconds(30),now.plusSeconds(60),null))).as(client).isInstanceOf(ResponseStatusException.class);
  }

  private static String granted(RuntimeIntakeAuthorization auth,String client,boolean owner,AuthorizationPolicy.Grant... grants)
      throws Exception {
    var request=new MockHttpServletRequest();
    TestAuthorization.bind(request,client,"SERVICE",Set.of(CAPABILITY));
    request.setUserPrincipal(new TrustedPrincipal(new PrincipalContext(client,"tenant-a",PrincipalContext.ActorType.SERVICE,
        client,"synthetic",auth.issuer,auth.audience,Set.of(CAPABILITY))));
    var certificate=RuntimeIntakeAuthorizationTest.leaf("primo");
    request.setSecure(true);
    request.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{certificate});
    String pin=RuntimeIntakeAuthorization.fingerprint(certificate);
    if(owner){
      request.addHeader("X-OUF-Source-Binding","OWNER");
      auth.gatewayCertificate=pin;
    }
    auth.onboardingCertificate=pin;
    auth.authorizationCertificate="sha256:"+"b".repeat(64);
    auth.ingestionCertificate="sha256:"+"c".repeat(64);
    CsvOwnerBoundaryTest.policy(request,CAPABILITY,grants);
    var jwt=Jwt.withTokenValue("fixture").header("alg","RS256").expiresAt(Instant.now().plusSeconds(60)).build();
    SecurityContextHolder.getContext().setAuthentication(new UdpIamSecurityConfiguration.TrustedJwtToken(
        jwt,(TrustedPrincipal)request.getUserPrincipal(),List.of()));
    auth.admitPeriodic(request,"ONBOARDING",CAPABILITY);
    String before=auth.requireGranted(request,CAPABILITY,"roads");
    // Same installed grant and configured pin, new TLS leaf and key.
    request.setAttribute("jakarta.servlet.request.X509Certificate",
        new X509Certificate[]{RuntimeIntakeAuthorizationTest.leaf("rinnovato")});
    auth.admitPeriodic(request,"ONBOARDING",CAPABILITY);
    assertThat(auth.requireGranted(request,CAPABILITY,"roads")).isEqualTo(before);
    return before;
  }

  @Test void absentUntilBothSwitchesAreOn(){
    var runner=new ApplicationContextRunner().withBean(JdbcClient.class,()->mock(JdbcClient.class))
        .withBean(TransactionTemplate.class,()->mock(TransactionTemplate.class))
        .withBean(LakeCatalogRepository.class,()->mock(LakeCatalogRepository.class))
        .withBean(RuntimeIntakeAuthorization.class,()->auth).withBean(CsvRunAuthority.class,()->mock(CsvRunAuthority.class))
        .withUserConfiguration(LakeOriginals.class,LakeOriginalCustodyApi.class);
    for(var on:List.of(List.<String>of(),List.of("ouf.udp.lot-bulk.enabled=true"),List.of("ouf.udp.deferred-visibility.enabled=true")))
      runner.withPropertyValues(on.toArray(String[]::new)).run(c->
          assertThat(c).hasNotFailed().doesNotHaveBean(LakeOriginalCustodyApi.class));
    runner.withPropertyValues("ouf.udp.lot-bulk.enabled=true","ouf.udp.deferred-visibility.enabled=true")
        .run(c->assertThat(c).hasNotFailed().hasSingleBean(LakeOriginalCustodyApi.class));
  }
}
