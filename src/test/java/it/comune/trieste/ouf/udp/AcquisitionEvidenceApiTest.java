package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.ObjectSearchReceiptFilter.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import it.comune.trieste.ouf.authorization.ServletAuthorization;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import jakarta.servlet.ServletContext;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.jackson2.autoconfigure.Jackson2AutoConfiguration;
import org.springframework.boot.security.autoconfigure.web.servlet.SecurityFilterAutoConfiguration;
import org.springframework.boot.security.autoconfigure.web.servlet.ServletWebSecurityAutoConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@WebMvcTest(controllers={AcquisitionEvidenceApi.class,ServingApi.class},properties={
    "ouf.udp.iam.enabled=true",
    "ouf.udp.iam.issuer=https://auth.test/realms/ouf",
    "ouf.udp.iam.audience=gateway",
    "ouf.udp.search.tenant-id=tenant-a",
    "ouf.udp.search.issuer=https://auth.test/realms/ouf",
    "ouf.udp.search.audience=gateway",
    "ouf.udp.search.workload=workload"
})
@Import(UdpIamSecurityConfiguration.class)
@ImportAutoConfiguration({Jackson2AutoConfiguration.class,ServletWebSecurityAutoConfiguration.class,SecurityFilterAutoConfiguration.class})
@SuppressWarnings("removal")
class AcquisitionEvidenceApiTest {
  private static final String SEARCH="urban.object.search";
  private static final String ISSUER="https://auth.test/realms/ouf";
  private static final AcquisitionReceiptFilterTest RECEIPTS=new AcquisitionReceiptFilterTest();
  @TempDir static Path keyDir;
  @Autowired MockMvc http;
  @Autowired ServletContext servletContext;
  @MockitoBean JwtDecoder jwtDecoder;
  @MockitoBean RuntimeIntakeAuthorization intakeAuthorization;
  @MockitoBean AcquisitionEvidenceService service;
  @MockitoBean GovernedServingService serving;

  @BeforeAll static void writeKey() throws Exception {
    Files.writeString(keyDir.resolve("owner-key"),RECEIPTS.key);
  }

  @DynamicPropertySource static void receiptKey(DynamicPropertyRegistry properties) {
    properties.add("ouf.udp.search.owner-key-file",()->keyDir.resolve("owner-key").toString());
  }

  @BeforeEach void installOwnerPolicy() {
    var capabilities=new TreeSet<>(AcquisitionEvidenceService.CAPABILITIES);
    capabilities.add(SEARCH);
    servletContext.setAttribute(ServletAuthorization.RUNTIME,TestAuthorization.runtime("reader","HUMAN",capabilities));
    var token=Jwt.withTokenValue("fixture-token").header("alg","RS256").issuer(ISSUER).subject("reader")
        .audience(List.of("gateway")).claim("tenant_id","tenant-a").claim("ouf_actor_type","HUMAN")
        .claim("acr","1").claim("scope",String.join(" ",capabilities)).build();
    when(jwtDecoder.decode("fixture-token")).thenReturn(token);
  }

  @ParameterizedTest
  @ValueSource(strings={PATH,ACQUISITION_PATH})
  void mediatedPostRequiresAnAdmittedReceiptEvenWithIam(String path) throws Exception {
    boolean acquisition=ACQUISITION_PATH.equals(path);
    String header=acquisition?ACQUISITION_HEADER:HEADER;
    byte[] body=acquisition?RECEIPTS.body:"{\"type\":\"ouf:Asset\"}".getBytes(StandardCharsets.UTF_8);
    String receipt=signedReceipt(path,body);
    http.perform(request(path,body)).andExpect(status().isForbidden());
    http.perform(request(path,body).header("Authorization","Bearer fixture-token")).andExpect(status().isForbidden());
    http.perform(request(path,body).header(header,"invalid")).andExpect(status().isForbidden());

    Object admittedPolicy=servletContext.getAttribute(ServletAuthorization.RUNTIME);
    servletContext.setAttribute(ServletAuthorization.RUNTIME,TestAuthorization.runtime("reader","HUMAN",Set.of("urban.object.read")));
    try {
      http.perform(request(path,body).header(header,receipt)).andExpect(status().isForbidden());
    } finally {
      servletContext.setAttribute(ServletAuthorization.RUNTIME,admittedPolicy);
    }

    // MVC routes relative to the servlet context, while receipt validation matches the request URI.
    http.perform(request("/udp"+path,body).contextPath("/udp"))
        .andExpect(handler().handlerType(acquisition?AcquisitionEvidenceApi.class:ServingApi.class))
        .andExpect(status().isForbidden());
    http.perform(request("/udp"+path,body).contextPath("/udp").header(header,receipt)
        .header("Authorization","Bearer fixture-token"))
        .andExpect(handler().handlerType(acquisition?AcquisitionEvidenceApi.class:ServingApi.class))
        .andExpect(status().isForbidden()).andExpect(status().reason("UDP_VERIFIED_RECEIPT_REQUIRED"));
    verify(jwtDecoder,times(2)).decode("fixture-token");
    verifyNoInteractions(service,serving);

    if(acquisition)when(service.read(any(),any())).thenReturn(Map.of("partial",false));
    else when(serving.search(eq("ouf:Asset"),eq(50),isNull(),any()))
        .thenReturn(new GovernedServingService.SearchPage(List.of(),null,false,SearchOutcome.NO_OBJECTS,null));
    http.perform(request(path,body).header(header,signedReceipt(path,body))).andExpect(status().isOk());
    if(acquisition)verify(service).read(any(),any());
    else verify(serving).search(eq("ouf:Asset"),eq(50),isNull(),any());
  }

  @ParameterizedTest
  @ValueSource(strings={PATH,ACQUISITION_PATH})
  void emptyMediatedPostRequiresAnAdmittedReceiptEvenWithIam(String path) throws Exception {
    boolean acquisition=ACQUISITION_PATH.equals(path);
    byte[] empty=new byte[0];
    http.perform(request("/udp"+path,empty).contextPath("/udp")
        .header("Authorization","Bearer fixture-token"))
        .andExpect(handler().handlerType(acquisition?AcquisitionEvidenceApi.class:ServingApi.class))
        .andExpect(status().isForbidden()).andExpect(status().reason("UDP_VERIFIED_RECEIPT_REQUIRED"));
    verify(jwtDecoder).decode("fixture-token");

    String header=acquisition?ACQUISITION_HEADER:HEADER;
    http.perform(request(path,empty).header(header,signedReceipt(path,empty)))
        .andExpect(status().isBadRequest())
        .andExpect(status().reason(acquisition?"UDP_ACQUISITION_QUERY_INVALID":"UDP_INVALID_SEARCH_REQUEST"));
    verifyNoInteractions(service,serving);
  }

  @Test void closedRequestIsValidatedBeforeOwnerDataAccess()throws Exception{
    String id=UUID.randomUUID().toString(),valid="{\"sourceId\":\"s\",\"runId\":\""+id+"\"}";
    for(String body:List.of("{}",valid+"{}",valid.replace("\"s\"","null"),valid.replace("\"s\"","4"),
      valid.replace("\"sourceId\"","\"sourceId\":\"other\",\"sourceId\""),valid.replace("}",",\"unknown\":true}"),
      valid.replace("}",",\"limit\":1.5}"),valid.replace("}",",\"limit\":101}"),valid.replace("}",",\"limit\":null}"),
      valid.replace("}",",\"afterHandoffId\":null}"),valid.replace("\"s\"","\""+"s".repeat(4097)+"\""))){
      byte[] bytes=body.getBytes(StandardCharsets.UTF_8);
      http.perform(request(ACQUISITION_PATH,bytes).header(ACQUISITION_HEADER,signedReceipt(ACQUISITION_PATH,bytes)))
          .andExpect(status().isBadRequest());
    }
    verifyNoInteractions(service);when(service.read(any(),any())).thenReturn(Map.of("partial",false));
    byte[] bytes=valid.getBytes(StandardCharsets.UTF_8);
    http.perform(request(ACQUISITION_PATH,bytes).header(ACQUISITION_HEADER,signedReceipt(ACQUISITION_PATH,bytes)))
        .andExpect(status().isOk());
    verify(service).read(eq(new AcquisitionEvidenceApi.Query("s",UUID.fromString(id),50,null)),any());
  }

  @Test void onlyTheAcquisitionDenialHasAPublicCode() throws Exception {
    var bytes=RECEIPTS.body;
    when(service.read(any(),any())).thenThrow(AcquisitionEvidenceService.denied())
        .thenThrow(new org.springframework.web.server.ResponseStatusException(
            org.springframework.http.HttpStatus.FORBIDDEN,"PRIVATE_REASON"));
    var query=request(ACQUISITION_PATH,bytes).header(ACQUISITION_HEADER,signedReceipt(ACQUISITION_PATH,bytes));
    http.perform(query).andExpect(status().isForbidden())
        .andExpect(content().string("{\"code\":\"UDP_ACQUISITION_NOT_AUTHORIZED\"}"));
    http.perform(query).andExpect(status().isForbidden()).andExpect(content().string(""));
  }

  @Test void aRevocationDuringSearchIsCheckedAgainBeforeRelease() throws Exception {
    byte[] bytes="{\"type\":\"ouf:Asset\"}".getBytes(StandardCharsets.UTF_8);
    var engine=(it.comune.trieste.ouf.authorization.LocalAuthorization)servletContext.getAttribute(ServletAuthorization.RUNTIME);
    var bundle=engine.currentSnapshot().bundle();
    when(serving.search(eq("ouf:Asset"),eq(50),isNull(),any())).thenAnswer(call->{
      var auth=call.<ServingAuthorizationContext>getArgument(3);
      TestAuthorization.install(engine,new it.comune.trieste.ouf.authorization.AuthorizationPolicy.PolicyBundle(
          bundle.bundleId(),bundle.version()+1,Instant.now(),bundle.capabilities(),List.of()));
      auth.fresh();
      throw new AssertionError("released revoked data");
    });
    http.perform(request(PATH,bytes).header(HEADER,signedReceipt(PATH,bytes)))
        .andExpect(status().isForbidden()).andExpect(content().string("{\"code\":\"UDP_READ_NOT_AUTHORIZED\"}"));
  }

  @Test void objectSearchAnswersEvenWhileTheOwnerIsStillBlocked() throws Exception {
    byte[] bytes="{\"type\":\"ouf:Asset\"}".getBytes(StandardCharsets.UTF_8);
    var response=new java.util.concurrent.CompletableFuture<jakarta.servlet.http.HttpServletResponse>();
    var release=new java.util.concurrent.CountDownLatch(1);
    when(serving.search(eq("ouf:Asset"),eq(50),isNull(),any())).thenAnswer(call->{
      var attributes=(org.springframework.web.context.request.ServletRequestAttributes)
          org.springframework.web.context.request.RequestContextHolder.currentRequestAttributes();
      response.complete(attributes.getResponse());
      release.await(14,java.util.concurrent.TimeUnit.SECONDS);
      return new GovernedServingService.SearchPage(List.of(),null,false,SearchOutcome.NO_OBJECTS,null);
    });
    var query=request(PATH,bytes).header(HEADER,signedReceipt(PATH,bytes));
    try(var executor=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()){
      var result=executor.submit(()->http.perform(query));
      try{
        var pending=response.get(5,java.util.concurrent.TimeUnit.SECONDS);
        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(10))
            .until(()->pending.isCommitted() && pending.getStatus()==503);
      }finally{release.countDown();}
      result.get().andExpect(status().isServiceUnavailable()).andExpect(header().string("Retry-After","5"))
          .andExpect(content().string(""));
    }
  }

  private static MockHttpServletRequestBuilder request(String path,byte[] body) {
    return post(path).contentType("application/json").content(body);
  }

  private static String signedReceipt(String path,byte[] body) throws Exception {
    var receipt=RECEIPTS.payload();
    long now=Instant.now().getEpochSecond();
    receipt.put("iat",now);
    receipt.put("exp",now+30);
    receipt.put("bodyHash",HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body)));
    if(ACQUISITION_PATH.equals(path))return RECEIPTS.sign(receipt,"ouf-udp-acquisition-owner-v1.");
    receipt.put("purpose","udp-object-search-owner");
    receipt.put("path",PATH);
    receipt.put("capability",SEARCH);
    receipt.put("scope",SEARCH);
    return RECEIPTS.sign(receipt,"ouf-udp-search-owner-v1.");
  }
}
