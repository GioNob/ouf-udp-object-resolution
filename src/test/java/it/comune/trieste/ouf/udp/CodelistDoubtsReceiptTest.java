package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import it.comune.trieste.ouf.authorization.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.*;

/** The chat reaches the counts only through a receipt that names this route, this body and this permission. */
class CodelistDoubtsReceiptTest {
  private static final String DOMAIN="ouf-udp-codelist-doubts-owner-v1.",KEY="ab".repeat(32);
  private static final byte[] BODY="{\"view\":\"NOTICE\"}".getBytes(StandardCharsets.UTF_8);
  @TempDir Path dir;

  private Map<String,Object> claims()throws Exception{
    var p=new LinkedHashMap<String,Object>(Map.of("v",1,"purpose","udp-codelist-doubts-owner","method","POST",
        "path",ObjectSearchReceiptFilter.DOUBTS_PATH,"capability","codelist.doubt.count","iat",1000,"exp",1030,
        "issuer","https://auth.test/realms/ouf","audience","gateway","workload","workload"));
    p.putAll(Map.of("bodyHash",HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(BODY)),
        "subject","reader","tenant","tenant-a","client","chat","acr","1","roles","","scope","codelist.doubt.count",
        "requestHash","a".repeat(64),"correlationId","corr"));
    return p;
  }
  private MockHttpServletRequest request(Map<String,Object> claims,String domain,byte[] sent,Set<String> granted)throws Exception{
    var request=new MockHttpServletRequest("POST",ObjectSearchReceiptFilter.DOUBTS_PATH);
    request.setContentType("application/json");
    request.setContent(sent);
    var encoded=Base64.getUrlEncoder().withoutPadding().encodeToString(LotContract.JSON.writeValueAsBytes(claims));
    var mac=javax.crypto.Mac.getInstance("HmacSHA256");
    mac.init(new javax.crypto.spec.SecretKeySpec(KEY.getBytes(StandardCharsets.US_ASCII),"HmacSHA256"));
    request.addHeader(ObjectSearchReceiptFilter.DOUBTS_HEADER,encoded+"."+Base64.getUrlEncoder().withoutPadding()
        .encodeToString(mac.doFinal((domain+encoded).getBytes(StandardCharsets.US_ASCII))));
    TestAuthorization.bind(request,"reader","HUMAN",granted);
    return request;
  }
  private int run(MockHttpServletRequest request)throws Exception{
    return run(request,new MockFilterChain());
  }
  private int run(MockHttpServletRequest request,MockFilterChain chain)throws Exception{
    var file=Files.writeString(dir.resolve("key"),KEY);
    var env=new MockEnvironment().withProperty("ouf.udp.search.tenant-id","tenant-a")
        .withProperty("ouf.udp.search.issuer","https://auth.test/realms/ouf").withProperty("ouf.udp.search.audience","gateway")
        .withProperty("ouf.udp.search.workload","workload").withProperty("ouf.udp.search.owner-key-file",file.toString());
    var response=new MockHttpServletResponse();
    new ObjectSearchReceiptFilter(env,Clock.fixed(Instant.ofEpochSecond(1001),ZoneOffset.UTC)).doFilter(request,response,chain);
    assertThat(chain.getRequest()!=null).isEqualTo(response.getStatus()==200);
    if(chain.getRequest()!=null)
      ObjectSearchReceiptFilter.requireVerifiedReceipt((jakarta.servlet.http.HttpServletRequest)chain.getRequest(),ObjectSearchReceiptFilter.DOUBTS_PATH);
    return response.getStatus();
  }

  @Test void revokingTheCountCapabilityAlsoStopsAnEmptyAnswer()throws Exception{
    var req=request(claims(),DOMAIN,BODY,Set.of(CodelistDoubts.COUNT));
    var chain=new MockFilterChain();
    assertThat(run(req,chain)).isEqualTo(200);
    var verified=(jakarta.servlet.http.HttpServletRequest)chain.getRequest();
    var engine=(LocalAuthorization)verified.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    var doubts=org.mockito.Mockito.mock(CodelistDoubts.class);
    org.mockito.Mockito.when(doubts.count(org.mockito.Mockito.any(),org.mockito.Mockito.eq(true))).thenAnswer(call->{
      TestAuthorization.install(engine,new AuthorizationPolicy.PolicyBundle("fixture",2,Instant.now(),List.of(),List.of()));
      return call.<ServingAuthorizationContext>getArgument(0).release(LotContract.JSON.createObjectNode());
    });
    var response=new CodelistDoubtsApi(doubts).summary(verified);
    assertThat(response.getStatusCode().value()).isEqualTo(403);
    assertThat(response.getBody()).isEqualTo(Map.of("code","UDP_READ_NOT_AUTHORIZED"));
  }

  @Test void onlyItsOwnReceiptIsAccepted()throws Exception{
    var count=Set.of(CodelistDoubts.COUNT);
    assertThat(run(request(claims(),DOMAIN,BODY,count))).isEqualTo(200);
    assertThat(run(request(claims(),"ouf-udp-acquisition-owner-v1.",BODY,count))).isEqualTo(403);
    assertThat(run(request(claims(),DOMAIN,"{\"view\":\"SUMMARY\"}".getBytes(StandardCharsets.UTF_8),count))).isEqualTo(403);
    for(var change:Map.<String,Object>of("capability","urban.object.search","purpose","udp-acquisition-owner","tenant","other",
        "exp",999,"scope","urban.object.search","unknown",true).entrySet()){
      var claims=claims();
      claims.put(change.getKey(),change.getValue());
      assertThat(run(request(claims,DOMAIN,BODY,count))).as(change.getKey()).isEqualTo(403);
    }
    assertThat(run(request(claims(),DOMAIN,BODY,Set.of(CodelistDoubts.READ)))).isEqualTo(403);
    var query=request(claims(),DOMAIN,BODY,count);
    query.setQueryString("view=SUMMARY");
    assertThat(run(query)).isEqualTo(400);
    var bearer=request(claims(),DOMAIN,BODY,count);
    bearer.addHeader("Authorization","Bearer x");
    assertThat(run(bearer)).isEqualTo(403);
    var none=new MockHttpServletRequest("POST",ObjectSearchReceiptFilter.DOUBTS_PATH);
    none.setContentType("application/json");
    none.setContent(BODY);
    assertThat(run(none)).isEqualTo(403);
  }
}
