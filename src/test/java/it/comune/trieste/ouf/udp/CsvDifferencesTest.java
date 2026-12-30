package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.mock.env.MockEnvironment;
import org.junit.jupiter.api.io.TempDir;
import it.comune.trieste.ouf.authorization.*;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

class CsvDifferencesTest {
  @TempDir Path temp;
  final String key="ab".repeat(32);
  MockHttpServletRequest request(String payload) throws Exception {
    var request=new MockHttpServletRequest("POST",CsvDifferences.PATH);
    var encoder=Base64.getUrlEncoder().withoutPadding();
    var encoded=encoder.encodeToString(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    var mac=Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key.getBytes(),"HmacSHA256"));
    var signature=mac.doFinal(("ouf-udp-csv-differences-owner-v1."+encoded).getBytes());
    request.addHeader(CsvDifferences.HEADER,encoded+"."+encoder.encodeToString(signature));
    return request;
  }
  @Test void signedPageAndCurrentVisibility() throws Exception {
    var file=Files.writeString(temp.resolve("key"),key);
    var env=new MockEnvironment().withProperty("ouf.udp.search.owner-key-file",file.toString())
        .withProperty("ouf.udp.search.tenant-id","t1").withProperty("ouf.udp.search.issuer","https://iam.invalid")
        .withProperty("ouf.udp.search.audience","api-test").withProperty("ouf.udp.onboarding-workload","onboarding-test");
    var clock=Clock.fixed(Instant.ofEpochSecond(1800000000),ZoneOffset.UTC);
    var bytes=sample("b-differences-request");
    var query=decode(bytes);
    var page=decode(sample("b-differences-page"));
    ObjectNode doc=(ObjectNode)decode(sample("b-differences-receipt"));
    var valid=request(doc.toString());
    var proof=CsvDifferences.verify(valid,bytes,query,env,clock);
    assertEquals("person-test",proof.principal().subjectId());
    assertNull(valid.getUserPrincipal());
    var viewer=mock(ServingAuthorizationContext.class);
    when(viewer.capabilities()).thenReturn(Set.of(CsvDifferences.READ,CsvDifferences.PREPARE));
    var lots=mock(LotServing.class);
    var main=Map.<String,Object>of("urban_object_id",UUID.fromString(page.at("/items/0/previous/id").asText()));
    var link=Map.<String,Object>of("urban_object_id",UUID.fromString(page.at("/items/0/previous/linkedIds/0").asText()));
    when(lots.linkRows(anyString(),eq(viewer),any())).thenReturn(List.of(main,link)).thenReturn(List.of(main,link)).thenReturn(List.of(main));
    when(lots.readableAnchor(main,viewer)).thenReturn(true);
    when(lots.readableAnchor(link,viewer)).thenReturn(true,false);
    var start=doc.withObject("/binding").deepCopy().put("tenant","t1");
    proof.check(start,page,viewer,lots);
    for(int i=0;i<2;i++)assertThrows(CsvComparison.Refusal.class,()->proof.check(start,page,viewer,lots));
    assertThrows(CsvComparison.Refusal.class,()->proof.check(start.deepCopy().put("revision",2),null,viewer,lots));
    assertThrows(CsvComparison.Refusal.class,()->proof.check(start.deepCopy().put("tenant","t2"),null,viewer,lots));
    assertThrows(CsvComparison.Refusal.class,()->proof.check(start.deepCopy().put("practiceRef",UUID.randomUUID().toString()),null,viewer,lots));
    assertThrows(CsvComparison.Refusal.class,()->CsvDifferences.verify(valid,bytes,query,env,Clock.offset(clock,Duration.ofSeconds(30))));
    var changed=((ObjectNode)query).deepCopy().put("offset",1);
    assertThrows(CsvComparison.Refusal.class,()->CsvDifferences.verify(valid,bytes,changed,env,clock));
    assertThrows(CsvComparison.Refusal.class,()->CsvDifferences.verify(valid,(query+" ").getBytes(),query,env,clock));
    for(String name:List.of("tenant","audience","issuer","workload","purpose","capability","requestHash","bodyHash","path","method")){
      var wrong=request(doc.deepCopy().put(name,"other").toString());
      assertThrows(CsvComparison.Refusal.class,()->CsvDifferences.verify(wrong,bytes,query,env,clock));
    }
    for(String malformed:List.of(doc+"{}",doc.toString().replace("{\"v\":","{\"v\":1,\"v\":"),
        doc.deepCopy().put("extra",1).toString(),doc.deepCopy().putNull("subject").toString(),
        doc.deepCopy().put("iat","1800000000").toString(),doc.deepCopy().put("exp",1800000031).toString(),
        doc.deepCopy().put("roles","one one").toString(),doc.deepCopy().put("scope","a".repeat(8193)).toString(),
        doc.deepCopy().without("client").toString(),doc.toString().replace("\"revision\":1","\"revision\":0"),
        doc.toString().replace("\"revision\":1","\"revision\":2147483648"),doc.toString().replace("csv-","bad-"))){
      var bad=request(malformed);
      assertThrows(CsvComparison.Refusal.class,()->CsvDifferences.verify(bad,bytes,query,env,clock));
    }
    var tampered=request(doc.toString());
    tampered.removeHeader(CsvDifferences.HEADER);
    tampered.addHeader(CsvDifferences.HEADER,"A"+valid.getHeader(CsvDifferences.HEADER).substring(1));
    assertThrows(CsvComparison.Refusal.class,()->CsvDifferences.verify(tampered,bytes,query,env,clock));
    var service=TestAuthorization.principal("onboarding-test","SERVICE",Set.of(LotCompatibility.CHECK));
    valid.setUserPrincipal(service);
    valid.setAttribute(ServletAuthorization.TRUSTED_PRINCIPAL,service);
    valid.getServletContext().setAttribute(ServletAuthorization.RUNTIME,
        TestAuthorization.runtime("person-test","HUMAN",Set.of(CsvDifferences.PREPARE,CsvDifferences.READ)));
    var human=proof.viewer(valid);
    assertEquals(PrincipalContext.ActorType.HUMAN,human.owner().principal().actorType());
    assertEquals("person-test",human.owner().principal().subjectId());
    assertSame(service,ServletAuthorization.principal(valid));
    Files.delete(file);
    assertThrows(CsvComparison.Wait.class,()->CsvDifferences.verify(valid,bytes,query,env,clock));
  }
  static byte[] sample(String name) throws IOException {
    try(var in=CsvDifferencesTest.class.getResourceAsStream("/"+name+".json")){return in.readAllBytes();}
  }

  @Test void serviceAloneCannotReadEvenAnExistingPage() throws Exception {
    var auth=mock(RuntimeIntakeAuthorization.class);
    var service=mock(CsvComparison.class);
    var request=new MockHttpServletRequest("POST","/api/internal/v1/udp/csv-version/differences");
    request.setContent(sample("b-differences-request"));
    when(service.call(anyString(),any(),any())).thenReturn(decode(sample("b-differences-page")));
    var response=new CsvVersionApi(auth,service,null).receive("differences",request);
    verify(auth).admitMapping(request);
    assertEquals(403,response.getStatusCode().value());
    verify(service,never()).call(anyString(),any(),any());
  }

  @Test void selectorIsClosedAndTransientStatusAlwaysWaits() throws Exception {
    var db=new org.springframework.jdbc.core.JdbcTemplate(mock(javax.sql.DataSource.class));
    var service=new CsvComparison(db,null,new FrozenContractValidator(JSON),10000);
    var query=(ObjectNode)decode(sample("b-differences-request"));
    service.shape("differences",query.deepCopy().put("offset",9007199254740991L).put("limit",1000));
    var invalid=List.of(query.deepCopy().put("actor","HUMAN"),query.deepCopy().put("limit",0),
        query.deepCopy().put("limit",1001),query.deepCopy().put("limit","1"),query.deepCopy().putNull("limit"),
        query.deepCopy().put("offset",-1),query.deepCopy().put("offset",9007199254740992L),
        query.deepCopy().put("comparisonHash","sha256:bad"),query.deepCopy().put("comparisonRef","bad"));
    for(var bad:invalid)assertThrows(CsvComparison.Refusal.class,()->service.shape("differences",bad));
    for(int status:List.of(408,425,429,500,502,503,504)){
      var auth=mock(RuntimeIntakeAuthorization.class);
      var request=new MockHttpServletRequest("POST",CsvDifferences.PATH);
      doThrow(new org.springframework.web.server.ResponseStatusException(
          org.springframework.http.HttpStatusCode.valueOf(status),"CSV_AUTHORITY")).when(auth).admitMapping(request);
      var response=new CsvVersionApi(auth,service,null).receive("differences",request);
      assertEquals(status==429?429:503,response.getStatusCode().value());
      assertEquals("5",response.getHeaders().getFirst("Retry-After"));
      assertEquals("WAITING",((Map<?,?>)response.getBody()).get("status"));
    }
  }
}
