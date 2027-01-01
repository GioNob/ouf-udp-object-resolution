package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.ObjectMapper;
import it.comune.trieste.ouf.authorization.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.Principal;
import java.time.*;
import java.util.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

class ObjectSearchReceiptFilterTest {
  @TempDir Path dir;
  private static final String KEY="ab".repeat(32);
  private final ObjectMapper json=new ObjectMapper();
  private MockEnvironment environment()throws Exception {
    Path file=dir.resolve("owner-key");Files.writeString(file,KEY);
    return new MockEnvironment().withProperty("ouf.udp.search.tenant-id","tenant-a")
      .withProperty("ouf.udp.search.issuer","https://auth.test/realms/ouf")
      .withProperty("ouf.udp.search.audience","gateway")
      .withProperty("ouf.udp.search.workload","workload")
      .withProperty("ouf.udp.search.owner-key-file",file.toString());
  }
  private Map<String,Object> payload(byte[] body){
    var receipt=new LinkedHashMap<String,Object>();
    receipt.put("v",1);receipt.put("purpose","udp-object-search-owner");receipt.put("method","POST");receipt.put("path",ObjectSearchReceiptFilter.PATH);
    receipt.put("bodyHash",HexFormat.of().formatHex(sha(body)));receipt.put("capability","urban.object.search");receipt.put("iat",1000);receipt.put("exp",1030);
    receipt.put("issuer","https://auth.test/realms/ouf");receipt.put("audience","gateway");receipt.put("workload","workload");
    receipt.put("subject","human-a");receipt.put("tenant","tenant-a");receipt.put("client","chatgpt");receipt.put("acr","1");receipt.put("roles","ente:viewer");
    receipt.put("scope","mcp.connect urban.object.search");receipt.put("requestHash","a".repeat(64));receipt.put("correlationId","corr-1");return receipt;
  }
  private static byte[] sha(byte[] value){try{return java.security.MessageDigest.getInstance("SHA-256").digest(value);}catch(Exception e){throw new RuntimeException(e);}}
  private String signed(Map<String,Object> receipt)throws Exception {
    String encoded=Base64.getUrlEncoder().withoutPadding().encodeToString(json.writeValueAsBytes(receipt));
    Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(KEY.getBytes(StandardCharsets.US_ASCII),"HmacSHA256"));
    return encoded+"."+Base64.getUrlEncoder().withoutPadding().encodeToString(mac.doFinal(("ouf-udp-search-owner-v1."+encoded).getBytes(StandardCharsets.US_ASCII)));
  }
  private record Run(int status,Principal principal,String body,String correlation){}
  private Run run(Map<String,Object> receipt,byte[] body,String header)throws Exception {
    return run(receipt,body,header,false);
  }
  private Run run(Map<String,Object> receipt,byte[] body,String header,boolean denyOwner)throws Exception {
    var req=new MockHttpServletRequest("POST",ObjectSearchReceiptFilter.PATH);req.setContent(body);req.addHeader(ObjectSearchReceiptFilter.HEADER,header==null?signed(receipt):header);
    TestAuthorization.bind(req,denyOwner?"someone-else":"human-a","HUMAN",Set.of("urban.object.search"));
    var res=new MockHttpServletResponse();var chain=new MockFilterChain();
    new ObjectSearchReceiptFilter(environment(),Clock.fixed(Instant.ofEpochSecond(1001),ZoneOffset.UTC)).doFilter(req,res,chain);
    var forwarded=chain.getRequest() instanceof jakarta.servlet.http.HttpServletRequest r?r:null;
    return new Run(res.getStatus(),forwarded==null?null:forwarded.getUserPrincipal(),forwarded==null?null:new String(forwarded.getInputStream().readAllBytes(),StandardCharsets.UTF_8),forwarded==null?null:(String)forwarded.getAttribute("ouf.correlationId"));
  }
  @Test void csvVariantRequiresVerifiedHumanReceiptExactBodyAndEnabledSwitch() throws Exception {
    var bundle=LotContractTest.vector("esempi/bundle-liste");
    var body=json.createObjectNode().put("limit",1);
    body.set("canonicalType",bundle.at("/scope/typeCode"));
    body.set("sourceId",bundle.at("/scope/sourceId"));
    body.set("publicationRef",bundle.at("/scope/bundleRef"));
    body.set("practiceRef",bundle.get("onboardingVersionId"));
    byte[] bytes=json.writeValueAsBytes(body);
    var req=new MockHttpServletRequest("POST",ObjectSearchReceiptFilter.PATH);
    req.setContent(bytes);
    req.addHeader(ObjectSearchReceiptFilter.HEADER,signed(payload(bytes)));
    TestAuthorization.bind(req,"human-a","HUMAN",Set.of("urban.object.search"));
    var chain=new MockFilterChain();
    new ObjectSearchReceiptFilter(environment(),Clock.fixed(Instant.ofEpochSecond(1001),ZoneOffset.UTC))
        .doFilter(req,new MockHttpServletResponse(),chain);
    var verified=(jakarta.servlet.http.HttpServletRequest)chain.getRequest();
    var service=org.mockito.Mockito.mock(GovernedServingService.class);
    var api=new ServingApi(service);
    assertThatThrownBy(()->api.searchPost(body,verified)).isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    org.springframework.test.util.ReflectionTestUtils.setField(api,"deferred",true);
    for(var bad:List.of(body.deepCopy().put("cursor","extra"),body.deepCopy().put("type","mix"),
        body.deepCopy().put("limit",2),body.deepCopy().put("limit",1.5),body.deepCopy().put("practiceRef","unknown"),
        body.deepCopy().retain("sourceId","canonicalType","publicationRef","limit"))){
      assertThatThrownBy(()->api.searchPost(bad,verified)).isInstanceOf(org.springframework.web.server.ResponseStatusException.class);
    }
    org.mockito.Mockito.verifyNoInteractions(service);
    api.searchPost(body,verified);
    org.mockito.Mockito.verify(service).csvReceipt(org.mockito.Mockito.eq(body),org.mockito.Mockito.argThat(
        auth->"HUMAN".equals(auth.principalType()) && "tenant-a".equals(auth.tenantId())));
    assertThat(run(payload(bytes),"{}".getBytes(StandardCharsets.UTF_8),null).status()).isEqualTo(403);
  }

  @Test void verifiedHttpSearchReturnsOnlyTheCurrentAggregate() throws Exception {
    var bundle=LotContractTest.vector("esempi/bundle-liste");
    var selector=json.createObjectNode().put("limit",1);
    selector.set("canonicalType",bundle.at("/scope/typeCode"));
    selector.set("sourceId",bundle.at("/scope/sourceId"));
    selector.set("publicationRef",bundle.at("/scope/bundleRef"));
    selector.set("practiceRef",bundle.get("onboardingVersionId"));
    var db=mock(JdbcClient.class);
    var statement=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(statement);
    var mapped=mock(JdbcClient.MappedQuerySpec.class);
    var rs=mock(java.sql.ResultSet.class);
    String lot=UUID.randomUUID().toString(),visible=LotContract.hash("visible");
    when(rs.getString(1)).thenReturn(lot);
    when(rs.getLong(2)).thenReturn(2L);
    when(rs.getString(3)).thenReturn(visible);
    when(rs.getString(5)).thenReturn(visible);
    when(rs.getInt(4)).thenReturn(1);
    when(statement.query(any(RowMapper.class))).thenAnswer(call->{
      RowMapper<?> mapper=call.getArgument(0);
      var generation=mapper.mapRow(rs,0);
      when(mapped.list()).thenReturn(List.of(generation));
      return mapped;
    });
    var rows=mock(JdbcClient.ResultQuerySpec.class);
    when(statement.query()).thenReturn(rows);
    JdbcClient.MappedQuerySpec<UUID> ids=mock(JdbcClient.MappedQuerySpec.class);
    when(ids.list()).thenReturn(List.of(UUID.randomUUID()));
    when(statement.query(UUID.class)).thenReturn(ids);
    when(rows.listOfRows()).thenReturn(List.of(Map.of(
        "urban_object_id",UUID.randomUUID(),"current_revision_id",UUID.randomUUID(),"canonical_type","urn:root",
        "_policy_source",selector.get("sourceId").asText(),"_policy_job",UUID.randomUUID(),
        "lot_body","{\"labels\":[{\"labelId\":\"OPEN\"}],\"properties\":{\"urn:title\":\"private value\"}}")));
    var service=new GovernedServingService(db,json,null);
    ReflectionTestUtils.setField(service,"lots",new LotServing(db));
    var api=new ServingApi(service);
    ReflectionTestUtils.setField(api,"deferred",true);
    var filter=new ObjectSearchReceiptFilter(environment(),Clock.fixed(Instant.ofEpochSecond(1001),ZoneOffset.UTC));
    var mvc=MockMvcBuilders.standaloneSetup(api).addFilters(filter).build();
    var bytes=json.writeValueAsBytes(selector);
    var response=mvc.perform(post(ObjectSearchReceiptFilter.PATH).contentType("application/json").content(bytes)
        .header(ObjectSearchReceiptFilter.HEADER,signed(payload(bytes))).with(request->{
          TestAuthorization.bind(request,"human-a","HUMAN",Set.of("urban.object.search"));
          return request;
        })).andReturn().getResponse();
    assertThat(response.getStatus()).isEqualTo(200);
    assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
    var expected=json.createObjectNode().put("lotId",lot).put("sequenceNo",2).put("count",1).put("heldRows",0)
        .put("state","VISIBLE").put("visibleHash",visible);
    expected.set("publicationRef",selector.get("publicationRef"));
    assertThat(json.readTree(response.getContentAsByteArray())).isEqualTo(expected);
    // Frozen wire format of the aggregate route with the THS controller absent.
    var original=json.createObjectNode();
    original.set("publicationRef",selector.get("publicationRef"));
    original.put("lotId",lot).put("sequenceNo",2).put("visibleHash",visible).put("count",1).put("heldRows",0).put("state","VISIBLE");
    assertThat(response.getContentAsByteArray()).isEqualTo(json.writeValueAsBytes(original));
    verify(mapped,times(2)).list();
    // A concurrent promotion between the two SELECTs invalidates the first receipt.
    String next=UUID.randomUUID().toString(),nextHash=LotContract.hash("successor");
    when(rs.getString(1)).thenReturn(lot,next);
    when(rs.getLong(2)).thenReturn(2L,3L);
    when(rs.getString(3)).thenReturn(visible,nextHash);
    when(rs.getString(5)).thenReturn(visible,nextHash);
    for(int status:List.of(404,200)){
      var reply=mvc.perform(post(ObjectSearchReceiptFilter.PATH).contentType("application/json").content(bytes)
          .header(ObjectSearchReceiptFilter.HEADER,signed(payload(bytes))).with(request->{
            TestAuthorization.bind(request,"human-a","HUMAN",Set.of("urban.object.search"));
            return request;
          })).andReturn().getResponse();
      assertThat(reply.getStatus()).isEqualTo(status);
      if(status==200)assertThat(json.readTree(reply.getContentAsByteArray()))
          .isEqualTo(expected.put("lotId",next).put("sequenceNo",3).put("visibleHash",nextHash));
    }
  }

  @Test void validReceiptCreatesPrincipalOnlyAfterOwnerAdmission()throws Exception{
    byte[] body="{\"type\":\"ouf:Asset\"}".getBytes(StandardCharsets.UTF_8);
    Run result=run(payload(body),body,null);
    assertThat(result.status()).isEqualTo(200);assertThat(result.principal()).isInstanceOf(TrustedPrincipal.class);
    assertThat(((TrustedPrincipal)result.principal()).context().tenantId()).isEqualTo("tenant-a");
    assertThat(result.body()).isEqualTo(new String(body,StandardCharsets.UTF_8));assertThat(result.correlation()).isEqualTo("corr-1");
  }
  @Test void acceptsGatewayLuaReceiptOnExactForwardedBody()throws Exception{
    String fixture=System.getenv("OUF_GATEWAY_SEARCH_FIXTURE");
    org.junit.jupiter.api.Assumptions.assumeTrue(fixture!=null&&!fixture.isBlank(),"cross-repository Gateway fixture");
    var generated=json.readTree(Files.readString(Path.of(fixture)));
    byte[] body=generated.path("body").asText().getBytes(StandardCharsets.UTF_8);
    String header=generated.path("receipt").asText();
    Run accepted=run(payload(body),body,header);
    assertThat(accepted.status()).isEqualTo(200);
    assertThat(accepted.principal()).isInstanceOf(TrustedPrincipal.class);
    assertThat(accepted.body()).isEqualTo(new String(body,StandardCharsets.UTF_8));
    assertThat(accepted.correlation()).isEqualTo("corr");
    assertThat(run(payload(body),"{}".getBytes(StandardCharsets.UTF_8),header).status()).isEqualTo(403);
    assertThat(run(payload(body),body,header,true).status()).isEqualTo(403);
  }
  @Test void rejectsForgedBodySignatureTenantScopeAndExpiry()throws Exception{
    byte[] body="{\"type\":\"ouf:Asset\"}".getBytes(StandardCharsets.UTF_8);
    Map<String,Object> original=payload(body);
    assertThat(run(original,body,"").status()).isEqualTo(403);
    assertThat(run(original,body,null,true).status()).isEqualTo(403);
    assertThat(run(original,"{}".getBytes(StandardCharsets.UTF_8),null).status()).isEqualTo(403);
    assertThat(run(original,body,signed(original)+"corrupt").status()).isEqualTo(403);
    for(String field:List.of("tenant","scope","exp")){
      Map<String,Object> modified=new LinkedHashMap<>(original);
      modified.put(field,field.equals("tenant")?"tenant-b":field.equals("scope")?"mcp.connect":999);
      assertThat(run(modified,body,null).status()).isEqualTo(403);
    }
  }
}
