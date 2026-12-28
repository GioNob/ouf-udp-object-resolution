package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.SearchReceiptFixture.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import jakarta.servlet.http.HttpServletRequest;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.*;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.server.ResponseStatusException;

// wt-823 internal/manifest/capabilities.json SHA-256 a538747d029cd74d98e804e997aeae4e11c2876e97e6186f9c95cdcf6193f7fd
// CSV overlay internal/manifest/csv.go SHA-256 d41d82ac6bd4f9567d7aa40f9ee8269d4987efe6ed23b8c6867130ff6e4bd5a6
// Arguments from internal/kernel/kernel.go:40-55,585-616. No sibling checkout needed.
class ChatbotSearchContractTest {
  static final String PUBLICATION="source:batch:sha256:"+"a".repeat(64);
  static final String ID="00000000-0000-4000-8000-000000000001";
  static final String RELATED_JSON="""
      {"anchorObjectId":"%s","anchorTypeCode":"ouf:Street","relationIri":"ouf:locatedOn","direction":"INBOUND","targetTypeCodes":["ouf:Dehor"],"limit":10,"applicationSessionRef":"session-1"}""".formatted(ID);
  static final String LINKS="""
      {"sourceId":"source","canonicalType":"ouf:Street","practiceRef":"%s","publicationRef":"%s"}""".formatted(ID,PUBLICATION);
  final ObjectMapper json=new ObjectMapper().disable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
  final RelatedSearchService graph=mock(RelatedSearchService.class);
  final GovernedServingService objects=mock(GovernedServingService.class);
  final RelatedSearchApi related=new RelatedSearchApi(graph,json);
  final ServingApi search=new ServingApi(objects);
  @TempDir Path temp;

  JsonNode post(boolean isRelated,String args)throws Exception {
    String path=isRelated?RELATED_PATH:ObjectSearchReceiptFilter.PATH;
    String capability=isRelated?RELATED_CAPABILITY:"urban.object.search";
    byte[] bytes=args.getBytes(StandardCharsets.UTF_8);
    var request=new MockHttpServletRequest("POST",path);
    TestAuthorization.bind(request,"human-a","HUMAN",Set.of(capability));
    request.setContent(bytes);
    request.addHeader(HEADER,signed(payload(path,capability,bytes,1000)));
    var env=new MockEnvironment().withProperty("ouf.udp.search.tenant-id","tenant-a")
        .withProperty("ouf.udp.search.issuer",ISSUER).withProperty("ouf.udp.search.audience","gateway")
        .withProperty("ouf.udp.search.workload","workload")
        .withProperty("ouf.udp.search.owner-key-file",Files.writeString(temp.resolve("fixture"),KEY).toString());
    var chain=new MockFilterChain();
    var response=new MockHttpServletResponse();
    new ObjectSearchReceiptFilter(env,Clock.fixed(Instant.ofEpochSecond(1001),ZoneOffset.UTC)).doFilter(request,response,chain);
    assertThat(response.getStatus()).isEqualTo(200);
    var verified=(HttpServletRequest)chain.getRequest();
    var body=json.readTree(verified.getInputStream());
    Object result=isRelated?related.relatedSearch(body,verified):search.searchPost(body,verified);
    if(result instanceof ResponseEntity<?> http)result=http.getBody();
    return json.readTree(json.writeValueAsBytes(result));
  }

  @Test void relatedHits()throws Exception {
    var translator=new RelatedSearchService(null,null);
    var expected=new RelatedSearchService.Request(UUID.fromString(ID),"ouf:Street","ouf:locatedOn",
        RelatedSearchService.Direction.INBOUND,List.of("ouf:Dehor"),10);
    var hit=new RelatedSearchService.Hit(new UUID(0,2),new UUID(0,3),"ouf:Dehor");
    when(graph.search(eq(expected),any())).thenReturn(new RelatedSearchService.Result(List.of(hit),true,translator.translate(expected),true));
    var both=(ObjectNode)json.readTree(RELATED_JSON);
    ObjectNode legacy=json.valueToTree(expected);
    both.setAll(legacy);
    for(String raw:List.of(RELATED_JSON,json.writeValueAsString(expected),both.toString())){
      var result=post(true,raw);
      assertThat(result.at("/hits/0")).isEqualTo(json.readTree("""
          {"relationshipId":"00000000-0000-0000-0000-000000000002","urbanObjectId":"00000000-0000-0000-0000-000000000003","canonicalType":"ouf:Dehor"}"""));
      assertThat(result.path("partial").booleanValue()).isTrue();
      assertThat(result.path("truncated").booleanValue()).isTrue();
    }
  }

  @Test void conflictingNames()throws Exception {
    for(String field:List.of("\"anchorType\":\"other\"","\"maxResults\":1","\"targetTypes\":[\"other\"]")){
      for(String raw:List.of("{"+field+","+RELATED_JSON.substring(1),RELATED_JSON.replace("}",","+field+"}")))
        invalid(true,raw);
    }
    verifyNoInteractions(graph);
  }

  void invalid(boolean route,String raw){
    assertThatThrownBy(()->post(route,raw)).isInstanceOfSatisfying(ResponseStatusException.class,
        error->assertThat(error.getStatusCode().value()).isEqualTo(400));
  }

  @Test void byTypeAndPublication()throws Exception {
    List<Map<String,Object>> items=List.of(Map.of("urbanObjectId",ID,"canonicalType","ouf:Street"));
    String cursor=Base64.getUrlEncoder().withoutPadding().encodeToString(ID.getBytes(StandardCharsets.UTF_8));
    when(objects.search(eq("ouf:Street"),eq(1),isNull(),any())).thenReturn(
        new GovernedServingService.SearchPage(items,cursor,false,SearchOutcome.PARTIAL,null));
    var page=post(false,"{\"type\":\"ouf:Street\",\"pageSize\":1}");
    assertThat(page.path("nextCursor").textValue()).isEqualTo(cursor);
    assertThat(page.path("outcome").textValue()).isEqualTo("PARTIAL");
    when(objects.search(eq("ouf:Street"),eq(50),isNull(),eq(PUBLICATION),any())).thenReturn(
        new GovernedServingService.SearchPage(items,null,false,SearchOutcome.COMPLETE,null,PUBLICATION));
    // Go currently drops practiceRef. Exercise both that wire body and the manifest pair.
    String current="{\"type\":\"ouf:Street\",\"publicationRef\":\""+PUBLICATION+"\"}";
    String paired=current.replace("}",",\"practiceRef\":\""+ID+"\"}");
    for(String raw:List.of(current,paired)){
      var result=post(false,raw);
      assertThat(result.at("/items/0/urbanObjectId").textValue()).isEqualTo(ID);
      assertThat(result.path("publicationRef").textValue()).isEqualTo(PUBLICATION);
      assertThat(result.path("outcome").textValue()).isEqualTo("COMPLETE");
    }
    when(objects.search(eq("ouf:Street"),eq(50),isNull(),eq(PUBLICATION),any())).thenReturn(
        new GovernedServingService.SearchPage(List.of(),null,false,SearchOutcome.NO_OBJECTS,null));
    var empty=post(false,paired);
    assertThat(empty.path("outcome").textValue()).isEqualTo("NO_OBJECTS");
    assertThat(empty.has("publicationRef")).isFalse();
  }

  @Test void csvObjects()throws Exception {
    ReflectionTestUtils.setField(search,"deferred",true);
    invalid(false,LINKS);
    String raw=LINKS.replace("}",",\"limit\":1}");
    String hash="sha256:"+"b".repeat(64);
    when(objects.csvReceipt(eq(json.readTree(raw)),any())).thenReturn(
        new LotServing.CsvReceipt(PUBLICATION,ID,1,hash,3,0,"VISIBLE"));
    assertThat(post(false,raw)).isEqualTo(json.readTree("""
        {"publicationRef":"%s","lotId":"%s","sequenceNo":1,"visibleHash":"%s","count":3,"heldRows":0,"state":"VISIBLE"}
        """.formatted(PUBLICATION,ID,hash)));
  }

  @Test void csvLinks()throws Exception {
    related.linksChoice=true;
    var count=json.readTree("{\"unit\":\"LINKS\",\"count\":2}");
    for(String raw:List.of(LINKS,LINKS.replace("}",",\"limit\":1}"))){
      when(graph.csvCount(eq(json.readTree(raw)),any())).thenReturn(count);
      assertThat(post(true,raw)).isEqualTo(count);
    }
    invalid(true,LINKS.replace("}",",\"limit\":2}"));
    invalid(true,LINKS.replace("}",",\"direction\":\"INBOUND\"}"));
  }
}
