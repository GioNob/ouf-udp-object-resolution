package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.core.RowMapper;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import java.util.*;
import static it.comune.trieste.ouf.udp.LotContract.*;

class PublishedDataTest {
  private static final String PATH="/api/udp/v1/objects/published";

  @Test void onlyExplicitOptInRegistersTheRoute(){
    var service=mock(GovernedServingService.class);
    var runner=new ApplicationContextRunner().withBean(GovernedServingService.class,()->service)
        .withBean(ServingSnapshot.class,()->mock(ServingSnapshot.class))
        .withPropertyValues("ouf.udp.deferred-visibility.enabled=true").withUserConfiguration(ServingApi.class);
    for(String flag:new String[]{"","false","true"}){
      boolean enabled="true".equals(flag);
      (flag.isEmpty()?runner:runner.withPropertyValues("ouf.udp.published-data.enabled="+flag)).run(ctx->{
        var controllers=ctx.getBeansWithAnnotation(RestController.class).values();
        var mvc=MockMvcBuilders.standaloneSetup(controllers.toArray()).build();
        var response=mvc.perform(post(PATH).contentType("application/json").content("{}")).andReturn().getResponse();
        assertThat(response.getStatus()).isEqualTo(enabled?400:405);
        if(!enabled)assertThat(response.getContentAsByteArray()).isEmpty();
      });
    }
    verifyNoInteractions(service);
  }

  static com.fasterxml.jackson.databind.node.ObjectNode selector(){
    return JSON.createObjectNode().put("sourceId","s").put("canonicalType","t")
        .put("publicationRef","ref:v:"+hash("bundle")).put("practiceRef",UUID.randomUUID().toString());
  }

  @Test void v2RequiresChoiceFlagAndHumanAdmission(){
    var service=mock(GovernedServingService.class);
    var runner=new ApplicationContextRunner().withBean(GovernedServingService.class,()->service)
        .withBean(ServingSnapshot.class,()->mock(ServingSnapshot.class))
        .withPropertyValues("ouf.udp.published-data.enabled=true").withUserConfiguration(ServingApi.class);
    for(boolean enabled:List.of(false,true)){
      runner.withPropertyValues("ouf.udp.links-choice="+enabled).run(ctx->{
        var mvc=MockMvcBuilders.standaloneSetup(ctx.getBeansWithAnnotation(RestController.class).values().toArray()).build();
        var body=selector().put("contract","ouf.published-data.v2");
        var res=mvc.perform(post(PATH).contentType("application/json").content(body.toString()).with(r->{
          TestAuthorization.bind(r,"a","SERVICE",Set.of("urban.object.search"));return r;
        })).andReturn().getResponse();
        assertThat(res.getStatus()).isEqualTo(enabled?403:400);
      });
    }
    verifyNoInteractions(service);
  }

  @Test void httpContractIsClosedAndHumanOnly() throws Exception {
    var service=mock(GovernedServingService.class);
    var mvc=MockMvcBuilders.standaloneSetup(new ServingApi.Published(service)).build();
    var body=selector();
    for(var bad:List.of(body.deepCopy().put("limit",1),body.deepCopy().put("pageSize",0),
        body.deepCopy().put("pageSize",101),body.deepCopy().put("pageSize",1.5),
        body.deepCopy().put("cursor","x"),body.deepCopy().putNull("practiceRef"))){
      var res=mvc.perform(post(PATH).contentType("application/json").content(bad.toString())).andReturn().getResponse();
      assertThat(res.getStatus()).isEqualTo(400);
      assertThat(res.getContentAsString()).contains("UDP_INVALID_SEARCH_REQUEST");
    }
    for(String actor:List.of("SERVICE","HUMAN")){
      var res=mvc.perform(post(PATH).contentType("application/json").content(body.toString()).with(r->{
        TestAuthorization.bind(r,"a",actor,actor.equals("SERVICE")?Set.of("urban.object.search"):Set.of("other"));
        return r;
      })).andReturn().getResponse();
      assertThat(res.getStatus()).isEqualTo(403);
    }
    verifyNoInteractions(service);
    var page=new LotServing.PublishedPage("ouf.published-data.v1",str(body,"publicationRef"),hash("v"),1,0,
        List.of(new LotServing.Column("urn:p")),List.of(new LotServing.Item(UUID.randomUUID(),Map.of("urn:p",JSON.valueToTree(1)))),null);
    when(service.published(eq(body),any())).thenReturn(page).thenThrow(LotServing.invisible())
        .thenThrow(new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.CONFLICT))
        .thenThrow(new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.UNPROCESSABLE_ENTITY))
        .thenThrow(new org.springframework.dao.DataAccessResourceFailureException("private",new java.sql.SQLException("private","57P03")));
    for(int status:List.of(200,404,409,422,503)){
      var res=mvc.perform(post(PATH).contentType("application/json").content(body.toString()).with(r->{
        TestAuthorization.bind(r,"a","HUMAN",Set.of("urban.object.search"));return r;
      })).andReturn().getResponse();
      assertThat(res.getStatus()).isEqualTo(status);
      assertThat(res.getHeader("Cache-Control")).isEqualTo("no-store");
      if(status==200)assertThat(JSON.readTree(res.getContentAsByteArray())).isEqualTo(JSON.valueToTree(page));
      if(status==404)assertThat(res.getContentAsString()).contains("CSV_GENERATION_NOT_VISIBLE");
      if(status==409)assertThat(res.getContentAsString()).contains("PUBLISHED_DATA_CHANGED");
      if(status==422)assertThat(res.getContentAsString()).contains("PUBLISHED_DATA_ROW_TOO_LARGE");
      if(status==503)assertThat(res.getHeader("Retry-After")).isEqualTo("5");
    }
  }

  @SuppressWarnings({"rawtypes","unchecked"})
  private static LotServing serving(List<Map<String,Object>> rows,java.sql.ResultSet rs) throws Exception {
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(sql);
    when(rs.getString(1)).thenReturn("lot");
    when(rs.getLong(2)).thenReturn(1L);
    when(rs.getString(3)).thenReturn(hash("v"));
    when(rs.getInt(4)).thenReturn(rows.size());
    when(rs.getString(5)).thenReturn(hash("v"));
    when(sql.query(any(RowMapper.class))).thenAnswer(call->{
      var mapped=mock(JdbcClient.MappedQuerySpec.class);
      Object generation=call.<RowMapper<?>>getArgument(0).mapRow(rs,0);
      when(mapped.list()).thenReturn(List.of(generation));
      return mapped;
    });
    var results=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(results);
    when(results.listOfRows()).thenReturn(rows);
    // The identifiers of the roots, then their rows.
    JdbcClient.MappedQuerySpec<UUID> ids=mock(JdbcClient.MappedQuerySpec.class);
    when(ids.list()).thenAnswer(call->rows.stream().map(row->(UUID)row.get("urban_object_id")).toList());
    when(sql.query(UUID.class)).thenReturn(ids);
    return new LotServing(db);
  }

  private static Map<String,Object> wideRow(int id,String text){
    var body=JSON.createObjectNode();
    var values=body.putObject("properties");
    var access=body.putObject("columnAccess");
    var inputs=access.putObject("inputs");
    var labels=access.putObject("labels");
    for(int i=0;i<30;i++){
      String key="urn:p:"+i;
      values.put(key,text);
      inputs.putArray(key);
      labels.put(key,"OPEN");
    }
    return Map.of("urban_object_id",new UUID(0,id),"current_revision_id",UUID.randomUUID(),
        "canonical_type","urn:t","_policy_source","s","_policy_job","j","lot_body",body.toString());
  }

  private final ServingAuthorizationContext human=new ServingAuthorizationContext(
      "HUMAN","a","t",Set.of("urban.object.search"),Set.of("OPEN"),"d","r");

  private static final Set<String> CAPS=Set.of("urban.object.search","urban.object.read",
      "urban.object.related_search","urban.relationship.read");
  static ServingAuthorizationContext access(String actor,String... labels){
    return new ServingAuthorizationContext("HUMAN",actor,"t",CAPS,Set.of(labels),"d","r");
  }

  private static Map<String,Object> vertex(int id,String type,String text,String label,String secret){
    var body=JSON.createObjectNode().put("typeCode",type);
    body.putObject("properties").put("urn:p",text).put("urn:private",secret);
    var access=body.putObject("columnAccess");
    access.putObject("labels").put("urn:p","OPEN").put("urn:private","RESTRICTED");
    var inputs=access.putObject("inputs");
    inputs.putArray("urn:p");
    inputs.putArray("urn:private");
    var rule=access.putObject("relations").putObject("urn:r").put("label",label);
    rule.putArray("source");
    rule.putArray("target");
    return Map.of("urban_object_id",new UUID(0,id),"current_revision_id",new UUID(1,id),"canonical_type",type,
        "_policy_source","s","_policy_job","j","visible_hash",hash("v"),"lot_body",body.toString());
  }

  private static LotServing graph(int count,int links,String text,String label,java.sql.ResultSet rs) throws Exception {
    return graph(count,links,text,label,"hidden",rs);
  }

  @SuppressWarnings({"rawtypes","unchecked"})
  static LotServing graph(int count,int links,String text,String label,String secret,java.sql.ResultSet rs) throws Exception {
    var roots=new ArrayList<Map<String,Object>>();
    var targets=new ArrayList<Map<String,Object>>();
    var edges=new ArrayList<Map<String,Object>>();
    for(int r=1;r<=count;r++)roots.add(vertex(r,"t","root",label,secret));
    for(int i=1;i<=links;i++){
      var child=vertex(10000+i,"B",text+i,label,secret);
      targets.add(child);
      for(var row:roots)edges.add(Map.of("source_object_id",child.get("urban_object_id"),
          "target_object_id",row.get("urban_object_id"),"relation_iri","urn:r","relationship_id",UUID.randomUUID()));
    }
    var serving=serving(roots,rs);
    serving.linksChoice=true;
    var plan=mock(JdbcClient.MappedQuerySpec.class);
    when(plan.optional()).thenReturn(Optional.of("""
        {"type":"t","mode":"CSV","include":[{"target":{"node":"child","propertyIri":"urn:p"}},
                    {"target":{"node":"child","propertyIri":"urn:private"}}],
         "nodes":[{"id":"child","parent":"record","path":[{"direction":"INVERSE","propertyIri":"urn:r"}]}],
         "projections":[{"typeCode":"B","node":"child","step":1}]}
        """));
    when(serving.db.sql("query").query(String.class)).thenReturn(plan);
    for(boolean edge:List.of(false,true)){
      var spec=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
      var result=mock(JdbcClient.ResultQuerySpec.class);
      when(result.listOfRows()).thenReturn(edge?edges:targets);
      when(spec.query()).thenReturn(result);
      when(serving.db.sql(contains(edge?"from ouf_udp.lot_edge":"urban_object_id in (:ids)"))).thenReturn(spec);
    }
    clearInvocations(serving.db);
    return serving;
  }

  @Test void v2SharedInverseObjectsAreBatchedAndCountedOnlyAcrossAuthorizedEdges() throws Exception {
    var req=selector().put("contract",CsvLinks.CONTRACT);
    for(String label:List.of("OPEN","RESTRICTED")){
      var lots=graph(2,2,"child",label,mock(java.sql.ResultSet.class));
      var reader=access("a","OPEN");
      var grant=access("a","OPEN","RESTRICTED");
      var page=lots.publishedV2(req,reader);
      verify(lots.db,times(1)).sql(contains("from ouf_udp.lot_edge"));
      verify(lots.db,times(1)).sql(contains("urban_object_id in (:ids)"));
      assertThat(page.path("count").asInt()).isEqualTo(2);
      assertThat(page.path("linksRestricted").booleanValue()).isEqualTo(label.equals("RESTRICTED"));
      assertThat(page.toString()).doesNotContain("hidden");
      if(label.equals("RESTRICTED")){
        assertThat(page.toString()).doesNotContain("child","urn:r");
        assertThat(lots.relatedCount(req,reader).path("count").asInt()).isZero();
        page=lots.publishedV2(req,grant);
      }
      assertThat(page.at("/items/0/groups/0/objects")).isEqualTo(page.at("/items/1/groups/0/objects"));
      assertThat(page.at("/items/0/groups/0/objects/0/properties/0/node").textValue()).isEqualTo("child");
      assertThat(page.at("/items/0/properties/0/node").textValue()).isEqualTo("record");
      assertThat(lots.relatedCount(req,grant)).isEqualTo(read("{\"unit\":\"LINKS\",\"count\":4}"));
      var denied=spy(grant);
      doReturn(false).when(denied).permits(eq("urban.object.read"),eq("object"),eq(new UUID(0,10001)),anyString(),anyMap());
      assertThat(lots.relatedCount(req,denied).path("count").asInt()).isEqualTo(2);
      assertThat(lots.publishedV2(req,denied).toString()).doesNotContain("child1");
      assertThat(lots.publishedV2(req,human).toString()).doesNotContain("child1");
    }
  }

  private static Map<String,Object> bare(int id,String type,String label,String iri,String value,String shown){
    var body=JSON.createObjectNode().put("typeCode",type);
    var properties=body.putObject("properties");
    if(value!=null)properties.put(iri,value);
    var access=body.putObject("columnAccess");
    access.putObject("labels").put("urn:p","OPEN").put("urn:zip",shown);
    access.putObject("inputs").putArray("urn:p");
    ((com.fasterxml.jackson.databind.node.ObjectNode)access.get("inputs")).putArray("urn:zip");
    var rule=access.putObject("relations").putObject("urn:r").put("label",label);
    rule.putArray("source");
    rule.putArray("target");
    return Map.of("urban_object_id",new UUID(0,id),"current_revision_id",new UUID(1,id),"canonical_type",type,
        "_policy_source","s","_policy_job","j","visible_hash",hash("v"),"lot_body",body.toString());
  }

  /** A row, its address, and the city of the address. The address may have a zip code of its own. */
  @SuppressWarnings("unchecked")
  private static LotServing address(String label,String zip,String shown) throws Exception {
    var row=bare(1,"t",label,"urn:p","library","OPEN");
    var address=bare(2,"A",label,"urn:zip",zip,shown);
    var city=bare(3,"C",label,"urn:p","Trieste","OPEN");
    var lots=serving(List.of(row),mock(java.sql.ResultSet.class));
    lots.linksChoice=true;
    var plan=mock(JdbcClient.MappedQuerySpec.class);
    when(plan.optional()).thenReturn(Optional.of("""
        {"type":"t","mode":"CSV","include":[{"target":{"node":"record","propertyIri":"urn:p"}},{"target":{"node":"city","propertyIri":"urn:p"}},
                    {"target":{"node":"address","propertyIri":"urn:zip"}}],
         "nodes":[{"id":"address","parent":"record","path":[{"direction":"FORWARD","propertyIri":"urn:r"}]},
                  {"id":"city","parent":"address","path":[{"direction":"FORWARD","propertyIri":"urn:r"}]}],
         "projections":[{"typeCode":"A","node":"address","step":1},{"typeCode":"C","node":"city","step":1}]}
        """));
    when(lots.db.sql("query").query(String.class)).thenReturn(plan);
    var edges=new ArrayList<Map<String,Object>>();
    for(var ends:List.of(List.of(row,address),List.of(address,city)))edges.add(Map.of("relationship_id",UUID.randomUUID(),"relation_iri","urn:r",
        "source_object_id",ends.get(0).get("urban_object_id"),"target_object_id",ends.get(1).get("urban_object_id")));
    for(boolean edge:List.of(false,true)){
      var spec=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
      var result=mock(JdbcClient.ResultQuerySpec.class);
      when(result.listOfRows()).thenReturn(edge?edges:List.of(address,city));
      when(spec.query()).thenReturn(result);
      when(lots.db.sql(contains(edge?"from ouf_udp.lot_edge":"urban_object_id in (:ids)"))).thenReturn(spec);
    }
    return lots;
  }

  @Test void aPublicCityIsReadThroughAnAddressWithoutValues() throws Exception {
    var req=selector().put("contract",CsvLinks.CONTRACT);
    var reader=access("a","OPEN");
    var lots=address("OPEN",null,"OPEN");
    var page=lots.publishedV2(req,reader);
    assertThat(page.at("/items/0/groups")).hasSize(1);
    assertThat(page.at("/items/0/groups/0/path").textValue()).isEqualTo("city");
    assertThat(page.at("/items/0/groups/0/objects/0/properties/0/value").textValue()).isEqualTo("Trieste");
    // The address shows nothing: only the city is counted.
    assertThat(lots.relatedCount(req,reader).path("count").asInt()).isEqualTo(1);
    // With a value of its own it is shown and counted too.
    lots=address("OPEN","34100","OPEN");
    assertThat(lots.publishedV2(req,reader).at("/items/0/groups")).hasSize(2);
    assertThat(lots.relatedCount(req,reader).path("count").asInt()).isEqualTo(2);
  }

  @Test void nothingIsReadThroughWhatTheReaderMayNotPass() throws Exception {
    var req=selector().put("contract",CsvLinks.CONTRACT);
    var reader=access("a","OPEN");
    var denied=spy(access("a","OPEN"));
    doReturn(false).when(denied).permits(eq("urban.object.read"),eq("object"),eq(new UUID(0,2)),anyString(),anyMap());
    record Case(LotServing lots,ServingAuthorizationContext auth){}
    for(var closed:List.of(
        new Case(address("OPEN","34100","RESTRICTED"),reader),                         // a reserved value on the way
        new Case(address("RESTRICTED",null,"OPEN"),reader),                            // a reserved link
        new Case(address("RESTRICTED",null,"OPEN"),access("a","OPEN","RESTRICTED")),   // an element without values opens no reserved link
        new Case(address("OPEN",null,"OPEN"),denied))){                                // a policy on the element itself
      var page=closed.lots.publishedV2(req,closed.auth);
      assertThat(page.at("/items/0/groups")).isEmpty();
      assertThat(page.toString()).doesNotContain("Trieste","34100");
      assertThat(closed.lots.relatedCount(req,closed.auth).path("count").asInt()).isZero();
    }
  }

  @Test void aReaderWithoutTheRelationshipPermissionLearnsThatLinksAreMissing() throws Exception {
    var lots=graph(1,1,"child","OPEN",mock(java.sql.ResultSet.class));
    var full=access("a","OPEN");
    var capabilities=new HashSet<>(full.capabilities());
    capabilities.remove("urban.relationship.read");
    var reader=new ServingAuthorizationContext(full.principalType(),full.subject(),full.tenantId(),capabilities,
        full.allowedDataLabels(),full.authorizationDecisionRef(),full.correlationId());
    var page=lots.publishedV2(selector().put("contract",CsvLinks.CONTRACT),reader);
    assertThat(page.path("linksRestricted").booleanValue()).isTrue();
    assertThat(page.at("/items/0/groups")).isEmpty();
    assertThat(page.toString()).doesNotContain("child","urn:r");
  }

  @Test void groupSeeksReauthorizeAndFenceBeforeDelivery() throws Exception {
    var rs=mock(java.sql.ResultSet.class);
    var lots=graph(2,51,"linked","RESTRICTED",rs);
    var request=selector().put("contract",CsvLinks.CONTRACT).put("pageSize",1);
    var grant=access("a","OPEN","RESTRICTED");
    var first=lots.publishedV2(request,grant);
    assertThat(first.at("/items/0/groups/0/objects").size()).isEqualTo(50);
    var more=request.deepCopy().put("cursor",first.at("/items/0/groups/0/nextCursor").textValue());
    var last=lots.publishedV2(more,grant);
    assertThat(last.at("/items/0/groups/0/objects").size()).isOne();
    assertThat(last.at("/items/0/groups/0/nextCursor").isNull()).isTrue();
    assertThat(last.toString()).contains("linked51").doesNotContain("linked50");
    assertThatThrownBy(()->lots.publishedV2(more,access("a","OPEN"))).hasMessageContaining("404");
    assertThatThrownBy(()->lots.publishedV2(more,access("b","OPEN","RESTRICTED"))).hasMessageContaining("400");
    assertThatThrownBy(()->lots.publishedV2(more.deepCopy().put("sourceId","other"),grant)).hasMessageContaining("400");
    var second=lots.publishedV2(request.deepCopy().put("cursor",first.get("nextCursor").textValue()),grant);
    assertThat(second.at("/items/0/id")).isNotEqualTo(first.at("/items/0/id"));
    when(rs.getString(3)).thenReturn(hash("v"),hash("changed"));
    when(rs.getString(5)).thenReturn(hash("v"),hash("changed"));
    assertThatThrownBy(()->lots.publishedV2(more,grant)).hasMessageContaining("409");
    assertThatThrownBy(()->lots.publishedV2(more,grant)).hasMessageContaining("409");
  }

  @Test void v2LimitsUtf8RowsAndIndivisibleObjects() throws Exception {
    var reader=access("a","OPEN");
    var req=selector().put("contract",CsvLinks.CONTRACT).put("pageSize",100);
    var lots=graph(51,1,"child","OPEN",mock(java.sql.ResultSet.class));
    var page=lots.publishedV2(req,reader);
    assertThat(page.get("items").size()).isEqualTo(50);
    assertThat(page.get("count").asInt()).isEqualTo(51);
    var wide=graph(1,4,"漢".repeat(300000),"OPEN",mock(java.sql.ResultSet.class));
    var first=wide.publishedV2(req,reader);
    assertThat(JSON.writeValueAsBytes(first).length).isLessThanOrEqualTo(3*1024*1024);
    assertThat(first.at("/items/0/groups/0/objects").size()).isEqualTo(3);
    var more=wide.publishedV2(req.deepCopy().put("cursor",first.at("/items/0/groups/0/nextCursor").asText()),reader);
    assertThat(more.at("/items/0/groups/0/objects").size()).isOne();
    var huge=graph(1,1,"漢".repeat(1100000),"OPEN",mock(java.sql.ResultSet.class));
    var deferred=huge.publishedV2(req,reader);
    req.put("cursor",deferred.at("/items/0/groups/0/nextCursor").asText());
    assertThatThrownBy(()->huge.publishedV2(req,reader)).hasMessageContaining("422");
  }

  @Test void widePagesRespectSerializedUtf8AndTraverseEveryRow() throws Exception {
    var rows=new ArrayList<Map<String,Object>>();
    for(int i=0;i<55;i++)rows.add(wideRow(i,"è漢\"\\\n".repeat(600)));
    var lots=serving(rows,mock(java.sql.ResultSet.class));
    var request=selector();
    var ids=new ArrayList<UUID>();
    do{
      var page=lots.published(request,human);
      assertThat(JSON.writeValueAsBytes(page).length).isLessThanOrEqualTo(3*1024*1024);
      assertThat(page.count()).isEqualTo(rows.size());
      assertThat(page.items()).isNotEmpty();
      page.items().forEach(item->ids.add(item.id()));
      assertThat(ids.size()).isLessThanOrEqualTo(rows.size());
      if(ids.size()==rows.size())assertThat(page.nextCursor()).isNull();
      else request.put("cursor",page.nextCursor());
    }while(ids.size()<rows.size());
    assertThat(ids).containsExactlyElementsOf(rows.stream().map(row->(UUID)row.get("urban_object_id")).toList());
  }

  @Test void exactLimitIncludesEnvelopeAndContinuation() throws Exception {
    var request=selector().put("pageSize",1);
    var row=new HashMap<>(wideRow(1,""));
    var lots=serving(List.of(row,wideRow(2,"next")),mock(java.sql.ResultSet.class));
    var body=(com.fasterxml.jackson.databind.node.ObjectNode)JSON.readTree((String)row.get("lot_body"));
    var values=(com.fasterxml.jackson.databind.node.ObjectNode)body.get("properties");
    int remaining=3*1024*1024-JSON.writeValueAsBytes(lots.published(request,human)).length;
    values.put("urn:p:0","x".repeat(remaining));
    row.put("lot_body",body.toString());
    var exact=lots.published(request,human);
    assertThat(JSON.writeValueAsBytes(exact).length).isEqualTo(3*1024*1024);
    assertThat(exact.nextCursor()).isNotNull();
    values.put("urn:p:0","x".repeat(remaining+1));
    row.put("lot_body",body.toString());
    assertThatThrownBy(()->lots.published(request,human)).hasMessageContaining("PUBLISHED_DATA_ROW_TOO_LARGE");
  }

  @Test void oversizedRowFailsAtItsOwnCursor() throws Exception {
    var lots=serving(List.of(wideRow(1,"ok"),wideRow(2,"漢".repeat(36000))),mock(java.sql.ResultSet.class));
    var request=selector();
    var first=lots.published(request,human);
    assertThat(first.items()).hasSize(1);
    request.put("cursor",first.nextCursor());
    assertThatThrownBy(()->lots.published(request,human)).hasMessageContaining("PUBLISHED_DATA_ROW_TOO_LARGE");
  }

  @Test void acrossTenThousandHiddenRowsBothViewsAndReceiptCountOnlyReadableRoots() throws Exception {
    var rs=mock(java.sql.ResultSet.class);
    var lots=spy(graph(2,0,"","OPEN",rs));
    var all=new ArrayList<Map<String,Object>>();
    var body=vertex(1,"t","same","OPEN","private");
    for(int i=1;i<=10003;i++){
      var row=new HashMap<>(body);
      row.put("urban_object_id",new UUID(0,i));
      if(i!=1 && i!=10003)row.put("lot_body",body.get("lot_body").toString().replace("\"OPEN\"","\"RESTRICTED\""));
      all.add(row);
    }
    when(rs.getInt(4)).thenReturn(all.size());
    lots.csvMaxRows=146800;
    doReturn(all).when(lots).roots(any(),any(),any(),anyBoolean(),isNull());
    doReturn(new LotServing.Planned("t",Map.of("t",Set.of("urn:p","urn:private")),Map.of()))
        .when(lots).planned(anyString());
    var reader=access("a","OPEN");
    var full=access("a","OPEN","RESTRICTED");
    var query=selector().put("pageSize",1);
    assertThat(lots.csvReceipt(query,full).count()).isEqualTo(10003);
    assertThat(lots.csvReceipt(query,reader).count()).isEqualTo(2);
    for(boolean v2:List.of(false,true)){
      var request=query.deepCopy();
      if(v2)request.put("contract",CsvLinks.CONTRACT);
      for(int i:List.of(1,10003)){
        com.fasterxml.jackson.databind.JsonNode page=v2?lots.publishedV2(request,reader):JSON.valueToTree(lots.published(request,reader));
        assertThat(page.get("count").intValue()).isEqualTo(2);
        assertThat(page.at("/items/0/id").asText()).isEqualTo(new UUID(0,i).toString());
        if(i==1)request.set("cursor",page.required("nextCursor"));
        else assertThat(page.get("nextCursor").isNull()).isTrue();
      }
    }
  }

  @Test void pagesReevaluateColumnsAndBindTheGeneration() throws Exception {
    var rs=mock(java.sql.ResultSet.class);
    var rows=new ArrayList<Map<String,Object>>();
    for(int i=0;i<240;i++)rows.add(Map.of("urban_object_id",new UUID(i-120L,0),
        "current_revision_id",UUID.randomUUID(),"canonical_type","urn:t","_policy_source","s","_policy_job","j",
        "lot_body","""
          {"properties":{"a":1,"b":"secret","c":{"geoJson":{"type":"Point","coordinates":[1,2]}}},
           "columnAccess":{"inputs":{"a":[],"b":[],"c":[]},"labels":{"a":"OPEN","b":"RESTRICTED","c":"OPEN"}}}
          """));
    rows.sort(Comparator.comparing(row->row.get("urban_object_id").toString()));
    var lots=serving(rows,rs);
    var body=selector().put("pageSize",100);
    var reader=new ServingAuthorizationContext("HUMAN","a","t",Set.of("urban.object.search"),Set.of("OPEN"),"d","r");
    var grant=new ServingAuthorizationContext("HUMAN","a","t",Set.of("urban.object.search","urban.geometry.read"),
        Set.of("OPEN","RESTRICTED"),"d","r");
    var first=lots.published(body,grant);
    assertThat(first.items().getFirst().values()).containsOnlyKeys("a","b","c");
    assertThat(first.items().getFirst().values().get("c").isArray()).isTrue();
    var ids=new ArrayList<UUID>();
    for(int n:List.of(50,50,50,50,40)){
      var page=ids.isEmpty()?first:lots.published(body,reader);
      assertThat(page.count()).isEqualTo(lots.csvReceipt(body,reader).count()).isEqualTo(240);
      assertThat(page.items()).hasSize(n);
      if(!ids.isEmpty()){
        assertThat(page.columns()).containsExactly(new LotServing.Column("a"));
        page.items().forEach(item->assertThat(item.values()).containsOnlyKeys("a"));
      }
      page.items().forEach(item->ids.add(item.id()));
      if(ids.size()<240)body.put("cursor",page.nextCursor());
      else assertThat(page.nextCursor()).isNull();
    }
    assertThat(ids).containsExactlyElementsOf(rows.stream().map(row->(UUID)row.get("urban_object_id")).toList());
    assertThatThrownBy(()->lots.published(body.deepCopy().put("sourceId","other"),reader))
        .hasMessageContaining("UDP_INVALID_SEARCH_REQUEST");
    var altered=body.deepCopy().put("cursor","A".repeat(107));
    assertThatThrownBy(()->lots.published(altered,reader)).hasMessageContaining("UDP_INVALID_SEARCH_REQUEST");
    var otherTenant=new ServingAuthorizationContext("HUMAN","a","other",reader.capabilities(),reader.allowedDataLabels(),"d","r");
    assertThatThrownBy(()->lots.published(body,otherTenant)).hasMessageContaining("UDP_INVALID_SEARCH_REQUEST");
    when(rs.getString(3)).thenReturn(hash("changed"));
    when(rs.getString(5)).thenReturn(hash("changed"));
    assertThatThrownBy(()->lots.published(body,reader)).hasMessageContaining("PUBLISHED_DATA_CHANGED");
  }
}
