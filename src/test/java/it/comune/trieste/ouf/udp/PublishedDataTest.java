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

  private static com.fasterxml.jackson.databind.node.ObjectNode selector(){
    return JSON.createObjectNode().put("sourceId","s").put("canonicalType","t")
        .put("publicationRef","ref:v:"+hash("bundle")).put("practiceRef",UUID.randomUUID().toString());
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
    var page=new LotServing.PublishedPage("ouf.published-data.v1",str(body,"publicationRef"),hash("v"),1,
        List.of(new LotServing.Column("urn:p")),List.of(new LotServing.Item(UUID.randomUUID(),Map.of("urn:p",JSON.valueToTree(1)))),null);
    when(service.published(eq(body),any())).thenReturn(page).thenThrow(LotServing.invisible())
        .thenThrow(new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.CONFLICT))
        .thenThrow(new org.springframework.dao.DataAccessResourceFailureException("private",new java.sql.SQLException("private","57P03")));
    for(int status:List.of(200,404,409,503)){
      var res=mvc.perform(post(PATH).contentType("application/json").content(body.toString()).with(r->{
        TestAuthorization.bind(r,"a","HUMAN",Set.of("urban.object.search"));return r;
      })).andReturn().getResponse();
      assertThat(res.getStatus()).isEqualTo(status);
      assertThat(res.getHeader("Cache-Control")).isEqualTo("no-store");
      if(status==200)assertThat(JSON.readTree(res.getContentAsByteArray())).isEqualTo(JSON.valueToTree(page));
      if(status==404)assertThat(res.getContentAsString()).contains("CSV_GENERATION_NOT_VISIBLE");
      if(status==409)assertThat(res.getContentAsString()).contains("PUBLISHED_DATA_CHANGED");
      if(status==503)assertThat(res.getHeader("Retry-After")).isEqualTo("5");
    }
  }

  @Test @SuppressWarnings({"rawtypes","unchecked"})
  void pagesReevaluateColumnsAndBindTheGeneration() throws Exception {
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(sql);
    var rs=mock(java.sql.ResultSet.class);
    when(rs.getString(1)).thenReturn("lot");
    when(rs.getLong(2)).thenReturn(1L);
    when(rs.getString(3)).thenReturn(hash("v"));
    when(rs.getInt(4)).thenReturn(240);
    when(sql.query(any(RowMapper.class))).thenAnswer(call->{
      var mapped=mock(JdbcClient.MappedQuerySpec.class);
      Object generation=call.<RowMapper<?>>getArgument(0).mapRow(rs,0);
      when(mapped.list()).thenReturn(List.of(generation));
      return mapped;
    });
    var results=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(results);
    var rows=new ArrayList<Map<String,Object>>();
    for(int i=0;i<240;i++)rows.add(Map.of("urban_object_id",new UUID(i-120L,0),
        "current_revision_id",UUID.randomUUID(),"canonical_type","urn:t","_policy_source","s","_policy_job","j",
        "lot_body","""
          {"properties":{"a":1,"b":"secret","c":{"geoJson":{"type":"Point","coordinates":[1,2]}}},
           "columnAccess":{"inputs":{"a":[],"b":[],"c":[]},"labels":{"a":"OPEN","b":"RESTRICTED","c":"OPEN"}}}
          """));
    rows.sort(Comparator.comparing(row->row.get("urban_object_id").toString()));
    when(results.listOfRows()).thenReturn(rows);
    var lots=new LotServing(db);
    var body=selector();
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
    assertThatThrownBy(()->lots.published(body,reader)).hasMessageContaining("PUBLISHED_DATA_CHANGED");
  }
}
