package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.util.ReflectionTestUtils;

class SearchProjectionTest {
  private final JdbcClient db=mock(JdbcClient.class);
  private final LotServing lots=spy(new LotServing(db));
  private final AcquisitionEvidenceService acquisition=mock(AcquisitionEvidenceService.class);
  private final GovernedServingService service=new GovernedServingService(db,LotContract.JSON,acquisition);
  private final JdbcClient.ResultQuerySpec result=mock(JdbcClient.ResultQuerySpec.class);
  private final ServingAuthorizationContext reader=new ServingAuthorizationContext("HUMAN","a","e",
      Set.of("urban.object.search","urban.geometry.read"),Set.of("OPEN"),"d","c");

  SearchProjectionTest(){
    var query=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(query);
    when(query.query()).thenReturn(result);
    ReflectionTestUtils.setField(service,"lots",lots);
    service.concepts=mock(ConceptLabels.class);
    doReturn(true).when(lots).live(any(),any());
  }

  @Test void decimalPointSurvivesSearchOnlyForGeometryReaders(){
    Map<String,Object> row=Map.of("urban_object_id",UUID.randomUUID(),"current_revision_id",UUID.randomUUID(),
        "canonical_type","T","revision",1,"_policy_source","s","_policy_job","j","lot_body","""
          {"labels":[{"labelId":"OPEN"}],"properties":{"g":{"geoJson":{"type":"Point","coordinates":[1.25,2.5]}}},
           "datatypes":{"g":"geometry"}}
          """);
    doReturn(List.of(row)).when(lots).search(eq("T"),isNull(),anyInt(),isNull(),any());
    var allowed=service.search("T",2,null,reader).items().getFirst();
    assertThat(LotContract.JSON.valueToTree(allowed).at("/properties/g/geoJson/coordinates").toString()).isEqualTo("[1.25,2.5]");
    var limited=new ServingAuthorizationContext("HUMAN","b","e",Set.of("urban.object.search"),Set.of("OPEN"),"d","c");
    assertThat(service.search("T",2,null,limited).items().getFirst().get("properties")).isEqualTo(Map.of());
  }

  @Test void emptyAndEntirelyDeniedPagesKeepTheirOutcomeWithLabels() throws Exception {
    var api=new ServingApi(service);
    ReflectionTestUtils.setField(api,"deferred",true);
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(api).build();
    doReturn(List.of()).when(lots).search(any(),any(),anyInt(),any(),any());
    var denied=new ServingAuthorizationContext("HUMAN","b","e",Set.of("urban.object.search"),Set.of(),"d","c");
    when(acquisition.pollAfterSeconds("T",null,denied)).thenReturn(null);
    for(boolean filtered:List.of(false,true)){
      if(filtered)when(result.listOfRows()).thenReturn(List.of(Map.of("urban_object_id",UUID.randomUUID(),"canonical_type","T")));
      try(var identity=mockStatic(ServingApi.class)){
        identity.when(()->ServingApi.context(any())).thenReturn(denied);
        var response=mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
            .get("/api/udp/v1/objects").param("type","T").param("pageSize","2")).andReturn().getResponse();
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(LotContract.JSON.readTree(response.getContentAsByteArray()).get("items")).isEmpty();
      }
      for(boolean chat:List.of(false,true)){
        var page=chat?service.chatSearch("T",2,null,null,denied):service.search("T",2,null,denied);
        assertThat(page.items()).isEmpty();
        assertThat(page.nextCursor()).isNull();
        assertThat(page.outcome()).isEqualTo(SearchOutcome.NO_OBJECTS);
      }
    }
    when(acquisition.pollAfterSeconds("T",null,denied)).thenReturn(30);
    var pending=service.search("T",2,null,denied);
    assertThat(pending.outcome()).isEqualTo(SearchOutcome.MATERIALIZATION_PENDING);
    assertThat(pending.pollAfterSeconds()).isEqualTo(30);
  }
}
