package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static it.comune.trieste.ouf.udp.LotReferencesTest.*;
import static it.comune.trieste.ouf.udp.RelatedSearchService.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

class LotReferencesServingTest {
  @Test void ownerExpiryOnEitherProofReloadInvalidatesTheWholePage(){
    for(String limit:List.of("max_a","max_da")){
      var spec=LotReferencesIndexTest.spec();
      var rule=(com.fasterxml.jackson.databind.node.ObjectNode)spec.get("rule");
      rule.remove("max_a");
      rule.put(limit,1);
      var db=mock(JdbcClient.class);
      var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
      when(db.sql(anyString())).thenReturn(sql);
      JdbcClient.MappedQuerySpec<String> strings=mock();
      when(sql.query(String.class)).thenReturn(strings);
      when(strings.single()).thenReturn("a","b");
      when(strings.list()).thenReturn(List.of(spec.toString()));
      var lots=spy(new LotServing(db));
      var auth=mock(ServingAuthorizationContext.class);
      Map<String,Object> origin=Map.of("visible_hash","first","urban_object_id",A.id(),"lot_body","{}");
      Map<String,Object> owner=Map.of("visible_hash","second","urban_object_id",B.id(),
          "canonical_type","T","lot_body","{}","_csv_owner",true,"status","ACTIVE");
      doReturn(List.of(owner),List.of()).when(lots).linkRows(anyString(),eq(auth),any());
      doReturn(true).when(lots).readEnd(any(),any(),anyBoolean(),any(),any(),anyString(),anyBoolean());
      var reader=spy(new LotReferenceReader(lots,auth,"urban.relationship.read"));
      doNothing().when(reader).each(any(),any(),any());
      var rows=mock(JdbcClient.ResultQuerySpec.class);
      when(sql.query()).thenReturn(rows);
      when(rows.listOfRows()).thenReturn(List.of(edge(B.id(),B.id())),List.of());
      assertThatThrownBy(()->reader.matches(origin,false,m->fail("stale edge"),m->fail("partial page")))
          .isInstanceOf(org.springframework.web.server.ResponseStatusException.class)
          .hasMessageContaining("404 NOT_FOUND").hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
      verify(lots,times(2)).linkRows(anyString(),eq(auth),any());
    }
  }

  @Test void ownerPolicyFailureCannotRevealAnObjectAlreadyExcludedByIam(){
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    var result=mock(JdbcClient.ResultQuerySpec.class);
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(result);
    var lots=new LotServing(db);
    lots.reader="fixture";
    lots.policy=mock(it.comune.trieste.ouf.authorization.LocalAuthorization.class);
    var row=CsvColumnAccessTest.row((com.fasterxml.jackson.databind.node.ObjectNode)LotContract.read("""
        {"labels":[{"labelId":"RESTRICTED"}],"properties":{"x":"value"}}
        """));
    row.put("_csv_owner",true);
    row.put("status","ACTIVE");
    when(result.listOfRows()).thenReturn(List.of(row),List.of(),List.of(row));
    var auth=new ServingAuthorizationContext("HUMAN","a","e",
        Set.of("urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","c");
    assertThat(lots.linkAnchor((UUID)row.get("urban_object_id"),auth)).isEmpty();
    assertThat(lots.linkRows("",auth,q->q)).isEmpty();
    verifyNoInteractions(lots.policy);
  }

  @Test void disabledEngineSaysSoAndDoesNotTouchTheDatabase(){
    var db=mock(JdbcClient.class);
    var env=new org.springframework.mock.env.MockEnvironment().withProperty("ouf.udp.references.enabled","false")
        .withProperty("ouf.udp.deferred-visibility.enabled","true");
    var feed=new LotReferenceFeed(db,null,env);
    feed.tick();
    verifyNoInteractions(db);
    assertThatThrownBy(()->new GovernedServingService(db,null,null).referenceState(A.id(),
        new ServingAuthorizationContext("HUMAN","a","e",Set.of("resolution.issue.read","urban.relationship.read",
            "urban.object.read","lineage.raw.read"),Set.of("OPEN"),"d","c")))
        .hasMessageContaining("UDP_LOT_REFERENCES_DISABLED");
  }

  @Test void aConfiguredActorNameCannotReplaceAHumanDecision(){
    var config=LotContract.read("""
        {"tenant":"e","lists":[{"ente":"e","elenco":"a","sourceId":"s","typeCode":"T","partitionKey":"p"}]}
        """);
    var event=LotContract.read("""
        {"e":"decidi","numero":2,"regola":"r","testo":[" a "],"chi":["e","a","00000000-0000-0000-0000-000000000001"],
          "scelta":null,"actor":"fixture","decisionRef":"00000000-0000-0000-0000-000000000002"}
        """);
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(sql);
    JdbcClient.MappedQuerySpec<Boolean> audit=mock();
    when(sql.query(Boolean.class)).thenReturn(audit);
    when(audit.single()).thenReturn(false);
    var feed=new LotReferenceFeed(db,null,new org.springframework.mock.env.MockEnvironment());
    assertThatThrownBy(()->feed.accept(config,event)).isInstanceOf(IllegalArgumentException.class);
    verify(db).sql(contains("governance_audit"));
    verify(sql,never()).update();
  }

  @Test void invalidPageDoesNotProbeTheObject(){
    var db=mock(JdbcClient.class);
    var lots=mock(LotServing.class);
    var service=new GovernedServingService(db,null,null);
    org.springframework.test.util.ReflectionTestUtils.setField(service,"lots",lots);
    var auth=new ServingAuthorizationContext("HUMAN","a","e",
        Set.of("urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","c");
    assertThatThrownBy(()->service.relationships(A.id(),101,null,auth)).hasMessage("UDP_PAGE_SIZE_OUT_OF_RANGE");
    assertThatThrownBy(()->service.relationships(A.id(),1,"!",auth)).hasMessage("UDP_CURSOR_INVALID");
    verifyNoInteractions(lots,db);
  }

  @Test void anAuthorizedRetirementHasNoEdgesAndAnUnauthorizedOneLooksAbsent(){
    var lots=spy(new LotServing(null));
    var auth=mock(ServingAuthorizationContext.class);
    var row=CsvColumnAccessTest.row(LotContract.JSON.createObjectNode().putObject("properties"));
    row.put("status","RETIRED");
    doReturn(true,false).when(lots).permits(eq(row),eq(auth),eq("urban.object.read"),eq("object"),any(),anyMap());
    assertThat(lots.relationships(row,true,null,1,auth)).isEqualTo(new GovernedServingService.Page<>(List.of(),null));
    assertThatThrownBy(()->lots.relationships(row,true,null,1,auth)).hasMessageContaining("404 NOT_FOUND").hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
  }

  @Test void filteredStoredRelationshipsStopAtThePageBoundary(){
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    var result=mock(JdbcClient.ResultQuerySpec.class);
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(result);
    var auth=mock(ServingAuthorizationContext.class);
    when(auth.permits(anyString(),anyString(),any(),anyString(),anyMap()))
        .thenAnswer(c->!B.id().equals(c.getArgument(2)));
    when(auth.allowedDataLabels()).thenReturn(Set.of("OPEN"));
    var service=new GovernedServingService(db,null,null);
    Map<String,Object> row=Map.of("canonical_type","T","urban_object_id",A.id());
    var hidden=edge(B.id(),B.id());
    var shown=edge(C.id(),C.id());
    when(result.listOfRows()).thenReturn(List.of(row),List.of(shown),
        List.of(row),List.of(hidden,shown),List.of(row),List.of(hidden),
        List.of(row),List.of(shown,hidden),List.of(row),List.of(hidden,shown));
    var page=service.relationships(A.id(),1,null,auth);
    assertThat(page.items()).hasSize(1);
    assertThat(page.partial()).isFalse();
    var empty=service.relationships(A.id(),1,null,auth);
    assertThat(empty.items()).isEmpty();
    assertThat(empty.partial()).isTrue();
    assertThat(empty.nextCursor()).isNotBlank();
    assertThat(service.relationships(A.id(),1,null,auth))
        .isEqualTo(new GovernedServingService.Page<>(List.of(),null,true));
    var sentinel=service.relationships(A.id(),1,null,auth);
    assertThat(sentinel.items()).isEqualTo(page.items());
    assertThat(sentinel.nextCursor()).isNotNull();
    assertThat(sentinel.partial()).isFalse();
    assertThat(service.relationships(A.id(),2,null,auth))
        .isEqualTo(new GovernedServingService.Page<>(page.items(),null,true));
    when(result.listOfRows()).thenReturn(List.of(row),List.of(shown));
    assertThatThrownBy(()->service.relationships(A.id(),1,empty.nextCursor(),"INBOUND",auth))
        .hasMessageContaining("CURSOR_INVALID");
    assertThat(service.relationships(A.id(),1,empty.nextCursor(),auth)).isEqualTo(page);
    verify(sql).param("a",B.id(),java.sql.Types.OTHER);
  }

  @Test void hiddenComputedRowsDoNotUseUpAPageOrCreateASentinel(){
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    var result=mock(JdbcClient.ResultQuerySpec.class);
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(result);
    when(result.listOfRows()).thenReturn(List.of());
    var lots=spy(new LotServing(db));
    var auth=mock(ServingAuthorizationContext.class);
    Map<String,Object> row=Map.of("canonical_type","T","urban_object_id",A.id(),"lot_body","{}","status","ACTIVE");
    doReturn(true).when(lots).readableAnchor(row,auth);
    doReturn(true).when(lots).live(row,auth);
    var data=new Memory();
    var visible=obj("b",3);
    data.put(A,fields("2;3",null));
    data.put(visible,fields(null,"3"));
    try(var readers=mockConstruction(LotReferenceReader.class,(reader,context)->{
      doAnswer(call->{
        java.util.function.Consumer<LotReferenceReader.Match> take=call.getArgument(2);
        var graph=LotReferences.around(A,List.of(new LotReferences.Plan(R,K)),data);
        for(var e:graph.certain())
          take.accept(new LotReferenceReader.Match(e.id(),A.id(),"p","q",e.target().id(),"T"));
        return null;
      }).when(reader).matches(eq(row),eq(false),any(),any());
    })){
      var page=lots.relationships(row,false,null,1,auth);
      assertThat(page.items()).hasSize(1);
      assertThat(page.nextCursor()).isNull();
      assertThat(page.partial()).isFalse();
      data.put(B,fields(null,"2"));
      assertThat(lots.relationships(row,false,null,1,auth).nextCursor()).isNotNull();
      data.hidden.add(B);
      assertThat(lots.relationships(row,false,null,1,auth)).isEqualTo(page);
      data.rows.remove(visible);
      assertThat(lots.relationships(row,false,null,1,auth)).isEqualTo(new GovernedServingService.Page<>(List.of(),null));

      // The same denial on a stored edge must be reported, even with the engine active.
      Map<String,Object> target=Map.of("urban_object_id",B.id(),"canonical_type","T","status","ACTIVE","lot_body","{}");
      doReturn(false).when(lots).readEnd(eq(row),any(),eq(false),anyMap(),eq(auth),anyString(),eq(false));
      when(result.listOfRows()).thenReturn(List.of(edge(B.id(),B.id())),List.of(target));
      assertThat(lots.relationships(row,false,null,1,auth)).isEqualTo(new GovernedServingService.Page<>(List.of(),null,true));
    }
  }

  private static Map<String,Object> edge(UUID id,UUID target){
    return Map.of("relationship_id",id,"source_object_id",A.id(),"target_object_id",target,
        "relation_iri","p","access_label","OPEN","_policy_source","s","_policy_job","j");
  }

  @Test void accessToAVisibleObjectDoesNotOpenARestrictedKeyOrAnotherRequiredInput(){
    var lots=spy(new LotServing(null));
    lots.linksChoice=true;
    var auth=new ServingAuthorizationContext("HUMAN","a","e",
        Set.of("urban.object.related_search","urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","c");
    var body=LotContract.read("""
        {"properties":{"x":"value","z":"value"},
         "columnAccess":{"labels":{"x":"OPEN","z":"RESTRICTED"},"inputs":{"x":[],"z":[]},
          "relations":{"p":{"label":"OPEN","source":["z"],"target":["x"]}}}}
        """);
    Map<String,Object> row=Map.of("canonical_type","T","urban_object_id",A.id(),"_policy_source","a",
        "_policy_job","b","current_revision_id",A.id(),"lot_body",body.toString());
    doReturn(true).when(lots).live(row,auth);
    var edge=new LotReferenceReader.Match(R.edge(A,B).id(),A.id(),"p","q",B.id(),"T").view(false);
    assertThat(lots.readEnd(row,body,false,edge,auth,"urban.relationship.read",true)).isFalse();
    var relations=(com.fasterxml.jackson.databind.node.ObjectNode)body.at("/columnAccess/relations");
    ((com.fasterxml.jackson.databind.node.ObjectNode)relations.get("p")).putArray("source").add("x");
    assertThat(lots.readEnd(row,body,false,edge,auth,"urban.object.related_search",true)).isTrue();
    relations.remove("p");
    assertThat(lots.readEnd(row,body,false,edge,auth,"urban.object.related_search",true)).isFalse();
    doReturn(false).when(lots).live(row,auth);
    assertThat(lots.readEnd(row,body,false,edge,auth,"urban.relationship.read",true)).isFalse();
  }

  @Test void typedSearchAndObjectPagesUseTheSameReadableMatches(){
    var db=mock(JdbcClient.class,RETURNS_DEEP_STUBS);
    var budgets=mock(QueryBudgetStore.class);
    var search=new RelatedSearchService(db,budgets);
    var lots=spy(new LotServing(db));
    search.lots=lots;
    var auth=new ServingAuthorizationContext("HUMAN","a","e",
        Set.of("urban.object.related_search","urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","c");
    var match=new LotReferenceReader.Match(R.edge(A,B).id(),A.id(),"p","q",B.id(),"T");
    for(var direction:Direction.values()){
      boolean inbound=direction==Direction.INBOUND;
      var id=inbound?B.id():A.id();
      var request=new Request(id,"T",inbound?"q":"p",direction,List.of("T"),1);
      Map<String,Object> row=Map.of("canonical_type","T","urban_object_id",id,"status","ACTIVE");
      doReturn(Optional.of(row)).when(lots).linkAnchor(id,auth);
      doReturn(true).when(lots).readableAnchor(row,auth);
      doReturn(new LotServing.LinkPage(List.of(match),false,false)).when(lots).links(eq(row),eq(inbound),isNull(),eq(1),eq(auth),any());
      var result=search.search(request,auth);
      assertThat(result.hits()).containsExactly(new Hit(match.id(),match.other(inbound),"T"));
      assertThat(result.truncated()).isFalse();
      assertThat(result.partial()).isFalse();
      var page=lots.relationships(row,inbound,null,1,auth);
      assertThat(page.items()).containsExactly(match.view(inbound));
      assertThat(page.nextCursor()).isNull();
    }
    verify(budgets,times(2)).consume(auth,"GRAPH",1,1,1,192L,2000);
  }
}
