package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static it.comune.trieste.ouf.udp.LotReferencesTest.*;
import static it.comune.trieste.ouf.udp.RelatedSearchService.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

class LotReferencesServingTest {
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
      doReturn(Optional.of(row)).when(lots).current(id,auth);
      doReturn(true).when(lots).readableAnchor(row,auth);
      doReturn(List.of(match)).when(lots).links(eq(row),eq(inbound),isNull(),eq(1),eq(auth),any());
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
