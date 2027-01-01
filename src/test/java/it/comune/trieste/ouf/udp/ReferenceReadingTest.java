package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotReferencesTest.*;
import static it.comune.trieste.ouf.udp.RelatedSearchService.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;

class ReferenceReadingTest {
  private final JdbcClient db=mock(JdbcClient.class);
  private final JdbcClient.StatementSpec sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
  private final JdbcClient.ResultQuerySpec result=mock();
  private final LotServing lots=spy(new LotServing(db));
  private final ServingAuthorizationContext viewer=new ServingAuthorizationContext("HUMAN","a","e",
      Set.of("urban.object.related_search","urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","c");

  ReferenceReadingTest(){
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(result);
    lots.linksChoice=true;
    doReturn(true).when(lots).live(any(),any());
  }

  private Map<String,Object> row(UUID id,String generation,String type,String field,String relation,boolean mapped){
    var body=LotContract.JSON.createObjectNode();
    body.putObject("properties").put(field,"x");
    var access=body.putObject("columnAccess");
    access.putObject("labels").put(field,"OPEN");
    access.putObject("inputs").putArray(field);
    if(mapped){
      var link=access.putObject("relations").putObject(relation).put("label","OPEN");
      link.putArray("source").add(field);
      link.putArray("target").add(field);
    }
    return Map.of("urban_object_id",id,"visible_hash",generation,"canonical_type",type,"status","ACTIVE",
        "lot_body",body.toString(),"_policy_source",generation,"_policy_job","job","current_revision_id",id);
  }

  private boolean permitted(String visibility,boolean mapped,ServingAuthorizationContext auth) throws Exception {
    var spec=ReferenceIngressTest.translated();
    spec.withObject("/binding/spec").put("visibility",visibility);
    var plan=LotReferenceIndex.parse(spec).plan();
    var rule=plan.rule();
    var origin=row(A.id(),"h1",spec.get("sourceType").asText(),rule.columns().getFirst(),rule.relation(),mapped);
    var target=row(B.id(),"h2",plan.key().type(),plan.key().fields().getFirst(),rule.relation(),mapped);
    JdbcClient.MappedQuerySpec<String> strings=mock();
    when(sql.query(String.class)).thenReturn(strings);
    when(strings.single()).thenReturn("a");
    when(strings.list()).thenReturn(List.of(spec.toString()));
    try(var rules=mockStatic(ReferenceRules.class)){
      rules.when(()->ReferenceRules.current(eq(db),any())).thenReturn(true);
      rules.when(()->ReferenceRules.decisionCompatibility(any())).thenReturn("compatible");
      var reader=spy(new LotReferenceReader(lots,auth,"urban.object.related_search"));
      doNothing().when(reader).each(any(),any(),any());
      doNothing().when(reader).materialized(any(),any());
      reader.inspect(origin);
      @SuppressWarnings("unchecked")
      var rows=(Map<LotReferences.Obj,Map<String,Object>>)org.springframework.test.util.ReflectionTestUtils.getField(reader,"rows");
      rows.put(B,target);
      return reader.permitted(plan,A,B);
    }
  }

  @Test void restrictedOverridesOpenMappings() throws Exception {
    assertFalse(permitted("RESTRICTED",true,viewer));
  }

  @Test void governedEndpointsEnforceEachRelationshipGrantAndRejectUnknownVisibility() throws Exception {
    var authorized=spy(new ServingAuthorizationContext("HUMAN","a","e",viewer.capabilities(),
        Set.of("OPEN","RESTRICTED"),"d","c"));
    assertTrue(permitted("RESTRICTED",true,authorized));
    assertFalse(permitted("UNKNOWN",true,authorized));
    assertFalse(permitted(null,true,authorized));
    for(var side:List.of("h1","h2")){
      var denied=spy(new ServingAuthorizationContext("HUMAN","a","e",viewer.capabilities(),
          Set.of("OPEN","RESTRICTED"),"d","c"));
      doReturn(false).when(denied).permits(eq("urban.object.related_search"),eq("relationship"),any(),
          eq("RESTRICTED"),argThat(scope->side.equals(scope.get("sourceRef"))));
      assertFalse(permitted("RESTRICTED",true,denied));
      assertTrue(permitted("FOLLOW_COLUMNS",true,denied));
    }
  }

  @Test void followColumnsRequiresBothSidesEvenWithNoPriorMapping() throws Exception {
    assertTrue(permitted("FOLLOW_COLUMNS",false,viewer));
    for(var id:List.of(A.id(),B.id())){
      var denied=spy(viewer);
      doReturn(false).when(denied).permits(anyString(),eq("object"),eq(id),anyString(),anyMap());
      assertFalse(permitted("FOLLOW_COLUMNS",false,denied));
    }
  }

  @Test void nextPageSurvivesOnlyProvenDecisions() throws Exception {
    var spec=ReferenceIngressTest.translated();
    var first=new ReferenceDoubts.Group(ReferenceIngressTest.doubt(spec,A.id(),"\"x\"",List.of(B,C),0));
    var second=new ReferenceDoubts.Group(ReferenceIngressTest.doubt(spec,B.id(),"\"y\"",List.of(B,C),0));
    var doubts=spy(new ReferenceDoubts(db,lots,null,viewer));
    var list=UUID.randomUUID();
    var query=LotContract.JSON.createObjectNode().put("listId",list.toString()).put("page",2);
    JdbcClient.MappedQuerySpec<OffsetDateTime> expiry=mock();
    when(sql.query(OffsetDateTime.class)).thenReturn(expiry);
    when(expiry.optional()).thenReturn(Optional.of(OffsetDateTime.now().plusMinutes(10)));
    var decided=new HashMap<String,Object>();
    decided.put("group_hash",first.digest());
    decided.put("page",1);
    decided.put("resolved",true);
    decided.put("complete",true);
    when(result.listOfRows()).thenReturn(List.of(decided,Map.of("group_hash",second.digest(),"page",2,
        "item",second.item().toString(),"resolved",false,"complete",true)));
    doReturn(Map.of(second.digest(),second)).when(doubts).current();
    doReturn(Map.of(first.digest(),first)).when(doubts).beforeDecisions(list);
    var page=doubts.readPage(query);
    assertEquals(second.digest(),page.at("/items/0/groupHash").asText());
    assertEquals(0,page.get("arrivedLater").asInt());
    var conflict=new ReferenceDoubts.Group(ReferenceIngressTest.doubt(spec,A.id(),"\"x\"",List.of(C),1));
    doReturn(Map.of(second.digest(),second,conflict.digest(),conflict)).when(doubts).current();
    assertEquals(409,assertThrows(ReferenceWire.Error.class,()->doubts.readPage(query)).status);
    doReturn(Map.of(second.digest(),second)).when(doubts).current();
    first.complete=false;
    assertEquals(409,assertThrows(ReferenceWire.Error.class,()->doubts.readPage(query)).status);
    first.complete=true;
    doReturn(Map.of()).when(doubts).beforeDecisions(list);
    assertEquals(409,assertThrows(ReferenceWire.Error.class,()->doubts.readPage(query)).status);
    doReturn(Map.of(first.digest(),first)).when(doubts).beforeDecisions(list);
    decided.put("resolved",false);
    assertEquals(409,assertThrows(ReferenceWire.Error.class,()->doubts.readPage(query)).status);
  }

  private final List<LotReferenceReader.Match> computed=new ArrayList<>();
  private final Request request=new Request(A.id(),"T","p",Direction.OUTBOUND,List.of("T"),20);
  private final RelatedSearchService service=new RelatedSearchService(db,mock(QueryBudgetStore.class));

  private final List<List<String>> dependencies=new ArrayList<>();
  private final List<String> storedVersions=new ArrayList<>();

  private AutoCloseable search(){
    var anchor=row(A.id(),"h1","T","key","p",true);
    service.lots=lots;
    JdbcClient.MappedQuerySpec<String> generations=mock();
    when(sql.query(String.class)).thenReturn(generations);
    when(generations.list()).thenReturn(storedVersions);
    doReturn(Optional.of(anchor)).when(lots).linkAnchor(A.id(),viewer);
    for(int i=1;i<=21;i++)computed.add(new LotReferenceReader.Match(new UUID(0,100-i),A.id(),"p","q",new UUID(0,i),"T"));
    return mockConstruction(LotReferenceReader.class,(reader,context)->{
      when(reader.dependencies("p",false)).thenReturn(dependencies);
      doAnswer(call->{
        Consumer<LotReferenceReader.Match> take=call.getArgument(2);
        computed.forEach(take);
        return null;
      }).when(reader).matches(eq(anchor),eq(false),any(),any());
    });
  }

  @Test void twentyOneMatchesResumeInObjectOrder() throws Exception {
    try(var ignored=search()){
      var first=service.search(request,viewer);
      assertTrue(first.truncated());
      assertNotNull(first.nextCursor());
      assertTrue(first.partial());
      var second=service.search(request,viewer,first.nextCursor());
      assertEquals(List.of(new Hit(new UUID(0,79),new UUID(0,21),"T")),second.hits());
      assertNull(second.nextCursor());
    }
  }

  @Test void aTemporaryReadFailureDoesNotConsumeOrInvalidateThePosition() throws Exception {
    try(var ignored=search()){
      var first=service.search(request,viewer);
      var expected=service.search(request,viewer,first.nextCursor());
      when(result.listOfRows()).thenThrow(new org.springframework.dao.QueryTimeoutException("temporary")).thenReturn(List.of());
      assertThrows(org.springframework.dao.QueryTimeoutException.class,()->service.search(request,viewer,first.nextCursor()));
      assertEquals(expected,service.search(request,viewer,first.nextCursor()));
    }
  }

  @Test void sameHitsStillNeedTheSamePlanAndGenerations() throws Exception {
    try(var ignored=search()){
      dependencies.add(List.of("plan-1","h1","h2"));
      var first=service.search(request,viewer);
      assertEquals(first,service.search(request,viewer));
      for(var changed:List.of(List.of("plan-1","h1","h3"),List.of("plan-2","h1","h2"))){
        dependencies.set(0,changed);
        assertThrows(PageCursor.Invalid.class,()->service.search(request,viewer,first.nextCursor()));
      }
      dependencies.set(0,List.of("plan-1","h1","h2"));
      storedVersions.add("new-generation");
      assertThrows(PageCursor.Invalid.class,()->service.search(request,viewer,first.nextCursor()));
      storedVersions.clear();
      assertEquals(1,service.search(request,viewer,first.nextCursor()).hits().size());
      var old=PageCursor.LOCAL.encode(PageCursor.scope(viewer,"lot-related-v2",service.translate(request),"h1"),A.id());
      assertThrows(PageCursor.Invalid.class,()->service.search(request,viewer,old));
    }
  }

  @Test void readerBindsBothDirectionsToTheActiveDocumentAndBothGenerations(){
    var spec=LotReferencesIndexTest.spec();
    var reader=spy(new LotReferenceReader(lots,viewer,"urban.object.related_search"));
    JdbcClient.MappedQuerySpec<String> strings=mock();
    when(sql.query(String.class)).thenReturn(strings);
    when(strings.single()).thenReturn("a");
    when(strings.list()).thenReturn(List.of(spec.toString()));
    doNothing().when(reader).each(any(),any(),any());
    doNothing().when(reader).materialized(any(),any());
    reader.inspect(row(A.id(),"h1","T","key","p",true));
    @SuppressWarnings("unchecked")
    var generations=(Map<String,String>)org.springframework.test.util.ReflectionTestUtils.getField(reader,"versions");
    generations.putAll(Map.of("a","h1","b","h2"));
    var expected=List.of(List.of(LotContract.hash(spec),"h1","h2"));
    assertEquals(expected,reader.dependencies("p",false));
    assertEquals(expected,reader.dependencies("q",true));
    assertTrue(reader.dependencies("unrelated",false).isEmpty());
    generations.put("b","h3");
    assertNotEquals(expected,reader.dependencies("q",true));
  }

  @Test void timeStopResumesAfterTheInspectedPrefixWithoutSkippingComputedMatches() throws Exception {
    try(var ignored=search();var windows=mockStatic(AuthorizedPage.Window.class)){
      var window=mock(AuthorizedPage.Window.class);
      windows.when(AuthorizedPage.Window::start).thenReturn(window);
      when(window.count(anyInt())).thenReturn(1,0,64);
      var edge=Map.<String,Object>of("relationship_id",new UUID(0,1),"source_object_id",A.id(),
          "target_object_id",B.id(),"relation_iri","p","canonical_type","T");
      when(result.listOfRows()).thenReturn(List.of(edge,edge),List.of());
      var first=service.search(request,viewer);
      assertTrue(first.partial());
      assertFalse(first.truncated());
      assertEquals(List.of(new Hit(new UUID(0,99),A.id(),"T")),first.hits());
      var rest=service.search(request,viewer,first.nextCursor());
      assertEquals(20,rest.hits().size());
      assertEquals(B.id(),rest.hits().getFirst().urbanObjectId());
      assertNull(rest.nextCursor());
    }
  }

  @Test void changedProjectionInvalidatesAnExistingTimeStop() throws Exception {
    try(var ignored=search();var windows=mockStatic(AuthorizedPage.Window.class)){
      var window=mock(AuthorizedPage.Window.class);
      windows.when(AuthorizedPage.Window::start).thenReturn(window);
      when(window.count(anyInt())).thenReturn(1,0,64);
      var edge=Map.<String,Object>of("relationship_id",new UUID(0,1),"source_object_id",A.id(),
          "target_object_id",B.id(),"relation_iri","p","canonical_type","T");
      when(result.listOfRows()).thenReturn(List.of(edge,edge),List.of());
      var first=service.search(request,viewer);
      assertNotNull(first.nextCursor());
      computed.removeLast();
      assertThrows(PageCursor.Invalid.class,()->service.search(request,viewer,first.nextCursor()));
    }
  }
}
