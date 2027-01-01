package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;

class ServingPagesTest {
  final JdbcClient db=mock();
  final JdbcClient.StatementSpec sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
  final JdbcClient.ResultQuerySpec result=mock();
  final GovernedServingService service=new GovernedServingService(db,LotContract.JSON,null);
  final UUID id=new UUID(0,1);
  final Set<String> caps=Set.of("urban.object.search","urban.object.history.read","urban.relationship.read",
      "urban.object.read","urban.graph.neighbors","urban.spatial.within");
  final ServingAuthorizationContext user=reader("u","OPEN");

  ServingPagesTest(){
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(result);
  }

  ServingAuthorizationContext reader(String name,String... labels){
    return new ServingAuthorizationContext("HUMAN",name,"t",caps,Set.of(labels),"d","c");
  }

  Map<String,Object> row(int n){
    return Map.of("urban_object_id",new UUID(0,n),"canonical_type","T","revision",1);
  }

  private static AuthorizedPage.Fetch<AuthorizedPage.ReviewKey,AuthorizedPage.ReviewKey> reviews(List<UUID> ids){
    var created=java.sql.Timestamp.from(java.time.Instant.parse("2026-03-01T12:00:00.123456Z"));
    return (after,count)->ids.stream().filter(id->after==null||id.compareTo(after.id())>0).limit(count)
        .map(id->new AuthorizedPage.ReviewKey(created,id)).toList();
  }

  @Test void deniedReviewWindowDoesNotConsumeCardSlots(){
    var ids=java.util.stream.IntStream.rangeClosed(1,101).mapToObj(i->new UUID(0,i)).toList();
    for(var kind:List.of("geometry","property")){
      var result=AuthorizedPage.reviews(reviews(ids),key->{
        if(!key.equals(ids.getLast()))throw LotServing.invisible();
        return Map.of("objectId",id,"propertyIri","p");
      },kind,user,PageCursor.LOCAL,null).items();
      assertThat(result).extracting("id").containsExactly(ids.getLast());
    }
  }

  @Test void csvApplicationReadsByFilePositionEvenAcrossEmptyGroups(){
    var comparison=mock(CsvComparison.class);
    var asset=LotContract.read("""
        {"rows":10001,"version":{"comparisonRef":"00000000-0000-0000-0000-000000000001",
          "identityPlan":{"groups":[{"group":"r","roleRef":"root"}],"nodes":[]},
          "confirmedCounts":{"new":1,"recognized":0,"heldRows":0}}}
        """);
    var bundle=LotContract.read("{\"include\":[],\"scope\":{}}");
    var event=LotContract.JSON.createObjectNode().put("represented",1);
    var positions=new ArrayList<Integer>();
    when(comparison.resolve(eq(id),eq("candidate"),anyInt(),anyInt(),any(),eq(true))).thenAnswer(call->{
      int first=call.getArgument(2);
      positions.add(first);
      assertThat(call.<Integer>getArgument(3)).isEqualTo(Math.min(1000,10001-first));
      return List.of();
    });
    new CsvApplication(comparison,db,asset,"candidate",bundle,event);
    assertThat(positions).containsExactly(0,1000,2000,3000,4000,5000,6000,7000,8000,9000,10000);
    event.put("represented",2);
    assertThatThrownBy(()->new CsvApplication(comparison,db,asset,"candidate",bundle,event)).hasMessage("CSV_COUNTS");
    assertThat(positions).hasSize(11);
  }

  @Test void lotRelationshipCursorCrossesTheUnsignedBoundaryAndChecksTodaysGrant(){
    var lots=spy(new LotServing(db));
    org.springframework.test.util.ReflectionTestUtils.setField(service,"lots",lots);
    Map<String,Object> origin=Map.of("urban_object_id",id,"lot_body","{}","canonical_type","T","status","ACTIVE");
    doReturn(Optional.of(origin)).when(lots).linkAnchor(eq(id),any());
    doReturn(true).when(lots).readableAnchor(origin,user);
    doReturn(true).when(lots).live(origin,user);
    var hidden=new LotReferenceReader.Match(new UUID(Long.MAX_VALUE,-1),id,"p","q",new UUID(0,3),"T");
    var shown=new LotReferenceReader.Match(new UUID(Long.MIN_VALUE,0),id,"p","q",new UUID(0,4),"T");
    try(var readers=mockConstruction(LotReferenceReader.class,(reader,context)->{
      doAnswer(call->{
        call.<java.util.function.Consumer<LotReferenceReader.Match>>getArgument(2).accept(shown);
        call.<java.util.function.Consumer<LotReferenceReader.Match>>getArgument(3).accept(hidden);
        return null;
      }).when(reader).matches(eq(origin),eq(false),any(),any());
    })){
      var first=service.relationships(id,1,null,user);
      assertThat(first.items()).containsExactly(shown.view(false));
      assertThat(first.nextCursor()).isNull();
      assertThat(first.partial()).isFalse();
      doReturn(false).when(lots).readableAnchor(origin,user);
      assertThatThrownBy(()->service.relationships(id,1,null,user)).hasMessageContaining("404");
    }
  }

  @Test void typedLotPauseMergesByObjectEvenWhenRelationshipOrderIsReversed(){
    var lots=spy(new LotServing(db));
    var search=new RelatedSearchService(db,mock());
    search.lots=lots;
    var auth=new ServingAuthorizationContext("HUMAN","a","t",Set.of("urban.object.related_search"),Set.of("OPEN"),"d","c");
    Map<String,Object> origin=Map.of("urban_object_id",id,"lot_body","{}","canonical_type","T","status","ACTIVE");
    doReturn(Optional.of(origin)).when(lots).linkAnchor(id,auth);
    doReturn(true).when(lots).readableAnchor(origin,auth);
    doReturn(true).when(lots).live(origin,auth);
    JdbcClient.MappedQuerySpec<String> generations=mock();
    when(sql.query(String.class)).thenReturn(generations);
    doReturn(List.of()).when(lots).linkRows(anyString(),eq(auth),any());
    var hidden=java.util.stream.IntStream.rangeClosed(1,65).mapToObj(i->Map.<String,Object>of(
        "relationship_id",new UUID(0,100+i),"relation_iri","p","target_object_id",new UUID(0,2),
        "source_object_id",id,"canonical_type","T")).toList();
    when(result.listOfRows()).thenReturn(hidden,List.of());
    var request=new RelatedSearchService.Request(id,"T","p",RelatedSearchService.Direction.OUTBOUND,List.of("T"),1);
    try(var windows=oneBlockPerRequest();
        var readers=mockConstruction(LotReferenceReader.class,(reader,context)->{
          doAnswer(call->{
            var take=call.<java.util.function.Consumer<LotReferenceReader.Match>>getArgument(2);
            take.accept(new LotReferenceReader.Match(new UUID(0,90),id,"p","q",new UUID(0,2),"T"));
            take.accept(new LotReferenceReader.Match(new UUID(0,5),id,"p","q",new UUID(0,3),"T"));
            return null;
          }).when(reader).matches(eq(origin),eq(false),any(),any());
        })){
      var first=search.search(request,auth);
      assertThat(first.partial()).isTrue();
      assertThat(first.hits()).extracting("relationshipId").containsExactly(new UUID(0,90));
      assertThat(first.nextCursor()).isNotBlank().doesNotContain(new UUID(0,164).toString());
      var end=search.search(request,auth,first.nextCursor());
      verify(sql).param("object",new UUID(0,2),java.sql.Types.OTHER);
      verify(sql).param("edge",new UUID(0,164),java.sql.Types.OTHER);
      assertThat(end.hits()).extracting("relationshipId").containsExactly(new UUID(0,5));
      assertThat(end.partial()).isFalse();
      assertThat(end.nextCursor()).isNull();
    }
  }

  @Test void cannotSwitchActorQueryOrReuseAnArbitraryPosition(){
    when(result.listOfRows()).thenReturn(List.of(row(1),row(2)));
    var page=service.search("T",1,null,user);
    var token=page.nextCursor();
    assertThat(token).isNotBlank();
    assertThatThrownBy(()->service.search("T",1,token,reader("other","OPEN"))).hasMessageContaining("CURSOR_INVALID");
    assertThatThrownBy(()->service.search("U",1,token,user)).hasMessageContaining("CURSOR_INVALID");
    assertThatThrownBy(()->service.search("T",1,token,"pub",user)).hasMessageContaining("CURSOR_INVALID");
    assertThatThrownBy(()->service.search("T",1,token+"A",user)).hasMessageContaining("CURSOR_INVALID");
    assertThatThrownBy(()->service.search("T",1,Base64.getUrlEncoder().encodeToString(id.toString().getBytes()),user))
        .hasMessageContaining("CURSOR_INVALID");
    when(result.listOfRows()).thenReturn(List.of(row(2)));
    assertThat(service.search("T",1,token,reader("u")).items()).isEmpty();
  }

  @Test void lineageKeepsItsArrayAndSignalsWhenTheBoundCutsOffResults() throws Exception {
    var auth=spy(new ServingAuthorizationContext("HUMAN","a","t",Set.of("lineage.object.read"),Set.of("OPEN"),"d","c"));
    doReturn(false).when(auth).permits(eq("lineage.object.read"),eq("object"),eq(id),eq("OPEN"),
        eq(Map.of("propertyIri","p","sourceRef","private")));
    Map<String,Object> entry=Map.of("access_label","OPEN","source_id","s","property_iri","p","provenance","{}");
    var mixed=new ArrayList<>(Collections.nCopies(200,entry));
    mixed.add(Map.of("access_label","OPEN","source_id","private","property_iri","p","provenance","{}"));
    when(result.listOfRows()).thenReturn(List.of(row(1)),Collections.nCopies(201,entry),
        List.of(row(1)),mixed,List.of(row(1)),Collections.nCopies(200,entry));
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(new ServingApi(service)).build();
    try(var identity=mockStatic(ServingApi.class)){
      identity.when(()->ServingApi.context(any())).thenReturn(auth);
      String expected=null;
      for(boolean more:List.of(true,false,false)){
        var response=mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
            .get("/api/udp/v1/objects/{id}/lineage",id)).andReturn().getResponse();
        assertThat(response.getStatus()).isEqualTo(200);
        if(expected==null)expected=response.getContentAsString();
        assertThat(response.getContentAsString()).isEqualTo(expected);
        assertThat(response.getHeader("X-OUF-Truncated")).isEqualTo(String.valueOf(more));
        assertThat(LotContract.JSON.readTree(response.getContentAsByteArray())).hasSize(200);
      }
    }
  }

  @Test void cursorDependsOnlyOnTheLastReturnedRelationship(){
    var first=Map.<String,Object>of("relationship_id",new UUID(0,2),"target_object_id",new UUID(1,2),
        "source_object_id",id,"_opposite_type","T","relation_iri","r","access_label","OPEN");
    var second=new HashMap<>(first);
    second.put("relationship_id",new UUID(0,4));
    var privateEdge=new HashMap<>(first);
    privateEdge.put("relationship_id",new UUID(0,3));
    privateEdge.put("access_label","RESTRICTED");
    when(result.listOfRows()).thenReturn(List.of(row(1)),List.of(first,second),List.of(row(1)),List.of(first,privateEdge,second));
    var clean=service.relationships(id,1,null,user);
    assertThat(clean.nextCursor()).isNotBlank();
    assertThat(service.relationships(id,1,null,user)).isEqualTo(clean);
  }

  @Test void finalAuthorityCheckRunsInFreshTransactionEvenForAnEmptySearch(){
    var manager=mock(org.springframework.transaction.PlatformTransactionManager.class);
    var first=mock(org.springframework.transaction.TransactionStatus.class);
    var second=mock(org.springframework.transaction.TransactionStatus.class);
    when(manager.getTransaction(any())).thenReturn(first,second);
    var snapshots=new ServingSnapshot(new org.springframework.transaction.support.TransactionTemplate(manager));
    org.springframework.test.util.ReflectionTestUtils.setField(service,"snapshots",snapshots);
    var actor=new ServingAuthorizationContext("HUMAN","u","t",caps,Set.of("OPEN"),"d","c",null,()->{
      verify(manager).commit(first);
      throw LotServing.invisible();
    });
    assertThatThrownBy(()->service.chatSearch("T",1,null,"publication",actor)).hasMessageContaining("404");
    verify(manager).rollback(second);
  }

  @Test void acquisitionIgnoresHiddenHandoffs(){
    var owner=mock(it.comune.trieste.ouf.authorization.OwnerAuthorization.class,RETURNS_DEEP_STUBS);
    when(owner.decide(anyString(),any()).allowed()).thenReturn(true);
    when(owner.decide(anyString(),any()).permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    var auth=new ServingAuthorizationContext("HUMAN","a","t",AcquisitionEvidenceService.CAPABILITIES,
        Set.of("OPEN"),"d","c",owner);
    var scope=new AcquisitionEvidenceApi.Query("s",UUID.randomUUID(),1,null);
    var evidence=spy(new AcquisitionEvidenceService(db,"t"));
    doReturn(null).when(evidence).pollAfterSeconds(any(),any(),any());
    Map<String,Object> hidden=Map.of("handoff_id","secret","_raw_tenant","other");
    Map<String,Object> shown=Map.of("handoff_id","visible","_raw_tenant","t","_labels","[{\"labelId\":\"OPEN\"}]");
    when(result.listOfRows()).thenReturn(List.of(hidden,shown),List.of(shown));
    var page=evidence.read(scope,auth);
    assertThat(page.get("items").toString()).contains("visible").doesNotContain("secret");
    assertThat(page.get("nextHandoffId")).isNull();
    assertThat(evidence.read(scope,auth)).isEqualTo(page);
    try(var windows=oneBlockPerRequest()){
      var batch=new ArrayList<>(Collections.nCopies(100,hidden));
      batch.add(shown);
      when(result.listOfRows()).thenReturn(batch,List.of(shown));
      var paused=evidence.read(scope,auth);
      assertThat(paused).containsEntry("partial",true);
      String token=(String)paused.get("nextHandoffId");
      assertThat(token).isNotBlank().doesNotContain("secret");
      var end=evidence.read(new AcquisitionEvidenceApi.Query("s",scope.runId(),1,token),auth);
      verify(sql).param("a","secret",java.sql.Types.VARCHAR);
      assertThat(end).containsEntry("partial",false).containsEntry("items",page.get("items"));
    }
  }

  @Test void acquisitionPropertyPauseResumesInsideTheHandoffBeforePublishingLaterOnes(){
    var owner=mock(it.comune.trieste.ouf.authorization.OwnerAuthorization.class,RETURNS_DEEP_STUBS);
    when(owner.decide(anyString(),any()).allowed()).thenReturn(true);
    when(owner.decide(anyString(),any()).permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    var auth=new ServingAuthorizationContext("HUMAN","a","t",AcquisitionEvidenceService.CAPABILITIES,
        Set.of("OPEN"),"d","c",owner);
    var evidence=spy(new AcquisitionEvidenceService(db,"t"));
    doReturn(null).when(evidence).pollAfterSeconds(any(),any(),any());
    var run=UUID.randomUUID();
    var handoffs=List.of("first","later").stream().map(key->Map.<String,Object>of("handoff_id",key,
        "urban_object_id",id,"_raw_tenant","t","_labels","[{\"labelId\":\"OPEN\"}]")).toList();
    var denied=Map.<String,Object>of("_handoff","first","access_label","INVALID");
    var shown=Map.<String,Object>of("_handoff","first","access_label","OPEN","property_iri","shown");
    var block=new ArrayList<>(Collections.nCopies(250,denied));
    block.add(shown);
    when(result.listOfRows()).thenReturn(handoffs,block,handoffs,List.of(shown));
    JdbcClient.MappedQuerySpec<String> lookup=mock();
    when(sql.query(String.class)).thenReturn(lookup);
    when(lookup.optional()).thenReturn(Optional.of("first"));
    try(var windows=oneBlockPerRequest()){
      var first=evidence.read(new AcquisitionEvidenceApi.Query("s",run,2,null),auth);
      assertThat(first).containsEntry("partial",true);
      assertThat(first.get("items").toString()).contains("propertiesPartial=true").doesNotContain("later","shown");
      String token=(String)first.get("nextHandoffId");
      assertThat(token).hasSize(200);
      var last=evidence.read(new AcquisitionEvidenceApi.Query("s",run,2,token),auth);
      verify(sql).param("prior",250);
      verify(sql).param("resume",true);
      assertThat(last).containsEntry("partial",false).containsEntry("nextHandoffId",null);
      assertThat(last.get("items").toString()).contains("shown","later");
    }
  }

  @Test void acquisitionResumesPastTenThousandUnownedCandidates(){
    var owner=mock(it.comune.trieste.ouf.authorization.OwnerAuthorization.class,RETURNS_DEEP_STUBS);
    when(owner.decide(anyString(),any()).allowed()).thenReturn(true);
    when(owner.decide(anyString(),any()).permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    var auth=new ServingAuthorizationContext("HUMAN","a","t",AcquisitionEvidenceService.CAPABILITIES,
        Set.of("OPEN"),"d","c",owner);
    var evidence=spy(new AcquisitionEvidenceService(db,"t"));
    doReturn(null).when(evidence).pollAfterSeconds(any(),any(),any());
    var run=UUID.randomUUID();
    // The scan advances without a second public request.
    var seek=new java.util.concurrent.atomic.AtomicInteger();
    doAnswer(call->{String key=call.getArgument(1);seek.set(key==null?0:Integer.parseInt(key.substring(3))-100000);return sql;})
        .when(sql).param(eq("a"),nullable(String.class),eq(java.sql.Types.VARCHAR));
    when(result.listOfRows()).thenAnswer(call->{
      var rows=new ArrayList<Map<String,Object>>();
      for(int n=seek.get()+1;n<=Math.min(seek.get()+101,10001);n++)
        rows.add(Map.of("handoff_id","key"+(100000+n),"_raw_tenant",n==10001?"t":"other",
            "_labels","[{\"labelId\":\"OPEN\"}]"));
      return rows;
    });
    var last=evidence.read(new AcquisitionEvidenceApi.Query("s",run,100,null),auth);
    assertThat(last).containsEntry("partial",false);
    assertThat(last.get("items").toString()).contains("key110001").doesNotContain("key110000");
    assertThat(last.get("nextHandoffId")).isNull();
  }

  @Test void doubtCountsOnlyReadableColumnsAndSignalsTheDetailLimit(){
    var entries=new ArrayList<Map<String,Object>>();
    for(int i=0;i<202;i++)entries.add(Map.of("source_id","s","field","f"+i,"iri","p"+i,
        "access","[[\"p\",\""+(i==0?"RESTRICTED":"OPEN")+"\"]]","n",1L,"m",51L));
    when(result.listOfRows()).thenReturn(entries);
    var auth=new ServingAuthorizationContext("HUMAN","a","t",Set.of(CodelistDoubts.COUNT),Set.of("OPEN"),"d","c");
    var answer=new CodelistDoubts(db,null,null,"UTC").summary(auth);
    assertThat(answer.path("values").asLong()).isEqualTo(201);
    assertThat(answer.path("rows").asLong()).isEqualTo(10251);
    assertThat(answer.path("columns")).hasSize(200);
    assertThat(answer.path("columnsTruncated").asBoolean()).isTrue();
    when(result.listOfRows()).thenReturn(entries.subList(0,201));
    var exact=new CodelistDoubts(db,null,null,"UTC").summary(auth);
    assertThat(exact.path("columns")).hasSize(200);
    assertThat(exact.has("columnsTruncated")).isTrue();
    assertThat(exact.path("columnsTruncated").asBoolean()).isFalse();
  }

  @Test void aColumnWithSeveralAccessProfilesAppearsOnlyOnce(){
    when(result.listOfRows()).thenReturn(List.of(
        Map.of("source_id","s","field","f","iri","p","access","[[\"p\",\"OPEN\"]]","n",1L,"m",5L),
        Map.of("source_id","s","field","f","iri","p","access","[[\"p\",\"RESTRICTED\"]]","n",1L,"m",3L)));
    var auth=new ServingAuthorizationContext("HUMAN","a","t",Set.of(CodelistDoubts.COUNT),
        Set.of("OPEN","RESTRICTED"),"d","c");
    var answer=new CodelistDoubts(db,null,null,"UTC").summary(auth);
    assertThat(answer.get("columns")).hasSize(1);
    assertThat(answer.at("/columns/0/rows").asLong()).isEqualTo(8);
    assertThat(answer.at("/columns/0/values").asLong()).isEqualTo(2);
  }

  static org.mockito.MockedStatic<AuthorizedPage.Window> oneBlockPerRequest(){
    var windows=mockStatic(AuthorizedPage.Window.class);
    windows.when(AuthorizedPage.Window::start).thenAnswer(call->{
      var time=new java.util.concurrent.atomic.AtomicLong();
      return new AuthorizedPage.Window(()->time.getAndAdd(8_000_000_000L));
    });
    return windows;
  }

  @Test void reviewLimitIsDistinctFromTimeout(){
    var ids=java.util.stream.IntStream.rangeClosed(1,101).mapToObj(i->new UUID(0,i)).toList();
    var page=AuthorizedPage.reviews(reviews(ids),
        key->Map.of("objectId",id,"propertyIri","p"),"property",user,PageCursor.LOCAL,null);
    assertThat(page.items()).hasSize(100);
    var headers=page.response().getHeaders();
    assertThat(headers.getFirst("X-OUF-Truncated")).isEqualTo("true");
    assertThat(headers.getFirst("X-OUF-Partial")).isNull();
    assertThat(headers.getFirst("X-OUF-Continuation")).isNull();
  }

  @Test void reviewArraysResumeAtTheFirstUnexaminedId(){
    var ids=java.util.stream.IntStream.rangeClosed(1,202).mapToObj(i->new UUID(0,i)).toList();
    var fetch=reviews(ids);
    java.util.function.Function<UUID,Map<String,Object>> card=key->{
      if(!key.equals(id) && key.getLeastSignificantBits()<=200)throw LotServing.invisible();
      return Map.of("objectId",id,"propertyIri","p");
    };
    try(var windows=oneBlockPerRequest()){
      for(var kind:List.of("geometry","property")){
        var seen=new ArrayList<Object>();
        String token=null;
        for(int i=0;i<3;i++){
          var page=AuthorizedPage.reviews(fetch,card,kind,user,PageCursor.LOCAL,token);
          page.items().forEach(item->seen.add(item.get("id")));
          var response=page.response();
          assertThat(response.getStatusCode().value()).isEqualTo(200);
          var headers=response.getHeaders();
          assertThat(headers.getFirst("Retry-After")).isNull();
          assertThat(headers.getFirst("X-OUF-Partial")).isEqualTo(i<2?"true":null);
          var next=headers.getFirst("X-OUF-Continuation");
          if(i<2){
            assertThat(next).isNotBlank().isNotEqualTo(token);
            assertThatThrownBy(()->AuthorizedPage.reviews(fetch,card,kind,reader("other"),PageCursor.LOCAL,next))
                .hasMessageContaining("400");
            assertThatThrownBy(()->AuthorizedPage.reviews(fetch,card,kind,user,PageCursor.LOCAL,next+"A"))
                .hasMessageContaining("400");
          }else assertThat(next).isNull();
          token=next;
        }
        assertThat(seen).containsExactly(id,ids.get(200),ids.get(201));
      }
    }
  }

  @Test void deniedRowsAreInvisibleOnCompletionAndSkippedExactlyOnceOnResume(){
    AuthorizedPage.Fetch<Integer,Integer> fetch=(after,count)->java.util.stream.IntStream
        .rangeClosed(after+1,Math.min(10004,after+count)).boxed().toList();
    java.util.function.Function<Integer,Integer> visible=i->i==1 || i>10002?i:null;
    var baseline=AuthorizedPage.scan(3,0,500,(after,count)->List.of(1,10003,10004),i->i,visible);
    assertThat(AuthorizedPage.scan(3,0,500,fetch,i->i,visible)).isEqualTo(baseline);
    try(var windows=oneBlockPerRequest()){
      var seen=new ArrayList<Integer>();
      int position=0;
      for(int i=1;i<=21;i++){
        var page=AuthorizedPage.scan(3,position,500,fetch,n->n,visible);
        seen.addAll(page.items());
        assertThat(page.partial()).isEqualTo(i<=20);
        if(page.partial()){
          assertThat(page.next()).isEqualTo(i*500);
          position=page.next();
        }else assertThat(page.next()).isNull();
      }
      assertThat(seen).isEqualTo(baseline.items());
    }
  }

  @Test void aFastScanAlsoHasAFiniteBudget(){
    int last=2*AuthorizedPage.WORK+1;
    AuthorizedPage.Fetch<Integer,Integer> fetch=(after,count)->java.util.stream.IntStream
        .rangeClosed(after+1,Math.min(last,after+count)).boxed().toList();
    var window=new AuthorizedPage.Window(()->0L);
    var page=AuthorizedPage.<Integer,Integer,Integer>scan(1,0,3,1000,fetch,i->i,
        rows->i->i==last?i:null,w->false,window);
    assertThat(page).isEqualTo(new AuthorizedPage<>(List.of(),last-1,true));
    assertThat(AuthorizedPage.scan(1,page.next(),3,fetch,i->i,i->i))
        .isEqualTo(new AuthorizedPage<>(List.of(last),null,false));
  }

  @Test void timeStopOnlyReturnsInspectedPositionAndNeitherEndRequestsWaiting(){
    var previous=org.springframework.web.context.request.RequestContextHolder.getRequestAttributes();
    try{
      for(int shown:List.of(0,2)){
        for(boolean stopped:List.of(true,false)){
          var response=new org.springframework.mock.web.MockHttpServletResponse();
          org.springframework.web.context.request.RequestContextHolder.setRequestAttributes(
              new org.springframework.web.context.request.ServletRequestAttributes(
                  new org.springframework.mock.web.MockHttpServletRequest(),response));
          int end=stopped?AuthorizedPage.WORK+3:2;
          var page=AuthorizedPage.<Integer,Integer,Integer>scan(2,0,2,1000,(after,count)->{
            assertThat(after).isLessThan(AuthorizedPage.WORK+2);
            return java.util.stream.IntStream.rangeClosed(after+1,Math.min(end,after+count)).boxed().toList();
          },i->i,block->i->i<=shown?i:null,window->true);
          assertThat(page).isEqualTo(new AuthorizedPage<>(shown==0?List.of():List.of(1,2),stopped?AuthorizedPage.WORK+2:null,stopped));
          assertThat(response.getHeader("Retry-After")).isNull();
          assertThat(response.getStatus()).isEqualTo(200);
        }
      }
    }finally{
      org.springframework.web.context.request.RequestContextHolder.setRequestAttributes(previous);
    }
  }

  @Test void searchTimeoutReturnsAnActorBoundSeekEvenWhenEveryRowWasDenied(){
    var denied=new HashMap<>(row(2));
    denied.put("_unreadable",true);
    var first=new HashMap<>(row(1));
    first.put("_unreadable",true);
    when(result.listOfRows()).thenReturn(List.of(first,denied,row(3)),List.of(row(3)));
    try(var windows=oneBlockPerRequest()){
      var page=service.search("T",1,null,user);
      assertThat(page.partial()).isTrue();
      assertThat(page.items()).isEmpty();
      String token=page.nextCursor();
      assertThat(token).isNotBlank().doesNotContain(new UUID(0,2).toString());
      assertThatThrownBy(()->service.search("T",1,token,reader("other","OPEN"))).isInstanceOf(PageCursor.Invalid.class);
      assertThatThrownBy(()->service.search("T",1,token+"A",user)).isInstanceOf(PageCursor.Invalid.class);
      var last=service.search("T",1,token,user);
      verify(sql).param("a",new UUID(0,2),java.sql.Types.OTHER);
      assertThat(last.items()).extracting(item->item.get("urbanObjectId")).containsExactly(new UUID(0,3));
      assertThat(last.nextCursor()).isNull();
      assertThat(last.partial()).isFalse();
    }
  }

  @Test void scanDeadlineAfterDeniedWindowResumesPrivately(){
    service.searchMs=0;
    var denied=reader("u");
    when(result.listOfRows()).thenReturn(List.of(row(1),row(2),row(3)),List.of(row(3)),List.of());
    var page=service.chatSearch("T",1,null,"publication",denied);
    verify(sql).param("a",new UUID(0,2),java.sql.Types.OTHER);
    assertThat(page).isEqualTo(service.chatSearch("T",1,null,"publication",denied));
    assertThat(page.nextCursor()).isNull();
    assertThat(page.partial()).isFalse();
  }

  @Test void liveSearchAfterDeletionAndInsertionsAcrossTenThousandTiedValues(){
    var data=new TreeMap<Integer,Map<String,Object>>();
    for(int n=1;n<=10001;n++)data.put(n,row(n));
    var seek=new java.util.concurrent.atomic.AtomicInteger();
    doAnswer(call->{
      UUID after=call.getArgument(1);
      seek.set(after==null?-1:(int)after.getLeastSignificantBits());
      return sql;
    }).when(sql).param(eq("a"),nullable(UUID.class),eq(java.sql.Types.OTHER));
    when(result.listOfRows()).thenAnswer(call->data.tailMap(seek.get(),false).values().stream().limit(102).toList());
    var seen=new LinkedHashSet<UUID>();
    String cursor=null;
    do{
      var page=service.search("T",100,cursor,user);
      for(var item:page.items())assertThat(seen.add((UUID)item.get("urbanObjectId"))).isTrue();
      if(cursor==null){data.remove(100);data.put(0,row(0));data.put(10002,row(10002));}
      cursor=page.nextCursor();
    }while(cursor!=null);
    assertThat(seen).hasSize(10002).doesNotContain(new UUID(0,0));
    assertThat(seen.getLast()).isEqualTo(new UUID(0,10002));
  }

  @Test void tenThousandDeniedRevisionsAndEdgesDoNotHideTheLastOne(){
    var lots=spy(new LotServing(db));
    org.springframework.test.util.ReflectionTestUtils.setField(service,"lots",lots);
    Map<String,Object> origin=Map.of("urban_object_id",id,"lot_body","{}","canonical_type","T");
    doReturn(true).when(lots).live(any(),any());
    doReturn(Optional.empty()).when(lots).linkAnchor(eq(id),any());
    var revision=new java.util.concurrent.atomic.AtomicLong();
    var edge=new java.util.concurrent.atomic.AtomicInteger();
    doAnswer(call->{revision.set(call.<Long>getArgument(1));return sql;}).when(sql).param(eq("before"),anyLong());
    doAnswer(call->{
      var after=call.<UUID>getArgument(1);
      edge.set(after==null?0:(int)after.getLeastSignificantBits());
      return sql;
    }).when(sql).param(eq("a"),nullable(UUID.class),eq(java.sql.Types.OTHER));
    var denied=Map.<String,Object>of("canonical_type","T","_policy_source","s","_policy_job","j");
    var visible=Map.<String,Object>of("properties",Map.of(),"propertyDatatypes",Map.of());
    doAnswer(call->Long.valueOf(1).equals(call.<Map<String,Object>>getArgument(0).get("revision"))?visible:null)
        .when(lots).project(any(),anyString(),any());
    var versions=new ArrayList<Map<String,Object>>();
    var edges=new ArrayList<Map<String,Object>>();
    for(int n=1;n<=10001;n++){
      var row=new HashMap<>(denied);
      row.put("revision",10002L-n);
      row.put("current_revision_id",id);
      row.put("recorded_at",1L);
      row.put("status","ACTIVE");
      versions.add(row);
      edges.add(Map.of("relationship_id",new UUID(0,n),"target_object_id",new UUID(1,n),"source_object_id",id,
          "_opposite_type","T","relation_iri","r","access_label",n==10001?"OPEN":"RESTRICTED",
          "_policy_source","s","_policy_job","j"));
    }
    var anchor=new HashMap<>(origin);
    anchor.put("lot_body","{\"labels\":[{\"labelId\":\"OPEN\"}]}");
    doReturn(Optional.of(anchor)).when(lots).current(eq(id),any());
    var batches=new ArrayDeque<List<Map<String,Object>>>();
    for(int i=0;i<versions.size();i+=100)batches.add(versions.subList(i,Math.min(i+101,versions.size())));
    batches.add(List.of(origin));
    for(int i=0;i<edges.size();i+=100)batches.add(edges.subList(i,Math.min(i+101,edges.size())));
    doAnswer(call->batches.remove()).when(result).listOfRows();
    var versionsPage=service.history(id,100,null,null,user);
    var edgesPage=service.relationships(id,100,null,user);
    assertThat(revision.get()).isEqualTo(2L);
    assertThat(edge.get()).isEqualTo(10000);
    assertThat(versionsPage.items()).hasSize(1);
    assertThat(edgesPage.items()).hasSize(1);
    assertThat(versionsPage.nextCursor()).isNull();
    assertThat(edgesPage.nextCursor()).isNull();
  }

  @Test void historyRejectsOtherReadersObjectsAndDates(){
    when(sql.query(java.time.OffsetDateTime.class)).thenReturn(mock());
    var a=Map.<String,Object>of("revision_no",2L,"revision_id",id);
    var b=Map.<String,Object>of("revision_no",1L,"revision_id",new UUID(0,2));
    when(result.listOfRows()).thenReturn(List.of(row(1)),List.of(a,b),List.of(),List.of(row(1)),List.of(b),List.of());
    var token=service.history(id,1,null,null,user).nextCursor();
    assertThat(token).isNotBlank();
    assertThat(service.history(id,1,token,null,user).nextCursor()).isNull();
    assertThatThrownBy(()->service.history(id,1,token,null,reader("v","OPEN"))).hasMessageContaining("CURSOR_INVALID");
    assertThatThrownBy(()->service.history(new UUID(0,2),1,token,null,user)).hasMessageContaining("CURSOR_INVALID");
    assertThatThrownBy(()->service.history(id,1,token,java.time.OffsetDateTime.now(),user)).hasMessageContaining("CURSOR_INVALID");
  }

  @Test void lotHistoryContinuesFromDeniedRevision(){
    var lots=spy(new LotServing(db));
    Map<String,Object> origin=Map.of("urban_object_id",id,"lot_body","{}","canonical_type","T");
    doReturn(true).when(lots).live(any(),any());
    when(result.listOfRows()).thenReturn(List.of(Map.of("revision",2L,"canonical_type","T","_policy_source","s","_policy_job","j"),Map.of("revision",1L,"canonical_type","T","_policy_source","s","_policy_job","j")));
    var page=lots.history(origin,Long.MAX_VALUE,null,1,user);
    assertThat(page.items()).isEmpty();
    assertThat(page.partial()).isFalse();
    assertThat(page.nextCursor()).isNull();
  }

  @Test void neighborSentinelIsNeverAnEdgeOrAnExactTotal(){
    JdbcClient.MappedQuerySpec<Long> count=mock();
    when(sql.query(Long.class)).thenReturn(count);
    when(count.single()).thenReturn(1L);
    JdbcClient.MappedQuerySpec<GraphQueryService.Edge> edges=mock();
    when(sql.query(org.mockito.ArgumentMatchers.<RowMapper<GraphQueryService.Edge>>any())).thenReturn(edges);
    var e=new GraphQueryService.Edge(id,id,"r",new UUID(0,2),1);
    when(edges.list()).thenReturn(List.of(e,e),List.of(e));
    var graph=new GraphQueryService(db,mock(),null);
    var first=graph.neighbors(id,List.of("r"),3,1,user);
    assertThat(first.truncated()).isTrue();
    assertThat(first.edges()).containsExactly(e);
    try(var guards=mockConstruction(OwnerQueryGuard.class,(g,c)->when(g.edges(anyString(),any(),any())).thenReturn(Map.of(id,true)))){
      var denied=new GraphQueryService.Edge(new UUID(0,9),id,"r",new UUID(0,3),1);
      try(var windows=oneBlockPerRequest()){
        when(edges.list()).thenReturn(Collections.nCopies(257,denied),List.of(e));
        var stopped=graph.neighbors(id,List.of("r"),3,1,user);
        assertThat(stopped.partial()).isTrue();
        assertThat(stopped.nextCursor()).isNotBlank();
        assertThat(graph.neighbors(id,List.of("r"),3,1,user,stopped.nextCursor()).edges()).containsExactly(e);
        verify(sql).param("after",denied.relationshipId(),java.sql.Types.OTHER);
      }
      when(edges.list()).thenReturn(List.of(denied,e),List.of(e,denied),List.of(e));
      var only=graph.neighbors(id,List.of("r"),3,1,user);
      assertThat(only).isEqualTo(graph.neighbors(id,List.of("r"),3,1,user))
          .isEqualTo(graph.neighbors(id,List.of("r"),3,1,user));
    }
    assertThat(graph.neighbors(id,List.of("r"),3,1,user).truncated()).isFalse();
  }

  @Test void spatialSentinelAtEqualDistance(){
    JdbcClient.MappedQuerySpec<SpatialQueryService.Hit> hits=mock();
    when(sql.query(org.mockito.ArgumentMatchers.<RowMapper<SpatialQueryService.Hit>>any())).thenReturn(hits);
    var hit=new SpatialQueryService.Hit(id,0.0);
    when(hits.list()).thenReturn(List.of(hit,new SpatialQueryService.Hit(new UUID(0,2),0.0)),List.of(hit));
    var spatial=new SpatialQueryService(db,mock());
    var first=spatial.envelope("WITHIN",1,1,1.01,1.01,"EPSG:4326","T",1,user);
    assertThat(first.truncated()).isTrue();
    assertThat(first.hits()).containsExactly(hit);
    try(var guards=mockConstruction(OwnerQueryGuard.class,(g,c)->when(g.geometries(anyString(),any(),any())).thenReturn(Map.of(id,true)))){
      var denied=new SpatialQueryService.Hit(new UUID(0,9),0.0);
      try(var windows=oneBlockPerRequest()){
        when(hits.list()).thenReturn(Collections.nCopies(257,denied),List.of(hit));
        var stopped=spatial.envelope("WITHIN",1,1,1.01,1.01,"EPSG:4326","T",1,user);
        assertThat(stopped.partial()).isTrue();
        assertThat(stopped.nextCursor()).isNotBlank();
        assertThat(spatial.envelope("WITHIN",1,1,1.01,1.01,"EPSG:4326","T",1,user,stopped.nextCursor()).hits())
            .containsExactly(hit);
        verify(sql).param("after",denied.urbanObjectId(),java.sql.Types.OTHER);
      }
      when(hits.list()).thenReturn(List.of(denied,hit),List.of(hit,denied),List.of(hit));
      var only=spatial.envelope("WITHIN",1,1,1.01,1.01,"EPSG:4326","T",1,user);
      assertThat(only).isEqualTo(spatial.envelope("WITHIN",1,1,1.01,1.01,"EPSG:4326","T",1,user))
          .isEqualTo(spatial.envelope("WITHIN",1,1,1.01,1.01,"EPSG:4326","T",1,user));
    }
    assertThat(spatial.envelope("WITHIN",1,1,1.01,1.01,"EPSG:4326","T",1,user).truncated()).isFalse();
  }

  @Test void interruptedPendingProbeKeepsMonitoring(){
    var owner=mock(it.comune.trieste.ouf.authorization.OwnerAuthorization.class,RETURNS_DEEP_STUBS);
    when(owner.decide(anyString(),any()).allowed()).thenReturn(true);
    when(owner.decide(anyString(),any()).permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    var actor=new ServingAuthorizationContext("HUMAN","a","t",AcquisitionEvidenceService.CAPABILITIES,
        Set.of("OPEN"),"d","c",owner);
    var scope=new AcquisitionEvidenceApi.Query("s",UUID.randomUUID(),1,null);
    var evidence=new AcquisitionEvidenceService(db,"t");
    var batch=new ArrayList<>(Collections.nCopies(256,Map.<String,Object>of("_labels","[]")));
    batch.add(Map.of("_labels","[{\"labelId\":\"OPEN\"}]","poll_after",30));
    when(result.listOfRows()).thenReturn(batch,batch,List.of(batch.getLast()));
    try(var windows=oneBlockPerRequest()){
      var poll=evidence.pollAfterSeconds(null,scope,actor);
      assertThat(SearchOutcome.forPage(false,false,poll,true)).isEqualTo(SearchOutcome.MATERIALIZATION_PENDING);
    }
    assertThat(evidence.pollAfterSeconds(null,scope,actor)).isEqualTo(30);
  }

  @Test void fullAcquisitionChecksPropertiesOnlyOnce(){
    var owner=mock(it.comune.trieste.ouf.authorization.OwnerAuthorization.class,withSettings().stubOnly());
    var decision=mock(it.comune.trieste.ouf.authorization.AuthorizationPolicy.AuthorizationDecision.class,withSettings().stubOnly());
    when(decision.allowed()).thenReturn(true);
    when(decision.permittedDetailLevel()).thenReturn("TENANT_OPERATIONAL");
    var calls=new java.util.concurrent.atomic.AtomicInteger();
    when(owner.decide(anyString(),any())).thenAnswer(c->{
      if(c.<it.comune.trieste.ouf.authorization.ResourceContext>getArgument(1).attributes().containsKey("propertyIri"))calls.incrementAndGet();
      return decision;
    });
    var request=new org.springframework.mock.web.MockHttpServletRequest();
    it.comune.trieste.ouf.authorization.TestAuthorization.bind(request,"a","HUMAN",AcquisitionEvidenceService.CAPABILITIES);
    var verified=ServingApi.context(request);
    var actor=new ServingAuthorizationContext("HUMAN","a","tenant-a",AcquisitionEvidenceService.CAPABILITIES,
        Set.of("OPEN"),"d","c",owner,verified.checkPolicy());
    var evidence=new AcquisitionEvidenceService(db,"tenant-a");
    var tx=new org.springframework.transaction.support.TransactionTemplate(mock(org.springframework.transaction.PlatformTransactionManager.class));
    org.springframework.test.util.ReflectionTestUtils.setField(evidence,"snapshots",new ServingSnapshot(tx));
    var rows=new ArrayList<Map<String,Object>>();
    var values=new ArrayList<Map<String,Object>>();
    for(int n=0;n<100;n++){
      rows.add(Map.of("handoff_id","key"+n,"urban_object_id",new UUID(0,n),"_raw_tenant","tenant-a","_labels","[{\"labelId\":\"OPEN\"}]"));
      for(int p=0;p<200;p++)values.add(Map.of("_handoff","key"+n,"property_iri","p"+p,"access_label","OPEN"));
    }
    when(result.listOfRows()).thenReturn(rows,values,List.of());
    var answer=evidence.read(new AcquisitionEvidenceApi.Query("s",UUID.randomUUID(),100,null),actor);
    assertThat((List<?>)answer.get("items")).hasSize(100);
    assertThat(calls.get()).isEqualTo(60000);
  }

  @Test void compatibleSuccessorKeepsAuthorizedRetirementOnly(){
    var row=new HashMap<>(row(1));
    row.putAll(Map.of("status","RETIRED","_model","successor","current_revision_id",id,
        "_policy_source","s","_policy_job","j","lot_body","{\"properties\":{},\"labels\":[{\"labelId\":\"OPEN\"}]}"));
    var lots=spy(new LotServing(db));
    doReturn(true).when(lots).live(any(),any());
    assertThat(lots.project(row,"urban.object.read",user)).containsEntry("status","RETIRED");
    assertThat(lots.relationships(row,false,null,10,user).items()).isEmpty();
    assertThat(lots.project(row,"urban.object.read",reader("other"))).isNull();
    row.put("status","ACTIVE");
    assertThat(lots.project(row,"urban.object.read",user)).isNull();
  }

  @Test void closingAnEarlierReviewDoesNotHideTheLastOne(){
    for(String kind:List.of("property","geometry")){
      var ids=new ArrayList<>(java.util.stream.IntStream.rangeClosed(1,101).mapToObj(i->new UUID(0,i)).toList());
      var fetch=reviews(ids);
      java.util.function.Function<UUID,Map<String,Object>> card=key->{
        if(!key.equals(ids.getLast()))throw LotServing.invisible();
        return Map.of("objectId",id,"propertyIri","p");
      };
      try(var windows=oneBlockPerRequest()){
        var first=AuthorizedPage.reviews(fetch,card,kind,user,PageCursor.LOCAL,null);
        assertThat(first.continuation()).isNotBlank();
        ids.removeFirst();
        var last=AuthorizedPage.reviews(fetch,card,kind,user,PageCursor.LOCAL,first.continuation());
        assertThat(last.items()).extracting("id").containsExactly(ids.getLast());
      }
    }
  }

  @Test void relatedContinuationUsesTheWholeTypeObjectAndRelationshipKey(){
    JdbcClient.MappedQuerySpec<Long> count=mock();
    when(sql.query(Long.class)).thenReturn(count);
    when(count.single()).thenReturn(1L);
    var actor=new ServingAuthorizationContext("HUMAN","a","t",Set.of("urban.object.related_search"),Set.of("OPEN"),"d","c");
    var service=new RelatedSearchService(db,mock());
    var request=new RelatedSearchService.Request(id,"T","r",RelatedSearchService.Direction.OUTBOUND,List.of("B","A"),1);
    JdbcClient.MappedQuerySpec<RelatedSearchService.Hit> hits=mock();
    when(sql.query(org.mockito.ArgumentMatchers.<RowMapper<RelatedSearchService.Hit>>any())).thenReturn(hits);
    var hidden=new RelatedSearchService.Hit(new UUID(0,40),new UUID(0,22),"B");
    var next=new RelatedSearchService.Hit(new UUID(0,41),hidden.urbanObjectId(),"B");
    when(hits.list()).thenReturn(Collections.nCopies(257,hidden),List.of(next));
    try(var guards=mockConstruction(OwnerQueryGuard.class,(g,c)->{
      when(g.object(any(),any(),anyString())).thenReturn(true);
      when(g.edges(anyString(),any(),any())).thenReturn(Map.of(next.relationshipId(),true));
    });var windows=oneBlockPerRequest()){
      var first=service.search(request,actor);
      assertThat(first.partial()).isTrue();
      assertThat(service.search(request,actor,first.nextCursor()).hits()).containsExactly(next);
      verify(sql).param("kind","B",java.sql.Types.VARCHAR);
      verify(sql).param("object",hidden.urbanObjectId(),java.sql.Types.OTHER);
      verify(sql).param("edge",hidden.relationshipId(),java.sql.Types.OTHER);
    }
  }

  @Test void nearbyContinuationPreservesTiesAndFullDistancePrecision(){
    JdbcClient.MappedQuerySpec<Long> count=mock();
    when(sql.query(Long.class)).thenReturn(count);
    when(count.single()).thenReturn(1L);
    var actor=new ServingAuthorizationContext("HUMAN","a","t",Set.of("urban.spatial.nearby"),Set.of("OPEN"),"d","c");
    var service=new SpatialQueryService(db,mock());
    JdbcClient.MappedQuerySpec<SpatialQueryService.Hit> hits=mock();
    when(sql.query(org.mockito.ArgumentMatchers.<RowMapper<SpatialQueryService.Hit>>any())).thenReturn(hits);
    var hidden=new SpatialQueryService.Hit(new UUID(0,11),Math.nextUp(34.56));
    var next=new SpatialQueryService.Hit(new UUID(0,12),hidden.distanceMeters());
    when(hits.list()).thenReturn(Collections.nCopies(257,hidden),List.of(next));
    try(var guards=mockConstruction(OwnerQueryGuard.class,(g,c)->
        when(g.geometries(anyString(),any(),any())).thenReturn(Map.of(next.urbanObjectId(),true)));
        var windows=oneBlockPerRequest()){
      var first=service.nearby(id,"T",100,1,actor);
      assertThat(first.partial()).isTrue();
      assertThat(service.nearby(id,"T",100,1,actor,first.nextCursor()).hits()).containsExactly(next);
      verify(sql).param("distance",hidden.distanceMeters());
      verify(sql).param("after",hidden.urbanObjectId(),java.sql.Types.OTHER);
    }
  }

  @Test void recursiveContinuationRetainsDistinctPathsToTheSameLastEdge()throws Exception{
    JdbcClient.MappedQuerySpec<Long> count=mock();
    when(sql.query(Long.class)).thenReturn(count);
    when(count.single()).thenReturn(1L);
    var graph=new GraphQueryService(db,mock(),mock());
    var via=new UUID[]{new UUID(0,20),new UUID(0,30)};
    var other=new UUID[]{new UUID(0,21),via[1]};
    var sequence=new java.util.concurrent.atomic.AtomicInteger();
    doAnswer(c->{
      boolean initial=sequence.getAndIncrement()==0;
      RowMapper<?> mapper=c.getArgument(0);
      var rs=mock(java.sql.ResultSet.class);
      var array=mock(java.sql.Array.class);
      when(rs.getArray(6)).thenReturn(array);
      when(array.getArray()).thenReturn(initial?via:other);
      when(rs.getObject(1,UUID.class)).thenReturn(new UUID(0,2));
      when(rs.getObject(3,UUID.class)).thenReturn(new UUID(0,3));
      when(rs.getObject(4,UUID.class)).thenReturn(via[1]);
      when(rs.getInt(5)).thenReturn(2);
      var row=mapper.mapRow(rs,0);
      JdbcClient.MappedQuerySpec<Object> paths=mock();
      when(paths.list()).thenReturn(Collections.nCopies(initial?257:1,row));
      return paths;
    }).when(sql).query(any(RowMapper.class));
    var purpose=CapabilityRouter.TraversalPurpose.RECURSIVE_HIERARCHY;
    try(var guards=mockConstruction(OwnerQueryGuard.class,(g,c)->
        when(g.edges(anyString(),any(),any())).thenReturn(Map.of(other[0],true,other[1],true)));
        var windows=oneBlockPerRequest()){
      var first=graph.traverse(id,List.of("r"),2,3,1,purpose,user);
      assertThat(first.partial()).isTrue();
      assertThat(graph.traverse(id,List.of("r"),2,3,1,purpose,user,first.nextCursor()).edges())
          .extracting("relationshipId").containsExactly(via[1]);
      verify(sql).param("via",via);
      verify(sql).param("level",2);
      verify(sql).param("edge",via[1],java.sql.Types.OTHER);
    }
  }
}
