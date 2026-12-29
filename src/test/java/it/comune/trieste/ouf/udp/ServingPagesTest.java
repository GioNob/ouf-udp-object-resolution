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
      assertThat(first.items()).isEmpty();
      assertThat(first.nextCursor()).isNotBlank();
      assertThatThrownBy(()->service.relationships(id,1,first.nextCursor(),reader("v","OPEN")))
          .hasMessageContaining("CURSOR_INVALID");
      var tail=service.relationships(id,1,first.nextCursor(),user);
      assertThat(tail.items()).containsExactly(shown.view(false));
      assertThat(tail.nextCursor()).isNull();
      doReturn(false).when(lots).readableAnchor(origin,user);
      assertThatThrownBy(()->service.relationships(id,1,first.nextCursor(),user)).hasMessageContaining("404");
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
    var auth=new ServingAuthorizationContext("HUMAN","a","t",Set.of("lineage.object.read"),Set.of("OPEN"),"d","c");
    Map<String,Object> entry=Map.of("access_label","OPEN","source_id","s","property_iri","p","provenance","{}");
    when(result.listOfRows()).thenReturn(List.of(row(1)),Collections.nCopies(201,entry),
        List.of(row(1)),Collections.nCopies(200,entry));
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(new ServingApi(service)).build();
    try(var identity=mockStatic(ServingApi.class)){
      identity.when(()->ServingApi.context(any())).thenReturn(auth);
      for(boolean more:List.of(true,false)){
        var response=mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders
            .get("/api/udp/v1/objects/{id}/lineage",id)).andReturn().getResponse();
        assertThat(response.getStatus()).isEqualTo(200);
        assertThat(response.getHeader("X-OUF-Truncated")).isEqualTo(String.valueOf(more));
        assertThat(LotContract.JSON.readTree(response.getContentAsByteArray())).hasSize(200);
      }
    }
  }

  @Test void acquisitionSkipsHiddenHandoffWithAnOpaqueContinuation(){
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
    when(result.listOfRows()).thenReturn(List.of(hidden,shown),List.of(shown),List.of());
    var page=evidence.read(scope,auth);
    verify(db).sql(contains("i.handoff_id=h.handoff_id and i.tenant_id=:tenant"));
    assertThat(page).containsEntry("outcome",SearchOutcome.PARTIAL).containsEntry("items",List.of());
    String token=(String)page.get("nextHandoffId");
    assertThat(token).isNotBlank().doesNotContain("secret").hasSizeLessThanOrEqualTo(200);
    assertThatThrownBy(()->evidence.read(new AcquisitionEvidenceApi.Query("s",UUID.randomUUID(),1,token),auth))
        .hasMessageContaining("400");
    var tail=evidence.read(new AcquisitionEvidenceApi.Query("s",scope.runId(),1,token),auth);
    assertThat(tail.get("items").toString()).contains("visible").doesNotContain("secret");
    assertThat(tail.get("nextHandoffId")).isNull();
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
    String cursor=null;
    for(int offset=0;offset<=10000;offset+=100){
      var rows=new ArrayList<Map<String,Object>>();
      for(int n=offset+1;n<=Math.min(offset+101,10001);n++){
        rows.add(Map.of("handoff_id","key"+(100000+n),"_raw_tenant",n==10001?"t":"other",
            "_labels","[{\"labelId\":\"OPEN\"}]"));
      }
      when(result.listOfRows()).thenReturn(rows,List.of());
      var page=evidence.read(new AcquisitionEvidenceApi.Query("s",run,100,cursor),auth);
      if(offset!=0)verify(sql).param("a","key"+(100000+offset),java.sql.Types.VARCHAR);
      cursor=(String)page.get("nextHandoffId");
      if(offset<10000){
        assertThat(page).containsEntry("items",List.of()).containsEntry("outcome",SearchOutcome.PARTIAL);
        assertThat(cursor).isNotBlank();
      }else{
        assertThat(page.get("items").toString()).contains("key110001").doesNotContain("key110000");
        assertThat(cursor).isNull();
      }
    }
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

  @Test void scanDeadlineAfterDeniedWindowCanResumeWithoutDisclosingItsKey(){
    service.searchMs=0;
    when(result.listOfRows()).thenReturn(List.of(row(1),row(2),row(3)),List.of(row(3)));
    var page=service.chatSearch("T",1,null,null,reader("u"));
    assertThat(page.items()).isEmpty();
    assertThat(page.outcome()).isEqualTo(SearchOutcome.PARTIAL);
    assertThat(page.nextCursor()).isNotBlank();
    service.searchMs=5000;
    var tail=service.chatSearch("T",1,page.nextCursor(),null,user);
    verify(sql).param("a",new UUID(0,2),java.sql.Types.OTHER);
    assertThat(tail.items()).extracting("urbanObjectId").containsExactly(new UUID(0,3));
    assertThat(tail.nextCursor()).isNull();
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
    doReturn(visible).when(lots).project(any(),anyString(),any());
    String history=null,links=null;
    for(int page=0;page<=100;page++){
      var versions=new ArrayList<Map<String,Object>>();
      var edges=new ArrayList<Map<String,Object>>();
      int offset=page*100;
      for(int n=offset+1;n<=Math.min(10001,offset+101);n++){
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
      anchor.put("lot_body",page==100?"{\"labels\":[{\"labelId\":\"OPEN\"}]}":"{}");
      doReturn(Optional.of(anchor)).when(lots).current(eq(id),any());
      when(result.listOfRows()).thenReturn(versions,List.of(origin),edges);
      var versionsPage=service.history(id,100,history,null,user);
      var edgesPage=service.relationships(id,100,links,user);
      assertThat(revision.get()).isEqualTo(page==0?Long.MAX_VALUE:10002L-offset);
      assertThat(edge.get()).isEqualTo(offset);
      history=versionsPage.nextCursor();
      links=edgesPage.nextCursor();
      assertThat(versionsPage.items()).hasSize(page==100?1:0);
      assertThat(edgesPage.items()).hasSize(page==100?1:0);
      if(page==100){
        assertThat(history).isNull();
        assertThat(links).isNull();
      }else{
        assertThat(history).isNotBlank();
        assertThat(links).isNotBlank();
      }
    }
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
    when(result.listOfRows()).thenReturn(List.of(Map.of("revision",2L,"canonical_type","T","_policy_source","s","_policy_job","j"),Map.of("revision",1L)));
    var page=lots.history(origin,Long.MAX_VALUE,null,1,user);
    assertThat(page.items()).isEmpty();
    assertThat(page.partial()).isTrue();
    assertThat(page.nextCursor()).isNotBlank();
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
    verify(sql).param("m",2);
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
    verify(sql).param("limit",2);
    assertThat(spatial.envelope("WITHIN",1,1,1.01,1.01,"EPSG:4326","T",1,user).truncated()).isFalse();
  }
}
