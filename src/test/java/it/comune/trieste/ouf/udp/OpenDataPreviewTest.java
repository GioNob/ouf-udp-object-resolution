package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataSelection.Part.FILE;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class OpenDataPreviewTest extends OpenDataFixture {
  final OpenDataState state=new OpenDataState(spy(new LotServing(null)),CONFIG);
  final OpenDataRows rows=spy(new OpenDataRows(new TransactionTemplate(mock(PlatformTransactionManager.class)),state,null,null,null));
  final OpenDataPreview preview=spy(new OpenDataPreview(rows));
  final ServingAuthorizationContext viewer=new ServingAuthorizationContext("HUMAN","a","t",
      Set.of("urban.object.search","urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","c");
  final OpenDataTable schema=table(Map.of(TEXT,STRING,CODE,CONTROLLED,LINK,STRING));
  final ObjectNode request=draft(TEXT,CODE);
  final AtomicInteger reads=new AtomicInteger();
  final AtomicInteger loaded=new AtomicInteger();

  private ObjectNode page(List<Row> input,int visible,boolean denyCode,OpenDataSelection.Part part){
    return page(input,visible,denyCode,part,JSON.nullNode());
  }

  private ObjectNode page(List<Row> input,int visible,boolean denyCode,OpenDataSelection.Part part,
                          com.fasterxml.jackson.databind.JsonNode cursor){
    var selector=JSON.createObjectNode().put("part",part.name());
    var source=mock(OpenDataSource.class);
    when(source.generation()).thenReturn(new LotServing.Generation("lot",1,"h",input.size(),"shown",0,0,null));
    var edition=new OpenDataState.Edition(id(0),"partition",1,request,true,"READY",null,"base","draft",1,1,"p","m",null,null);
    doReturn(new OpenDataPreview.Draft(edition,source)).when(preview).current(selector,viewer);
    doReturn(schema).when(rows).table(eq(source),any(OpenDataRule.class));
    doNothing().when(rows).verify(eq(source),anyMap());
    doAnswer(call->{
      List<UUID> ids=call.getArgument(2);
      Map<UUID,OpenDataAccess> access=call.getArgument(3);
      loaded.addAndGet(ids.size());
      return ids.stream().map(id->{
        int i=(int)id.getLeastSignificantBits();
        var body=JSON.createObjectNode().put("typeCode","T");
        var properties=body.putObject("properties");
        var row=input.get(i-1);
        if(row.values().containsKey(LINK)){
          if(row.values().get(TEXT).getFirst().read()!=null)properties.put(TEXT.iri(),"shown");
        }else properties.put(TEXT.iri(),"shown").put(CODE.iri(),"value");
        var columns=body.putObject("columnAccess");
        columns.putObject("inputs").putArray(TEXT.iri());
        ((ObjectNode)columns.get("inputs")).putArray(CODE.iri());
        ((ObjectNode)columns.get("inputs")).putArray(LINK.iri());
        columns.putObject("relations").putObject(RELATION).put("label","OPEN");
        columns.putObject("labels").put(TEXT.iri(),i<=visible?"OPEN":"RESTRICTED")
            .put(LINK.iri(),denyCode?"RESTRICTED":"OPEN")
            .put(CODE.iri(),denyCode || i>visible?"RESTRICTED":"OPEN");
        var vertex=new OpenDataAccess.Vertex(Map.of("urban_object_id",id,"current_revision_id",id,
            "visible_hash","h","canonical_type","T","_policy_source","s","_policy_job","j"),body);
        access.put(id,new OpenDataAccess(vertex,false));
        return input.get(i-1);
      }).toList();
    }).when(rows).rows(eq(source),any(),anyList(),anyMap());
    state.lots.linksChoice=true;
    var child=JSON.createObjectNode().put("parent","record");
    child.putArray("path").addObject().put("propertyIri",RELATION);
    doReturn(new LotServing.Planned("T",Map.of("T",Set.of(TEXT.iri(),CODE.iri())),Map.of(LINK.node(),child)))
        .when(state.lots).planned("h");
    try(var parts=mockStatic(OpenDataParts.class,call->{
        if(call.getMethod().getName().equals("lost"))return new LinkedHashMap<>();
        if(call.getMethod().getName().equals("offset"))return (int)call.<UUID>getArgument(3).getLeastSignificantBits()-1;
        if(!call.getMethod().getName().equals("page"))return call.callRealMethod();
        assertThat(reads.incrementAndGet()).isLessThanOrEqualTo(102);
        return input.stream().skip(call.<Integer>getArgument(2)).limit(call.<Integer>getArgument(3)).map(Row::id).toList();
      })){
      return preview.page(selector,cursor,part,viewer);
    }
  }

  @Test void deniedCriterionCannotLocateTheRowInAnyPart(){
    var c=((ObjectNode)request.get("person")).put("answer","SOME_ROWS").withArray("rowCriteria")
        .addObject().put("node",CODE.node()).put("iri",CODE.iri());
    c.putArray("known").add(NS+"a");
    c.putArray("out").add(NS+"b");
    for(String code:List.of("b","a","c")){
      var row=new Row(id(1),Map.of(TEXT,one("shown"),CODE,one(NS+code)));
      var result=new OpenDataSelection(rule(request),schema,CONFIG).select(row);
      var out=page(List.of(row),1,true,result.part());
      assertThat(out.get("items")).isEmpty();
      assertThat(out.toString()).doesNotContain(id(1).toString(),result.valueHash());
      assertThat(out.get("nextCursor").isNull()).isTrue();
    }
  }

  @Test void aCompletelyEmptyRowIsPresentOnlyWithAccessToBothColumns(){
    request.setAll(draft(TEXT,LINK));
    var empty=List.of(new Cell("",null));
    var row=new Row(id(1),Map.of(TEXT,empty,LINK,empty));
    var items=page(List.of(row),1,false,FILE).get("items");
    assertThat(items).hasSize(1);
    assertThat(items.at("/0/values")).isEqualTo(read("[\"\",\"\"]"));
    var denied=page(List.of(row),1,true,FILE);
    assertThat(denied.get("items")).isEmpty();
    assertThat(denied.toString()).doesNotContain(id(1).toString());
  }

  @Test void aChosenColumnThatThePersonCannotReadHidesTheRow(){
    var row=new Row(id(1),Map.of(TEXT,one("shown"),CODE,one(NS+"a")));
    assertThat(page(List.of(row),1,true,FILE).get("items")).isEmpty();
  }

  @Test void whoApprovesSeesWhatLeavesWithoutLearningTheReservedValues(){
    request.setAll(draft(TEXT));
    var row=new Row(id(1),Map.of(TEXT,one("shown"),CODE,one(NS+"a")));
    var other=new Row(id(1),Map.of(TEXT,one("shown"),CODE,one(NS+"b")));
    var full=new OpenDataSelection(rule(request),schema,CONFIG).select(row).valueHash();
    var out=page(List.of(row),1,true,FILE);
    assertThat(out.at("/items/0/values")).isEqualTo(read("[\"shown\"]"));
    assertThat(out.toString()).doesNotContain(full,NS+"a");
    // Two rows that differ only in a reserved value look the same: the fingerprint cannot be used to guess it.
    assertThat(out).isEqualTo(page(List.of(other),1,true,FILE));
    assertThat(page(List.of(row),1,false,FILE).at("/items/0/valueHash").asText()).isEqualTo(full);
  }

  @Test void aReservedWarningIsVisibleOnlyWithAccessToItsColumn(){
    request.setAll(draft(TEXT));
    var input=List.of(new Row(id(1),Map.of(TEXT,one("shown"),CODE,one("person@example.invalid"))));
    assertThat(page(input,1,true,FILE).at("/items/0/signals")).isEmpty();
    assertThat(page(input,1,false,FILE).at("/items/0/signals/0/signal").asText()).isEqualTo("EMAIL");
    assertThat(page(input,1,false,OpenDataSelection.Part.HELD).get("items")).isEmpty();
  }

  @Test void aLocalKeyIsNotAnAuthorizedPropertyOrAPublicFingerprint(){
    for(String local:List.of("ordinary","00012345")){
      var row=new Row(id(1),Map.of(TEXT,one("shown"),CODE,one(NS+"a")),Map.of("local",local));
      var result=new OpenDataSelection(rule(request),schema,CONFIG).select(row);
      var response=page(List.of(row),1,false,result.part());
      assertThat(response.get("items")).hasSize(1);
      assertThat(response.toString()).doesNotContain(local,result.valueHash());
    }
  }

  @Test void timeoutAtHistoryBoundaryOnlyProbesTheFirstCurrentId(){
    var data=List.of(new Row(id(1),Map.of(TEXT,one("shown"),CODE,one(NS+"a"))));
    try(var windows=ServingPagesTest.oneBlockPerRequest()){
      var first=page(data,0,false,OpenDataSelection.Part.OUT);
      assertThat(first.path("partial").asBoolean()).isTrue();
      assertThat(loaded.get()).isZero();
      var end=page(data,0,false,OpenDataSelection.Part.OUT,first.get("nextCursor"));
      assertThat(end.path("partial").asBoolean()).isFalse();
      assertThat(end.path("nextCursor").isNull()).isTrue();
      assertThat(loaded.get()).isOne();
      var empty=page(List.of(),0,false,OpenDataSelection.Part.OUT);
      assertThat(empty.path("partial").asBoolean()).isFalse();
      assertThat(empty.path("nextCursor").isNull()).isTrue();
    }
  }

  @Test void timeoutResumesWithTheUnconsumedLookahead(){
    var data=LongStream.rangeClosed(1,101).mapToObj(n->new Row(id(n),Map.of(TEXT,one("shown"),CODE,one(NS+"a")))).toList();
    try(var windows=ServingPagesTest.oneBlockPerRequest()){
      var first=page(data,0,false,FILE);
      assertThat(first.path("partial").asBoolean()).isTrue();
      assertThat(first.path("nextCursor").asText()).isNotBlank().doesNotContain(id(101).toString());
      var end=page(data,101,false,FILE,first.get("nextCursor"));
      assertThat(end.path("partial").asBoolean()).isFalse();
      assertThat(end.path("nextCursor").isNull()).isTrue();
      assertThat(end.at("/items/0/id").asText()).isEqualTo(id(101).toString());
      assertThat(loaded.get()).isEqualTo(101);
    }
  }

  @Test void privateWindowBoundaryDoesNotChangePreview(){
    var data=LongStream.rangeClosed(1,10001).mapToObj(n->new Row(id(n),Map.of(TEXT,one("shown"),CODE,one(NS+"a")))).toList();
    assertThat(page(data,0,false,FILE)).isEqualTo(page(List.of(),0,false,FILE));
    assertThat(loaded.get()).isEqualTo(10001);
  }

  @Test void deniedRowsPastOneBlockLeaveNoContinuation(){
    var data=LongStream.rangeClosed(1,151).mapToObj(n->new Row(id(n),Map.of(TEXT,one("shown"),CODE,one(NS+"a")))).toList();
    var visible=page(data,1,false,FILE);
    assertThat(visible).isEqualTo(page(data.subList(0,1),1,false,FILE));
    assertThat(visible.path("nextCursor").isNull()).isTrue();
  }

  @Test void authorizedLookaheadResumesAtTheSameId(){
    var data=LongStream.rangeClosed(1,52).mapToObj(n->new Row(id(n),Map.of(TEXT,one("shown"),CODE,one(NS+"a")))).toList();
    var first=page(data,52,false,FILE);
    assertThat(first.get("items")).hasSize(50);
    assertThat(first.get("nextCursor").isTextual()).isTrue();
    assertThat(page(data,52,false,FILE)).isEqualTo(first);
    var last=page(data,52,false,FILE,first.get("nextCursor"));
    assertThat(last.at("/items/0/id").asText()).isEqualTo(id(51).toString());
    assertThat(last.get("items")).hasSize(2);
    assertThat(last.get("nextCursor").isNull()).isTrue();
  }

  @Test void fullPageAndDeniedTailHaveFixedCost(){
    var data=LongStream.rangeClosed(1,250).mapToObj(n->new Row(id(n),Map.of(TEXT,one("shown"),CODE,one(NS+"a")))).toList();
    var out=page(data,50,false,FILE);
    assertThat(out.get("items")).hasSize(50);
    assertThat(out.get("nextCursor").isNull()).isTrue();
    assertThat(reads.get()).isEqualTo(3);
  }

  @Test void aDeniedValueCannotMoveTheCursorOrChangeAnEmptyPage(){
    var left=LongStream.rangeClosed(1,101).mapToObj(n->new Row(id(n),Map.of(TEXT,one("shown"),CODE,one(NS+"a")))).toList();
    var right=new ArrayList<>(left);
    right.set(0,new Row(id(1),Map.of(TEXT,one("shown"),CODE,one("person@example.invalid"))));
    for(var part:OpenDataSelection.Part.values()){
      reads.set(0);
      var a=page(left,101,true,part);
      var b=page(right,101,true,part);
      var nextA=a.remove("nextCursor");
      var nextB=b.remove("nextCursor");
      assertThat(a).isEqualTo(b);
      assertThat(page(left,101,true,part,nextA)).isEqualTo(page(right,101,true,part,nextB));
    }
  }

  @Test void lostAuthorityAfterTheSnapshotCancelsThePage(){
    var selector=JSON.createObjectNode().put("part","OUT");
    var source=mock(OpenDataSource.class);
    when(source.generation()).thenReturn(new LotServing.Generation("lot",1,"h",0,"shown",0,0,null));
    var edition=new OpenDataState.Edition(id(0),"partition",1,request,true,"READY",null,"base","draft",1,1,"p","m",null,null);
    doReturn(new OpenDataPreview.Draft(edition,source)).when(preview).current(selector,viewer);
    doReturn(schema).when(rows).table(eq(source),any(OpenDataRule.class));
    var lost=new LinkedHashMap<UUID,OpenDataParts.Lost>();
    lost.put(id(1),new OpenDataParts.Lost(JSON.createArrayNode(),JSON.createObjectNode()));
    var evidence=mock(OpenDataAccess.class);
    when(evidence.visible(any(),any(),any())).thenReturn(Set.of(TEXT));
    try(var parts=mockStatic(OpenDataParts.class,call->switch(call.getMethod().getName()){
          case "lost" -> lost;
          case "page" -> List.of();
          default -> call.callRealMethod();
        });var history=mockStatic(OpenDataAccess.class)){
      history.when(()->OpenDataAccess.history(eq(state),eq(source),eq(id(0)),eq(List.of(id(1))),eq(lost)))
          .thenReturn(Map.of(id(1),evidence),Map.of());
      assertThatThrownBy(()->preview.page(selector,JSON.nullNode(),OpenDataSelection.Part.OUT,viewer))
          .hasMessageContaining("409");
      history.verify(()->OpenDataAccess.history(eq(state),eq(source),eq(id(0)),eq(List.of(id(1))),eq(lost)),times(2));
    }
  }

  @Test void draftSummaryTellsTheOwnerWhatToApproveWithoutNamingReservedColumns(){
    var report=read("""
        {"rows":9,"notIncluded":3,"toDecide":1,"unique":[1],"unread":[1],"files":[{"hash":"private"}],
         "signals":[{"iri":"urn:open","open":true,"signal":"PLATE"},{"iri":"urn:reserved","open":false,"signal":"EMAIL"}]}
        """);
    var edition=new OpenDataState.Edition(id(0),"p",1,request,true,"READY",null,"base","draft",1,1,"p","m",report,null);
    var summary=edition.summary();
    for(String key:List.of("rows","notIncluded","toDecide","unique","unread"))assertThat(summary.get(key)).isEqualTo(report.get(key));
    assertThat(summary.get("files")).isEmpty();
    assertThat(summary.get("signals")).hasSize(1);
    assertThat(summary.toString()).contains("PLATE").doesNotContain("EMAIL","urn:reserved","private");
    var computing=new OpenDataState.Edition(id(0),"p",1,request,true,"COMPUTING",null,"base",null,1,1,"p","m",JSON.nullNode(),null).summary();
    assertThat(computing.get("rows").isNull()).isTrue();
    assertThat(computing.get("signals").isArray()).isTrue();
  }
}
