package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class CodelistV3Test {
  static final Path ROOT=Path.of("contracts","ouf.codelist.v3");
  static ObjectNode fixture(String name)throws Exception{
    return (ObjectNode)decode(Files.readAllBytes(ROOT.resolve(name)));
  }

  static ObjectNode vector(String name)throws Exception{
    var base=fixture("index.json");
    base.setAll(fixture("vectors/"+name+".json"));
    return base;
  }

  static CodelistV2 reader(JsonNode base){
    var r=VocabularyMemory.compile(base);
    r.verifyEvidence(base.get("receipt"),base.get("evidence"));
    return r;
  }

  @Test void everyNegotiation()throws Exception{
    for(var n:decode(Files.readAllBytes(ROOT.resolve("negotiation.json")))){
      var message=n.get("message");
      String result="ACCEPT";
      try{CodelistV2.negotiate(message,str(message,"stage"),str(n,"pinned"),n.get(CodelistV2.V3.equals(str(n,"pinned"))?"supportsV3":"supportsV2").booleanValue());}
      catch(IllegalArgumentException refused){result=refused.getMessage();}
      assertEquals(str(n,"expected"),result);
    }
  }

  /** Nothing is wrong with the data: the attempt is repeated until it passes. */
  private static void waits(org.junit.jupiter.api.function.Executable work){
    assertTrue(LotRetry.of(assertThrows(RuntimeException.class,work)).temporary());
  }

  @Test void whatIsApprovedWaitsWhileItsVersionIsSwitchedOff()throws Exception{
    var off=new LotContract(new FrozenContractValidator(JSON));
    off.codes=new CodelistIndexCache("",false);
    off.codes.configureV2(false,1<<24);
    off.pending=new CodelistPendingRepository(null,java.util.Base64.getEncoder().encodeToString(new byte[32]));
    for(var vector:java.util.List.of(vector("08-intersection"),CodelistV2Test.vector("08-intersection"))){
      var bundle=CodelistV2FlowTest.candidate(vector).get("mapping");
      waits(()->off.publication(bundle));
      waits(()->off.codes.version(bundle));
    }
    try(var file=getClass().getResourceAsStream("/codelist-v3-lot/no-key.json")){
      var lot=decode(file.readAllBytes());
      for(var message:lot.required("handoffs"))
        if(CodelistV2Profiles.handoff(message.get("payload")))waits(()->off.envelope(message,true));
      waits(()->off.verifyStoredMapping(lot.required("bundle")));
    }
    // Two versions in one mapping are a defect of the mapping, whatever is switched on.
    var mixed=(ObjectNode)CodelistV2FlowTest.candidate(vector("08-intersection")).get("mapping").deepCopy();
    ((com.fasterxml.jackson.databind.node.ArrayNode)mixed.get("include")).add(
        CodelistV2FlowTest.candidate(CodelistV2Test.vector("08-intersection")).at("/mapping/include/0"));
    assertFalse(LotRetry.of(assertThrows(RuntimeException.class,()->off.publication(mixed))).temporary());
  }

  @Test void separateFlagsAndColdReplay(@org.junit.jupiter.api.io.TempDir Path directory)throws Exception{
    var vector=vector("08-intersection");
    var candidate=CodelistV2FlowTest.candidate(vector);
    var bundle=candidate.get("mapping");
    var files=new CodelistIndexCache(directory.toString(),false);
    files.configureV2(true,1<<24);
    waits(()->files.version(bundle));
    files.v3Enabled=true;
    files.configureV2(false,1<<24);
    var second=CodelistV2FlowTest.candidate(CodelistV2Test.vector("08-intersection")).get("mapping");
    waits(()->files.version(second));
    files.v2.prepare(candidate,new CodelistV2FlowTest.Source(vector));
    var restart=new CodelistIndexCache(directory.toString(),false);
    restart.v3Enabled=true;
    restart.configureV2(false,1<<24);
    restart.v2.prepare(candidate,null);
    var reader=restart.readers(bundle).get(str(vector.at("/published/rule"),"field"));
    for(var c:vector.get("cases"))assertEquals(c.get("expected"),reader.resolveV2(c.get("input")));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void graphRechecksEveryClassAndTuple(boolean third)throws Exception{
    var v=third?vector("08-intersection"):CodelistV2Test.vector("08-intersection");
    var rule=(ObjectNode)v.at("/published/rule");
    String field=str(rule,"field");
    ((ObjectNode)rule.get("target")).put("node","record");
    ((ObjectNode)v.get("published")).put("ruleHash",hash(rule));
    var resolver=VocabularyMemory.compile(v);
    var b=(ObjectNode)CodelistV2FlowTest.candidate(v).get("mapping");
    ((ObjectNode)b.get("source")).put("mode","CSV").putObject("unitProfileRef").put("unitRef","test");
    b.put("changeRepresentationProfile","FULL_SNAPSHOT");
    b.putArray("nodes");
    b.putArray("obligations");
    b.putArray("projections").addObject().put("typeCode","T").put("node","record").put("step",0)
        .put("resolutionStrategy","SOURCE");
    var group=b.putArray("groups").addObject().put("id","all").put("action","INCLUDE").put("classIri","urn:test");
    group.putArray("key");
    group.putArray("when");
    String iri=str(rule.get("target"),"propertyIri");
    var rows=new ArrayList<LotGraph.Contribution>();
    for(int n:new int[]{0,1,2,3,1,2}){
      var id=UUID.randomUUID();
      var raw=JSON.createObjectNode();
      ArrayNode input=v.get("cases").get(n).get("input").deepCopy();
      for(var cell:input)raw.set(str(cell,"field"),cell.get("original"));
      if(rows.size()==5)input.remove(1);
      var proof=resolver.resolve(input);
      var p=JSON.createObjectNode().put("operation","UPSERT").put("lineageId",id.toString()).put("handoffId",id.toString());
      p.putObject("sourceIdentity").put("sourceObjectId",id.toString()).put("typeCode","T");
      p.putObject("lotOccurrence").put("node","record").put("group","all").put("step",0)
          .put("ordinal",rows.size()).putArray("indices");
      p.putArray("dataAccessLabels").addObject().put("labelId","OPEN");
      var canonical=p.putObject("canonicalPayload");
      if(proof.has("iri"))canonical.set(iri,proof.get("iri"));
      p.putObject("codeResolutions").set(iri,proof);
      rows.add(new LotGraph.Contribution(id,p,raw));
    }
    if(third)assertEquals(4,resolver.engine.<Integer>search(CodelistV3.Search::cached));
    var event=JSON.createObjectNode().put("status","COMPLETE").put("handoffCount",6).put("represented",6).put("rows",6);
    event.putObject("lot");
    event.putArray("reviews");
    event.putArray("anomalies").addObject().put("field",field).put("code","DOUBT").put("count",2);
    event.putObject("pendingSummary").put("occurrences",2).put("codes",1);
    var metric=event.putArray("measures").addObject().put("field",field).put("distinct",3).put("observations",4).put("missing",2);
    metric.putArray("distribution");
    var coverage=metric.putObject("coverage");
    coverage.put("matched",1).put("unmatched",2).put("ambiguous",0)
        .put("matchedRows",1).put("unmatchedRows",3).put("ambiguousRows",0);
    var summary=metric.putObject("summary").put("contract","ouf.codelist.summary.v3").put("status","VERIFIED_PARTIAL")
        .put("route","4").put("meaning","1").put("explanation","2");
    summary.putObject("rows").put("total",6).put("positive",1).put("negative",1).put("doubt",2).put("missing",2);
    summary.putObject("distinct").put("total",4).put("positive",1).put("negative",1).put("doubt",1).put("missing",1);
    var readers=Map.of(field,new CodelistValueVerifier(resolver));
    if(!third){
      metric.remove("summary");
      ((ObjectNode)event.get("pendingSummary")).put("occurrences",3).put("codes",2);
      event.putArray("anomalies").addObject().put("field",field).put("code","REQUIRED").put("count",2);
      event.withArray("anomalies").addObject().put("field",field).put("code","UNRESOLVED_CODE").put("count",3);
      LotParts.build(rows,Map.of(),b,event);
      metric.put("missing",1);
      assertThrows(IllegalArgumentException.class,()->LotParts.build(rows,Map.of(),b,event));
      return;
    }
    var result=LotParts.build(rows,readers,b,event);
    for(int i=0;i<rows.size();i++){
      var object=result.get("objects").get(rows.get(i).urban().toString());
      assertEquals(i==0,object.path("properties").has(iri));
    }
    ((ObjectNode)summary.get("distinct")).put("missing",2).put("total",5);
    assertThrows(IllegalArgumentException.class,()->LotParts.build(rows,readers,b,event));
    ((ObjectNode)summary.get("distinct")).put("missing",1).put("total",4);
    var doubt=(ObjectNode)rows.get(1).payload().get("codeResolutions").get(iri);
    doubt.putArray("alternatives").add("urn:other");
    assertThrows(IllegalArgumentException.class,()->LotParts.build(rows,readers,b,event));
  }

  @Test void offeredEntriesSayWhenTheyAreNoLongerInForce()throws Exception{
    var offered=JSON.createArrayNode();
    for(String id:List.of("a","b","c","l"))offered.add("urn:fixture:"+id);
    var index=VocabularyMemory.index(vector("04-label"));
    java.util.function.Function<String,List<String>> details=day->CodelistDoubts.options(index,offered,java.time.LocalDate.parse(day))
        .valueStream().map(o->o.get("detail").textValue()).toList();
    assertEquals(List.of("007","002","non più in vigore dal 01/03/2020 · 007","non più in vigore dal 01/03/2020 · 012"),
        details.apply("2026-01-01"));
    assertEquals(List.of("007","002","007","012"),details.apply("2020-02-29"));
    // The note stays when only the identifier tells two entries apart.
    var twins=JSON.createArrayNode().add("urn:fixture:c").add("urn:fixture:c");
    for(var twin:CodelistDoubts.options(index,twins,java.time.LocalDate.parse("2026-01-01")))
      assertEquals("non più in vigore dal 01/03/2020 · urn:fixture:c",str(twin,"detail"));
  }

  @Test void onlyTheCurrentEngineOffersACompleteList()throws Exception{
    assertTrue(CodelistV3.current(vector("04-label").at("/published/rule")));
    assertFalse(CodelistV3.current(vector("13-earlier-engine").at("/published/rule")));
    assertTrue(CodelistV3.current(CodelistV2Test.vector("08-intersection").at("/published/rule")));
  }

  @Test void sharedDocuments()throws Exception{
    try(var files=Files.list(ROOT.resolve("vectors"))){
      for(var file:files.toList()){
        var base=fixture("index.json");
        base.setAll(fixture("vectors/"+file.getFileName()));
        var r=reader(base);
        for(var c:base.get("cases")){
          var actual=r.resolve(c.get("input"));
          assertTrue(actual.equals(c.get("expected")),"OUTCOME_MISMATCH");
          r.verify(c.get("input"),actual,actual.get("iri"));
          var altered=actual.deepCopy().put("reason","FIELD_MISSING".equals(actual.path("reason").textValue())?"NOT_FOUND":"FIELD_MISSING");
          assertThrows(IllegalArgumentException.class,()->r.verify(c.get("input"),altered,actual.get("iri")));
          if(actual.has("alternatives")){
            var changed=actual.deepCopy();
            changed.putArray("alternatives").add("urn:other");
            assertThrows(IllegalArgumentException.class,()->r.verify(c.get("input"),changed,null));
          }
          if(actual.has("iri")){
            var forged=actual.deepCopy();
            forged.put("ruleVersion",actual.get("ruleVersion").asLong()+1);
            assertThrows(IllegalArgumentException.class,()->r.verify(c.get("input"),forged,actual.get("iri")));
          }
        }
        for(var reject:base.get("reject")){
          var changed=base.deepCopy();
          String path=str(reject,"path");
          int end=path.lastIndexOf('/');
          var parent=changed.at(path.substring(0,end));
          var key=path.substring(end+1);
          if(parent.isArray())((ArrayNode)parent).set(Integer.parseInt(key),reject.get("set"));
          else ((ObjectNode)parent).set(key,reject.get("set"));
          assertEquals(str(reject,"error"),assertThrows(IllegalArgumentException.class,()->reader(changed)).getMessage());
        }
      }
    }
  }

}
