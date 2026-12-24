package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistV2Test.vector;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.nio.file.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class CodelistV2LotTest {
  @Test void ingestionLots()throws Exception{
    var location=getClass().getResource("/codelist-v2-lot");
    if(location==null)return;
    var root=Path.of(location.toURI());
    try(var files=Files.walk(root)){
      for(var file:files.filter(Files::isRegularFile).filter(p->p.toString().endsWith(".json")).sorted().toList())
        verifyLot(decode(Files.readAllBytes(file)));
    }
  }

  static void verifyLot(JsonNode vector)throws Exception{
    var b=vector.required("bundle");
    var expected=vector.required("expected");
    var event=expected.required("outcome");
    var records=vector.required("records");
    var resolutions=expected.required("resolutions");
    assertEquals(records.size(),resolutions.size());
    var reader=CodelistV2Test.reader(vector);
    var field=str(vector.at("/published/rule"),"field");
    var iri=str(vector.at("/published/rule/target"),"propertyIri");
    var readers=Map.of(field,new CodelistValueVerifier(reader));
    var rows=new ArrayList<LotGraph.Contribution>();
    var contract=new LotContract(new FrozenContractValidator(JSON));
    contract.codes=new CodelistIndexCache("",false);
    contract.codes.configureV2(true,1000000);
    contract.envelope(event,false);
    report(b,event);
    for(var message:expected.required("handoffs")){
      contract.envelope(message,true);
      var p=message.required("payload");
      int n=Math.toIntExact(LotOccurrence.parse(p).ordinal());
      var row=records.required(n);
      CodelistPendingService.verify(b,p,row,readers);
      var proof=CodelistPendingService.single(p.path("codeResolutions").path(iri));
      rows.add(new LotGraph.Contribution(UUID.randomUUID(),p,row));
      if(!p.at("/lotOccurrence/node").equals(vector.at("/published/rule/target/node")))continue;
      var resolution=resolutions.required(n);
      if(resolution.isNull())assertTrue(proof.isMissingNode());
      else{
        assertTrue(proof.equals(resolution));
        assertTrue(reader.resolve(proof.required("originals")).equals(resolution));
      }
    }
    LotParts.build(rows.reversed(),Map.of(),b,event);
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void countsOriginalTuplesIncludingPeriod(boolean csv)throws Exception{
    var v=vector("07-collision");
    var rule=(ObjectNode)v.at("/published/rule");
    String field=csv?"code":"/code",day=csv?"when":"/when";
    rule.put("field",field).putArray("dependsOn").add(day);
    for(var route:rule.get("routes"))((ObjectNode)route).put("field",field);
    ((ObjectNode)rule.get("target")).put("node","record");
    ObjectNode validity=vector("10-time").at("/published/rule/validity").deepCopy();
    rule.set("validity",validity.put("field",day));
    ((ObjectNode)v.get("published")).put("ruleHash",hash(rule));
    var resolver=new CodelistV2(v.get("published"),new CodelistV2Index(v.get("manifest"),v.get("pages")));
    var b=(ObjectNode)CodelistV2FlowTest.candidate(v).get("mapping");
    ((ObjectNode)b.get("source")).put("mode",csv?"CSV":"SCHEMA").putObject("unitProfileRef").put("unitRef","test");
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
    String[][] inputs={{null,null},{"",null},{"007","2001-01-01"},{"007","2024-01-01"},
        {"007","2024-01-02"},{"007","2024-01-01"},{"007",null},{" ", "2024-01-01"},{"007",null}};
    for(var pair:inputs){
      var id=UUID.randomUUID();
      var raw=JSON.createObjectNode().put("code",pair[0]).put("when",pair[1]);
      var input=JSON.createArrayNode();
      var code=JSON.createObjectNode().put("field",field).put("original",pair[0]);
      var date=JSON.createObjectNode().put("field",day).put("original",pair[1]);
      if(rows.size()==8)input.add(code);
      else if(rows.size()==5)input.add(date).add(code);
      else input.add(code).add(date);
      var proof=resolver.resolve(input);
      var p=JSON.createObjectNode().put("operation","UPSERT").put("lineageId",id.toString()).put("handoffId",id.toString());
      p.putObject("sourceIdentity").put("sourceObjectId",id.toString()).put("typeCode","T");
      p.putObject("lotOccurrence").put("node","record").put("group","all").put("step",0)
          .put("ordinal",rows.size()).putArray("indices");
      p.putArray("dataAccessLabels").addObject().put("labelId","OPEN");
      var canonical=p.putObject("canonicalPayload");
      if(proof.has("iri"))canonical.set(iri,proof.get("iri"));
      if(pair[0]!=null)p.putObject("codeResolutions").set(iri,proof);
      rows.add(new LotGraph.Contribution(id,p,raw));
    }
    var event=JSON.createObjectNode().put("status","COMPLETE").put("handoffCount",9).put("represented",9).put("rows",9);
    event.putObject("lot");
    event.putArray("reviews");
    event.putArray("anomalies").addObject().put("field",field).put("code","UNRESOLVED_CODE").put("count",6);
    event.putObject("pendingSummary").put("occurrences",6).put("codes",4);
    var metric=event.putArray("measures").addObject().put("field",field).put("distinct",5).put("observations",7).put("missing",2);
    metric.putArray("distribution");
    metric.putObject("coverage").put("matchedRows",1).put("matched",1).put("unmatchedRows",6)
        .put("unmatched",4).put("ambiguous",2).put("ambiguousRows",3);
    var readers=Map.of(field,new CodelistValueVerifier(resolver));
    for(var row:rows)CodelistPendingService.verify(b,row.payload(),row.record(),readers);
    var result=LotParts.build(rows.reversed(),Map.of(),b,event);
    for(var row:rows.subList(0,2))assertFalse(result.get("objects").get(row.urban().toString()).has("conceptStatus"));
    for(var key:List.of("unmatched","ambiguous")){
      var coverage=(ObjectNode)metric.get("coverage");
      int n=coverage.get(key).asInt();
      coverage.put(key,n-1);
      assertThrows(IllegalArgumentException.class,()->LotParts.build(rows,Map.of(),b,event));
      coverage.put(key,n);
    }
    ((ObjectNode)event.get("pendingSummary")).put("codes",2);
    assertThrows(IllegalArgumentException.class,()->LotParts.build(rows,Map.of(),b,event));
  }
}
