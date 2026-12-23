package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Whole lots written by Ingestion. The graph recomputes every class from the lake record. */
class CodelistV3LotTest {
  static JsonNode graph(JsonNode lot)throws Exception{
    var bundle=lot.required("bundle");
    var reader=CodelistV3Test.reader(lot);
    var readers=Map.of(str(lot.at("/published/rule"),"field"),new CodelistValueVerifier(reader));
    var contract=new LotContract(new FrozenContractValidator(JSON));
    contract.codes=new CodelistIndexCache("",false);
    contract.codes.v3Enabled=true;
    contract.codes.configureV2(true,1000000);
    contract.envelope(lot.required("outcome"),false);
    var items=new ArrayList<LotGraph.Contribution>();
    for(var message:lot.required("handoffs")){
      contract.envelope(message,true);
      var p=message.required("payload");
      var record=lot.required("records").required(Math.toIntExact(LotOccurrence.parse(p).ordinal()));
      CodelistPendingService.verify(bundle,p,record,readers);
      LotGraph.verifyProjection(bundle,message.required("lot"),p,record,JSON.createObjectNode(),readers);
      items.add(new LotGraph.Contribution(UUID.nameUUIDFromBytes(str(p,"handoffId").getBytes()),p,record));
    }
    return new LotGraph(bundle,lot.required("outcome")).build(items.reversed(),readers);
  }

  @ParameterizedTest @ValueSource(strings={"optional-key","no-key","long-cells"})
  void ingestionLots(String name)throws Exception{
    try(var file=getClass().getResourceAsStream("/codelist-v3-lot/"+name+".json")){
      graph(decode(file.readAllBytes()));
    }
  }

  @Test void onlyAnOversizedOriginalMayTravelWithoutProof()throws Exception{
    JsonNode lot;
    try(var file=getClass().getResourceAsStream("/codelist-v3-lot/long-cells.json")){lot=decode(file.readAllBytes());}
    var rule=lot.at("/published/rule");
    var readers=Map.of(str(rule,"field"),new CodelistValueVerifier(CodelistV3Test.reader(lot)));
    int omitted=0;
    for(var message:lot.required("handoffs")){
      var p=(ObjectNode)message.required("payload").deepCopy();
      if(!"record".equals(p.at("/lotOccurrence/node").textValue()))continue;
      var record=lot.required("records").required(p.at("/lotOccurrence/ordinal").intValue());
      if(p.has("codeResolutions"))p.remove("codeResolutions");
      else{
        omitted++;
        CodelistPendingService.verify(lot.get("bundle"),p,record,readers);
        ((ObjectNode)p.get("canonicalPayload")).put(str(rule.get("target"),"propertyIri"),"urn:synthetic:100002");
      }
      assertThrows(IllegalArgumentException.class,()->CodelistPendingService.verify(lot.get("bundle"),p,record,readers));
    }
    assertEquals(3,omitted);
  }

  @Test void evidenceVisitsAdjacentDatesTogether()throws Exception{
    try(var file=getClass().getResourceAsStream("/codelist-v3-lot/dated-evidence.json")){
      var reader=CodelistV3Test.reader(decode(file.readAllBytes()));
      assertTrue(reader.engine.builds<=60,"builds "+reader.engine.builds);
    }
  }
}
