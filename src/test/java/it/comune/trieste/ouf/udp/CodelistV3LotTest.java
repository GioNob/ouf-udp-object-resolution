package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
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
      items.add(new LotGraph.Contribution(UUID.nameUUIDFromBytes(str(p,"handoffId").getBytes()),p,record));
    }
    return new LotGraph(bundle,lot.required("outcome")).build(items.reversed(),readers);
  }

  @ParameterizedTest @ValueSource(strings={"optional-key","no-key"})
  void ingestionLots(String name)throws Exception{
    try(var file=getClass().getResourceAsStream("/codelist-v3-lot/"+name+".json")){
      graph(decode(file.readAllBytes()));
    }
  }
}
