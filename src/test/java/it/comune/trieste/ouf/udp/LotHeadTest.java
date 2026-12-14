package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Objects;
import org.junit.jupiter.api.Test;

class LotHeadTest {
  @Test void frozenC8ProjectionPreservesWireProofsAndNativePartition() throws Exception {
    try(var resource=LotHeadTest.class.getResourceAsStream("/exchange/lot-head.json")){
      var c8=decode(Objects.requireNonNull(resource).readAllBytes());
      assertThat(hash(c8)).isEqualTo("sha256:152b4f218370db17fef530fbcc595f2ce7042bfc8773d41a388623715e26384c");
      ObjectNode installed=c8.get("query").deepCopy();
      assertThat(installed.get("candidateHash").textValue()).isEqualTo(hash("candidate"));
      assertThat(installed.put("state","INSTALLED")).isEqualTo(c8.get("proof"));
      var query=c8.get("Q");
      var scope=query.get("scope");
      String nativeKey=hash(List.of(str(scope,"tenant"),str(scope,"sourceId"),str(scope,"typeCode"),str(query,"partitionKey")));
      JsonNode prior=query.deepCopy();
      ((ObjectNode)prior).put("sequenceNo",0).putNull("lotId").putNull("ingestionRunId")
          .putNull("outcomeHash").putNull("visibleHash");
      int sequence=0;
      for(var entry:c8.get("commands")){
        var lot=entry.get("lot");
        assertThat(entry.get("base")).isEqualTo(prior);
        assertThat(lot.get("baseVisibleHash")).isEqualTo(prior.get("visibleHash"));
        assertThat(LotIntake.Scope.of(lot).partition()).isEqualTo(nativeKey);
        assertThat(LotIntake.Scope.partition(query)).isEqualTo(nativeKey);
        assertThat(hash(JSON.createObjectNode().set("lot",lot))).isEqualTo(entry.get("commandHash").textValue());
        String outcome=hash("outcome-"+(++sequence));
        ObjectNode result=query.deepCopy();
        prior=result.put("sequenceNo",sequence).put("lotId",str(lot,"lotId")).put("ingestionRunId",str(lot,"ingestionRunId"))
            .put("outcomeHash",outcome).put("visibleHash",hash(List.of("visible",outcome)));
        if(sequence==1)assertThat(prior).isEqualTo(c8.get("firstResult"));
      }
      var successor=(ObjectNode)query.deepCopy();
      ((ObjectNode)successor.get("scope")).put("bundleRef","other").put("bundleVersion","2");
      assertThat(LotIntake.Scope.partition(successor)).isEqualTo(nativeKey);
    }
  }
}
