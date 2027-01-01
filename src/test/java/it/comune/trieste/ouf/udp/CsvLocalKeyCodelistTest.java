package it.comune.trieste.ouf.udp;

import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

/** A file with a local key and a controlled vocabulary, as Onboarding compiles it from synthetic data. */
class CsvLocalKeyCodelistTest {
  private JsonNode fixture()throws Exception{
    try(var input=getClass().getResourceAsStream("/csv-local-key-codelist-v2.json")){
      return LotContract.decode(input.readAllBytes());
    }
  }
  private ObjectNode property(JsonNode fixture){
    return (ObjectNode)fixture.at("/publication/semanticMapping/propertyMappings/1");
  }
  @Test void theNativeMappingKeepsThreeFieldsWithAVocabulary()throws Exception{
    var valid=fixture();
    PublishedRuntimeConfiguration.nativeVocabularies(valid.get("mapping"),valid.get("publication"));
    var other=fixture();
    property(other).put("valueMapRef","urn:ouf:codelist:map:other");
    assertThrows(RuntimeException.class,()->PublishedRuntimeConfiguration.nativeVocabularies(other.get("mapping"),other.get("publication")));
    var identity=fixture();
    property(identity).put("transform","IDENTITY");
    assertThrows(RuntimeException.class,()->PublishedRuntimeConfiguration.nativeVocabularies(identity.get("mapping"),identity.get("publication")));
    var plain=fixture();
    ((com.fasterxml.jackson.databind.node.ArrayNode)plain.at("/mapping/include")).remove(0);
    assertThrows(RuntimeException.class,()->PublishedRuntimeConfiguration.nativeVocabularies(plain.get("mapping"),plain.get("publication")));
  }
}
