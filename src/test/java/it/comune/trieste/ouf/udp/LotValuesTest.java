package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;

class LotValuesTest {
  // Fixed pairs from wt-128i ConfiguredValueTransform.resolve(id).apply(cell, 1).
  // InvalidValue -> "INVALID", absent -> null. IDENTITY and TEXT accept every string.
  static Stream<Arguments> cells() throws Exception {
    var cases=Stream.<Arguments>builder();
    CsvLotFixture.samples().fields().forEachRemaining(r->r.getValue().forEach(pair->
        cases.add(Arguments.of(r.getKey(),pair.get(0),pair.get(1)))));
    return cases.build();
  }

  @ParameterizedTest @MethodSource("cells")
  void matchesIngestion(String reader,JsonNode input,JsonNode expected){
    var actual=LotValues.scalar(reader,input);
    if(expected.isNull() || "INVALID".equals(expected.textValue())){
      assertThat(actual).isNull();
      assertThat(LotValues.missing(input)).isEqualTo(expected.isNull());
    }else{
      JsonNode wire=reader.startsWith("DECIMAL_")?JSON.createObjectNode().set("decimal",expected):expected;
      assertThat(actual).isEqualTo(wire);
    }
  }

  @Test void lotCellsAppliesAbsenceAndTransportLimitsSeparately() throws Exception {
    var samples=CsvLotFixture.samples();
    assertThat(LotValues.lotScalar("IDENTITY",samples.at("/IDENTITY/3/0"))).isNull();
    // The grouped readers accept these values. LotCells.decimal limits the handoff to 38 digits and scale 18.
    for(String reader:List.of("DECIMAL_GROUP_DOT_COMMA_V1","DECIMAL_GROUP_COMMA_DOT_V1")){
      var pair=samples.get(reader).get(4);
      assertThat(LotValues.scalar(reader,pair.get(0)).get("decimal")).isEqualTo(pair.get(1));
      assertThat(LotValues.lotScalar(reader,pair.get(0))).isNull();
    }
    assertThat(LotValues.lotScalar("DECIMAL_COMMA_V1",read("{\"decimal\":\"1.2\"}")))
        .isEqualTo(read("{\"decimal\":\"1.2\"}"));
  }

  @Test void onlyTheFrozenListExampleMayUseTheFixtureTerm(){
    var bundle=LotContractTest.vector("esempi/bundle-liste");
    LotCompatibility.plan(bundle);
    ((ObjectNode)bundle.get("roots")).put("dataset","http://www.w3.org/ns/dcat#Dataset");
    assertThatThrownBy(()->LotCompatibility.plan(bundle)).hasMessage("UDP_LOT_INVALID");
    bundle.put("bundleHash",unsigned(bundle,"bundleHash"));
    assertThatThrownBy(()->LotCompatibility.plan(bundle)).hasMessage("UDP_LOT_INVALID");
    var target=(ObjectNode)bundle.at("/include/1/target");
    target.put("propertyIri","http://purl.org/dc/terms/identifier");
    LotCompatibility.plan(bundle);
    target.put("propertyIri","urn:other:identifier");
    assertThatThrownBy(()->LotCompatibility.plan(bundle)).hasMessage("UDP_LOT_INVALID");
  }
}
