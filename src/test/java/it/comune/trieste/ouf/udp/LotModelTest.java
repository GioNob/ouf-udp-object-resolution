package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

class LotModelTest {
  private static final String TITLE="urn:fixture:prisma:sigla",COLOR="urn:fixture:prisma:tono",
      CODE="urn:fixture:prisma:codiceEnte",NAME="urn:fixture:prisma:nomeEnte";
  private final ObjectNode old=LotContractTest.vector("onboarding"),next=old.deepCopy();
  private LotModel.Limit compare(){
    return LotModel.compare(old.get("mapping"),LotModel.pins(old.get("publication")),
        next.get("mapping"),LotModel.pins(next.get("publication")));
  }
  @Test void changeOfReferenceAloneIsHarmless(){
    ((ObjectNode)next.at("/mapping/scope")).put("bundleRef","next");
    assertThat(compare().columns()).containsExactlyInAnyOrder(TITLE,COLOR,CODE,NAME);
    assertThat(compare().links()).containsExactly("urn:fixture:prisma:gestitoDa");
  }
  @Test void closedInputRemovesDependentValueAndLinkInBothDirections(){
    ((ObjectNode)next.at("/mapping/include/2")).put("dataAccessLabel","RESTRICTED");
    assertThat(compare().columns()).containsExactlyInAnyOrder(TITLE,COLOR);
    assertThat(compare().links()).isEmpty();
    assertThat(LotModel.compare(next.get("mapping"),LotModel.pins(next.get("publication")),
        old.get("mapping"),LotModel.pins(old.get("publication"))).columns()).containsExactlyInAnyOrder(TITLE,COLOR);
  }
  @Test void changedVocabularyReaderAndDatatypeAreNotEquivalent(){
    ((ObjectNode)next.at("/mapping/valueMaps/0/definition/entries/0")).put("concept","different");
    ((ObjectNode)next.at("/mapping/include/3")).put("reader","TEXT_NFC_TRIM_V1");
    assertThat(compare().columns()).containsExactlyInAnyOrder(TITLE,CODE);
    ((ObjectNode)next.at("/publication/extractionProfile/runtime/udp/materialization/properties/2")).put("datatype","other");
    assertThat(compare().columns()).containsExactly(TITLE);
  }
  @Test void changedKeyOrTypeResetsIdentity(){
    for(String path:new String[]{"/mapping/scope","/mapping/projections/0","/publication/extractionProfile/runtime/udp/resolution"}){
      var part=(ObjectNode)next.at(path);
      var field=path.endsWith("scope")?"typeCode":path.endsWith("0")?"classIri":"canonicalKeyProperty";
      part.put(field,"other");
      assertThat(compare().identity()).isFalse();
      assertThat(compare().columns()).isEmpty();
      part.set(field,old.at(path).get(field));
    }
    ((ObjectNode)next.at("/mapping/groups/0")).putArray("key").add("/nome");
    assertThat(compare().identity()).isFalse();
  }
  @Test void addingAColumnDoesNotChangeTheMeaningOfOtherFields(){
    var extra=next.at("/mapping/include/3").deepCopy();
    ((ObjectNode)extra).put("field","/extra");
    ((ObjectNode)extra.get("target")).put("propertyIri","urn:extra");
    ((com.fasterxml.jackson.databind.node.ArrayNode)next.at("/mapping/include")).add(extra);
    assertThat(compare().columns()).containsExactlyInAnyOrder(TITLE,COLOR,CODE,NAME);
  }
  @Test void dependencyChainAndUnprovedCyclesStayClosed(){
    for(var candidate:new ObjectNode[]{old,next}){
      ((ObjectNode)candidate.at("/mapping/include/1")).putArray("dependsOn").add("/nome");
      ((ObjectNode)candidate.at("/mapping/include/2")).putArray("dependsOn").add("/nome");
    }
    assertThat(compare().columns()).containsExactly(TITLE);
    ((ObjectNode)next.at("/mapping/include/2")).putArray("dependsOn");
    ((ObjectNode)old.at("/mapping/include/2")).putArray("dependsOn");
    ((ObjectNode)next.at("/publication/dataAccessPolicies/2")).put("label","RESTRICTED");
    assertThat(compare().columns()).containsExactly(TITLE);
  }
  @Test void csvIsOutsideTheModelContract(){
    for(var candidate:new ObjectNode[]{old,next})((ObjectNode)candidate.at("/mapping/source")).put("mode","CSV");
    assertThat(compare()).isEqualTo(LotModel.Limit.CLOSED);
  }
  @Test void massWarningNeedsANewModelAndAtLeastHalfOfAllRows(){
    assertThat(LotModel.warn(true,2,4)).isTrue();
    assertThat(LotModel.warn(true,2,5)).isFalse();
    assertThat(LotModel.warn(false,4,4)).isFalse();
    assertThat(LotModel.warn(true,0,0)).isFalse();
  }
}
