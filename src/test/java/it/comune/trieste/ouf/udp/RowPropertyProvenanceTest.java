package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;

import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class RowPropertyProvenanceTest {
  private static final String URL="https://citation.invalid/document?edition=2";

  @Test void absentExtensionLeavesTheOriginalEnvelopeValid() {
    assertThat(RowPropertyProvenance.approved(Map.of(),Map.of())).isEmpty();
  }

  @Test void invalidCivilDateIsRejectedBeforeAdmission() {
    assertThatThrownBy(()->RowPropertyProvenance.validateEnvelope(envelope(URL,"2026-02-29")))
        .hasMessage("UDP_PROPERTY_PROVENANCE_INVALID");
  }

  @Test void percentEncodedCredentialParameterIsRejectedWithASafeCode() {
    String invalid=URL+"&access_%2574oken=fixture";
    assertThatThrownBy(()->RowPropertyProvenance.validateEnvelope(envelope(invalid,"2026-02-28")))
        .hasMessage("UDP_PROPERTY_PROVENANCE_INVALID");
  }

  @Test void duplicateApprovedMappingsAreRejected() {
    var rule=mapping("SOURCE_URL","citation","OPEN");
    assertThatThrownBy(()->RowPropertyProvenance.approved(envelope(URL,"2026-02-28"),
        bundle(List.of(rule,rule,mapping("CONSULTED_ON","consultation","OPEN")))))
        .hasMessage("UDP_PROPERTY_PROVENANCE_UNAPPROVED");
  }

  @Test void lineageRequiresSourcePermissionAndTheSpecificColumnLabel() {
    var approved=RowPropertyProvenance.approved(envelope(URL,"2026-02-28"),
        bundle(List.of(mapping("SOURCE_URL","citation","RESTRICTED"),mapping("CONSULTED_ON","consultation","OPEN"))));
    var sourceReader=new ServingAuthorizationContext("HUMAN","reader","tenant",
        Set.of("lineage.source.read"),Set.of("OPEN"),"decision","correlation");
    var propertyReader=new ServingAuthorizationContext("HUMAN","reader","tenant",
        Set.of("lineage.property.read"),Set.of("OPEN","RESTRICTED"),"decision","correlation");
    var scope=Map.of("sourceRef","source");
    assertThat(RowPropertyProvenance.visible(approved,sourceReader,"object",scope))
        .containsEntry("row",Map.of("consultedOn",Map.of("value","2026-02-28","sourceField","consultation","scope","ROW")));
    assertThat(RowPropertyProvenance.visible(approved,propertyReader,"object",scope)).isEmpty();
  }

  @Test void aMissingOrInvalidColumnLabelRejectsTheRowEvidence() {
    var consultation=mapping("CONSULTED_ON","consultation","OPEN");
    var citation=Map.<String,Object>of("type","SOURCE_URL","target","ROW","sourceField","citation");
    assertThatThrownBy(()->RowPropertyProvenance.approved(envelope(URL,"2026-02-28"),
        bundle(List.of(citation,consultation)))).hasMessage("UDP_PROPERTY_PROVENANCE_UNAPPROVED");
    for(String invalid:List.of("","PUBLIC","restricted")){
      assertThatThrownBy(()->RowPropertyProvenance.approved(envelope(URL,"2026-02-28"),
          bundle(List.of(mapping("SOURCE_URL","citation",invalid),consultation))))
          .hasMessage("UDP_PROPERTY_PROVENANCE_UNAPPROVED");
    }
  }

  private static Map<String,Object> bundle(List<Map<String,Object>> mappings) {
    return Map.of("provenanceMappings",Map.of("version",1,"mappings",mappings));
  }

  private static Map<String,Object> mapping(String type,String sourceField,String label) {
    return Map.of("type",type,"target","ROW","sourceField",sourceField,"accessLabel",label);
  }

  private static Map<String,Object> envelope(String url,String date) {
    return Map.of("operation","UPSERT","apiObservation",Map.of(),RowPropertyProvenance.FIELD,Map.of(
        "version",1,"row",Map.of("sourceUrl",Map.of("value",url,"sourceField","citation"),
            "consultedOn",Map.of("value",date,"sourceField","consultation"))));
  }
}
