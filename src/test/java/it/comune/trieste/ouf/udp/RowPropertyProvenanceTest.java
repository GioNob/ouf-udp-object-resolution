package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.*;

class RowPropertyProvenanceTest {
  static final String URL = "https://example.org/catalogo/record?pagina=2#fonte";
  static final String DAY = "2024-02-29";
  static final String REF = "bundle://road/1";

  @Test void legacyHandoffAndOneEvidenceAreValid() {
    assertThat(RowPropertyProvenance.read(Map.of())).isEmpty();
    var handoff = handoff(Map.of("sourceUrl", field(URL,"fonte_struttura")));
    assertThat(RowPropertyProvenance.verify(handoff,bundle(defaultRules()))).containsOnlyKeys("sourceUrl");
  }

  @Test void apiProvenanceUsesTheColumnLabelApprovedInOnboarding() {
    var handoff = apiHandoff();
    var approved = OnboardingV4ProvenanceFixture.publishedFields(new ObjectMapper());
    assertThat(RowPropertyProvenance.verify(handoff,approved)).containsExactlyEntriesOf(Map.of(
        "sourceUrl",Map.of("value",URL,"sourceField","cap","scope","ROW","dataAccessLabel","SENSITIVE")));
  }

  @Test void apiProvenanceRejectsMissingInvalidAndDuplicateApprovedRules() {
    var handoff = apiHandoff();
    var fixture = OnboardingV4ProvenanceFixture.publishedFields(new ObjectMapper());
    @SuppressWarnings("unchecked")
    var approved = ((List<Map<String,Object>>)HandoffIntakeService.object(fixture,"provenanceMappings")
        .get("mappings")).getFirst();
    var withoutLabel = new LinkedHashMap<>(approved);
    withoutLabel.remove("accessLabel");
    var rules = new ArrayList<List<?>>();
    rules.add(List.of(approved,approved));
    rules.add(List.of(withoutLabel));
    for (String invalid : List.of("","PUBLIC","sensitive")) {
      var wrongLabel = new LinkedHashMap<>(approved);
      wrongLabel.put("accessLabel",invalid);
      rules.add(List.of(wrongLabel));
    }
    for (var mappings : rules) {
      var invalidBundle = new LinkedHashMap<>(fixture);
      invalidBundle.put("provenanceMappings",Map.of("version",1,"mappings",mappings));
      assertThatThrownBy(() -> RowPropertyProvenance.verify(handoff,invalidBundle))
          .hasMessage("UDP_PROPERTY_PROVENANCE_UNVERIFIED");
    }
  }

  private static Map<String,Object> apiHandoff() {
    return Map.of("operation","UPSERT","apiObservation",Map.of(),
        "sourceIdentity",Map.of("sourceId","s","typeCode","COLLECTION"),"contractRefs",Map.of("bundleRef",REF),
        RowPropertyProvenance.KEY,Map.of("version",1,"row",Map.of("sourceUrl",field(URL,"cap"))));
  }

  @Test void closedRowSchemaAcceptsLimitsAndRejectsOverflow() {
    String prefix = "https://example.org/";
    String url = prefix + "a".repeat(2048-prefix.length());
    String column = "é".repeat(256);
    assertThat(RowPropertyProvenance.read(handoff(Map.of("sourceUrl",field(url,column))))).hasSize(1);
    assertThatThrownBy(() -> RowPropertyProvenance.read(handoff(Map.of("sourceUrl",field(url+"a",column)))))
        .isInstanceOf(RowPropertyProvenance.Failure.class);
    assertThatThrownBy(() -> RowPropertyProvenance.read(handoff(Map.of("sourceUrl",field(url,column+"a")))))
        .isInstanceOf(RowPropertyProvenance.Failure.class);
  }

  @ParameterizedTest
  @MethodSource("invalidBlocks")
  void rejectsUnknownKeysAndInvalidShapes(Object block) {
    assertThatThrownBy(() -> RowPropertyProvenance.read(Map.of("propertyProvenance",block)))
        .isInstanceOf(RowPropertyProvenance.Failure.class).hasMessage("UDP_PROPERTY_PROVENANCE_INVALID");
  }

  static Stream<Object> invalidBlocks() {
    return Stream.of(Map.of(), Map.of("version",1), Map.of("version",2,"row",row(URL,DAY)),
        Map.of("version",1,"row",Map.of()), Map.of("version",1,"row",row(URL,DAY),"byProperty",Map.of()),
        Map.of("version",1,"row",Map.of("campo_privato",field(URL,"fonte_struttura"))),
        Map.of("version",1,"row",Map.of("sourceUrl",Map.of("value",URL,"sourceField","fonte","campo_privato","dato"))),
        Map.of("version",1,"row",Map.of("sourceUrl",Map.of("value",URL))),
        Map.of("version",1,"row",Map.of("sourceUrl",field(URL,""))));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "ftp://example.org/catalogo", "//example.org/catalogo", "https:/catalogo",
      "https://nome@example.org/catalogo", "https://example.org/?access_token=segnaposto",
      "https://example.org/#client%255Fsecret=segnaposto", "https://example.org/catalogo/Authorization/segnaposto",
      "https://example.org/?parametro=token%253Dsegnaposto"})
  void rejectsUnsafeUrlsWithoutIncludingTheInput(String url) {
    assertThatThrownBy(() -> RowPropertyProvenance.read(handoff(row(url,DAY))))
        .isInstanceOf(RowPropertyProvenance.Failure.class).hasMessage("UDP_PROPERTY_PROVENANCE_INVALID").hasNoCause();
  }

  @ParameterizedTest
  @ValueSource(strings = {"?authorization_code", "?Authorization-Code", "?authorization%255Fcode",
      "?code", "?state=fixture&%2563ode", "#code", "#state=fixture&%63ode"})
  void rejectsOAuthAuthorizationCodes(String parameters) {
    String url = "https://example.org/catalogo" + parameters + "=segnaposto";
    assertThatThrownBy(() -> RowPropertyProvenance.read(handoff(row(url,DAY))))
        .isInstanceOf(RowPropertyProvenance.Failure.class).hasMessage("UDP_PROPERTY_PROVENANCE_INVALID").hasNoCause();
  }

  @Test void acceptsCodeInThePathAndAsPartOfAnotherParameterName() {
    String url = "https://example.org/catalogo/code/record?status_code=published";
    assertThat(RowPropertyProvenance.read(handoff(row(url,DAY)))).containsEntry(
        RowPropertyProvenance.Kind.SOURCE_URL, new RowPropertyProvenance.Field(url,"fonte_struttura"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"0000-01-01", "2025-02-29", "2024-13-01", "2024-01-32", "2024-1-02", "2024-01-02T00:00:00Z", ""})
  void validatesCivilDate(String date) {
    assertThatThrownBy(() -> RowPropertyProvenance.read(handoff(row(URL,date))))
        .isInstanceOf(RowPropertyProvenance.Failure.class).hasNoCause();
  }

  @Test void matchesFieldTypeAndTargetAndRejectsDuplicateRowRules() {
    Map<String,Object> input = handoff(row(URL,DAY));
    var url = rule("fonte_struttura","SOURCE_URL","ROW","RESTRICTED");
    var day = rule("data_consultazione","CONSULTED_ON","ROW","OPEN");
    for (var rules : List.<List<Map<String,Object>>>of(
        List.of(rule("altra_colonna","SOURCE_URL","ROW","RESTRICTED"),day),
        List.of(rule("fonte_struttura","SOURCE_URL","https://example.org/onto/nome","RESTRICTED"),day),
        List.of(rule("fonte_struttura","CONSULTED_ON","ROW","RESTRICTED")),
        List.of(url,day,rule("altra_colonna","SOURCE_URL","ROW","OPEN")),
        List.of(url,day,url),
        List.of(url,Map.of("sourceField","data_consultazione","type","CONSULTED_ON","target","ROW")))) {
      assertThatThrownBy(() -> RowPropertyProvenance.verify(input,bundle(rules)))
          .isInstanceOf(RowPropertyProvenance.Failure.class).hasMessage("UDP_PROPERTY_PROVENANCE_UNVERIFIED");
    }
    assertThatThrownBy(() -> RowPropertyProvenance.verify(input,Map.of()))
        .isInstanceOf(RowPropertyProvenance.Failure.class);
  }

  @Test void appliesTheSourceGrantAndEachColumnLabelIndependentlyOfRaw() {
    var stored = RowPropertyProvenance.verify(handoff(row(URL,DAY)),bundle(defaultRules()));
    var id = UUID.randomUUID();
    var scope = Map.of("sourceRef","registry","propertyIri","ouf:name");
    assertThat(RowPropertyProvenance.visible(stored,id,scope,
        auth(Set.of("lineage.property.read","lineage.raw.read"),Set.of("OPEN","RESTRICTED")))).isEmpty();
    assertThat(RowPropertyProvenance.visible(stored,id,scope,
        auth(Set.of("lineage.property.read","lineage.source.read"),Set.of("OPEN"))))
        .containsOnlyKeys("consultedOn");
    assertThat(RowPropertyProvenance.visible(stored,id,scope,
        auth(Set.of("lineage.property.read","lineage.source.read"),Set.of("OPEN","RESTRICTED"))))
        .containsEntry("sourceUrl",Map.of("value",URL,"sourceField","fonte_struttura","scope","ROW"))
        .containsEntry("consultedOn",Map.of("value",DAY,"sourceField","data_consultazione","scope","ROW"));
  }

  @Test void requiresTheOriginalPublicationPinnedInRc3() {
    var handoff = new LinkedHashMap<>(handoff(row(URL,DAY)));
    handoff.remove("publicationRef");
    assertThatThrownBy(() -> RowPropertyProvenance.verify(handoff,bundle(defaultRules())))
        .isInstanceOf(RowPropertyProvenance.Failure.class);
    handoff.put("publicationRef","bundle://road/2");
    assertThatThrownBy(() -> RowPropertyProvenance.verify(handoff,bundle(defaultRules())))
        .isInstanceOf(RowPropertyProvenance.Failure.class);
  }

  @Test void rejectsDuplicateKeysBeforeBindingEitherValue() {
    var service = new HandoffIntakeService(null,new ObjectMapper(),null,null,null,false,0,"","","");
    String body = """
        {"propertyProvenance":{"version":1,"row":{"sourceUrl":
          {"value":"https://example.org/riservato","value":"https://example.org/catalogo","sourceField":"fonte"}}}}
        """;
    assertThatThrownBy(() -> service.decode(body.getBytes(StandardCharsets.UTF_8)))
        .isInstanceOf(RowPropertyProvenance.Failure.class).hasMessage("UDP_HANDOFF_JSON_INVALID").hasNoCause();
  }

  static Map<String,Object> row(String url,String day) {
    return Map.of("sourceUrl",field(url,"fonte_struttura"),"consultedOn",field(day,"data_consultazione"));
  }

  static Map<String,Object> field(String value,String column) {
    return Map.of("value",value,"sourceField",column);
  }

  static Map<String,Object> handoff(Map<String,Object> row) {
    return Map.of("sourceIdentity",Map.of("sourceId","registry","typeCode","ROAD"),
        "publicationRef",REF,"contractRefs",Map.of("bundleRef",REF),
        "propertyProvenance",Map.of("version",1,"row",row));
  }

  static List<Map<String,Object>> defaultRules() {
    return List.of(rule("fonte_struttura","SOURCE_URL","ROW","RESTRICTED"),
        rule("data_consultazione","CONSULTED_ON","ROW","OPEN"));
  }

  static Map<String,Object> rule(String column,String type,String target,String label) {
    return Map.of("sourceField",column,"type",type,"target",target,"dataAccessLabel",label);
  }

  static Map<String,Object> bundle(List<Map<String,Object>> rules) {
    return Map.of("semanticMapping",Map.of("sourceType",Map.of("sourceId","registry","typeCode","ROAD")),
        "provenanceMappings",rules);
  }

  static ServingAuthorizationContext auth(Set<String> capabilities,Set<String> labels) {
    return new ServingAuthorizationContext("AI_AGENT","fixture","default",capabilities,labels,"fixture-decision","fixture");
  }
}
