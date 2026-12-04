package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest(properties = "ouf.udp.execution.enabled=false")
class VerticalV5OracleRuntimeTest {
  private static final String FIXTURE = "urn:ouf:fixture:v5:";
  private static final String CADASTRAL_REF = "ouf:cadastralRef";
  private static final String ADDRESS = "ouf:address";
  private static final String VAT = "ouf:vatId";
  private static final String SALES_AREA = "ouf:salesArea";
  private static final String TAXABLE_AREA = "ouf:taxableArea";
  private static final String PREMISES = "ouf:CommercialPremises";
  private static final String PRACTICE = "ouf:SciaPractice";
  private static final String RELATION = "ouf:concernsPremises";

  // Fixed-clock mock snapshots and expected-v5.json come from seed 73.
  // Every SUAP row describes a practice and supplies evidence about its premises.
  // TARI rows identify distinct premises candidates, even when they share cadastral evidence.
  private static final UdpPorts.ResolutionProfile TARI_IDENTITY = nativeIdentity(PREMISES);
  private static final UdpPorts.ResolutionProfile SCIA_IDENTITY = nativeIdentity(PRACTICE);
  private static final UdpPorts.ResolutionProfile PREMISES_MATCH = new UdpPorts.ResolutionProfile(
      "COMPOSITE", "1", FIXTURE + "cadastral-match", PREMISES, "nativeKey", "nativeKey",
      new WeightedIdentity.Policy(List.of(new WeightedIdentity.Signal(CADASTRAL_REF, "EXACT", 1, null)),
          List.of(CADASTRAL_REF), null, 10, .9, .5, .1, false));
  private static final UdpPorts.MaterializationProfile PROPERTIES = new UdpPorts.MaterializationProfile(
      FIXTURE + "property-authority", List.of(
          new UdpPorts.PropertyRule(CADASTRAL_REF, CADASTRAL_REF, "string", "OPEN", List.of()),
          new UdpPorts.PropertyRule(ADDRESS, ADDRESS, "string", "OPEN", List.of()),
          new UdpPorts.PropertyRule(VAT, VAT, "string", "RESTRICTED", List.of()),
          new UdpPorts.PropertyRule(SALES_AREA, SALES_AREA, "number", "OPEN", List.of()),
          new UdpPorts.PropertyRule(TAXABLE_AREA, TAXABLE_AREA, "number", "OPEN", List.of())));
  private static final UdpPorts.RelationshipProfile RELATIONSHIPS = new UdpPorts.RelationshipProfile(
      FIXTURE + "relationship-policy", List.of(new UdpPorts.RelationshipRule(
          CADASTRAL_REF, RELATION, PREMISES, CADASTRAL_REF, "CANONICAL_KEY",
          "QUARANTINE_RELATION", "OPEN", false)));
  private static final ServingAuthorizationContext REVIEWER = new ServingAuthorizationContext(
      "HUMAN", "v5-test-reviewer", "default", Set.of("resolution.issue.read", "urban.object.read"),
      Set.of("OPEN", "RESTRICTED"), FIXTURE + "review", "v5-review");

  @DynamicPropertySource
  static void database(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", () -> required("OUF_UDP_DB_URL"));
    registry.add("spring.datasource.username", () -> required("OUF_UDP_DB_USER"));
    registry.add("spring.datasource.password", () -> required("OUF_UDP_DB_PASSWORD"));
  }

  @Autowired ObjectMapper json;
  @Autowired JdbcClient db;
  @Autowired HandoffIntakeService intake;
  @Autowired ObjectResolutionService resolution;
  @Autowired CanonicalMaterializer canonical;
  @Autowired PropertyGovernanceService propertyGovernance;
  @Autowired RelationshipReconciliation reconciliation;

  private Snapshots snapshots;

  @BeforeEach
  void prepare() throws IOException {
    db.sql("""
        truncate table ouf_udp.relationship_issue, ouf_udp.relationship_revision,
          ouf_udp.relationship_contribution, ouf_udp.urban_relationship,
          ouf_udp.property_conflict, ouf_udp.property_value,
          ouf_udp.materialization_observation, ouf_udp.property_contribution_record,
          ouf_udp.object_revision, ouf_udp.resolution_issue, ouf_udp.resolution_decision,
          ouf_udp.source_binding, ouf_udp.urban_object_record, ouf_udp.materialization_job,
          ouf_udp.handoff_event, ouf_udp.handoff_intake restart identity cascade
        """).update();
    snapshots = read("snapshots.json", Snapshots.class);
  }

  @Test
  void mapsTheWholeSuapSnapshotBeforeComparingResultsWithTheOracle() throws IOException {
    var tari = loadTariSnapshot();
    Map<String, Materialized> practices = new LinkedHashMap<>();
    for (var item : snapshots.suap()) {
      practices.put(item.id(), mapSuap(item));
    }

    var oracle = read("expected-v5.json", Oracle.class);
    assertThat(practices.keySet()).containsExactlyInAnyOrderElementsOf(
        oracle.cases().stream().map(OracleCase::suapId).toList());
    for (var scenario : oracle.cases()) {
      var practice = practices.get(scenario.suapId());
      assertThat(currentValue(practice.objectId(), CADASTRAL_REF))
          .isEqualTo(scenario.foglio() + "/" + scenario.particella());
      var expectedTargets = scenario.tributiIds().stream().map(tari::get).toList();
      switch (scenario.kind()) {
        case "solo_suap" -> assertOpenThread(scenario, practice);
        case "concorde" -> assertConcordantMerge(scenario, practice, expectedTargets);
        case "discordante" -> assertVatConflict(scenario, practice, expectedTargets);
        case "ambiguo" -> assertAmbiguousReference(scenario, practice, expectedTargets);
        default -> throw new AssertionError("Unexpected V5 oracle case: " + scenario.kind());
      }
    }
    assertThat(premises()).containsExactlyInAnyOrderElementsOf(tari.values());

    var pending = oracle.cases().stream().filter(entry -> entry.kind().equals("solo_suap")).findFirst().orElseThrow();
    var practice = practices.get(pending.suapId());
    var original = relationshipIssue(practice.handoffId());
    // This follow-up UPSERT is outside the initial V5 seed.
    var lateTarget = materialize(handoff(Source.TRIBUTI, snapshots.lateTari()), TARI_IDENTITY, "NEW_OBJECT");
    for (var item : snapshots.suap()) {
      var source = practices.get(item.id());
      reconcileNow(source);
      contributeToPremises(source, handoff(Source.SUAP, item));
    }

    assertLateTargetClosedOriginalThread(practice, original, lateTarget.objectId());
    assertThat(identityOutcomes(pending.suapId())).containsExactly("MATCH");
    assertBindings(lateTarget.objectId(), suapItem(pending), snapshots.lateTari());
    assertThat(premises()).contains(lateTarget.objectId()).containsAll(tari.values()).hasSize(tari.size() + 1);
  }

  private void assertOpenThread(OracleCase scenario, Materialized suap) {
    assertThat(scenario.tributiIds()).isEmpty();
    var original = relationshipIssue(suap.handoffId());
    assertThat(original.state()).isEqualTo("OPEN");
    assertThat(original.reason()).isEqualTo("NO_MATCH");
    assertThat(relationshipEdges(suap.objectId())).isEmpty();
    assertThat(relationshipCandidates(original.id())).isEmpty();
    assertThat(db.sql("""
        select source_value #>> '{}' from ouf_udp.relationship_contribution
        where contribution_id=:contribution
        """).param("contribution", original.contributionId()).query(String.class).single())
        .isEqualTo(scenario.foglio() + "/" + scenario.particella());
    assertThat(identityOutcomes(scenario.suapId())).isEmpty();
    assertNoPremisesBinding(scenario.suapId());

    reconcileNow(suap);
    assertThat(relationshipIssue(suap.handoffId())).isEqualTo(original);
    assertThat(relationshipEdges(suap.objectId())).isEmpty();
  }

  private void assertLateTargetClosedOriginalThread(Materialized suap, RelationshipIssue original, UUID lateTarget) {
    assertThat(relationshipIssue(suap.handoffId())).isEqualTo(
        new RelationshipIssue(original.id(), original.contributionId(), "RESOLVED", "NO_MATCH"));
    assertThat(relationshipEdges(suap.objectId())).containsExactly(new RelationshipEdge(lateTarget, "ACTIVE"));
    assertThat(db.sql("""
        select r.status, v.contribution_id from ouf_udp.urban_relationship r
        join ouf_udp.relationship_revision v on v.relationship_revision_id=r.current_revision_id
        where r.source_object_id=:object and r.relation_iri=:relation
        """).param("object", suap.objectId()).param("relation", RELATION).query().singleRow())
        .containsEntry("status", "ACTIVE").containsEntry("contribution_id", original.contributionId());
  }

  private void assertConcordantMerge(OracleCase scenario, Materialized practice, List<UUID> expectedTargets) {
    var suap = suapItem(scenario);
    var tax = onlyTariItem(scenario);
    assertThat(relationshipEdges(practice.objectId()))
        .containsExactly(new RelationshipEdge(expectedTargets.getFirst(), "ACTIVE"));
    assertThat(identityOutcomes(suap.id())).containsExactly("MATCH");
    UUID object = expectedTargets.getFirst();
    assertBindings(object, suap, tax);
    assertThat(currentValue(object, CADASTRAL_REF)).isEqualTo(scenario.foglio() + "/" + scenario.particella());
    assertThat(currentValue(object, VAT)).isEqualTo(suap.properties().get("piva_dichiarante"));
    assertThat(currentValue(object, ADDRESS)).isEqualTo(suap.properties().get("indirizzo_locale"));
    assertThat(currentValue(object, SALES_AREA)).isEqualTo(suap.properties().get("superficie_vendita_mq").toString());
    assertThat(currentValue(object, TAXABLE_AREA)).isEqualTo(tax.properties().get("superficie_tassabile_mq").toString());
    assertThat(contributions(object, CADASTRAL_REF)).extracting(Contribution::source, Contribution::nativeId)
        .containsExactlyInAnyOrder(tuple(Source.SUAP.id, suap.id()), tuple(Source.TRIBUTI.id, tax.id()));
    assertThat(contributions(object, ADDRESS)).containsExactlyInAnyOrder(
        origin(Source.SUAP, suap, "indirizzo_locale"), origin(Source.TRIBUTI, tax, "via_utenza"));
    assertThat(contributions(object, VAT)).containsExactlyInAnyOrder(
        origin(Source.SUAP, suap, "piva_dichiarante"), origin(Source.TRIBUTI, tax, "piva_intestatario"));
    assertThat(contributions(object, SALES_AREA)).containsExactly(origin(Source.SUAP, suap, "superficie_vendita_mq"));
    assertThat(contributions(object, TAXABLE_AREA)).containsExactly(origin(Source.TRIBUTI, tax, "superficie_tassabile_mq"));
    assertThat(propertyGovernance.open(REVIEWER)).noneMatch(card -> object.equals(card.get("objectId")));
  }

  private void assertVatConflict(OracleCase scenario, Materialized practice, List<UUID> expectedTargets) {
    var tax = onlyTariItem(scenario);
    var suap = suapItem(scenario);
    assertThat(relationshipEdges(practice.objectId()))
        .containsExactly(new RelationshipEdge(expectedTargets.getFirst(), "ACTIVE"));
    assertThat(identityOutcomes(suap.id())).containsExactly("MATCH");
    UUID object = expectedTargets.getFirst();
    Object publishedVat = tax.properties().get("piva_intestatario");
    Object incomingVat = suap.properties().get("piva_dichiarante");
    assertThat(incomingVat).isNotEqualTo(publishedVat);
    assertBindings(object, suap, tax);
    assertThat(currentValue(object, VAT)).isEqualTo(publishedVat);
    assertThat(contributions(object, VAT)).containsExactlyInAnyOrder(
        origin(Source.SUAP, suap, "piva_dichiarante"), origin(Source.TRIBUTI, tax, "piva_intestatario"));
    assertThat(propertyGovernance.open(REVIEWER)).singleElement().satisfies(card -> {
      assertThat(card).containsEntry("objectId", object).containsEntry("propertyIri", VAT);
      var review = propertyGovernance.review((UUID) card.get("id"), REVIEWER);
      assertThat(review).containsEntry("state", "OPEN");
      List<Map<String, Object>> candidates = json.convertValue(review.get("candidates"), new TypeReference<>() {});
      assertThat(candidates).extracting(candidate -> candidate.get("sourceId"), candidate -> candidate.get("value"))
          .containsExactlyInAnyOrder(tuple(Source.TRIBUTI.id, publishedVat), tuple(Source.SUAP.id, incomingVat));
    });
  }

  private void assertAmbiguousReference(OracleCase scenario, Materialized suap, List<UUID> expectedTargets) {
    assertThat(expectedTargets).hasSize(2).doesNotHaveDuplicates();
    var expectedCandidates = expectedTargets.stream().map(id -> "urban-object://" + id).toList();

    var issue = relationshipIssue(suap.handoffId());
    assertThat(issue.state()).isEqualTo("OPEN");
    assertThat(issue.reason()).isEqualTo("MULTIPLE_MATCHES");
    assertThat(relationshipCandidates(issue.id())).containsExactlyInAnyOrderElementsOf(expectedCandidates);
    assertThat(relationshipEdges(suap.objectId())).isEmpty();

    reconcileNow(suap);
    assertThat(relationshipIssue(suap.handoffId())).isEqualTo(issue);
    assertThat(relationshipCandidates(issue.id())).containsExactlyInAnyOrderElementsOf(expectedCandidates);
    assertThat(relationshipEdges(suap.objectId())).isEmpty();

    assertThat(identityOutcomes(scenario.suapId())).containsExactly("REVIEW_REQUIRED");
    assertThat(db.sql("""
        select candidate::uuid from ouf_udp.resolution_issue i
        join ouf_udp.resolution_decision d using (resolution_decision_id)
        cross join lateral jsonb_array_elements_text(i.candidate_refs) as refs(candidate)
        where i.handoff_id=:handoff and i.state='OPEN' and i.reason_code='AMBIGUOUS_OR_POLICY_REVIEW'
          and d.target_urban_object_id is null
        """).param("handoff", scenario.suapId()).query(UUID.class).list())
        .containsExactlyInAnyOrderElementsOf(expectedTargets);
    assertNoPremisesBinding(scenario.suapId());
  }

  private Map<String, UUID> loadTariSnapshot() {
    Map<String, UUID> objects = new LinkedHashMap<>();
    for (var item : snapshots.tributi()) {
      var target = materialize(handoff(Source.TRIBUTI, item), TARI_IDENTITY, "NEW_OBJECT").objectId();
      assertThat(currentValue(target, VAT)).isEqualTo(item.properties().get("piva_intestatario"));
      objects.put(item.id(), target);
    }
    assertThat(objects.values()).doesNotHaveDuplicates();
    return objects;
  }

  private Materialized mapSuap(Item item) {
    var premisesPayload = handoff(Source.SUAP, item);
    intake.accept(premisesPayload);
    // The test adapter gives the practice its own binding while preserving native provenance
    // on the premises contribution. Both handoffs refer to the same raw observation.
    var practicePayload = handoff(Source.SUAP, item, "scia_vicinato_practice", item.id() + "-practice");
    var practice = materialize(practicePayload, SCIA_IDENTITY, "NEW_OBJECT");
    reconciliation.accept(practice.handoffId(), practice.objectId(), practicePayload, RELATIONSHIPS);
    contributeToPremises(practice, premisesPayload);
    return practice;
  }

  private void contributeToPremises(Materialized practice, Map<String, Object> payload) {
    // A reference with no target stays pending. With candidates the same identity
    // policy either links the contribution or records an identity review.
    if (relationshipEdges(practice.objectId()).stream().noneMatch(edge -> edge.state().equals("ACTIVE"))
        && !relationshipIssue(practice.handoffId()).reason().equals("MULTIPLE_MATCHES")) {
      return;
    }
    String id = (String) payload.get("handoffId");
    var decision = resolution.resolve(id, payload, PREMISES_MATCH);
    assertThat(decision.outcome()).as("premises contribution for %s", id).isIn("MATCH", "REVIEW_REQUIRED");
    if (decision.outcome().equals("MATCH")) {
      canonical.materialize(id, decision.targetUrbanObjectId(), payload, PROPERTIES);
    }
  }

  private Materialized materialize(Map<String, Object> payload, UdpPorts.ResolutionProfile profile, String outcome) {
    String id = (String) payload.get("handoffId");
    intake.accept(payload);
    var decision = resolution.resolve(id, payload, profile);
    assertThat(decision.outcome()).as("identity decision for %s", id).isEqualTo(outcome);
    assertThat(decision.targetUrbanObjectId()).isNotNull();
    canonical.materialize(id, decision.targetUrbanObjectId(), payload, PROPERTIES);
    return new Materialized(id, decision.targetUrbanObjectId());
  }

  private static Map<String, Object> handoff(Source source, Item item) {
    return handoff(source, item, source.collection, item.id());
  }

  private static Map<String, Object> handoff(Source source, Item item, String collection, String handoffId) {
    var fields = item.properties();
    var canonical = Map.of(
        "nativeKey", source.id + "/" + item.id(),
        CADASTRAL_REF, fields.get(source.sheet) + "/" + fields.get(source.parcel),
        ADDRESS, fields.get(source.address),
        VAT, fields.get(source.vat),
        source.areaProperty, fields.get(source.area));
    return Map.ofEntries(
        Map.entry("handoffId", handoffId),
        Map.entry("ingestionId", "ingestion-" + handoffId),
        Map.entry("ingestionRunId", "v5-fixture-run"),
        Map.entry("sourceIdentity", Map.of(
            "sourceId", source.id, "typeCode", collection, "sourceObjectId", item.id(),
            "sourceRevision", Integer.toString(item.revision()), "observedAt", item.changedAt())),
        Map.entry("operation", item.op()),
        Map.entry("canonicalPayload", canonical),
        Map.entry("rawObjectRef", FIXTURE + "raw:" + item.id()),
        Map.entry("lineageId", "lineage-" + item.id()),
        Map.entry("contentHash", "sha256:" + handoffId),
        Map.entry("acquiredAt", item.changedAt()),
        Map.entry("contractRefs", Map.of(
            "sourceSchemaRef", FIXTURE + "schema:" + source.collection,
            "bundleRef", FIXTURE + "bundle:" + collection,
            "semanticPublicationSetRef", FIXTURE + "semantics",
            "adapterProfileRef", FIXTURE + "adapter",
            "relationshipResolutionStrategyRefs", List.of(FIXTURE + "relationship-policy"))),
        Map.entry("changeRepresentation", Map.of("mode", "FULL_SNAPSHOT")));
  }

  private List<UUID> premises() {
    return db.sql("select urban_object_id from ouf_udp.urban_object_record where canonical_type=:type")
        .param("type", PREMISES).query(UUID.class).list();
  }

  private List<String> identityOutcomes(String handoff) {
    return db.sql("select outcome from ouf_udp.resolution_decision where handoff_id=:handoff")
        .param("handoff", handoff).query(String.class).list();
  }

  private void assertNoPremisesBinding(String nativeId) {
    assertThat(db.sql("""
        select urban_object_id from ouf_udp.source_binding
        where source_id=:source and type_code=:collection and source_object_id=:id
        """).param("source", Source.SUAP.id).param("collection", Source.SUAP.collection)
        .param("id", nativeId).query(UUID.class).list()).isEmpty();
  }

  private void assertBindings(UUID object, Item suap, Item tax) {
    assertThat(db.sql("""
        select source_id, type_code, source_object_id from ouf_udp.source_binding
        where urban_object_id=:object and state='ACTIVE'
        """).param("object", object).query().listOfRows())
        .extracting(row -> row.get("source_id"), row -> row.get("type_code"), row -> row.get("source_object_id"))
        .containsExactlyInAnyOrder(tuple(Source.SUAP.id, Source.SUAP.collection, suap.id()),
            tuple(Source.TRIBUTI.id, Source.TRIBUTI.collection, tax.id()));
  }

  private String currentValue(UUID object, String property) {
    return db.sql("""
        select canonical_payload ->> :property from ouf_udp.urban_object_current_state
        where urban_object_id=:object
        """).param("property", property).param("object", object).query(String.class).single();
  }

  private List<Contribution> contributions(UUID object, String property) {
    return db.sql("""
        select provenance_json#>>'{sourceIdentity,sourceId}' as source,
               provenance_json#>>'{sourceIdentity,typeCode}' as collection,
               provenance_json#>>'{sourceIdentity,sourceObjectId}' as native_id,
               provenance_json->>'rawObjectRef' as raw_ref,
               provenance_json->>'lineageRef' as lineage,
               value_json #>> '{}' as value
        from ouf_udp.property_contribution_record where urban_object_id=:object and property_iri=:property
        """).param("object", object).param("property", property)
        .query((row, index) -> new Contribution(row.getString("source"), row.getString("collection"),
            row.getString("native_id"), row.getString("raw_ref"), row.getString("lineage"), row.getString("value")))
        .list();
  }

  private static Contribution origin(Source source, Item item, String nativeField) {
    return new Contribution(source.id, source.collection, item.id(), FIXTURE + "raw:" + item.id(),
        "lineage-" + item.id(), item.properties().get(nativeField).toString());
  }

  private RelationshipIssue relationshipIssue(String handoff) {
    return db.sql("""
        select issue_id, contribution_id, state, reason_code from ouf_udp.relationship_issue
        where handoff_id=:handoff and relation_iri=:relation
        """).param("handoff", handoff).param("relation", RELATION)
        .query((row, index) -> new RelationshipIssue(row.getObject("issue_id", UUID.class),
            row.getObject("contribution_id", UUID.class), row.getString("state"), row.getString("reason_code")))
        .single();
  }

  private List<String> relationshipCandidates(UUID issue) {
    return db.sql("""
        select jsonb_array_elements_text(candidate_refs) from ouf_udp.relationship_issue where issue_id=:issue
        """).param("issue", issue).query(String.class).list();
  }

  private List<RelationshipEdge> relationshipEdges(UUID source) {
    return db.sql("""
        select target_object_id, status from ouf_udp.urban_relationship
        where source_object_id=:source and relation_iri=:relation
        """).param("source", source).param("relation", RELATION)
        .query((row, index) -> new RelationshipEdge(row.getObject("target_object_id", UUID.class),
            row.getString("status"))).list();
  }

  private void reconcileNow(Materialized source) {
    assertThat(db.sql("""
        update ouf_udp.relationship_reconciliation
        set next_attempt_at='epoch'
        where handoff_id=:handoff and active
        """).param("handoff", source.handoffId()).update()).isOne();
    reconciliation.tick();
    assertThat(db.sql("""
        select next_attempt_at > timestamptz 'epoch' from ouf_udp.relationship_reconciliation
        where handoff_id=:handoff and active
        """).param("handoff", source.handoffId()).query(Boolean.class).single()).isTrue();
  }

  private Item suapItem(OracleCase scenario) {
    return snapshots.suap().stream().filter(item -> item.id().equals(scenario.suapId()))
        .findFirst().orElseThrow();
  }

  private Item onlyTariItem(OracleCase scenario) {
    assertThat(scenario.tributiIds()).hasSize(1);
    return snapshots.tributi().stream().filter(item -> item.id().equals(scenario.tributiIds().getFirst()))
        .findFirst().orElseThrow();
  }

  private <T> T read(String file, Class<T> type) throws IOException {
    try (var input = Objects.requireNonNull(getClass().getResourceAsStream("/vertical-v5/" + file), file)) {
      return json.readValue(input, type);
    }
  }

  private static UdpPorts.ResolutionProfile nativeIdentity(String canonicalType) {
    return new UdpPorts.ResolutionProfile(
        "CANONICAL_KEY", "1", FIXTURE + "native-identity", canonicalType, "nativeKey", "nativeKey");
  }

  private static String required(String name) {
    return Objects.requireNonNull(System.getenv(name), name + " required");
  }

  private record Source(String id, String collection, String sheet, String parcel, String address, String vat,
                        String area, String areaProperty) {
    static final Source SUAP = new Source("suap", "scia_vicinato", "foglio_catastale", "particella_catastale",
        "indirizzo_locale", "piva_dichiarante", "superficie_vendita_mq", SALES_AREA);
    static final Source TRIBUTI = new Source("tributi", "utenze_tari", "sezione_foglio", "numero_mappale",
        "via_utenza", "piva_intestatario", "superficie_tassabile_mq", TAXABLE_AREA);
  }

  private record Oracle(long seed, List<OracleCase> cases) {}
  private record OracleCase(@JsonProperty("case") String kind,
                            String suapId, List<String> tributiIds, String foglio, String particella) {}
  private record Snapshots(@JsonProperty("scia_vicinato") List<Item> suap,
                           @JsonProperty("utenze_tari") List<Item> tributi, Item lateTari) {}
  private record Item(String id, int revision, String op, String changedAt, Map<String, Object> properties) {}
  private record Materialized(String handoffId, UUID objectId) {}
  private record RelationshipEdge(UUID target, String state) {}
  private record RelationshipIssue(UUID id, UUID contributionId, String state, String reason) {}
  private record Contribution(String source, String collection, String nativeId, String rawRef,
                              String lineage, String value) {}
}
