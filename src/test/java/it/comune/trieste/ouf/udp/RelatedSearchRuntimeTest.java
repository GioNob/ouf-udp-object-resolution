package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static it.comune.trieste.ouf.udp.SearchReceiptFixture.RELATED_CAPABILITY;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.CapabilityDescriptor;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.Grant;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.GrantConstraints;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.PolicyBundle;
import it.comune.trieste.ouf.authorization.LocalAuthorization;
import it.comune.trieste.ouf.authorization.PrincipalContext;
import it.comune.trieste.ouf.authorization.PrincipalContext.ActorType;
import it.comune.trieste.ouf.authorization.ServletAuthorization;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import it.comune.trieste.ouf.authorization.TrustedPrincipal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.server.ResponseStatusException;

@SpringBootTest
class RelatedSearchRuntimeTest {
  @DynamicPropertySource
  static void database(DynamicPropertyRegistry registry) {
    registry.add("spring.datasource.url", () -> required("OUF_UDP_DB_URL"));
    registry.add("spring.datasource.username", () -> required("OUF_UDP_DB_USER"));
    registry.add("spring.datasource.password", () -> required("OUF_UDP_DB_PASSWORD"));
  }

  @Autowired RelatedSearchService related;
  @Autowired JdbcClient db;
  @Autowired QueryBudgetStore budgets;
  private ServingAuthorizationContext auth;
  private static final String READ = "urban.object.read";
  private static final String POLICY_TENANT = "tenant-a";
  private static final String POLICY_SUBJECT = "related-reader";
  private static final String POLICY_CLIENT = "related-client";

  @BeforeEach
  void clean() {
    db.sql("truncate table ouf_udp.query_budget,ouf_udp.serving_access_audit,ouf_udp.merge_resolution_issue,ouf_udp.merge_property_contribution_link,ouf_udp.human_resolution_decision,ouf_udp.split_resolution_issue,ouf_udp.relationship_identity_history,ouf_udp.source_binding_history,ouf_udp.object_identity_history,ouf_udp.governance_audit,ouf_udp.governance_plan,ouf_udp.spatial_resolution_issue,ouf_udp.urban_geometry_current,ouf_udp.urban_geometry,ouf_udp.relationship_issue,ouf_udp.relationship_revision,ouf_udp.relationship_contribution,ouf_udp.urban_relationship,ouf_udp.property_conflict,ouf_udp.property_value,ouf_udp.materialization_observation,ouf_udp.property_contribution_record,ouf_udp.object_revision,ouf_udp.resolution_issue,ouf_udp.resolution_decision,ouf_udp.source_binding,ouf_udp.urban_object_record,ouf_udp.materialization_job,ouf_udp.handoff_event,ouf_udp.handoff_intake restart identity cascade").update();
    auth = context("corr-related");
  }

  @Test
  void typedPatternUsesFixedJoinAndFiltersTenantLabelAndTargetType() {
    UUID street = object("street", "ouf:Street", "default");
    UUID dehor = object("dehor", "ouf:Dehor", "default");
    UUID worksite = object("worksite", "ouf:Worksite", "default");
    UUID restricted = object("pole", "ouf:LightingPole", "default");
    UUID otherTenant = object("other", "ouf:Dehor", "other");
    edge("edge-1", dehor, street, "ouf:locatedOn", "OPEN");
    edge("edge-2", worksite, street, "ouf:locatedOn", "OPEN");
    edge("edge-3", restricted, street, "ouf:locatedOn", "RESTRICTED");
    edge("edge-4", otherTenant, street, "ouf:locatedOn", "OPEN");

    var request = new RelatedSearchService.Request(street, "ouf:Street", "ouf:locatedOn",
        RelatedSearchService.Direction.INBOUND, List.of("ouf:Dehor", "ouf:Worksite"), 10);
    var result = related.search(request, auth);

    assertThat(result.hits()).extracting(RelatedSearchService.Hit::urbanObjectId)
        .containsExactlyInAnyOrder(dehor, worksite).doesNotContain(restricted, otherTenant);
    assertThat(result.plan().physicalStrategy()).isEqualTo("FIXED_RELATIONSHIP_JOIN");
    assertThat(result.plan().targetTypes()).containsExactly("ouf:Dehor", "ouf:Worksite");
  }

  @Test
  void inputContractContainsNoQueryLanguageOrPhysicalPlanControl() {
    assertThat(Arrays.stream(RelatedSearchService.Request.class.getRecordComponents())
        .map(component -> component.getName()).toList())
        .containsExactly("anchorObjectId", "anchorType", "relationIri", "direction",
            "targetTypes", "maxResults")
        .noneMatch(name -> Set.of("sql", "jpql", "cte", "cypher", "sparql", "queryLanguage",
            "physicalPlan", "joinOrder", "indexHint").contains(name));
  }

  @Test
  void invisibleOrTypeMismatchedAnchorIsRejectedBeforeBudget() {
    UUID street = object("street", "ouf:Street", "default");
    var request = new RelatedSearchService.Request(street, "ouf:Area", "ouf:locatedOn",
        RelatedSearchService.Direction.INBOUND, List.of("ouf:Dehor"), 10);
    assertThatThrownBy(() -> related.search(request, auth))
        .isInstanceOf(ResponseStatusException.class).hasMessageContaining("404")
        .hasMessageNotContaining(street.toString());
    assertThat(db.sql("select count(*) from ouf_udp.query_budget").query(Long.class).single())
        .isZero();
  }

  @Test
  void capabilityAndLimitsAreFailClosed() {
    UUID street = object("street", "ouf:Street", "default");
    var request = new RelatedSearchService.Request(street, "ouf:Street", "ouf:locatedOn",
        RelatedSearchService.Direction.INBOUND, List.of("ouf:Dehor"), 201);
    assertThatThrownBy(() -> related.search(request, auth)).hasMessageContaining("INPUT_INVALID");
    var denied = new ServingAuthorizationContext("AI_AGENT", "agent", "default", Set.of(),
        Set.of("OPEN"), "authz://related", "corr-denied");
    assertThatThrownBy(() -> related.search(new RelatedSearchService.Request(street, "ouf:Street",
        "ouf:locatedOn", RelatedSearchService.Direction.INBOUND, List.of("ouf:Dehor"), 10), denied))
        .isInstanceOf(SecurityException.class).hasMessageContaining("AUTHORIZATION_DENIED");
  }

  @ParameterizedTest(name = "{0} with descriptor v{1}")
  @CsvSource({"SERVICE, 1", "SERVICE, 2", "AI_AGENT, 1", "AI_AGENT, 2", "HUMAN, 2"})
  void ownerPolicyEnforcesTheSameVisibilityAndLimitsForEveryAdmittedActor(ActorType actor, int revision)
      throws Exception {
    UUID anchor = object("anchor", "ouf:Street", POLICY_TENANT);
    UUID otherTenantAnchor = object("foreign-anchor", "ouf:Street", "other");
    UUID inactiveAnchor = object("inactive-anchor", "ouf:Street", POLICY_TENANT);
    UUID deniedAnchor = object("denied-anchor", "ouf:Street", POLICY_TENANT);
    retire(inactiveAnchor);
    UUID open = object("open", "ouf:Dehor", POLICY_TENANT);
    UUID anonymous = object("anonymous", "ouf:Dehor", POLICY_TENANT);
    UUID deniedTarget = object("denied-target", "ouf:Dehor", POLICY_TENANT);
    UUID deniedRelationTarget = object("denied-relation-target", "ouf:Dehor", POLICY_TENANT);
    UUID wrongType = object("wrong-type", "ouf:Worksite", POLICY_TENANT);

    var ownerAuth = ownerContext(actor, revision, deniedAnchor, deniedTarget, deniedRelationTarget);
    assertStatus(HttpStatus.NOT_FOUND, relatedRequest(otherTenantAnchor, 10), ownerAuth);
    assertStatus(HttpStatus.NOT_FOUND, relatedRequest(inactiveAnchor, 10), ownerAuth);
    assertStatus(HttpStatus.NOT_FOUND, relatedRequest(wrongType, 10), ownerAuth);
    for(UUID hidden:List.of(deniedAnchor,UUID.randomUUID())){
      assertThatThrownBy(()->related.search(relatedRequest(hidden,10),ownerAuth))
          .isInstanceOfSatisfying(ResponseStatusException.class,failure->{
            assertThat(failure.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
            assertThat(failure.getReason()).isEqualTo("UDP_RELATED_SEARCH_ANCHOR_NOT_VISIBLE");
          });
    }
    assertThatThrownBy(() -> related.search(relatedRequest(anchor, 201), ownerAuth))
        .isInstanceOf(IllegalArgumentException.class).hasMessage("UDP_RELATED_SEARCH_INPUT_INVALID");
    var tooManyTypes = new RelatedSearchService.Request(anchor, "ouf:Street", "ouf:locatedOn",
        RelatedSearchService.Direction.INBOUND, Collections.nCopies(11, "ouf:Dehor"), 10);
    assertThatThrownBy(() -> related.search(tooManyTypes, ownerAuth))
        .isInstanceOf(IllegalArgumentException.class).hasMessage("UDP_RELATED_SEARCH_INPUT_INVALID");
    assertThat(db.sql("select count(*) from ouf_udp.query_budget").query(Long.class).single()).isZero();

    edge("open-edge", open, anchor, "ouf:locatedOn", "OPEN");
    edge("anonymous-edge", anonymous, anchor, "ouf:locatedOn", "ANONYMOUS");
    var limited = related.search(relatedRequest(anchor, 1), ownerAuth);
    assertThat(limited.hits()).extracting(RelatedSearchService.Hit::urbanObjectId)
        .hasSize(1).allMatch(Set.of(open, anonymous)::contains);
    assertThat(limited.truncated()).isTrue();
    assertThat(limited.partial()).isTrue();
    assertThat(limited.nextCursor()).matches("[A-Za-z0-9_-]{1,256}");
    var tail=related.search(relatedRequest(anchor,1),ownerAuth,limited.nextCursor());
    assertThat(tail.hits()).hasSize(1).doesNotContainAnyElementsOf(limited.hits());
    assertThat(tail.nextCursor()).isNull();

    UUID foreignTarget = object("foreign-target", "ouf:Dehor", "other");
    UUID inactiveTarget = object("inactive-target", "ouf:Dehor", POLICY_TENANT);
    UUID supersededRelationTarget = object("superseded-relation-target", "ouf:Dehor", POLICY_TENANT);
    UUID restricted = object("restricted", "ouf:Dehor", POLICY_TENANT);
    UUID wrongRelation = object("wrong-relation", "ouf:Dehor", POLICY_TENANT);
    retire(inactiveTarget);
    edge("foreign-edge", foreignTarget, anchor, "ouf:locatedOn", "OPEN");
    edge("inactive-edge", inactiveTarget, anchor, "ouf:locatedOn", "OPEN");
    edge("wrong-type-edge", wrongType, anchor, "ouf:locatedOn", "OPEN");
    edge("restricted-edge", restricted, anchor, "ouf:locatedOn", "RESTRICTED");
    edge("wrong-relation-edge", wrongRelation, anchor, "ouf:contains", "OPEN");
    edge("denied-target-edge", deniedTarget, anchor, "ouf:locatedOn", "OPEN");
    edge("denied-relation-edge", deniedRelationTarget, anchor, "ouf:locatedOn", "OPEN");
    UUID superseded = edge("superseded-edge", supersededRelationTarget, anchor, "ouf:locatedOn", "OPEN");
    db.sql("update ouf_udp.urban_relationship set status='SUPERSEDED' where relationship_id=:id")
        .param("id", superseded).update();

    var result = related.search(relatedRequest(anchor, 10), ownerAuth);
    assertThat(result.hits()).extracting(RelatedSearchService.Hit::urbanObjectId)
        .containsExactlyInAnyOrder(open, anonymous);
    assertThat(result.partial()).isFalse();
    assertThat(result.hits().getFirst()).isEqualTo(limited.hits().getFirst());
    assertThat(result.hits()).hasSize(2);
    assertThat(result.truncated()).isFalse();

    budgets.consume(ownerAuth, "GRAPH", 1, 0, 0, 0, 14000);
    assertStatus(HttpStatus.TOO_MANY_REQUESTS, relatedRequest(anchor, 10), ownerAuth);
  }

  private static RelatedSearchService.Request relatedRequest(UUID anchor, int limit) {
    return new RelatedSearchService.Request(anchor, "ouf:Street", "ouf:locatedOn",
        RelatedSearchService.Direction.INBOUND, List.of("ouf:Dehor"), limit);
  }

  private void assertStatus(HttpStatus status, RelatedSearchService.Request request,
                            ServingAuthorizationContext context) {
    assertThatThrownBy(() -> related.search(request, context))
        .isInstanceOfSatisfying(ResponseStatusException.class,
            failure -> assertThat(failure.getStatusCode()).isEqualTo(status));
  }

  private void retire(UUID objectId) {
    db.sql("update ouf_udp.urban_object_record set status='RETIRED' where urban_object_id=:id")
        .param("id", objectId).update();
  }

  private static ServingAuthorizationContext ownerContext(ActorType actor, int revision, UUID deniedAnchor,
                                                           UUID deniedTarget, UUID deniedRelationTarget)
      throws Exception {
    var now = Instant.now();
    var policy = new LocalAuthorization(Clock.systemUTC(), Duration.ofHours(1));
    TestAuthorization.install(policy, new PolicyBundle("related-search", revision, now,
        List.of(SearchReceiptFixture.relatedSearchDescriptor(revision),
            new CapabilityDescriptor(READ, "READ", READ, Set.of(actor))),
        List.of(grant("related", RELATED_CAPABILITY, now, null), grant("read", READ, now, null),
            grant("deny-anchor", READ, now, deny("object", deniedAnchor.toString(), Map.of())),
            grant("deny-target", READ, now, deny("object", deniedTarget.toString(), Map.of())),
            grant("deny-relation", RELATED_CAPABILITY, now,
                deny("relationship", null, Map.of("sourceObjectRef", deniedRelationTarget.toString()))))));
    var request = new MockHttpServletRequest();
    request.setUserPrincipal(new TrustedPrincipal(new PrincipalContext(POLICY_SUBJECT, POLICY_TENANT, actor,
        POLICY_CLIENT, "fixture-authentication", "fixture-issuer", "fixture-audience",
        Set.of(READ, RELATED_CAPABILITY))));
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME, policy);
    return ServingApi.context(request);
  }

  private static Grant grant(String id, String capability, Instant now, GrantConstraints constraints) {
    return new Grant(id, capability, POLICY_TENANT, POLICY_SUBJECT, POLICY_CLIENT, null,
        now.minusSeconds(60), now.plusSeconds(60), constraints);
  }

  private static GrantConstraints deny(String type, String id, Map<String, String> attributes) {
    return new GrantConstraints("DENY", null, type, id, attributes, Set.of(), Set.of(), null, Set.of(), null);
  }

  private UUID object(String key, String type, String tenant) {
    UUID id = UUID.randomUUID();
    db.sql("insert into ouf_udp.urban_object(urban_object_id,canonical_type,canonical_key,match_key,tenant_id) values(:id,:type,:key,:key,:tenant)")
        .param("id", id).param("type", type).param("key", key).param("tenant", tenant).update();
    return id;
  }

  private UUID edge(String handoff, UUID source, UUID target, String relation, String label) {
    db.sql("insert into ouf_udp.handoff_intake(handoff_id,ingestion_run_id,ingestion_id,source_id,type_code,source_object_id,content_hash,payload_json,receipt_ref) values(:h,'run','ing','related','OBJECT',:h,:h,'{}',:receipt)")
        .param("h", handoff).param("receipt", "udp://" + handoff).update();
    UUID contribution = UUID.randomUUID(), relationship = UUID.randomUUID(), revision = UUID.randomUUID();
    db.sql("insert into ouf_udp.relationship_contribution(contribution_id,handoff_id,source_object_id,relation_iri,source_value,source_value_hash,strategy_ref,policy_ref,access_label,provenance_json) values(:id,:h,:source,:relation,'{}',:h,'MANUAL','policy://related',:label,'{}')")
        .param("id", contribution).param("h", handoff).param("source", source)
        .param("relation", relation).param("label", label).update();
    db.sql("insert into ouf_udp.urban_relationship(relationship_id,source_object_id,relation_iri,target_object_id) values(:id,:source,:relation,:target)")
        .param("id", relationship).param("source", source).param("relation", relation)
        .param("target", target).update();
    db.sql("insert into ouf_udp.relationship_revision(relationship_revision_id,relationship_id,revision_no,contribution_id,evidence_hash,resolution_evidence,access_label) values(:id,:relationship,1,:contribution,:hash,'{}',:label)")
        .param("id", revision).param("relationship", relationship).param("contribution", contribution)
        .param("hash", "hash-" + handoff).param("label", label).update();
    db.sql("update ouf_udp.urban_relationship set current_revision_id=:revision where relationship_id=:relationship")
        .param("revision", revision).param("relationship", relationship).update();
    return relationship;
  }

  private static ServingAuthorizationContext context(String correlation) {
    return new ServingAuthorizationContext("AI_AGENT", "agent", "default",
        Set.of("urban.object.related_search"), Set.of("OPEN", "ANONYMOUS"),
        "authz://related", correlation);
  }

  private static String required(String name) {
    String value = System.getenv(name);
    if (value == null) throw new IllegalStateException(name + " required");
    return value;
  }
}
