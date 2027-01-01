package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@SpringBootTest
class IdentityGovernanceRuntimeTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){r.add("spring.datasource.url",()->required("OUF_UDP_DB_URL"));r.add("spring.datasource.username",()->required("OUF_UDP_DB_USER"));r.add("spring.datasource.password",()->required("OUF_UDP_DB_PASSWORD"));}
  @Autowired IdentityGovernanceService governance;@Autowired HandoffIntakeService intake;@Autowired ObjectResolutionService resolution;@Autowired ResolutionRepository jobs;@Autowired GovernedIdentityReviewRepository governedReviews;@Autowired GovernedIdentityResolutionService governed;@Autowired ResolutionReviewPackageService packages;@Autowired CanonicalMaterializer materializer;@Autowired JdbcClient db;
  @Autowired ObjectMapper json;
  @Autowired GovernedIdentityScopeLock identityScope;
  @Autowired TransactionTemplate tx;
  private final TrustedHumanContext human=new TrustedHumanContext("HUMAN_USER","operator-1","default",Set.of("urban.merge.plan","urban.object.merge","urban.split.plan","urban.object.split","resolution.match.approve"),"authz://decision/1","corr-1");

  @BeforeEach void clean(){db.sql("truncate table ouf_udp.resolution_review_package_confirmation,ouf_udp.merge_resolution_issue,ouf_udp.merge_property_contribution_link,ouf_udp.human_resolution_decision,ouf_udp.split_resolution_issue,ouf_udp.relationship_identity_history,ouf_udp.source_binding_history,ouf_udp.object_identity_history,ouf_udp.governance_audit,ouf_udp.governance_plan,ouf_udp.spatial_resolution_issue,ouf_udp.urban_geometry_current,ouf_udp.urban_geometry,ouf_udp.relationship_issue,ouf_udp.relationship_revision,ouf_udp.relationship_contribution,ouf_udp.urban_relationship,ouf_udp.property_conflict,ouf_udp.property_value,ouf_udp.materialization_observation,ouf_udp.property_contribution_record,ouf_udp.object_revision,ouf_udp.resolution_issue,ouf_udp.resolution_decision,ouf_udp.source_binding,ouf_udp.urban_object_record,ouf_udp.materialization_job,ouf_udp.handoff_event,ouf_udp.handoff_intake restart identity cascade").update();}

  @Test void mergeRequiresDryRunThenMovesBindingsRepointsEdgesAndPreservesHistory(){UUID survivor=object("S"),merged=object("M"),target=object("T");binding("hm","registry","ROAD","m-1",merged);UUID edge=UUID.randomUUID();db.sql("insert into ouf_udp.urban_relationship(relationship_id,source_object_id,relation_iri,target_object_id) values(:i,:s,'ouf:connectedTo',:t)").param("i",edge).param("s",merged).param("t",target).update();var plan=governance.planMerge(survivor,merged,human);assertThat(plan.impact()).containsEntry("bindingsToMove",1).containsEntry("relationshipsToRepoint",1);var executed=governance.executeMerge(plan.planId(),0,"same real-world entity","merge-key-1",human);assertThat(executed.state()).isEqualTo("EXECUTED");assertThat(governance.executeMerge(plan.planId(),0,"same real-world entity","merge-key-1",human)).isEqualTo(executed);Map<String,Object> identity=governance.resolveIdentity(merged,reader);assertThat(identity.get("status")).isEqualTo("MERGED");assertThat(identity.get("redirect_to")).isEqualTo(survivor);assertThat(db.sql("select urban_object_id from ouf_udp.source_binding where source_object_id='m-1'").query(UUID.class).single()).isEqualTo(survivor);assertThat(db.sql("select source_object_id from ouf_udp.urban_relationship where relationship_id=:i").param("i",edge).query(UUID.class).single()).isEqualTo(survivor);assertThat(db.sql("select previous_source_object_id from ouf_udp.relationship_identity_history where relationship_id=:i").param("i",edge).query(UUID.class).single()).isEqualTo(merged);assertThat(db.sql("select count(*) from ouf_udp.source_binding_history").query(Long.class).single()).isOne();assertThat(db.sql("select count(*) from ouf_udp.governance_audit").query(Long.class).single()).isEqualTo(2);}

  @Test void splitAllocatesEveryBindingOrMakesUnresolvedExplicit(){UUID original=object("O"),a=object("A"),b=object("B");binding("h1","registry","ROAD","one",original);binding("h2","survey","ROAD","two",original);Map<String,String> allocations=Map.of("registry|ROAD|one",a.toString(),"survey|ROAD|two","UNRESOLVED");var plan=governance.planSplit(original,List.of(a,b),allocations,human);assertThat(plan.impact()).containsEntry("unresolvedBindings",1);governance.executeSplit(plan.planId(),0,"source aggregate was incorrect","split-key-1",human);assertThat(governance.resolveIdentity(original,reader).get("status")).isEqualTo("SPLIT");assertThat(db.sql("select count(*) from ouf_udp.source_binding_history").query(Long.class).single()).isEqualTo(2);assertThat(db.sql("select issue_type from ouf_udp.split_resolution_issue").query(String.class).single()).isEqualTo("BINDING_UNRESOLVED");assertThat(db.sql("select state from ouf_udp.source_binding where source_object_id='two'").query(String.class).single()).isEqualTo("UNRESOLVED");}

  @Test void machineActorAndStaleVersionCannotExecuteGovernance(){UUID a=object("A"),b=object("B");TrustedHumanContext machine=new TrustedHumanContext("SERVICE_IDENTITY","worker","tenant-1",Set.of("urban.merge.plan"),"authz://machine","corr-2");assertThatThrownBy(()->governance.planMerge(a,b,machine)).isInstanceOf(SecurityException.class);var plan=governance.planMerge(a,b,human);assertThatThrownBy(()->governance.executeMerge(plan.planId(),1,"reason","merge-key-stale",human)).isInstanceOf(ResponseStatusException.class).hasMessageContaining("409");assertThat(db.sql("select status from ouf_udp.urban_object_record where urban_object_id=:i").param("i",b).query(String.class).single()).isEqualTo("ACTIVE");}

  @Test void humanIssueDecisionAddsBindingWithoutRewritingAutomaticDecision(){UUID a=seedCandidate("A","same"),b=seedCandidate("B","same");Map<String,Object> payload=handoff("review-h","incoming","same");intake.accept(payload);var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name");assertThat(resolution.resolve("review-h",payload,profile).outcome()).isEqualTo("REVIEW_REQUIRED");UUID issue=db.sql("select issue_id from ouf_udp.resolution_issue").query(UUID.class).single();governance.decideResolutionIssue(issue,0,"APPROVE","operator inspected evidence",a,human);assertThat(db.sql("select state from ouf_udp.resolution_issue where issue_id=:i").param("i",issue).query(String.class).single()).isEqualTo("RESOLVED");assertThat(db.sql("select urban_object_id from ouf_udp.source_binding where source_object_id='incoming'").query(UUID.class).single()).isEqualTo(a);assertThat(db.sql("select count(*) from ouf_udp.resolution_decision where handoff_id='review-h' and outcome='REVIEW_REQUIRED'").query(Long.class).single()).isOne();assertThat(db.sql("select action from ouf_udp.human_resolution_decision").query(String.class).single()).isEqualTo("APPROVE_MATCH");assertThatThrownBy(()->db.sql("delete from ouf_udp.human_resolution_decision").update()).hasStackTraceContaining("append-only");assertThat(resolution.resolve("review-h",payload,profile).outcome()).isEqualTo("MATCH");assertThat(resolution.resolve("review-h",payload,profile).targetUrbanObjectId()).isEqualTo(a);assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='review-h'").query(String.class).single()).isEqualTo("READY");assertThat(List.of(a,b)).contains(a);}

  @Test void reviewPackageIsCompleteEditableAndAtomicUnderStaleEvidence(){
    UUID selected=seedCandidate("A","same");seedCandidate("B","same");
    var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","policy://resolution/1",
        "ouf:Road","identity","name");
    Map<String,Object> first=handoff("package-1","incoming-1","same");
    intake.accept(first);resolution.resolve("package-1",first,profile);
    var actor=new TrustedHumanContext("HUMAN_USER","package-operator","default",
        Set.of("resolution.issue.read","resolution.match.approve"),"authz://package","corr-package");
    var stale=packages.prepare(actor);
    assertThat(stale.issues()).hasSize(1);
    Map<String,Object> second=handoff("package-2","incoming-2","same");
    intake.accept(second);resolution.resolve("package-2",second,profile);
    assertThatThrownBy(()->packages.confirm(stale.snapshotHash(),List.of(),actor))
        .hasMessageContaining("UDP_REVIEW_PACKAGE_STALE");
    var current=packages.prepare(actor);
    assertThat(current.issues()).hasSize(2);
    var choices=List.of(new ResolutionReviewPackageService.Choice(current.issues().get(0).issueId(),0,
            "APPROVE","checked candidate",selected),
        new ResolutionReviewPackageService.Choice(current.issues().get(1).issueId(),0,
            "APPROVE","invalid candidate",UUID.randomUUID()));
    assertThatThrownBy(()->packages.confirm(current.snapshotHash(),choices,actor))
        .hasMessage("UDP_TARGET_NOT_A_CANDIDATE");
    assertThat(packages.prepare(actor).issues()).hasSize(2);
    var corrected=List.of(choices.getFirst(),new ResolutionReviewPackageService.Choice(
        choices.get(1).issueId(),0,"DISMISS","separate source observation",null));
    var confirmed=packages.confirm(current.snapshotHash(),corrected,actor);
    assertThat(confirmed.issueCount()).isEqualTo(2);
    assertThat(packages.prepare(actor).issues()).isEmpty();
    assertThat(db.sql("select count(*) from ouf_udp.resolution_review_package_confirmation")
        .query(Long.class).single()).isOne();
  }

  @Test void governedHumanApprovalRequiresAnExactCandidateStillActiveInTheOriginalScope(){
    UUID selected=object("candidate");
    intake.accept(handoff("governed-review","incoming","same"));
    var retrieved=new GovernedIdentityEngine.Candidates("policy://identity/1","1","default","ouf:Road",
        "indexed-snapshot://coverage://review-test/1/snapshot",true,List.of(new GovernedIdentityEngine.Candidate(selected,"default","ouf:Road",Map.of())));
    var review=new GovernedIdentityEngine.Decision(GovernedIdentityEngine.Outcome.REVIEW_REQUIRED,null,
        "UNRESOLVED_IDENTITY","policy://identity/1","1",List.of(
            new GovernedIdentityEngine.Assessment(selected,List.of(
                new GovernedIdentityEngine.Evidence("ouf:name",GovernedIdentityEngine.EvidenceKind.MISSING,
                    "handoff://governed-review",null,"TEXT_V1","assertion://name/1")),Set.of(),false)));
    governedReviews.record("governed-review",review,retrieved);
    UUID issue=db.sql("select issue_id from ouf_udp.resolution_issue where handoff_id='governed-review'")
        .query(UUID.class).single();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","incorrect candidate",UUID.randomUUID(),human))
        .hasMessage("UDP_TARGET_NOT_A_CANDIDATE");
    db.sql("update ouf_udp.urban_object_record set tenant_id='other' where urban_object_id=:id").param("id",selected).update();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","stale scope",selected,human))
        .hasMessage("UDP_GOVERNED_TARGET_STALE");
    assertThat(db.sql("select state from ouf_udp.resolution_issue where issue_id=:id").param("id",issue)
        .query(String.class).single()).isEqualTo("OPEN");
    db.sql("update ouf_udp.urban_object_record set tenant_id='default' where urban_object_id=:id").param("id",selected).update();
    setCategory(selected,"urn:example:pharmacy");
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","changed category",selected,human))
        .hasMessage("UDP_IDENTITY_CATEGORY_MISMATCH");
    setCategory(selected,null);
    currentReviewCoverage();
    governance.decideResolutionIssue(issue,0,"APPROVE","checked current object",selected,human);
    assertThat(db.sql("select urban_object_id from ouf_udp.source_binding where source_object_id='incoming'")
        .query(UUID.class).single()).isEqualTo(selected);
    var policy=new GovernedIdentityEngine.Policy("policy://identity/1","1","default","ouf:Road","roads",2,false,
        List.of(new GovernedIdentityEngine.Signal("ouf:name","ouf:name@semantic://1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://name/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("name",Set.of("ouf:name"),"assertion://rule/1")));
    var mapping=new UdpPorts.MaterializationProfile("authority://1",List.of(
        new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of())));
    var resumed=governed.resolve("governed-review",handoff("governed-review","incoming","same"),mapping,policy);
    assertThat(resumed.outcome()).isEqualTo("MATCH");
    assertThat(resumed.targetUrbanObjectId()).isEqualTo(selected);
    assertThat(resumed.duplicate()).isFalse();
    assertThat(resumed.coverageRef()).isNull();
    assertThat(db.sql("select count(*) from ouf_udp.resolution_decision where handoff_id='governed-review'")
        .query(Long.class).single()).isOne();
  }

  @Test void governedHumanApprovalRejectsChangedIdentityContributions(){
    UUID selected=object("candidate");
    intake.accept(handoff("governed-stale","incoming","same"));
    var retrieved=new GovernedIdentityEngine.Candidates("policy://identity/1","1","default","ouf:Road",
        "indexed-snapshot://coverage://review-test/1/snapshot",true,List.of(new GovernedIdentityEngine.Candidate(selected,"default","ouf:Road",Map.of())));
    var review=new GovernedIdentityEngine.Decision(GovernedIdentityEngine.Outcome.REVIEW_REQUIRED,null,
        "UNRESOLVED_IDENTITY","policy://identity/1","1",List.of(
            new GovernedIdentityEngine.Assessment(selected,List.of(
                new GovernedIdentityEngine.Evidence("ouf:name",GovernedIdentityEngine.EvidenceKind.MISSING,
                    "handoff://governed-stale",null,"TEXT_V1","assertion://name/1")),Set.of(),false)));
    governedReviews.record("governed-stale",review,retrieved);
    Map<String,Object> later=handoff("later-revision","candidate","New name");
    intake.accept(later);
    materializer.materialize("later-revision",selected,later,new UdpPorts.MaterializationProfile("authority://1",
        List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("roads")))));
    UUID issue=db.sql("select issue_id from ouf_udp.resolution_issue where handoff_id='governed-stale'")
        .query(UUID.class).single();
    currentReviewCoverage();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","stale evidence",selected,human))
        .hasMessage("UDP_GOVERNED_EVIDENCE_STALE");
  }

  @Test void existingActiveSourceBindingPreservesIdentityWhenItsPropertiesChange(){
    UUID existing=object("bound-road");
    binding("original-binding","roads","ROAD","stable-source-record",existing);
    Map<String,Object> changed=handoff("bound-change","stable-source-record","Renamed road");
    intake.accept(changed);
    var policy=new GovernedIdentityEngine.Policy("policy://identity/binding","1","default","ouf:Road",
        "roads",2,true,List.of(new GovernedIdentityEngine.Signal("ouf:name",
            "ouf:name@semantic://1",GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,
            "assertion://name/1")),List.of(new GovernedIdentityEngine.SufficientRule("name",
            Set.of("ouf:name"),"assertion://name-sufficient/1")));
    var mapping=new UdpPorts.MaterializationProfile("authority://1",List.of(
        new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of())));
    var result=governed.resolve("bound-change",changed,mapping,policy);
    assertThat(result.outcome()).isEqualTo("MATCH");
    assertThat(result.targetUrbanObjectId()).isEqualTo(existing);
    assertThat(db.sql("select count(*) from ouf_udp.resolution_issue where handoff_id='bound-change'")
        .query(Long.class).single()).isZero();
    assertThat(db.sql("select candidate_ref from ouf_udp.resolution_decision where handoff_id='bound-change'")
        .query(String.class).single()).startsWith("source-binding://");
  }

  @Test void ambiguousHandoffWaitsForHumanThenResumesWithoutChangingDurableAck(){
    UUID selected=seedCandidate("A","same");seedCandidate("B","same");
    Map<String,Object> payload=handoff("review-resume","incoming","same");
    intake.accept(payload);
    var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name");
    var claim=jobs.claim("review-worker",java.time.Duration.ofMinutes(2)).orElseThrow();
    assertThat(resolution.resolve("review-resume",payload,profile).outcome()).isEqualTo("REVIEW_REQUIRED");
    jobs.quarantine(claim,"UDP_RESOLUTION_REVIEW_REQUIRED");
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='review-resume'").query(String.class).single()).isEqualTo("QUARANTINED");
    assertThat(db.sql("select state from ouf_udp.handoff_intake where handoff_id='review-resume'").query(String.class).single()).isEqualTo("DURABLE");
    assertThat(jobs.claim("other-worker",java.time.Duration.ofMinutes(2))).isEmpty();
    UUID issue=db.sql("select issue_id from ouf_udp.resolution_issue where handoff_id='review-resume'").query(UUID.class).single();
    governance.decideResolutionIssue(issue,0,"APPROVE","verified same object",selected,human);
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='review-resume'").query(String.class).single()).isEqualTo("READY");
    var resumed=jobs.claim("review-worker",java.time.Duration.ofMinutes(2)).orElseThrow();
    var decision=resolution.resolve(resumed.handoffId(),resumed.payload(),profile);
    assertThat(decision.outcome()).isEqualTo("MATCH");
    assertThat(decision.targetUrbanObjectId()).isEqualTo(selected);
    assertThat(db.sql("select count(*) from ouf_udp.resolution_decision where handoff_id='review-resume'").query(Long.class).single()).isOne();
  }

  @Test void actorHeadersAreRejectedInsteadOfBecomingTrustContext(){MockHttpServletRequest request=new MockHttpServletRequest();request.addHeader("X-Actor-Type","HUMAN_USER");request.setAttribute("ouf.actorType","HUMAN_USER");request.setAttribute("ouf.subject","operator");request.setAttribute("ouf.tenantId","tenant");request.setAttribute("ouf.capabilities",Set.of("urban.object.merge"));request.setAttribute("ouf.authorizationDecisionRef","authz://1");request.setAttribute("ouf.correlationId","corr");assertThatThrownBy(()->TrustedHumanApi.trusted(request)).isInstanceOf(ResponseStatusException.class).hasMessageContaining("400");}

  @Test void humanApprovalRejectsCandidateReclassificationAfterProposal(){
    UUID target=seedCandidate("A","same");seedCandidate("B","same");UUID issue=reviewIssue();
    db.sql("update ouf_udp.urban_object_record set canonical_type='ouf:PostalAddress' where urban_object_id=:i").param("i",target).update();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","review",target,human)).hasMessageContaining("UDP_RESOLUTION_TARGET_SCOPE_MISMATCH");assertReviewUntouched(issue);
  }
  @Test void reviewAndMergeRecheckCategoryBeforeAnyEffects(){
    UUID first=seedCandidate("A","same"),second=seedCandidate("B","same");
    UUID issue=reviewIssue();
    var merge=governance.planMerge(first,second,human);
    setCategory(second,"urn:example:pharmacy");
    assertThatThrownBy(()->governance.executeMerge(merge.planId(),0,"reviewed","merge-category",human))
        .hasMessage("UDP_IDENTITY_CATEGORY_MISMATCH");
    assertThat(governance.getPlan(merge.planId()).state()).isEqualTo("DRAFT");
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","reviewed",second,human))
        .hasMessage("UDP_IDENTITY_CATEGORY_MISMATCH");
    assertReviewUntouched(issue);
    var reader=new TrustedHumanContext("HUMAN_USER","reader",human.tenantId(),Set.of("resolution.issue.read"),
        "urn:example:decision","category-review");
    var card=packages.prepare(reader).issues().getFirst();
    assertThat(card.candidateRefs()).containsExactlyInAnyOrder(first.toString(),second.toString());
    assertThat(card.suggestedTargetUrbanObjectId()).isNull();
    assertThat(card.candidateObjects().get(first.toString()).unavailableReason()).isNull();
    var excluded=card.candidateObjects().get(second.toString());
    assertThat(excluded.available()).isFalse();
    assertThat(excluded.unavailableReason()).isEqualTo("UDP_IDENTITY_CATEGORY_MISMATCH");
    assertThat(excluded.fields()).isEmpty();
    assertThat(card.propertyPreviews()).doesNotContainKey(second.toString());
    governance.decideResolutionIssue(issue,0,"APPROVE","confirmed eligible candidate",first,human);
    assertThat(db.sql("select urban_object_id from ouf_udp.source_binding where source_object_id='incoming'")
        .query(UUID.class).single()).isEqualTo(first);
  }

  private void setCategory(UUID object,String category){
    db.sql("""
        update ouf_udp.urban_object_record set category_iri=:category,
          canonical_key=case when :category is null then coalesce(category_canonical_key,canonical_key) end,
          match_key=case when :category is null then coalesce(category_match_key,match_key) end,
          category_canonical_key=case when :category is not null then coalesce(category_canonical_key,canonical_key) end,
          category_match_key=case when :category is not null then coalesce(category_match_key,match_key) end
        where urban_object_id=:id
        """)
        .param("category",category,java.sql.Types.VARCHAR).param("id",object).update();
  }

  @Test void humanApprovalRejectsForeignTenantAndInactiveCandidate(){
    UUID target=seedCandidate("A","same");seedCandidate("B","same");UUID issue=reviewIssue();
    db.sql("update ouf_udp.urban_object_record set tenant_id='foreign' where urban_object_id=:i").param("i",target).update();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","review",target,human)).hasMessageContaining("UDP_RESOLUTION_TARGET_SCOPE_MISMATCH");assertReviewUntouched(issue);
    db.sql("update ouf_udp.urban_object_record set tenant_id='default',status='DELETED' where urban_object_id=:i").param("i",target).update();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","review",target,human)).hasMessageContaining("UDP_RESOLUTION_TARGET_SCOPE_MISMATCH");assertReviewUntouched(issue);
  }
  @Test void humanFromAnotherTenantCannotApproveCandidate(){
    UUID target=seedCandidate("A","same");seedCandidate("B","same");UUID issue=reviewIssue();
    var other=new TrustedHumanContext("HUMAN","other","foreign",human.capabilities(),"authz://other","corr-other");
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","review",target,other)).isInstanceOf(SecurityException.class).hasMessage("UDP_REVIEW_TENANT_REQUIRED");assertReviewUntouched(issue);
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.NullSource
  @org.junit.jupiter.params.provider.ValueSource(strings="urn:example:other")
  void changedBindingCannotBeFalselyReportedAsApproved(String otherCategory){
    UUID target=seedCandidate("A","same"),other=seedCandidate("B","same");UUID issue=reviewIssue();
    setCategory(other,otherCategory);
    db.sql("insert into ouf_udp.source_binding(source_id,type_code,source_object_id,urban_object_id,first_handoff_id) values('roads','ROAD','incoming',:u,'review-h')").param("u",other).update();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","review",target,human)).hasMessageContaining("UDP_BINDING_CONFLICT");
    assertThat(db.sql("select state from ouf_udp.resolution_issue where issue_id=:i").param("i",issue).query(String.class).single()).isEqualTo("OPEN");
    assertThat(db.sql("select count(*) from ouf_udp.human_resolution_decision").query(Long.class).single()).isZero();
    assertThat(db.sql("select urban_object_id from ouf_udp.source_binding where source_object_id='incoming'").query(UUID.class).single()).isEqualTo(other);
  }
  @Test void legacyIssueWithoutFrozenScopeCannotBeApprovedByGuessing(){
    UUID target=seedCandidate("A","same");seedCandidate("B","same");UUID original=reviewIssue();
    intake.accept(handoff("legacy-h","legacy-row","same"));
    UUID decision=db.sql("insert into ouf_udp.resolution_decision(resolution_decision_id,handoff_id,candidate_ref,outcome,strategy_id,strategy_version,evidence_refs,decided_by,policy_ref) select gen_random_uuid(),'legacy-h','handoff://legacy-h','REVIEW_REQUIRED',strategy_id,strategy_version,'[]'::jsonb,decided_by,policy_ref from ouf_udp.resolution_decision where handoff_id='review-h' returning resolution_decision_id").query(UUID.class).single();
    UUID issue=db.sql("insert into ouf_udp.resolution_issue(issue_id,resolution_decision_id,handoff_id,reason_code,candidate_refs,evidence_refs,tenant_id) select gen_random_uuid(),:d,'legacy-h',reason_code,candidate_refs,'[]'::jsonb,tenant_id from ouf_udp.resolution_issue where issue_id=:i returning issue_id").param("d",decision).param("i",original).query(UUID.class).single();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","review",target,human)).hasMessageContaining("UDP_RESOLUTION_ISSUE_SCOPE_UNPROVEN");assertReviewUntouched(issue);
  }
  @Test void mergeCannotJoinDifferentNaturesOrTenants(){
    UUID a=object("A"),b=object("B");
    db.sql("update ouf_udp.urban_object_record set canonical_type='ouf:PostalAddress' where urban_object_id=:i").param("i",b).update();
    assertThatThrownBy(()->governance.planMerge(a,b,human)).hasMessageContaining("UDP_IDENTITY_SCOPE_MISMATCH");
    db.sql("update ouf_udp.urban_object_record set canonical_type='ouf:Road',tenant_id='foreign' where urban_object_id=:i").param("i",b).update();
    assertThatThrownBy(()->governance.planMerge(a,b,human)).hasMessageContaining("UDP_IDENTITY_SCOPE_MISMATCH");
    assertThat(db.sql("select count(*) from ouf_udp.governance_plan").query(Long.class).single()).isZero();
  }
  @Test void mergeRechecksScopeAtExecutionAndActorTenantAtPlanning(){
    UUID a=object("A"),b=object("B");
    var other=new TrustedHumanContext("HUMAN","other","foreign",human.capabilities(),"authz://other","corr-other");
    assertThatThrownBy(()->governance.planMerge(a,b,other)).isInstanceOf(SecurityException.class);
    var plan=governance.planMerge(a,b,human);
    db.sql("update ouf_udp.urban_object_record set canonical_type='ouf:PostalAddress' where urban_object_id=:i").param("i",b).update();
    assertThatThrownBy(()->governance.executeMerge(plan.planId(),0,"review","scope-merge",human)).hasMessageContaining("UDP_IDENTITY_SCOPE_MISMATCH");
    assertThat(governance.getPlan(plan.planId()).state()).isEqualTo("DRAFT");
    assertThat(db.sql("select count(*) from ouf_udp.object_identity_history").query(Long.class).single()).isZero();
  }
  @Test void reviewComparisonShowsIncomingAndCurrentCandidateFieldsWithoutDecisions(){
    UUID selected=seedCandidate("comparison-A","same");seedCandidate("comparison-B","same");
    var seed=handoff("comparison-seed","seed","Teatro destinazione");intake.accept(seed);
    var mapping=new UdpPorts.MaterializationProfile("authority://comparison",List.of(
        new UdpPorts.PropertyRule("identity","identity","string","OPEN",List.of()),
        new UdpPorts.PropertyRule("name","name","string","OPEN",List.of())));
    materializer.materialize("comparison-seed",selected,seed,mapping);
    var incoming=handoff("comparison-incoming","source-row-2","same");
    var fields=new LinkedHashMap<>(Map.of("identity","source-row-2","name","same","capacity",0));
    fields.put("optional",null);incoming.put("canonicalPayload",fields);intake.accept(incoming);
    resolution.resolve("comparison-incoming",incoming,new UdpPorts.ResolutionProfile(
        "ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name"));
    var actor=new TrustedHumanContext("HUMAN","reviewer","default",
        Set.of("resolution.issue.read","resolution.match.approve"),"authz://comparison","comparison");
    var card=packages.prepare(actor).issues().getFirst();
    assertThat(card.incomingObject().sourceObjectId()).isEqualTo("source-row-2");
    assertThat(card.incomingObject().fields()).containsEntry("name","same").containsEntry("capacity",0).containsEntry("optional",null);
    var candidate=card.candidateObjects().get(selected.toString());
    assertThat(candidate.available()).isTrue();
    assertThat(candidate.fields()).containsEntry("name","Teatro destinazione");
    assertThat(candidate.revision()).isEqualTo(1);
    assertThat(db.sql("select count(*) from ouf_udp.human_resolution_decision").query(Long.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.resolution_review_package_confirmation").query(Long.class).single()).isZero();
  }

  @Test void issueReaderCannotSeeRowProvenanceInAConflictingPropertyPreview(){
    UUID selected=seedCandidate("provenance-A","same");
    seedCandidate("provenance-B","same");
    String citation="https://citation.invalid/review";
    String consultation="2026-02-28";
    var seed=handoff("provenance-seed","prior","Existing");
    intake.accept(seed);
    var ordinary=new UdpPorts.MaterializationProfile("authority://comparison",
        List.of(new UdpPorts.PropertyRule("name","name","string","OPEN",List.of())));
    var rowEvidence=Map.<String,Object>of(
        "sourceUrl",Map.of("value",citation,"sourceField","citation","scope","ROW","dataAccessLabel","RESTRICTED"),
        "consultedOn",Map.of("value",consultation,"sourceField","consultation","scope","ROW","dataAccessLabel","OPEN"));
    var rowHandoff=new LinkedHashMap<>(seed);
    rowHandoff.put(RowPropertyProvenance.KEY,Map.of("version",1));
    materializer.materialize("provenance-seed",selected,rowHandoff,ordinary,rowEvidence);
    assertThat(db.sql("select provenance_json::text from ouf_udp.property_contribution_record where handoff_id='provenance-seed'")
        .query(String.class).single()).contains(citation,consultation);

    var incoming=handoff("provenance-incoming","incoming","same");
    intake.accept(incoming);
    resolution.resolve("provenance-incoming",incoming,new UdpPorts.ResolutionProfile(
        "ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name"));
    var linked=new UdpPorts.MaterializationProfile(LinkedPropertyReconciler.POLICY,List.of(
        new UdpPorts.PropertyRule("name","name","string","OPEN",List.of(),
            new LinkedPropertyReconciler.Rule(LinkedPropertyReconciler.POLICY,"SINGLE","EXACT_TYPED",1,"UNBOUNDED",null,null))));
    materializer.rememberProfile("provenance-incoming","ouf:Road","bundle://1",linked);
    var actor=new TrustedHumanContext("HUMAN","reviewer","default",Set.of("resolution.issue.read"),
        "authz://comparison","comparison");
    var preview=packages.prepare(actor).issues().getFirst().propertyPreviews().get(selected.toString());
    assertThat(String.valueOf(preview)).contains("status=CONFLICT","handoff://provenance-seed")
        .doesNotContain(RowPropertyProvenance.KEY,citation,consultation);
  }

  @Test void comparisonChangesInvalidateConfirmationAndForeignCandidateFieldsAreNeverExposed(){
    UUID selected=seedCandidate("comparison-A","same");seedCandidate("comparison-B","same");
    var seed=handoff("comparison-seed","seed","Teatro destinazione");intake.accept(seed);
    materializer.materialize("comparison-seed",selected,seed,new UdpPorts.MaterializationProfile(
        "authority://comparison",List.of(new UdpPorts.PropertyRule("name","name","string","OPEN",List.of()))));
    var incoming=handoff("comparison-incoming","source-row-2","same");intake.accept(incoming);
    resolution.resolve("comparison-incoming",incoming,new UdpPorts.ResolutionProfile(
        "ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name"));
    var actor=new TrustedHumanContext("HUMAN","reviewer","default",
        Set.of("resolution.issue.read","resolution.match.approve"),"authz://comparison","comparison");
    var stale=packages.prepare(actor);
    db.sql("update ouf_udp.urban_object_current_state set canonical_payload=jsonb_set(canonical_payload,'{name}','\"Changed\"'::jsonb) where urban_object_id=:id").param("id",selected).update();
    var choice=new ResolutionReviewPackageService.Choice(stale.issues().getFirst().issueId(),0,"DISMISS","reviewed",null);
    assertThatThrownBy(()->packages.confirm(stale.snapshotHash(),List.of(choice),actor)).hasMessageContaining("UDP_REVIEW_PACKAGE_STALE");
    db.sql("update ouf_udp.urban_object_record set tenant_id='foreign' where urban_object_id=:id").param("id",selected).update();
    var fresh=packages.prepare(actor);var hidden=fresh.issues().getFirst().candidateObjects().get(selected.toString());
    assertThat(hidden.available()).isFalse();assertThat(hidden.fields()).isEmpty();assertThat(hidden.type()).isNull();
    assertThat(packages.confirm(fresh.snapshotHash(),List.of(choice),actor).issueCount()).isOne();
  }

  @Test void selectiveConfirmationAdvancesOnlyReviewedCasesAndLeavesOthersQuarantined(){
    UUID selected=seedCandidate("partial-A","same");seedCandidate("partial-B","same");
    var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name");
    for(String id:List.of("partial-1","partial-2")){
      var payload=handoff(id,id,"same");intake.accept(payload);resolution.resolve(id,payload,profile);
      db.sql("update ouf_udp.materialization_job set state='QUARANTINED',safe_failure_code='UDP_RESOLUTION_REVIEW_REQUIRED' where handoff_id=:h").param("h",id).update();
    }
    var actor=new TrustedHumanContext("HUMAN","reviewer","default",Set.of("resolution.issue.read","resolution.match.approve"),"authz://partial","partial");
    var view=packages.prepare(actor);var chosen=view.issues().getFirst();var deferred=view.issues().getLast();
    db.sql("update ouf_udp.resolution_issue set version=version+1 where issue_id=:id").param("id",deferred.issueId()).update();
    var bad=new ResolutionReviewPackageService.Choice(chosen.issueId(),chosen.version(),"APPROVE","reviewed",selected,"sha256:"+"0".repeat(64));
    assertThatThrownBy(()->packages.confirm(view.snapshotHash(),List.of(bad),actor)).hasMessageContaining("UDP_REVIEW_PACKAGE_STALE");
    var choice=new ResolutionReviewPackageService.Choice(chosen.issueId(),chosen.version(),"APPROVE",null,selected,chosen.reviewHash());
    assertThat(packages.confirm(view.snapshotHash(),List.of(choice),actor).issueCount()).isOne();
    assertThat(db.sql("select state from ouf_udp.resolution_issue where issue_id=:id").param("id",chosen.issueId()).query(String.class).single()).isEqualTo("RESOLVED");
    assertThat(db.sql("select reason from ouf_udp.human_resolution_decision where issue_id=:id").param("id",chosen.issueId()).query(String.class).single()).isEmpty();
    assertThat(db.sql("select j.state from ouf_udp.materialization_job j join ouf_udp.resolution_issue i on i.handoff_id=j.handoff_id where i.issue_id=:id").param("id",chosen.issueId()).query(String.class).single()).isEqualTo("READY");
    assertThat(db.sql("select state from ouf_udp.resolution_issue where issue_id=:id").param("id",deferred.issueId()).query(String.class).single()).isEqualTo("OPEN");
    assertThat(db.sql("select j.state from ouf_udp.materialization_job j join ouf_udp.resolution_issue i on i.handoff_id=j.handoff_id where i.issue_id=:id").param("id",deferred.issueId()).query(String.class).single()).isEqualTo("QUARANTINED");
    assertThat(db.sql("select count(*) from ouf_udp.human_resolution_decision where issue_id=:id").param("id",deferred.issueId()).query(Long.class).single()).isZero();
    assertThatThrownBy(()->packages.confirm(view.snapshotHash(),List.of(choice),actor)).hasMessageContaining("UDP_REVIEW_PACKAGE_STALE");
  }

  @Test void correctedLegacyBindingIsSelectableOnSameVersionedIssue(){
    var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name");
    var first=handoff("original-row","stable","Main");intake.accept(first);
    UUID target=resolution.resolve("original-row",first,profile).targetUrbanObjectId();
    var second=handoff("reconsider-row","stable","Updated");intake.accept(second);
    db.sql("update ouf_udp.urban_object_record set status='RETIRED' where urban_object_id=:u").param("u",target).update();
    assertThat(resolution.resolve("reconsider-row",second,profile).outcome()).isEqualTo("REVIEW_REQUIRED");
    var issue=db.sql("select issue_id from ouf_udp.resolution_issue where handoff_id='reconsider-row'").query(UUID.class).single();
    db.sql("update ouf_udp.materialization_job set state='QUARANTINED',safe_failure_code='UDP_RESOLUTION_REVIEW_REQUIRED' where handoff_id='reconsider-row'").update();
    db.sql("update ouf_udp.urban_object_record set status='ACTIVE' where urban_object_id=:u").param("u",target).update();
    governance.decideResolutionIssue(issue,0,"REEVALUATE","Binding corrected",null,human);
    assertThat(resolution.resolve("reconsider-row",second,profile).outcome()).isEqualTo("REVIEW_REQUIRED");
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,0,"APPROVE","stale",target,human)).hasMessageContaining("UDP_ISSUE_VERSION_CONFLICT");
    governance.decideResolutionIssue(issue,2,"APPROVE","Confirmed current binding",target,human);
    UUID selected=resolution.resolve("reconsider-row",second,profile).targetUrbanObjectId();
    assertThat(selected).isEqualTo(target);
    materializer.materialize("reconsider-row",selected,second,new UdpPorts.MaterializationProfile("policy://authority",List.of(new UdpPorts.PropertyRule("name","name","string","OPEN",List.of("roads")))));
    assertThat(db.sql("select urban_object_id from ouf_udp.materialization_observation where handoff_id='reconsider-row'").query(UUID.class).single()).isEqualTo(target);
  }
  @Test void pendingChoicesAreArchivedAndAReviewParkedByV36CanBeRequeued(){
    seedCandidate("a","same");seedCandidate("b","same");
    UUID issue=reviewIssue();
    String park="update ouf_udp.materialization_job set state='QUARANTINED',safe_failure_code='UDP_RESOLUTION_REVIEW_REQUIRED' where handoff_id='review-h'";
    db.sql(park).update();
    governance.decideResolutionIssue(issue,0,"REEVALUATE","Refresh choices",null,human);
    assertThat(db.sql("select jsonb_array_length(candidate_refs) from ouf_udp.resolution_issue_evidence_history where issue_id=:i and version=0")
        .param("i",issue).query(Integer.class).single()).isEqualTo(2);
    assertThat(db.sql("select jsonb_array_length(candidate_refs) from ouf_udp.resolution_issue where issue_id=:i")
        .param("i",issue).query(Integer.class).single()).isZero();
    assertThatThrownBy(()->governance.decideResolutionIssue(issue,1,"REEVALUATE","Still queued",null,human))
        .hasMessageContaining("UDP_REVIEW_JOB_CHANGED");
    db.sql(park).update();
    governance.decideResolutionIssue(issue,1,"REEVALUATE","Resume after return",null,human);
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='review-h'").query(String.class).single())
        .isEqualTo("READY");
  }

  @Test void historicalUnattributedIssueDoesNotBlockEitherTenant(){
    seedCandidate("A","same");seedCandidate("B","same");
    UUID historical=reviewIssue();
    db.sql("update ouf_udp.resolution_issue set tenant_id=null where issue_id=:i").param("i",historical).update();
    seedCandidate("second","A","same");seedCandidate("second","B","same");
    var secondResolution=new ObjectResolutionService(db,json,identityScope);
    ReflectionTestUtils.setField(secondResolution,"tenant","second");
    var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name");
    for(String tenant:List.of("default","second")){
      String id="visible-"+tenant;
      var payload=handoff(id,"row-"+tenant,"same");intake.accept(payload);
      var resolver="default".equals(tenant)?resolution:secondResolution;
      var decision=tx.execute(status->resolver.resolve(id,payload,profile));
      assertThat(decision.outcome()).isEqualTo("REVIEW_REQUIRED");
    }
    for(String tenant:List.of("default","second")){
      var actor=new TrustedHumanContext("HUMAN","reviewer",tenant,Set.of("resolution.issue.read","resolution.match.approve"),"authz://review","package");
      var view=packages.prepare(actor);
      assertThat(view.issues()).hasSize(1);
      var card=view.issues().getFirst();
      assertThat(card.issueId()).isNotEqualTo(historical);
      assertThat(card.available()).isTrue();
      var choice=new ResolutionReviewPackageService.Choice(card.issueId(),card.version(),"DISMISS","reviewed",null,card.reviewHash());
      assertThat(packages.confirm(view.snapshotHash(),List.of(choice),actor).issueCount()).isOne();
    }
    assertThat(db.sql("select issue_id from ouf_udp.unattributed_resolution_issue").query(UUID.class).single()).isEqualTo(historical);
  }

  private void currentReviewCoverage(){
    db.sql("insert into ouf_udp.identity_lookup_coverage(tenant_id,canonical_class,policy_ref,policy_version,coverage_ref,policy_fingerprint,field_set_hash,indexed_objects,complete) values('default','ouf:Road','policy://identity/1','1','coverage://review-test','fixture','fixture',1,true) on conflict(tenant_id,canonical_class,policy_ref,policy_version) do update set coverage_ref=excluded.coverage_ref,complete=true,policy_fingerprint='fixture'")
        .update();
  }
  @Test void malformedScopesStayVisibleWhileTheOtherIssueCanBeConfirmed() throws Exception{
    UUID target=seedCandidate("A","same");
    seedCandidate("B","same");
    UUID valid=reviewIssue();
    var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","urn:example:policy","ouf:Road","identity","name");
    record BadScope(boolean governed,List<?> evidence) {}
    String tenant="scope:tenant:"+human.tenantId(),type="scope:canonical-type:"+profile.canonicalType();
    var invalidEvidence=List.of(
        new BadScope(false,List.of(tenant,type,"scope:category:")),
        new BadScope(false,List.of(tenant,tenant,type)),
        new BadScope(true,List.of(Map.of("tenantId",human.tenantId(),"canonicalClass",profile.canonicalType(),
            "policyRef","p","policyVersion","1","categoryIri",7))),
        new BadScope(true,List.of(Map.of("tenantId",human.tenantId(),"canonicalClass"," ",
            "policyRef","p","policyVersion","1"))));
    var json=new com.fasterxml.jackson.databind.ObjectMapper();
    for(var bad:invalidEvidence){
      String id=UUID.randomUUID().toString();
      var payload=handoff(id,id,"same");
      intake.accept(payload);
      if(bad.governed()){
        var coverage=new GovernedIdentityEngine.Candidates("p","1",human.tenantId(),profile.canonicalType(),
            null,false,List.of());
        var decision=new GovernedIdentityEngine.Decision(GovernedIdentityEngine.Outcome.REVIEW_REQUIRED,
            null,"CANDIDATE_COVERAGE_UNVERIFIED","p","1",List.of());
        governedReviews.record(id,decision,coverage);
      }else resolution.resolve(id,payload,profile);
      db.sql("update ouf_udp.resolution_issue set evidence_refs=cast(:e as jsonb) where handoff_id=:h")
          .param("e",json.writeValueAsString(bad.evidence())).param("h",id).update();
    }
    var actor=new TrustedHumanContext("HUMAN_USER","reader",human.tenantId(),
        Set.of("resolution.issue.read","resolution.match.approve"),"urn:example:decision","scope-review");
    var view=packages.prepare(actor);
    assertThat(view.issues()).filteredOn(ResolutionReviewPackageService.IssueCard::available)
        .extracting(ResolutionReviewPackageService.IssueCard::issueId).containsExactly(valid);
    assertThat(view.issues()).filteredOn(card->!card.available()).hasSize(invalidEvidence.size()).allSatisfy(card->{
      assertThat(card.unavailableReason()).isEqualTo("UDP_RESOLUTION_ISSUE_SCOPE_UNPROVEN");
      assertThat(card.suggestedTargetUrbanObjectId()).isNull();
      assertThat(card.propertyPreviews()).isEmpty();
    });
    var choice=new ResolutionReviewPackageService.Choice(valid,0,"APPROVE","checked",target);
    assertThat(packages.confirm(view.snapshotHash(),List.of(choice),actor).issueCount()).isOne();
    assertThat(db.sql("select state from ouf_udp.resolution_issue where issue_id<>:id").param("id",valid)
        .query(String.class).list()).hasSize(invalidEvidence.size()).containsOnly("OPEN");
  }

  private UUID reviewIssue(){
    Map<String,Object> payload=handoff("review-h","incoming","same");intake.accept(payload);
    var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","policy://resolution/1","ouf:Road","identity","name");
    assertThat(resolution.resolve("review-h",payload,profile).outcome()).isEqualTo("REVIEW_REQUIRED");
    return db.sql("select issue_id from ouf_udp.resolution_issue").query(UUID.class).single();
  }
  private void assertReviewUntouched(UUID issue){
    assertThat(db.sql("select state from ouf_udp.resolution_issue where issue_id=:i").param("i",issue).query(String.class).single()).isEqualTo("OPEN");
    assertThat(db.sql("select count(*) from ouf_udp.human_resolution_decision").query(Long.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.source_binding where source_object_id='incoming'").query(Long.class).single()).isZero();
  }
  @Test void countsInSavedPlansStayInsideTheOwningTenant(){
    var plan=governance.planMerge(object("survivor"),object("merged"),human);
    var other=new TrustedHumanContext("HUMAN","operator","foreign",Set.of("resolution.issue.read"),"d","c");
    var request=new org.springframework.mock.web.MockHttpServletRequest();
    var api=new TrustedHumanApi(governance,null,null);
    try(var trusted=org.mockito.Mockito.mockStatic(TrustedHumanApi.class)){
      trusted.when(()->TrustedHumanApi.trusted(request)).thenReturn(other);
      assertThatThrownBy(()->api.plan(plan.planId(),request)).hasMessageContaining("404");
    }
  }

  private UUID object(String key){UUID id=UUID.randomUUID();db.sql("insert into ouf_udp.urban_object_record(urban_object_id,canonical_type,canonical_key,match_key) values(:i,'ouf:Road',:k,:m)").param("i",id).param("k",key.toLowerCase()).param("m",key.toLowerCase()).update();return id;}
  private UUID seedCandidate(String key,String match){return seedCandidate("default",key,match);}
  private UUID seedCandidate(String tenant,String key,String match){
    UUID id=UUID.randomUUID();
    db.sql("insert into ouf_udp.urban_object_record(urban_object_id,tenant_id,canonical_type,canonical_key,match_key) values(:i,:tenant,'ouf:Road',:k,:m)")
        .param("i",id).param("tenant",tenant).param("k",key.toLowerCase()).param("m",match).update();
    return id;
  }
  private void binding(String handoff,String source,String type,String sourceObject,UUID target){db.sql("insert into ouf_udp.handoff_intake(handoff_id,ingestion_run_id,ingestion_id,source_id,type_code,source_object_id,content_hash,payload_json,receipt_ref) values(:h,'run','ing',:s,:t,:o,:c,'{}',:r)").param("h",handoff).param("s",source).param("t",type).param("o",sourceObject).param("c","sha256:"+handoff).param("r","udp://"+handoff).update();db.sql("insert into ouf_udp.source_binding(source_id,type_code,source_object_id,urban_object_id,first_handoff_id) values(:s,:t,:o,:u,:h)").param("s",source).param("t",type).param("o",sourceObject).param("u",target).param("h",handoff).update();}
  private static Map<String,Object> handoff(String id,String object,String name){return new LinkedHashMap<>(Map.ofEntries(Map.entry("handoffId",id),Map.entry("ingestionRunId","run-1"),Map.entry("ingestionId","ing-"+id),Map.entry("sourceIdentity",new LinkedHashMap<>(Map.of("sourceId","roads","typeCode","ROAD","sourceObjectId",object))),Map.entry("operation","UPSERT"),Map.entry("canonicalPayload",Map.of("identity",object,"name",name)),Map.entry("contractRefs",Map.of("sourceSchemaRef","schema://1","bundleRef","bundle://1","semanticPublicationSetRef","semantic://1","adapterProfileRef","adapter://1")),Map.entry("lineageId","lineage-"+id),Map.entry("contentHash","sha256:"+id),Map.entry("acquiredAt","2026-09-13T00:00:00Z"),Map.entry("changeRepresentation",Map.of("mode","FULL_SNAPSHOT"))));}
  private static String required(String n){String v=System.getenv(n);if(v==null)throw new IllegalStateException(n+" required");return v;}

  @Test void baseExecutionReplaysBeforeAndAfterInstallingIntentColumn(){
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      // The shared database can already have db/lot. Hide its optional column
      // transactionally to exercise the same V48 path in either class order.
      boolean installed=db.sql("""
          select exists(select from pg_attribute where attrelid='ouf_udp.governance_plan'::regclass
            and attname='execution_intent' and not attisdropped)
          """).query(Boolean.class).single();
      if(installed)db.sql("alter table ouf_udp.governance_plan rename column execution_intent to saved_intent").update();
      var plan=governance.planMerge(object("survivor"),object("merged"),human);
      var result=governance.executeMerge(plan.planId(),0,"same","base-key",human);
      assertThat(governance.executeMerge(plan.planId(),0,"same","base-key",human)).isEqualTo(result);
      db.sql("alter table ouf_udp.governance_plan add column execution_intent text").update();
      assertThat(governance.executeMerge(plan.planId(),0,"same","base-key",human)).isEqualTo(result);
      assertThatThrownBy(()->governance.executeMerge(plan.planId(),0,"changed","base-key",human))
          .hasMessageContaining("UDP_IDEMPOTENCY_KEY_CONFLICT");
    });
  }

  @Test void simultaneousIdenticalDecisionsReplayOnlyTheSameIntent() throws Exception {
    var plan=governance.planMerge(object("survivor"),object("merged"),human);
    var barrier=new java.util.concurrent.CyclicBarrier(2);
    try(var pool=java.util.concurrent.Executors.newFixedThreadPool(2)){
      java.util.concurrent.Callable<IdentityGovernanceService.Plan> call=()->{
        barrier.await(10,java.util.concurrent.TimeUnit.SECONDS);
        return governance.executeMerge(plan.planId(),0,"same","same-key",human);
      };
      var one=pool.submit(call);
      var two=pool.submit(call);
      assertThat(one.get()).isEqualTo(two.get());
    }
    assertThat(db.sql("select count(*) from ouf_udp.object_identity_history").query(Long.class).single()).isOne();
    assertThatThrownBy(()->governance.executeMerge(plan.planId(),0,"changed","same-key",human))
        .hasMessageContaining("UDP_IDEMPOTENCY_KEY_CONFLICT");
    assertThatThrownBy(()->governance.executeMerge(plan.planId(),1,"same","same-key",human))
        .hasMessageContaining("UDP_IDEMPOTENCY_KEY_CONFLICT");
  }

  private final ServingAuthorizationContext reader=new ServingAuthorizationContext("HUMAN","user","default",
      Set.of("urban.object.read"),Set.of("OPEN"),"d","c");

  @Test void foreignOrDeniedIdentityLooksAbsent(){
    var other=object("other");
    db.sql("update ouf_udp.urban_object_record set tenant_id='elsewhere' where urban_object_id=:id").param("id",other).update();
    var hidden=new ServingAuthorizationContext("HUMAN","user","default",Set.of("urban.object.read"),Set.of(),"d","c");
    for(var id:List.of(other,UUID.randomUUID()))
      assertThatThrownBy(()->governance.resolveIdentity(id,reader)).hasMessageContaining("404");
    var survivor=object("visible-only-to-some");
    var merged=object("redirect");
    var plan=governance.planMerge(survivor,merged,human);
    governance.executeMerge(plan.planId(),0,"same","redirect-key",human);
    var deniedTarget=org.mockito.Mockito.spy(reader);
    org.mockito.Mockito.doReturn(false).when(deniedTarget).permits(org.mockito.Mockito.eq("urban.object.read"),
        org.mockito.Mockito.eq("object"),org.mockito.Mockito.eq(survivor),org.mockito.Mockito.eq("OPEN"),org.mockito.Mockito.anyMap());
    assertThatThrownBy(()->governance.resolveIdentity(merged,deniedTarget)).hasMessageContaining("404");
    var own=object("own");
    assertThatThrownBy(()->governance.resolveIdentity(own,hidden)).hasMessageContaining("404");
  }
}
