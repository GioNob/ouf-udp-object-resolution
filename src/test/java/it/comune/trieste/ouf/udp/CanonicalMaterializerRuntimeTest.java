package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest
class CanonicalMaterializerRuntimeTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){r.add("spring.datasource.url",()->required("OUF_UDP_DB_URL"));r.add("spring.datasource.username",()->required("OUF_UDP_DB_USER"));r.add("spring.datasource.password",()->required("OUF_UDP_DB_PASSWORD"));}
  @Autowired PropertyGovernanceService governance;@Autowired HandoffIntakeService intake;@Autowired ObjectResolutionService resolution;@Autowired CanonicalMaterializer materializer;@Autowired JdbcClient db;
  private final UdpPorts.ResolutionProfile resolutionProfile=new UdpPorts.ResolutionProfile("CANONICAL_KEY","1","policy://resolution/1","ouf:Road","code","code");
  private final UdpPorts.MaterializationProfile authorityProfile=new UdpPorts.MaterializationProfile("policy://authority/1",List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry","survey")),new UdpPorts.PropertyRule("surface","ouf:surface","number","RESTRICTED",List.of("survey","registry"))));

  @BeforeEach void clean(){db.sql("truncate table ouf_udp.property_conflict,ouf_udp.property_value,ouf_udp.materialization_observation,ouf_udp.property_contribution_record,ouf_udp.object_revision,ouf_udp.resolution_issue,ouf_udp.resolution_decision,ouf_udp.source_binding,ouf_udp.urban_object_record,ouf_udp.materialization_job,ouf_udp.handoff_event,ouf_udp.handoff_intake restart identity cascade").update();}

  @Test void createsImmutableRevisionWithPropertyLabelsAndFullProvenance(){Fixture f=resolved("h-1","registry","r-1","R1","Via Roma",42);var result=materializer.materialize("h-1",f.objectId,f.payload,authorityProfile);assertThat(result.materialChange()).isTrue();assertThat(db.sql("select revision from ouf_udp.urban_object where urban_object_id=:u").param("u",f.objectId).query(Long.class).single()).isOne();assertThat(db.sql("select access_label from ouf_udp.property_value where property_iri='ouf:surface'").query(String.class).single()).isEqualTo("RESTRICTED");String provenance=db.sql("select provenance_json::text from ouf_udp.property_contribution where property_iri='ouf:name'").query(String.class).single();assertThat(provenance).contains("lineage-h-1","bundle://road/1","semantic://publication/1","raw://h-1");assertThatThrownBy(()->db.sql("delete from ouf_udp.object_revision where revision_id=:r").param("r",result.revisionId()).update()).hasStackTraceContaining("append-only");}

  @Test void identicalCanonicalObservationDoesNotCreateAnotherRevision(){Fixture first=resolved("h-a","registry","r-a","R1","Via Roma",42);var a=materializer.materialize("h-a",first.objectId,first.payload,authorityProfile);Fixture second=resolved("h-b","registry","r-b","R1","Via Roma",42);assertThat(second.objectId).isEqualTo(first.objectId);var b=materializer.materialize("h-b",second.objectId,second.payload,authorityProfile);assertThat(b.materialChange()).isFalse();assertThat(b.revisionId()).isEqualTo(a.revisionId());assertThat(db.sql("select count(*) from ouf_udp.object_revision").query(Long.class).single()).isOne();assertThat(db.sql("select count(*) from ouf_udp.materialization_observation").query(Long.class).single()).isEqualTo(2);}

  @Test void propertyAuthorityIsSpecificAndNotLastWriteWins(){Fixture registry=resolved("h-reg","registry","r-reg","R1","Authoritative",10);materializer.materialize("h-reg",registry.objectId,registry.payload,authorityProfile);Fixture survey=resolved("h-survey","survey","r-survey","R1","Later but fallback",99);materializer.materialize("h-survey",survey.objectId,survey.payload,authorityProfile);String current=db.sql("select canonical_payload::text from ouf_udp.object_revision where revision_id=(select current_revision_id from ouf_udp.urban_object where urban_object_id=:u)").param("u",registry.objectId).query(String.class).single();assertThat(current).contains("Authoritative","99").doesNotContain("Later but fallback","10");}

  @Test void equalAuthorityConflictCreatesIssueAndPreservesCurrentValue(){var open=new UdpPorts.MaterializationProfile("policy://authority/tie",List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of())));Fixture a=resolved("h-c1","source-a","c1","R1","First",1);materializer.materialize("h-c1",a.objectId,a.payload,open);Fixture b=resolved("h-c2","source-b","c2","R1","Second",1);var result=materializer.materialize("h-c2",b.objectId,b.payload,open);assertThat(result.materialChange()).isFalse();assertThat(db.sql("select count(*) from ouf_udp.property_conflict where state='OPEN'").query(Long.class).single()).isOne();String current=db.sql("select canonical_payload::text from ouf_udp.object_revision where revision_id=(select current_revision_id from ouf_udp.urban_object where urban_object_id=:u)").param("u",a.objectId).query(String.class).single();assertThat(current).contains("First").doesNotContain("Second");}

  @Test void updatedPolicyReevaluatesHistoricalRanksWithoutRewritingContributions(){
    Fixture a=resolved("rank-a","registry","r-a","R1","Registry value",10);materializer.materialize("rank-a",a.objectId,a.payload,authorityProfile);
    Fixture b=resolved("rank-b","survey","r-b","R1","Survey value",99);materializer.materialize("rank-b",b.objectId,b.payload,authorityProfile);
    var changed=new UdpPorts.MaterializationProfile("policy://authority/2",List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("survey","registry"))));
    Fixture next=resolved("rank-c","registry","r-a","R1","Registry value",10);materializer.materialize("rank-c",next.objectId,next.payload,changed);
    assertThat(db.sql("select canonical_payload->>'ouf:name' from ouf_udp.urban_object_current_state where urban_object_id=:u").param("u",a.objectId).query(String.class).single()).isEqualTo("Survey value");
    assertThat(db.sql("select authority_rank from ouf_udp.property_contribution where handoff_id='rank-a' and property_iri='ouf:name'").query(Integer.class).single()).isZero();
  }

  @Test void weightedIdentityMatchesDifferentSourceKeysAndPersistsEvidence(){
    var mapped=new UdpPorts.MaterializationProfile("policy://weighted-fixture",List.of(new UdpPorts.PropertyRule("name","name","string","OPEN",List.of()),new UdpPorts.PropertyRule("surface","surface","number","OPEN",List.of())));
    Fixture first=resolved("weighted-a","registry","native-a","KEY-A","Via Roma",42);
    materializer.materialize("weighted-a",first.objectId,first.payload,mapped);
    var policy=new WeightedIdentity.Policy(List.of(new WeightedIdentity.Signal("name","TEXT",1,null)),List.of("surface"),null,10,.85,.5,.1,false);
    var weighted=new UdpPorts.ResolutionProfile("COMPOSITE","1","policy://weighted/1","ouf:Road","code","code",policy);
    var incoming=handoff("weighted-b","survey","native-b","DIFFERENT-KEY","Via Romo",42);intake.accept(incoming);
    var decision=resolution.resolve("weighted-b",incoming,weighted);
    assertThat(decision.outcome()).isEqualTo("MATCH");assertThat(decision.targetUrbanObjectId()).isEqualTo(first.objectId);
    assertThat(db.sql("select confidence from ouf_udp.resolution_decision where handoff_id='weighted-b'").query(Double.class).single()).isEqualTo(.875);
    assertThat(db.sql("select score_evidence::text from ouf_udp.resolution_decision where handoff_id='weighted-b'").query(String.class).single()).contains("HIGH_CONFIDENCE_UNIQUE","name:TEXT").doesNotContain("Via Romo");
    assertThat(resolution.resolve("weighted-b",incoming,weighted).duplicate()).isTrue();
  }

  @Test void incompleteWeightedEvidenceOpensReviewWithoutCreatingAnotherObjectOrBinding(){
    var mapped=new UdpPorts.MaterializationProfile("policy://weighted-fixture",List.of(new UdpPorts.PropertyRule("name","name","string","OPEN",List.of()),new UdpPorts.PropertyRule("surface","surface","number","OPEN",List.of())));
    Fixture first=resolved("missing-a","registry","native-a","KEY-A","Via Roma",42);
    materializer.materialize("missing-a",first.objectId,first.payload,mapped);
    var policy=new WeightedIdentity.Policy(List.of(new WeightedIdentity.Signal("name","EXACT",.7,null),new WeightedIdentity.Signal("surface","NUMBER",.3,10.0)),List.of("surface"),null,10,.85,.5,.1,false);
    var profile=new UdpPorts.ResolutionProfile("COMPOSITE","1","policy://weighted/1","ouf:Road","code","code",policy);
    var incoming=handoff("missing-b","survey","native-b","DIFFERENT-KEY","unused",42);
    incoming.put("canonicalPayload",Map.of("code","DIFFERENT-KEY","surface",42));
    intake.accept(incoming);
    var decision=resolution.resolve("missing-b",incoming,profile);
    assertThat(decision.outcome()).isEqualTo("REVIEW_REQUIRED");
    assertThat(decision.targetUrbanObjectId()).isNull();
    assertThat(db.sql("select count(*) from ouf_udp.urban_object").query(Long.class).single()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.source_binding where source_id='survey'").query(Long.class).single()).isZero();
    assertThat(db.sql("select reason_code from ouf_udp.resolution_issue where handoff_id='missing-b'").query(String.class).single()).isEqualTo("IDENTITY_EVIDENCE_INCOMPLETE");
    assertThat(db.sql("select score_evidence::text from ouf_udp.resolution_decision where handoff_id='missing-b'").query(String.class).single()).contains("missingSignals","name:EXACT").doesNotContain("Via Roma");
    assertThat(resolution.resolve("missing-b",incoming,profile).duplicate()).isTrue();
    assertThat(db.sql("select count(*) from ouf_udp.resolution_issue where handoff_id='missing-b'").query(Long.class).single()).isOne();
  }

  @Test void humanPropertyChoiceIsAuthorizedImmutableAndScopedToExactEvidence(){
    var profile=new UdpPorts.MaterializationProfile("policy://authority/tie",List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of()),new UdpPorts.PropertyRule("surface","ouf:surface","number","OPEN",List.of())));
    Fixture a=resolved("human-a","source-a","a","R1","First",1);materializer.materialize("human-a",a.objectId,a.payload,profile);
    Fixture b=resolved("human-b","source-b","b","R1","Second",1);materializer.materialize("human-b",b.objectId,b.payload,profile);
    UUID issue=db.sql("select conflict_id from ouf_udp.property_conflict").query(UUID.class).single();
    UUID before=db.sql("select current_revision_id from ouf_udp.urban_object").query(UUID.class).single();
    UUID chosen=db.sql("select contribution_id from ouf_udp.property_contribution where handoff_id='human-b' and property_iri='ouf:name'").query(UUID.class).single();
    var caps=Set.of("authority.override","resolution.issue.read","urban.object.read");
    var actor=new TrustedHumanContext("HUMAN","operator","default",caps,"authz://review","review-1");
    var auth=new ServingAuthorizationContext("HUMAN","operator","default",caps,Set.of("OPEN"),"authz://review","review-1");
    assertThat(governance.review(issue,auth)).containsEntry("currentRevision",before);
    var machine=new TrustedHumanContext("SERVICE_IDENTITY","operator","default",caps,"authz://review","review-1");
    assertThatThrownBy(()->governance.decide(issue,before,chosen,"Verified",machine,auth)).isInstanceOf(SecurityException.class);
    var denied=new ServingAuthorizationContext("HUMAN","operator","default",caps,Set.of(),"authz://review","review-1");
    assertThatThrownBy(()->governance.review(issue,denied)).hasMessageContaining("403");
    var foreign=new ServingAuthorizationContext("HUMAN","operator","other",caps,Set.of("OPEN"),"authz://review","review-1");
    assertThatThrownBy(()->governance.review(issue,foreign)).hasMessageContaining("404");
    assertThatThrownBy(()->governance.decide(issue,UUID.randomUUID(),chosen,"Verified",actor,auth)).hasMessageContaining("409");
    UUID decision=governance.decide(issue,before,chosen,"Verified",actor,auth);
    assertThat(governance.decide(issue,before,chosen,"Verified",actor,auth)).isEqualTo(decision);
    assertThat(db.sql("select canonical_payload->>'ouf:name' from ouf_udp.urban_object_current_state").query(String.class).single()).isEqualTo("Second");
    assertThat(db.sql("select authority_state::text from ouf_udp.urban_object_current_state").query(String.class).single()).contains("property-decision://"+decision);
    assertThat(db.sql("select count(*) from ouf_udp.property_value where revision_id=(select current_revision_id from ouf_udp.urban_object)").query(Long.class).single()).isEqualTo(2);
    assertThat(db.sql("select count(*) from ouf_udp.materialization_observation").query(Long.class).single()).isEqualTo(2);
    assertThatThrownBy(()->db.sql("update ouf_udp.human_property_decision set reason='changed'").update()).hasStackTraceContaining("append-only");
    Fixture repeat=resolved("human-repeat","source-b","b","R1","Second",1);materializer.materialize("human-repeat",repeat.objectId,repeat.payload,profile);
    assertThat(db.sql("select count(*) from ouf_udp.property_conflict").query(Long.class).single()).isOne();
    assertThat(db.sql("select canonical_payload->>'ouf:name' from ouf_udp.urban_object_current_state").query(String.class).single()).isEqualTo("Second");
    Fixture changed=resolved("human-changed","source-b","b","R1","Third",1);materializer.materialize("human-changed",changed.objectId,changed.payload,profile);
    assertThat(db.sql("select count(*) from ouf_udp.property_conflict where state='OPEN'").query(Long.class).single()).isOne();
    assertThat(db.sql("select canonical_payload->>'ouf:name' from ouf_udp.urban_object_current_state").query(String.class).single()).isEqualTo("Second");
  }

  @Test void propertyChoiceRejectsStaleContributionsEvenWhenCanonicalRevisionIsUnchanged(){
    var profile=new UdpPorts.MaterializationProfile("policy://authority/tie",List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of())));
    Fixture a=resolved("stale-a","source-a","a","R1","First",1);materializer.materialize("stale-a",a.objectId,a.payload,profile);
    Fixture b=resolved("stale-b","source-b","b","R1","Second",1);materializer.materialize("stale-b",b.objectId,b.payload,profile);
    UUID issue=db.sql("select conflict_id from ouf_udp.property_conflict").query(UUID.class).single();
    UUID before=db.sql("select current_revision_id from ouf_udp.urban_object").query(UUID.class).single();
    UUID chosen=db.sql("select contribution_id from ouf_udp.property_contribution where handoff_id='stale-b'").query(UUID.class).single();
    Fixture c=resolved("stale-c","source-b","b","R1","Third",1);materializer.materialize("stale-c",c.objectId,c.payload,profile);
    var caps=Set.of("authority.override","resolution.issue.read","urban.object.read");
    var actor=new TrustedHumanContext("HUMAN","operator","default",caps,"authz://review","review-1");
    var auth=new ServingAuthorizationContext("HUMAN","operator","default",caps,Set.of("OPEN"),"authz://review","review-1");
    assertThatThrownBy(()->governance.decide(issue,before,chosen,"Verified",actor,auth)).hasMessageContaining("409");
    assertThat(db.sql("select count(*) from ouf_udp.human_property_decision").query(Long.class).single()).isZero();
  }

  @Test void supersededAuthorityPolicyCannotBeOverriddenThroughAnOldConflict(){
    var profile=new UdpPorts.MaterializationProfile("policy://tie/1",List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of())));
    Fixture a=resolved("policy-a","source-a","a","R1","First",1);materializer.materialize("policy-a",a.objectId,a.payload,profile);
    Fixture b=resolved("policy-b","source-b","b","R1","Second",1);materializer.materialize("policy-b",b.objectId,b.payload,profile);
    UUID issue=db.sql("select conflict_id from ouf_udp.property_conflict").query(UUID.class).single();
    UUID chosen=db.sql("select contribution_id from ouf_udp.property_contribution where handoff_id='policy-b'").query(UUID.class).single();
    var next=new UdpPorts.MaterializationProfile("policy://tie/2",profile.properties());
    Fixture repeat=resolved("policy-new","source-b","b","R1","Second",1);materializer.materialize("policy-new",repeat.objectId,repeat.payload,next);
    UUID current=db.sql("select current_revision_id from ouf_udp.urban_object").query(UUID.class).single();
    var caps=Set.of("authority.override","resolution.issue.read","urban.object.read");
    var actor=new TrustedHumanContext("HUMAN","operator","default",caps,"authz://review","review-1");
    var auth=new ServingAuthorizationContext("HUMAN","operator","default",caps,Set.of("OPEN"),"authz://review","review-1");
    assertThatThrownBy(()->governance.decide(issue,current,chosen,"Verified",actor,auth)).hasMessageContaining("409");
    assertThat(db.sql("select count(*) from ouf_udp.human_property_decision").query(Long.class).single()).isZero();
  }

  @Autowired ResolutionRepository jobs;
  @Autowired GovernedServingService serving;
  @Autowired org.springframework.transaction.support.TransactionTemplate transactions;
  @Test void successiveRunsOfSameAndDifferentCsvReachServingWithoutReset(){
    var config=org.mockito.Mockito.mock(PublishedRuntimeConfiguration.class);
    var gate=org.mockito.Mockito.mock(MaterializationReferenceGate.class);
    org.mockito.Mockito.when(gate.verify(org.mockito.ArgumentMatchers.any())).thenReturn(true);
    org.mockito.Mockito.when(config.resolve("bundle://road/1","ROAD")).thenReturn(
        new PublishedRuntimeConfiguration.Profiles(Map.of(),resolutionProfile,authorityProfile,null));
    var loop=new PublishedResolutionLoop(jobs,config,gate,resolution,materializer,null,db,transactions);
    var reader=new ServingAuthorizationContext("HUMAN","reader","default",Set.of("urban.object.read"),Set.of("OPEN"),"authz://serving","read");
    String firstCsv="code,name,surface\nR1,First road,42\n",secondCsv=firstCsv+"R2,Second road,42\n";
    String firstRaw="lake://"+UUID.randomUUID(),secondRaw="lake://"+UUID.randomUUID();
    List<UUID> targets=new ArrayList<>(),revisions=new ArrayList<>();
    for(int i=0;i<4;i++){
      String id="repeat-"+i,source=i<2?"registry":"survey",code=i==3?"R2":"R1",name=i==3?"Second road":"First road";
      var row=handoff(id,source,code,code,name,42);row.put("ingestionRunId",i<2?"run-"+i:"run-2");
      row.put("rawObjectRef",i<2?firstRaw:secondRaw);
      row.put("contentHash",RuntimeLakeApi.hash((i<2?firstCsv:secondCsv).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
      assertThat(intake.accept(row).durable()).isTrue();loop.tick();
      var result=db.sql("""
          select o.urban_object_id,o.revision_id,j.state,h.state intake_state,b.urban_object_id binding_target
          from ouf_udp.materialization_observation o join ouf_udp.materialization_job j using(handoff_id)
          join ouf_udp.handoff_intake h using(handoff_id) join ouf_udp.source_binding b
            on (b.source_id,b.type_code,b.source_object_id)=(h.source_id,h.type_code,h.source_object_id)
          where o.handoff_id=:h
          """).param("h",id).query().singleRow();
      UUID target=(UUID)result.get("urban_object_id"),revision=(UUID)result.get("revision_id");
      assertThat(result).containsEntry("state","SUCCEEDED").containsEntry("intake_state","PROCESSED").containsEntry("binding_target",target);
      var served=serving.current(target,reader);
      assertThat(served.get("revisionId")).isEqualTo(revision);
      assertThat(((Map<?,?>)served.get("properties")).get("ouf:name")).isEqualTo(name);
      targets.add(target);revisions.add(revision);
    }
    assertThat(targets.subList(0,3)).containsOnly(targets.getFirst());
    assertThat(targets.getLast()).isNotEqualTo(targets.getFirst());
    assertThat(revisions.get(1)).isEqualTo(revisions.getFirst());
  }

  @Test void returningToHistoricalValueCreatesThirdRevisionOnSameObject(){
    UUID object=null;
    for(int i=0;i<3;i++){
      String handoff="cycle-"+i;
      var row=resolved(handoff,"registry","stable","R1",i==1?"Beta":"Alpha",42);
      if(i==0)object=row.objectId;
      assertThat(row.objectId).isEqualTo(object);
      assertThat(materializer.materialize(handoff,object,row.payload,authorityProfile).materialChange()).isTrue();
    }
    assertThat(db.sql("select revision_no from ouf_udp.object_revision order by revision_no").query(Long.class).list()).containsExactly(1L,2L,3L);
    assertThat(db.sql("select count(distinct (canonical_hash,authority_hash)) from ouf_udp.object_revision").query(Long.class).single()).isEqualTo(2);
    assertThat(db.sql("select revision_no from ouf_udp.materialization_observation o join ouf_udp.object_revision r using(revision_id) where o.handoff_id='cycle-2'").query(Long.class).single()).isEqualTo(3);
  }

  @Test void legacyKeyCollisionAndContradictoryWeightedMatchRequireReview(){
    var exact=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","policy://keys","ouf:Road","code","name");
    var first=handoff("first-key","registry","old","K","First",1);intake.accept(first);
    UUID object=resolution.resolve("first-key",first,exact).targetUrbanObjectId();
    var mapping=new UdpPorts.MaterializationProfile("policy://authority",List.of(new UdpPorts.PropertyRule("surface","surface","number","OPEN",List.of())));
    materializer.materialize("first-key",object,first,mapping);
    var other=handoff("second-key","survey","other","K","Different",2);intake.accept(other);
    assertThat(resolution.resolve("second-key",other,exact).outcome()).isEqualTo("REVIEW_REQUIRED");
    var weighted=new WeightedIdentity.Policy(List.of(new WeightedIdentity.Signal("surface","EXACT",1,null)),List.of("surface"),null,5,.9,.6,.1,false);
    var sameName=handoff("same-name","survey","third","L","First",2);intake.accept(sameName);
    assertThat(resolution.resolve("same-name",sameName,new UdpPorts.ResolutionProfile("COMPOSITE","1","policy://weight","ouf:Road","code","name",weighted)).outcome()).isEqualTo("REVIEW_REQUIRED");
    assertThat(db.sql("select candidate_refs->>0 from ouf_udp.resolution_issue").query(String.class).list())
        .containsExactly(object.toString(),object.toString());
    var issue=db.sql("select issue_id from ouf_udp.resolution_issue where handoff_id='second-key'").query(UUID.class).single();
    identityGovernance.decideResolutionIssue(issue,0,"APPROVE","Reviewed key collision",object,
        new TrustedHumanContext("HUMAN","reviewer","default",Set.of("resolution.match.approve"),"authz://keys","keys"));
    assertThat(resolution.resolve("second-key",other,exact).targetUrbanObjectId()).isEqualTo(object);
    materializer.materialize("second-key",object,other,mapping);
    assertThat(db.sql("select urban_object_id from ouf_udp.materialization_observation where handoff_id='second-key'").query(UUID.class).single()).isEqualTo(object);
  }
  @Autowired IdentityGovernanceService identityGovernance;

  @Test void rowEvidenceIsAttachedToEachContributionAndCorrectionsKeepCanonicalHistory(){
    String url=RowPropertyProvenanceTest.URL, day=RowPropertyProvenanceTest.DAY;
    var approved=RowPropertyProvenanceTest.bundle(RowPropertyProvenanceTest.defaultRules());
    var publications=org.mockito.Mockito.mock(PublishedRuntimeConfiguration.class);
    org.mockito.Mockito.when(publications.resolveProvenance(org.mockito.ArgumentMatchers.anyMap()))
        .thenAnswer(call->RowPropertyProvenance.verify(call.getArgument(0),approved));
    org.springframework.test.util.ReflectionTestUtils.setField(intake,"publications",publications);
    try {
      var first=editorialHandoff("row-first","1",url,day);
      var original=acceptAndMaterialize(first,approved);
      UUID object=original.objectId();
      UUID canonicalRevision=db.sql("select current_revision_id from ouf_udp.urban_object where urban_object_id=:id")
          .param("id",object).query(UUID.class).single();
      assertThat(intake.acceptRowV1(first).duplicate()).isTrue();
      assertThat(db.sql("select property_iri from ouf_udp.property_contribution order by property_iri")
          .query(String.class).list()).containsExactly("ouf:name","ouf:surface");
      assertThat(db.sql("""
          select concat_ws('/', provenance_json#>>'{propertyProvenance,sourceUrl,scope}',
            provenance_json#>>'{propertyProvenance,consultedOn,scope}')
          from ouf_udp.property_contribution_record
          """).query(String.class).list()).containsExactly("ROW/ROW","ROW/ROW");
      assertThat(db.sql("select canonical_payload::text from ouf_udp.urban_object_current_state")
          .query(String.class).single()).doesNotContain("fonte_struttura","data_consultazione",url,day);

      var sourceCapability=Set.of("lineage.property.read","lineage.source.read");
      var full=RowPropertyProvenanceTest.auth(sourceCapability,Set.of("OPEN","RESTRICTED"));
      for(String iri:List.of("ouf:name","ouf:surface")) {
        assertThat(serving.lineage(object,iri,full)).singleElement().satisfies(item ->
            assertThat(item.get("propertyProvenance")).isEqualTo(Map.of(
                "sourceUrl",Map.of("value",url,"sourceField","fonte_struttura","scope","ROW"),
                "consultedOn",Map.of("value",day,"sourceField","data_consultazione","scope","ROW"))));
      }
      var readPublic=RowPropertyProvenanceTest.auth(sourceCapability,Set.of("OPEN"));
      assertThat(serving.lineage(object,"ouf:surface",readPublic)).isEmpty();
      var sourceOnly=RowPropertyProvenanceTest.auth(Set.of("lineage.source.read"),Set.of("OPEN","RESTRICTED"));
      assertThatThrownBy(()->serving.lineage(object,"ouf:name",sourceOnly)).isInstanceOf(SecurityException.class);
      assertThat(serving.lineage(object,"ouf:name",readPublic)).singleElement().satisfies(item ->
          assertThat(item.get("propertyProvenance")).isEqualTo(Map.of(
              "consultedOn",Map.of("value",day,"sourceField","data_consultazione","scope","ROW"))));
      var rawOnly=RowPropertyProvenanceTest.auth(Set.of("lineage.property.read","lineage.raw.read"),
          Set.of("OPEN","RESTRICTED"));
      assertThat(serving.lineage(object,"ouf:name",rawOnly)).singleElement().satisfies(item ->
          assertThat(item).containsKey("rawObjectRef").doesNotContainKey("propertyProvenance"));

      String correctedUrl="https://example.org/catalogo/correzione", correctedDay="2026-11-26";
      var urlCorrection=editorialHandoff("row-url","2",correctedUrl,day);
      var dateCorrection=editorialHandoff("row-date","3",correctedUrl,correctedDay);
      for(var corrected:List.of(urlCorrection,dateCorrection)) {
        assertThat(acceptAndMaterialize(corrected,approved).objectId()).isEqualTo(object);
        assertThat(intake.acceptRowV1(corrected).duplicate()).isTrue();
        assertThat(materializer.materialize(corrected.get("handoffId").toString(),object,corrected,authorityProfile,
            RowPropertyProvenance.verify(corrected,approved)).duplicate()).isTrue();
      }
      assertThat(db.sql("""
          select provenance_json#>>'{propertyProvenance,sourceUrl,value}' as url,
                 provenance_json#>>'{propertyProvenance,consultedOn,value}' as day
          from ouf_udp.property_contribution_record where property_iri='ouf:name' order by created_at
          """).query().listOfRows()).containsExactly(Map.of("url",url,"day",day),
          Map.of("url",correctedUrl,"day",day),Map.of("url",correctedUrl,"day",correctedDay));
      assertThat(db.sql("select revision_id from ouf_udp.object_revision").query(UUID.class).list())
          .containsExactly(canonicalRevision);
      assertThat(db.sql("select count(*) from ouf_udp.property_contribution").query(Long.class).single()).isEqualTo(6);

      for(var conflict:List.of(editorialHandoff("row-date","3",url,correctedDay),
          editorialHandoff("row-date","3",correctedUrl,day))) {
        assertThatThrownBy(()->intake.acceptRowV1(conflict))
            .isInstanceOf(org.springframework.web.server.ResponseStatusException.class)
            .hasMessageContaining("409");
      }
      var wrongColumn=editorialHandoff("row-unapproved","4",url,day);
      wrongColumn.put("propertyProvenance",Map.of("version",1,"row",Map.of(
          "sourceUrl",RowPropertyProvenanceTest.field(url,"altra_colonna"))));
      assertThatThrownBy(()->intake.acceptRowV1(wrongColumn)).isInstanceOf(RowPropertyProvenance.Failure.class);
      var wrongTarget=RowPropertyProvenanceTest.bundle(List.of(
          RowPropertyProvenanceTest.rule("fonte_struttura","SOURCE_URL","ouf:name","RESTRICTED"),
          RowPropertyProvenanceTest.rule("data_consultazione","CONSULTED_ON","ROW","OPEN")));
      org.mockito.Mockito.doAnswer(call->RowPropertyProvenance.verify(call.getArgument(0),wrongTarget))
          .when(publications).resolveProvenance(org.mockito.ArgumentMatchers.anyMap());
      assertThatThrownBy(()->intake.acceptRowV1(editorialHandoff("row-wrong-target","4",url,day)))
          .isInstanceOf(RowPropertyProvenance.Failure.class);
      assertThat(db.sql("select count(*) from ouf_udp.handoff_intake").query(Long.class).single()).isEqualTo(3);
      assertThat(intake.acceptRowV1(first).duplicate()).isTrue();
      assertThat(db.sql("select payload_json->>'publicationRef' from ouf_udp.handoff_intake where handoff_id='row-first'")
          .query(String.class).single()).isEqualTo(RowPropertyProvenanceTest.REF);
    } finally {
      org.springframework.test.util.ReflectionTestUtils.setField(intake,"publications",null);
    }
  }

  private Map<String,Object> editorialHandoff(String id,String revision,String url,String day){
    var payload=handoff(id,"registry","editorial-record","EDITORIAL","Esito",12);
    var identity=new LinkedHashMap<>(HandoffIntakeService.object(payload,"sourceIdentity"));
    identity.put("sourceRevision",revision);
    payload.put("sourceIdentity",identity);
    payload.put("changeRepresentation",Map.of("mode","FULL_SNAPSHOT","canonicalContentHash","same-canonical",
        "geometryHash","same-geometry","relationshipsHash","same-relationships","contractEvidenceHash","same-contract"));
    payload.put("publicationRef",HandoffIntakeService.object(payload,"contractRefs").get("bundleRef"));
    payload.put("propertyProvenance",Map.of("version",1,"row",RowPropertyProvenanceTest.row(url,day)));
    return payload;
  }

  private Fixture acceptAndMaterialize(Map<String,Object> handoff,Map<String,Object> bundle){
    String id=handoff.get("handoffId").toString();
    assertThat(intake.acceptRowV1(handoff).duplicate()).isFalse();
    UUID object=resolution.resolve(id,handoff,resolutionProfile).targetUrbanObjectId();
    materializer.materialize(id,object,handoff,authorityProfile,RowPropertyProvenance.verify(handoff,bundle));
    return new Fixture(object,handoff);
  }
  private Fixture resolved(String handoff,String source,String object,String code,String name,int surface){Map<String,Object> payload=handoff(handoff,source,object,code,name,surface);intake.accept(payload);var decision=resolution.resolve(handoff,payload,resolutionProfile);return new Fixture(decision.targetUrbanObjectId(),payload);}
  static Map<String,Object> handoff(String id,String source,String object,String code,String name,int surface){return new LinkedHashMap<>(Map.ofEntries(Map.entry("handoffId",id),Map.entry("ingestionRunId","run-1"),Map.entry("ingestionId","ing-"+id),Map.entry("sourceIdentity",new LinkedHashMap<>(Map.of("sourceId",source,"typeCode","ROAD","sourceObjectId",object,"observedAt","2026-09-12T00:00:00Z"))),Map.entry("operation","UPSERT"),Map.entry("canonicalPayload",Map.of("code",code,"name",name,"surface",surface)),Map.entry("rawObjectRef","raw://"+id),Map.entry("contractRefs",Map.of("sourceSchemaRef","schema://road/1","bundleRef","bundle://road/1","semanticPublicationSetRef","semantic://publication/1","adapterProfileRef","adapter://rest/1")),Map.entry("lineageId","lineage-"+id),Map.entry("contentHash","sha256:"+id),Map.entry("acquiredAt","2026-09-12T00:00:00Z"),Map.entry("changeRepresentation",Map.of("mode","FULL_SNAPSHOT"))));}
  private static String required(String n){String v=System.getenv(n);if(v==null)throw new IllegalStateException(n+" required");return v;}
  private record Fixture(UUID objectId,Map<String,Object> payload){}
}
