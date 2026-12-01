package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@SpringBootTest
class ScopedIdentityCandidateRepositoryRuntimeTest {
  @DynamicPropertySource static void database(DynamicPropertyRegistry r){
    r.add("spring.datasource.url",()->required("OUF_UDP_DB_URL"));
    r.add("spring.datasource.username",()->required("OUF_UDP_DB_USER"));
    r.add("spring.datasource.password",()->required("OUF_UDP_DB_PASSWORD"));
  }
  @Autowired ScopedIdentityCandidateRepository candidates;
  @Autowired HandoffIntakeService intake;
  @Autowired ObjectResolutionService resolver;
  @Autowired CanonicalMaterializer materializer;
  @Autowired GovernedIdentityIndexBackfill backfill;
  @Autowired GovernedIdentityPreflight preflight;
  @Autowired com.fasterxml.jackson.databind.ObjectMapper json;
  @Autowired GovernedIdentityResolutionService governed;
  @Autowired IdentityGovernanceService governance;
  @Autowired ResolutionReviewPackageService packages;
  @Autowired ResolutionRepository jobs;
  @Autowired org.springframework.transaction.PlatformTransactionManager transactions;
  @Autowired JdbcClient db;
  @Autowired org.springframework.transaction.support.TransactionTemplate tx;
  @org.junit.jupiter.api.BeforeEach void clean(){
    db.sql("""
        truncate table ouf_udp.identity_lookup_token,ouf_udp.identity_lookup_shape,
          ouf_udp.identity_lookup_shape_catalog,ouf_udp.identity_lookup_coverage,
          ouf_udp.category_identity_lookup_token,ouf_udp.category_identity_lookup_shape,
          ouf_udp.category_identity_lookup_shape_catalog,ouf_udp.category_identity_lookup_coverage
        """).update();
  }

  @Test void neverInfersCompletenessFromClassSizeOrEmptyResults(){
    var policy=policy();
    var subject=subject("Alpha");
    var result=candidates.retrieve(policy,subject);
    assertThat(result.complete()).isFalse();
    assertThat(result.rows()).isEmpty();
    assertThat(result.coverageRef()).isNull();
    assertThat(new GovernedIdentityEngine().decide(policy,subject,result).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.REVIEW_REQUIRED);
    assertThat(new GovernedIdentityEngine().decide(policy,subject,result).reason())
        .isEqualTo("CANDIDATE_COVERAGE_UNVERIFIED");
  }
  @Test void incrementalRefreshRecertifiesOnlyOneMaterializedObjectInTheSameTransaction(){
    clearObjects();
    materialize("existing","Alpha");
    var policy=policy();
    assertThat(backfill.rebuild(policy).indexedObjects()).isEqualTo(1);
    tx.executeWithoutResult(status->{
      var before=candidates.retrieve(policy,subject("Beta"));
      assertThat(before.complete()).isTrue();
      UUID added=materialize("added","Beta");
      assertThat(candidates.retrieve(policy,subject("Beta")).complete()).isFalse();
      backfill.refreshOne(policy,added,before.coverageRef());
      assertThat(candidates.retrieve(policy,subject("Beta")).rows())
          .extracting(GovernedIdentityEngine.Candidate::objectId).containsExactly(added);
    });
    assertThat(db.sql("select indexed_objects from ouf_udp.identity_lookup_coverage where policy_ref=:p")
        .param("p",policy.ref()).query(Long.class).single()).isEqualTo(2);
    assertThat(candidates.retrieve(policy,subject("Alpha")).complete()).isTrue();
  }
  @Test void publishedWorkerUsesGovernedDecisionAndKeepsCoverageComplete(){
    clearObjects();
    var policy=policy();
    assertThat(backfill.rebuild(policy).indexedObjects()).isZero();
    var configuration=org.mockito.Mockito.mock(PublishedRuntimeConfiguration.class);
    var gate=org.mockito.Mockito.mock(MaterializationReferenceGate.class);
    org.mockito.Mockito.when(gate.verify(org.mockito.ArgumentMatchers.any())).thenReturn(true);
    var mapping=new UdpPorts.MaterializationProfile("policy://authority/1",
        List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry"))));
    org.mockito.Mockito.when(configuration.resolve("bundle://road/1","ROAD"))
        .thenReturn(new PublishedRuntimeConfiguration.Profiles(Map.of(),null,mapping,null,null,policy));
    var loop=new PublishedResolutionLoop(jobs,configuration,gate,resolver,materializer,null,db,
        new org.springframework.transaction.support.TransactionTemplate(transactions),null,governed,backfill);
    intake.accept(envelope("worker-governed","Alpha"));
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='candidate-worker-governed'")
        .query(String.class).single()).isEqualTo("SUCCEEDED");
    assertThat(candidates.retrieve(policy,subject("Alpha")).complete()).isTrue();
    assertThat(db.sql("select indexed_objects from ouf_udp.identity_lookup_coverage where policy_ref=:p")
        .param("p",policy.ref()).query(Long.class).single()).isOne();
  }
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void versionedReevaluationReplacesEmptyChoicesAndMaterializesOriginalHandoff(boolean overflow){
    clearObjects();
    var policy=policy();var existing=materialize("first-row","Alpha");
    db.sql("update ouf_udp.materialization_job set state='SUCCEEDED' where handoff_id='candidate-first-row'").update();
    UUID extra=null;
    if(overflow){
      extra=materialize("additional-row","Alpha");
      db.sql("update ouf_udp.materialization_job set state='SUCCEEDED' where handoff_id='candidate-additional-row'").update();
      backfill.rebuild(policy);
    }
    var config=org.mockito.Mockito.mock(PublishedRuntimeConfiguration.class);
    var gate=org.mockito.Mockito.mock(MaterializationReferenceGate.class);
    org.mockito.Mockito.when(gate.verify(org.mockito.ArgumentMatchers.any())).thenReturn(true);
    var mapping=new UdpPorts.MaterializationProfile("policy://authority/1",List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry"))));
    org.mockito.Mockito.when(config.resolve("bundle://road/1","ROAD")).thenReturn(new PublishedRuntimeConfiguration.Profiles(Map.of(),null,mapping,null,null,policy));
    var loop=new PublishedResolutionLoop(jobs,config,gate,resolver,materializer,null,db,tx,null,governed,backfill);
    intake.accept(envelope("second-row","Alpha"));loop.tick();
    var human=new TrustedHumanContext("HUMAN","reviewer","default",Set.of("resolution.issue.read","resolution.match.approve"),"authz://review","reevaluate");
    var before=packages.prepare(human);var old=before.issues().getFirst();
    assertThat(old.candidateRefs()).isEmpty();
    assertThat(old.reevaluation().action()).isEqualTo("REEVALUATE");
    assertThat(old.reevaluation().prerequisite()).isEqualTo(overflow?"NARROW_CANDIDATE_SCOPE":"IDENTITY_PREFLIGHT");
    if(overflow)db.sql("update ouf_udp.urban_object_record set status='RETIRED' where urban_object_id=:id").param("id",extra).update();
    backfill.rebuild(policy);
    packages.confirm(before.snapshotHash(),List.of(new ResolutionReviewPackageService.Choice(old.issueId(),old.version(),"REEVALUATE",null,null,old.reviewHash())),human);
    loop.tick();
    var current=packages.prepare(human);var card=current.issues().getFirst();
    assertThat(card.issueId()).isEqualTo(old.issueId());
    assertThat(card.version()).isGreaterThan(old.version());
    assertThat(card.candidateRefs()).containsExactly(existing.toString());
    assertThatThrownBy(()->packages.confirm(before.snapshotHash(),List.of(new ResolutionReviewPackageService.Choice(old.issueId(),old.version(),"APPROVE",null,existing,old.reviewHash())),human))
        .hasMessageContaining("UDP_REVIEW_PACKAGE_STALE");
    packages.confirm(current.snapshotHash(),List.of(new ResolutionReviewPackageService.Choice(card.issueId(),card.version(),"APPROVE",null,existing,card.reviewHash())),human);
    loop.tick();
    assertThat(db.sql("select urban_object_id from ouf_udp.materialization_observation where handoff_id='candidate-second-row'").query(UUID.class).single()).isEqualTo(existing);
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='candidate-second-row'").query(String.class).single()).isEqualTo("SUCCEEDED");
  }

  @Test void humanApprovedReviewResumesAndMaterializesTheObservation(){
    clearObjects();
    UUID existing=materializeWithAddress("review-target","Alpha","Via Roma");
    db.sql("update ouf_udp.materialization_job set state='SUCCEEDED' where handoff_id='candidate-review-target'")
        .update();
    var policy=new GovernedIdentityEngine.Policy("policy://identity/review-resume","1","default",
        "ouf:Road","registry",5,true,List.of(
        new GovernedIdentityEngine.Signal("ouf:name","ouf:name@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://name/1"),
        new GovernedIdentityEngine.Signal("ouf:address","ouf:address@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://address/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("both",Set.of("ouf:name","ouf:address"),
            "assertion://both/1")));
    backfill.rebuild(policy);
    var mapping=new UdpPorts.MaterializationProfile("policy://authority/1",List.of(
        new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry")),
        new UdpPorts.PropertyRule("address","ouf:address","string","OPEN",List.of("registry"))));
    Map<String,Object> incoming=envelope("reviewed","Alpha");
    intake.accept(incoming);
    assertThat(governed.resolve("candidate-reviewed",incoming,mapping,policy).outcome())
        .isEqualTo("REVIEW_REQUIRED");
    var configuration=org.mockito.Mockito.mock(PublishedRuntimeConfiguration.class);
    var gate=org.mockito.Mockito.mock(MaterializationReferenceGate.class);
    org.mockito.Mockito.when(gate.verify(org.mockito.ArgumentMatchers.any())).thenReturn(true);
    org.mockito.Mockito.when(configuration.resolve("bundle://road/1","ROAD"))
        .thenReturn(new PublishedRuntimeConfiguration.Profiles(Map.of(),null,mapping,null,null,policy));
    var loop=new PublishedResolutionLoop(jobs,configuration,gate,resolver,materializer,null,db,
        new org.springframework.transaction.support.TransactionTemplate(transactions),null,governed,backfill);
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='candidate-reviewed'")
        .query(String.class).single()).isEqualTo("QUARANTINED");
    UUID issue=db.sql("select issue_id from ouf_udp.resolution_issue where handoff_id='candidate-reviewed'")
        .query(UUID.class).single();
    var human=new TrustedHumanContext("HUMAN_USER","reviewer","default",
        Set.of("resolution.match.approve"),"authz://review","corr-review");
    governance.decideResolutionIssue(issue,0,"APPROVE","checked canonical object",existing,human);
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='candidate-reviewed'")
        .query(String.class).single()).isEqualTo("SUCCEEDED");
    assertThat(db.sql("select count(*) from ouf_udp.materialization_observation where handoff_id='candidate-reviewed'")
        .query(Long.class).single()).isOne();
    assertThat(candidates.retrieve(policy,new GovernedIdentityEngine.Subject("default","ouf:Road",
        "registry",Map.of("ouf:name",new GovernedIdentityEngine.Value(policy.signals().getFirst().semanticRef(),
            "Alpha","handoff://reviewed")))).complete()).isTrue();
  }
  @Test void humanCanConfirmDistinctIdentityAndWorkerMaterializesItAtomically(){
    clearObjects();
    UUID existing=materializeWithAddress("distinct-target","Alpha","Via Roma");
    db.sql("update ouf_udp.materialization_job set state='SUCCEEDED' where handoff_id='candidate-distinct-target'").update();
    var policy=new GovernedIdentityEngine.Policy("policy://identity/distinct-review","1","default",
        "ouf:Road","registry",5,true,List.of(
        new GovernedIdentityEngine.Signal("ouf:name","ouf:name@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://name/1"),
        new GovernedIdentityEngine.Signal("ouf:address","ouf:address@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://address/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("both",Set.of("ouf:name","ouf:address"),
            "assertion://both/1")));
    backfill.rebuild(policy);
    var mapping=new UdpPorts.MaterializationProfile("policy://authority/1",List.of(
        new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry")),
        new UdpPorts.PropertyRule("address","ouf:address","string","OPEN",List.of("registry"))));
    Map<String,Object> incoming=envelope("distinct-reviewed","Alpha");
    intake.accept(incoming);
    assertThat(governed.resolve("candidate-distinct-reviewed",incoming,mapping,policy).outcome())
        .isEqualTo("REVIEW_REQUIRED");
    var configuration=org.mockito.Mockito.mock(PublishedRuntimeConfiguration.class);
    var gate=org.mockito.Mockito.mock(MaterializationReferenceGate.class);
    org.mockito.Mockito.when(gate.verify(org.mockito.ArgumentMatchers.any())).thenReturn(true);
    org.mockito.Mockito.when(configuration.resolve("bundle://road/1","ROAD"))
        .thenReturn(new PublishedRuntimeConfiguration.Profiles(Map.of(),null,mapping,null,null,policy));
    var loop=new PublishedResolutionLoop(jobs,configuration,gate,resolver,materializer,null,db,
        new org.springframework.transaction.support.TransactionTemplate(transactions),null,governed,backfill);
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='candidate-distinct-reviewed'")
        .query(String.class).single()).isEqualTo("QUARANTINED");
    UUID issue=db.sql("select issue_id from ouf_udp.resolution_issue where handoff_id='candidate-distinct-reviewed'")
        .query(UUID.class).single();
    var human=new TrustedHumanContext("HUMAN_USER","reviewer","default",
        Set.of("resolution.match.approve"),"authz://review","corr-distinct");
    governance.decideResolutionIssue(issue,0,"CREATE_NEW","verified distinct physical object",null,human);
    assertThat(db.sql("select count(*) from ouf_udp.urban_object_record").query(Long.class).single()).isOne();
    backfill.rebuild(policy);
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.resolution_issue where issue_id=:i").param("i",issue)
        .query(String.class).single()).isEqualTo("OPEN");
    assertThat(db.sql("select version from ouf_udp.resolution_issue where issue_id=:i").param("i",issue)
        .query(Long.class).single()).isEqualTo(2L);
    assertThat(db.sql("select count(*) from ouf_udp.urban_object_record").query(Long.class).single()).isOne();
    governance.decideResolutionIssue(issue,2,"CREATE_NEW","rechecked distinct physical object",null,human);
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id='candidate-distinct-reviewed'")
        .query(String.class).single()).isEqualTo("SUCCEEDED");
    UUID created=db.sql("select urban_object_id from ouf_udp.source_binding where source_object_id='distinct-reviewed'")
        .query(UUID.class).single();
    assertThat(created).isNotEqualTo(existing);
    assertThat(db.sql("select count(*) from ouf_udp.materialization_observation where handoff_id='candidate-distinct-reviewed'")
        .query(Long.class).single()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.human_resolution_decision where issue_id=:i and action='CREATE_NEW'")
        .param("i",issue).query(Long.class).single()).isEqualTo(2L);
    assertThat(db.sql("select complete from ouf_udp.identity_lookup_coverage where policy_ref=:p")
        .param("p",policy.ref()).query(Boolean.class).single()).isTrue();
  }

  @Test void d084TypedCandidateTokensMatchTheIncomingSignal(){
    clearObjects();
    String integer="999999999999999999999999999999999999999999999";
    var mapping=new UdpPorts.MaterializationProfile("policy://typed",List.of(
        new UdpPorts.PropertyRule("key","key",CanonicalValueType.XSD+"integer","OPEN",List.of()),
        new UdpPorts.PropertyRule("flag","flag",CanonicalValueType.XSD+"boolean","OPEN",List.of()),
        new UdpPorts.PropertyRule("items","items","list","OPEN",List.of(),null,CanonicalValueType.base("decimal",true)),
        new UdpPorts.PropertyRule("location","location",CanonicalValueType.GEO,"OPEN",List.of())));
    var payload=envelope("typed","record");
    var point=Map.of("crs","EPSG:4326","geoJson",Map.of("type","Point","coordinates",
        List.of(new java.math.BigDecimal("13.75000000000000001"),45,5)));
    payload.put("canonicalPayload",Map.of("code","record","key",integer,"flag",false,"items",List.of("1.2","7"),"location",point));
    intake.accept(payload);
    UUID object=resolver.resolve("candidate-typed",payload,new UdpPorts.ResolutionProfile(
        "CANONICAL_KEY","1","policy://resolution/1","ouf:Road","code","code")).targetUrbanObjectId();
    materializer.materialize("candidate-typed",object,payload,mapping);
    assertThat(db.sql("select value_json #>> '{geoJson,coordinates}' from ouf_udp.property_value where property_iri='location'")
        .query(String.class).single()).isEqualTo("[13.75, 45, 5]");
    assertThat(db.sql("select canonical_payload #>> '{location,geoJson,coordinates}' from ouf_udp.urban_object_current_state where urban_object_id=:id")
        .param("id",object).query(String.class).single()).isEqualTo("[13.75, 45, 5]");
    var signals=mapping.properties().stream().map(rule->new GovernedIdentityEngine.Signal(rule.propertyIri(),
        rule.propertyIri()+"@semantic://publication/1",rule.canonicalType().comparator(),false,false,"assertion://"+rule.propertyIri())).toList();
    var policy=new GovernedIdentityEngine.Policy("policy://identity/typed","1","default","ouf:Road","registry",5,true,signals,
        List.of(new GovernedIdentityEngine.SufficientRule("all",Set.of("key","flag","items","location"),"assertion://all")));
    assertThat(backfill.rebuild(policy).indexedObjects()).isOne();
    var equivalent=Map.of("crs","EPSG:4326","geoJson",Map.of("type","Point","coordinates",
        List.of(new java.math.BigDecimal("13.74999999999999999"),45,5)));
    payload.put("canonicalPayload",Map.of("code","record","key",integer,"flag",false,"items",List.of("1.2","7"),"location",equivalent));
    var incoming=new GovernedIdentitySubjectMapper().map("candidate-typed",payload,mapping,policy);
    var retrieved=candidates.retrieve(policy,incoming);
    assertThat(retrieved.rows()).extracting(GovernedIdentityEngine.Candidate::objectId).containsExactly(object);
    assertThat(new GovernedIdentityEngine().decide(policy,incoming,retrieved).outcome()).isEqualTo(GovernedIdentityEngine.Outcome.MATCH);
  }
  @Test void structuredCanonicalValuesAreIndexedAndComparedAcrossJsonKeyOrder(){
    clearObjects();
    Map<String,Object> envelope=envelope("json","ignored");
    envelope.put("canonicalPayload",Map.of("code","json","details",
        Map.of("b",List.of(2,Map.of("z",true,"a",1)),"a","value")));
    intake.accept(envelope);
    UUID object=resolver.resolve("candidate-json",envelope,new UdpPorts.ResolutionProfile(
        "CANONICAL_KEY","1","policy://resolution/1","ouf:Road","code","code")).targetUrbanObjectId();
    materializer.materialize("candidate-json",object,envelope,new UdpPorts.MaterializationProfile(
        "policy://authority/1",List.of(new UdpPorts.PropertyRule("details","ouf:details","json","OPEN",List.of("registry")))));
    var signal=new GovernedIdentityEngine.Signal("ouf:details","ouf:details@semantic://publication/1",
        GovernedIdentityEngine.ComparatorKind.JSON_V1,false,false,"assertion://details/1");
    var policy=new GovernedIdentityEngine.Policy("policy://identity/json","1","default","ouf:Road",
        "registry",2,true,List.of(signal),List.of(new GovernedIdentityEngine.SufficientRule(
            "all",Set.of("ouf:details"),"assertion://all/1")));
    assertThat(backfill.rebuild(policy).indexedObjects()).isOne();
    var incoming=new GovernedIdentityEngine.Subject("default","ouf:Road","registry",Map.of(
        "ouf:details",new GovernedIdentityEngine.Value(signal.semanticRef(),
            "{\"a\":\"value\",\"b\":[2.0,{\"a\":1.0,\"z\":true}]}","handoff://json")));
    var retrieved=candidates.retrieve(policy,incoming);
    assertThat(retrieved.complete()).isTrue();
    assertThat(retrieved.rows()).extracting(GovernedIdentityEngine.Candidate::objectId).containsExactly(object);
    assertThat(new GovernedIdentityEngine().decide(policy,incoming,retrieved).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.MATCH);
  }
  @Test void frozenConfigurationPreflightAttestsOnlyCurrentCompleteCoverage()throws Exception{
    clearObjects();
    materialize("preflight","Alpha");
    var policy=policy();
    var signal=policy.signals().getFirst();
    Map<String,Object> rawPolicy=Map.of("ref",policy.ref(),"version",policy.version(),
        "tenantId",policy.tenantId(),"canonicalClass",policy.canonicalClass(),
        "sourceId",policy.sourceId(),"maxCandidates",policy.maxCandidates(),
        "allowAutoNew",policy.allowAutoNew(),"signals",List.of(Map.of("id",signal.id(),
            "semanticRef",signal.semanticRef(),"comparator",signal.comparator().name(),
            "excludesOnDisagreement",false,"uniqueWithinScope",false,
            "assertionRef",signal.assertionRef())),"sufficientRules",List.of(Map.of(
                "id","name","signalIds",List.of("ouf:name"),"assertionRef","assertion://rule/1")));
    Map<String,Object> configuration=Map.of("semanticMapping",Map.of(
            "sourceType",Map.of("sourceId","registry","typeCode","ROAD"),
            "targetClasses",List.of(Map.of("classIri","ouf:Road")),
            "propertyMappings",List.of(Map.of("targetPropertyIri","ouf:name"))),
        "extractionProfile",Map.of("runtime",Map.of("udp",Map.of(
            "resolution",Map.of("strategyId","GOVERNED_IDENTITY","strategyVersion","1",
                "policyRef",policy.ref(),"governedIdentity",rawPolicy),
            "materialization",Map.of("policyRef","policy://authority/1","checkpointInterval",1,
                "bitemporalProperties",List.of(),"properties",List.of(Map.of(
                "sourceField","ouf:name","propertyIri","ouf:name","datatype","string",
                "accessLabel","OPEN","authorityOrder",List.of("registry"))))))));
    String hash="sha256:"+java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
        .digest(json.copy().configure(com.fasterxml.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS,true)
            .writeValueAsBytes(configuration)));
    var admin=new TrustedHumanContext("HUMAN_USER","ouf-admin","default",
        Set.of("urban.identity.preflight"),"authz://preflight","corr-preflight");
    assertThatThrownBy(()->preflight.prepare("registry","sha256:wrong",configuration,admin))
        .hasMessage("UDP_IDENTITY_PREFLIGHT_CONFIGURATION_HASH");
    var attestation=preflight.prepare("registry",hash,configuration,admin);
    assertThat(attestation.valid()).isTrue();
    assertThat(attestation.indexedObjects()).isOne();
    // Concurrent/retried delivery keeps the same durable evidence and coverage generation.
    try(var workers=java.util.concurrent.Executors.newFixedThreadPool(2)){
      var start=new java.util.concurrent.CountDownLatch(1);
      var first=workers.submit(()->{start.await();return preflight.prepare("registry",hash,configuration,admin);});
      var second=workers.submit(()->{start.await();return preflight.prepare("registry",hash,configuration,admin);});
      start.countDown();
      assertThat(first.get(10,java.util.concurrent.TimeUnit.SECONDS).attestationId()).isEqualTo(attestation.attestationId());
      assertThat(second.get(10,java.util.concurrent.TimeUnit.SECONDS).coverageRef()).isEqualTo(attestation.coverageRef());
    }
    String concept="urn:example:kiosk:"+UUID.randomUUID();
    var categorized=new LinkedHashMap<>(configuration);
    var semantic=new LinkedHashMap<>(PublishedRuntimeConfiguration.object(configuration,"semanticMapping"));
    semantic.put("targetClasses",List.of(Map.of("classIri",policy.canonicalClass(),"category",
        Map.of("schemeIri","urn:example:scheme","conceptIri",concept))));
    categorized.put("semanticMapping",semantic);
    String changedHash="sha256:"+java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
        .digest(json.copy().configure(com.fasterxml.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS,true)
            .writeValueAsBytes(categorized)));
    assertThatThrownBy(()->preflight.latest(changedHash,"registry",admin.tenantId())).hasMessage("UDP_IDENTITY_PREFLIGHT_NOT_FOUND");
    var separate=preflight.prepare("registry",changedHash,categorized,admin);
    assertThat(separate.valid()).isTrue();
    assertThat(separate.categoryIri()).isEqualTo(concept);
    assertThat(separate.indexedObjects()).isZero();
    assertThat(separate.coverageRef()).isNotEqualTo(attestation.coverageRef());
    assertThat(separate.policyFingerprint()).isNotEqualTo(attestation.policyFingerprint());
    db.sql("update ouf_udp.urban_object_current_state set updated_at=transaction_timestamp()")
        .update();
    assertThat(preflight.status(attestation.attestationId(),admin).valid()).isFalse();
    var paused=envelope("waiting-for-preflight","Alpha");intake.accept(paused);
    var mapping=new UdpPorts.MaterializationProfile("policy://authority/1",List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry"))));
    assertThat(governed.resolve("candidate-waiting-for-preflight",paused,mapping,policy).outcome()).isEqualTo("REVIEW_REQUIRED");
    db.sql("update ouf_udp.materialization_job set state='QUARANTINED',safe_failure_code='UDP_RESOLUTION_REVIEW_REQUIRED' where handoff_id='candidate-waiting-for-preflight'").update();
    assertThat(preflight.status(separate.attestationId(),admin).valid()).isTrue();
    var refreshed=preflight.prepare("registry",hash,configuration,admin);
    assertThat(db.sql("select j.state from ouf_udp.materialization_job j join ouf_udp.resolution_issue i using(handoff_id) where j.handoff_id='candidate-waiting-for-preflight' and i.reevaluation_pending").query(String.class).single()).isEqualTo("READY");
    assertThat(refreshed.valid()).isTrue();
    assertThat(refreshed.attestationId()).isNotEqualTo(attestation.attestationId());
    assertThat(refreshed.coverageRef()).isNotEqualTo(attestation.coverageRef());
    db.sql("""
        update ouf_udp.urban_object_record set category_iri=:category,
          category_canonical_key=canonical_key,category_match_key=match_key,
          canonical_key=null,match_key=null where canonical_type=:type
        """)
        .param("category",concept).param("type",policy.canonicalClass()).update();
    assertThat(preflight.status(refreshed.attestationId(),admin).valid()).isFalse();
    assertThat(preflight.status(separate.attestationId(),admin).valid()).isFalse();
  }
  @Test void indexedSeedFindsOnlyMatchingCurrentObjectAndMutationInvalidatesCoverage(){
    clearObjects();
    UUID matching=materialize("one","Alpha");materialize("two","Beta");
    assertThat(backfill.rebuild(policy()).indexedObjects()).isEqualTo(2);
    db.sql("update ouf_udp.identity_lookup_coverage set field_set_hash=:shape where policy_ref='policy://identity/1'")
        .param("shape",ScopedIdentityCandidateRepository.hash("ouf:another-field")).update();
    assertThat(candidates.retrieve(policy(),subject("ALPHA")).complete()).isFalse();
    db.sql("update ouf_udp.identity_lookup_coverage set field_set_hash=:shape where policy_ref='policy://identity/1'")
        .param("shape",ScopedIdentityCandidateRepository.hash("ouf:name")).update();
    var changedComparator=new GovernedIdentityEngine.Policy(policy().ref(),policy().version(),
        policy().tenantId(),policy().canonicalClass(),policy().sourceId(),1,true,
        List.of(new GovernedIdentityEngine.Signal("ouf:name","ouf:name@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.CONCEPT,false,false,"assertion://name/1")),
        policy().sufficientRules());
    assertThat(candidates.retrieve(changedComparator,subject("ALPHA")).complete()).isFalse();
    var changedRule=new GovernedIdentityEngine.Policy(policy().ref(),policy().version(),
        policy().tenantId(),policy().canonicalClass(),policy().sourceId(),1,true,
        policy().signals(),List.of(new GovernedIdentityEngine.SufficientRule("name",
            Set.of("ouf:name"),"assertion://different-rule/2")));
    assertThat(candidates.retrieve(changedRule,subject("ALPHA")).complete()).isFalse();
    var result=candidates.retrieve(policy(),subject("ALPHA"));
    assertThat(result.complete()).isTrue();
    assertThat(result.rows()).extracting(GovernedIdentityEngine.Candidate::objectId).containsExactly(matching);
    assertThat(new GovernedIdentityEngine().decide(policy(),subject("ALPHA"),result).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.MATCH);
    db.sql("update ouf_udp.urban_object_current_state set updated_at=transaction_timestamp() where urban_object_id=:id")
        .param("id",matching).update();
    assertThat(candidates.retrieve(policy(),subject("ALPHA")).complete()).isFalse();
    assertThat(backfill.rebuild(policy()).indexedObjects()).isEqualTo(2);
    db.sql("insert into ouf_udp.urban_object_record(urban_object_id,tenant_id,canonical_type) values(gen_random_uuid(),'default','ouf:Road')").update();
    assertThat(candidates.retrieve(policy(),subject("ALPHA")).complete()).isFalse();
    assertThatThrownBy(()->backfill.rebuild(policy())).hasMessageContaining("UNMATERIALIZED_OBJECT");
    assertThat(candidates.retrieve(policy(),subject("ALPHA")).complete()).isFalse();
  }
  @Test void backfillRejectsDivergentCanonicalProjection(){
    clearObjects();
    UUID id=materialize("three","Alpha");
    db.sql("update ouf_udp.urban_object_current_state set canonical_payload=cast(:payload as jsonb) where urban_object_id=:id")
        .param("id",id).param("payload","{\"ouf:name\":\"Other\"}").update();
    assertThatThrownBy(()->backfill.rebuild(policy())).hasMessageContaining("CURRENT_VALUE_MISMATCH");
    assertThat(candidates.retrieve(policy(),subject("Alpha")).complete()).isFalse();
  }
  @Test void unionsIndexedSeedsFromEveryExposedField(){
    clearObjects();
    UUID first=materializeWithAddress("a","Alpha","Via Roma");
    UUID second=materializeWithAddress("b","Beta","Via Milano");
    var policy=new GovernedIdentityEngine.Policy("policy://identity/two","1","default","ouf:Road","registry",2,true,
        List.of(new GovernedIdentityEngine.Signal("ouf:name","ouf:name@semantic://publication/1",
                GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://name/1"),
            new GovernedIdentityEngine.Signal("ouf:address","ouf:address@semantic://publication/1",
                GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://address/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("whole",Set.of("ouf:name","ouf:address"),"assertion://whole/1")));
    assertThat(backfill.rebuild(policy).indexedObjects()).isEqualTo(2);
    var subject=new GovernedIdentityEngine.Subject("default","ouf:Road","registry",Map.of(
        "ouf:name",new GovernedIdentityEngine.Value("ouf:name@semantic://publication/1","Beta","handoff://probe/name"),
        "ouf:address",new GovernedIdentityEngine.Value("ouf:address@semantic://publication/1","Via Roma","handoff://probe/address")));
    var result=candidates.retrieve(policy,subject);
    assertThat(result.complete()).isTrue();
    assertThat(result.rows()).extracting(GovernedIdentityEngine.Candidate::objectId).containsExactlyInAnyOrder(first,second);
    assertThat(new GovernedIdentityEngine().decide(policy,subject,result).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.REVIEW_REQUIRED);
    var narrow=new GovernedIdentityEngine.Policy(policy.ref(),policy.version(),policy.tenantId(),
        policy.canonicalClass(),policy.sourceId(),1,true,policy.signals(),policy.sufficientRules());
    assertThat(new GovernedIdentityEngine().decide(narrow,subject,candidates.retrieve(narrow,subject)).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.RESOLUTION_TOO_BROAD);
  }
  @Test void verifiedEmptyScopeCanCreateFirstObjectWithSubsetOfConfiguredFields(){
    clearObjects();
    var base=policy();
    var two=new GovernedIdentityEngine.Policy("policy://identity/empty","1","default","ouf:Road","registry",2,true,
        List.of(base.signals().getFirst(),new GovernedIdentityEngine.Signal("ouf:address",
            "ouf:address@semantic://publication/1",GovernedIdentityEngine.ComparatorKind.TEXT_V1,
            false,false,"assertion://address/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("whole",Set.of("ouf:name","ouf:address"),"assertion://whole/1")));
    assertThat(backfill.rebuild(two).indexedObjects()).isZero();
    var result=candidates.retrieve(two,subject("Alpha"));
    assertThat(result.complete()).isTrue();
    assertThat(result.rows()).isEmpty();
    assertThat(new GovernedIdentityEngine().decide(two,subject("Alpha"),result).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.NEW_OBJECT);
    db.sql("insert into ouf_udp.urban_object_record(urban_object_id,tenant_id,canonical_type) values(gen_random_uuid(),'default','ouf:Road')").update();
    assertThat(candidates.retrieve(two,subject("Alpha")).complete()).isFalse();
  }
  @Test void differentFieldShapesAreIndexedAsPotentiallyUncertainCandidates(){
    clearObjects();
    UUID smaller=materialize("small","Alpha");
    materializeWithAddress("large","Beta","Via Milano");
    var base=policy();
    var two=new GovernedIdentityEngine.Policy("policy://identity/heterogeneous","1","default","ouf:Road","registry",2,true,
        List.of(base.signals().getFirst(),new GovernedIdentityEngine.Signal("ouf:address",
            "ouf:address@semantic://publication/1",GovernedIdentityEngine.ComparatorKind.TEXT_V1,
            false,false,"assertion://address/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("whole",Set.of("ouf:name","ouf:address"),"assertion://whole/1")));
    assertThat(backfill.rebuild(two).indexedObjects()).isEqualTo(2);
    var incoming=new GovernedIdentityEngine.Subject("default","ouf:Road","registry",Map.of(
        "ouf:name",new GovernedIdentityEngine.Value("ouf:name@semantic://publication/1","Alpha","handoff://probe/name"),
        "ouf:address",new GovernedIdentityEngine.Value("ouf:address@semantic://publication/1","Via Roma","handoff://probe/address")));
    var retrieved=candidates.retrieve(two,incoming);
    assertThat(retrieved.complete()).isTrue();
    assertThat(retrieved.rows()).extracting(GovernedIdentityEngine.Candidate::objectId).containsExactly(smaller);
    assertThat(new GovernedIdentityEngine().decide(two,incoming,retrieved).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.REVIEW_REQUIRED);
    var allDifferent=new GovernedIdentityEngine.Subject("default","ouf:Road","registry",Map.of(
        "ouf:name",new GovernedIdentityEngine.Value("ouf:name@semantic://publication/1","Other","handoff://probe/name"),
        "ouf:address",new GovernedIdentityEngine.Value("ouf:address@semantic://publication/1","Via Nuova","handoff://probe/address")));
    assertThat(new GovernedIdentityEngine().decide(two,allDifferent,candidates.retrieve(two,allDifferent)).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.NEW_OBJECT);
  }
  @Test void aDisjointFieldSetRemainsUncertainWithoutScanningEveryDifferentShape(){
    clearObjects();
    UUID nameOnly=materialize("name-only","Alpha");
    materialize("different-name","Beta");
    var base=policy();
    var two=new GovernedIdentityEngine.Policy("policy://identity/disjoint","1","default","ouf:Road",
        "registry",1,true,List.of(base.signals().getFirst(),new GovernedIdentityEngine.Signal(
            "ouf:address","ouf:address@semantic://publication/1",GovernedIdentityEngine.ComparatorKind.TEXT_V1,
            false,false,"assertion://address/1")),List.of(new GovernedIdentityEngine.SufficientRule(
            "address",Set.of("ouf:address"),"assertion://address-sufficient/1")));
    assertThat(backfill.rebuild(two).indexedObjects()).isEqualTo(2);
    var incoming=new GovernedIdentityEngine.Subject("default","ouf:Road","registry",Map.of(
        "ouf:address",new GovernedIdentityEngine.Value("ouf:address@semantic://publication/1",
            "Via Roma","handoff://incoming/address")));
    var retrieved=candidates.retrieve(two,incoming);
    assertThat(retrieved.rows()).hasSize(2);
    assertThat(new GovernedIdentityEngine().decide(two,incoming,retrieved).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.RESOLUTION_TOO_BROAD);
    assertThat(retrieved.rows()).extracting(GovernedIdentityEngine.Candidate::objectId).contains(nameOnly);
  }
  @Test void differingSharedFieldsDoNotMakeHeterogeneousLookupTooBroad(){
    clearObjects();
    for(int i=0;i<5;i++)materialize("road-"+i,"Other-"+i);
    var base=policy();
    var two=new GovernedIdentityEngine.Policy("policy://identity/distinct-shapes","1","default","ouf:Road",
        "registry",1,true,List.of(base.signals().getFirst(),new GovernedIdentityEngine.Signal(
            "ouf:address","ouf:address@semantic://publication/1",GovernedIdentityEngine.ComparatorKind.TEXT_V1,
            false,false,"assertion://address/1")),List.of(new GovernedIdentityEngine.SufficientRule(
            "whole",Set.of("ouf:name","ouf:address"),"assertion://whole/1")));
    assertThat(backfill.rebuild(two).indexedObjects()).isEqualTo(5);
    var incoming=new GovernedIdentityEngine.Subject("default","ouf:Road","registry",Map.of(
        "ouf:name",new GovernedIdentityEngine.Value("ouf:name@semantic://publication/1",
            "Brand new","handoff://incoming/name"),
        "ouf:address",new GovernedIdentityEngine.Value("ouf:address@semantic://publication/1",
            "Via Roma","handoff://incoming/address")));
    var retrieved=candidates.retrieve(two,incoming);
    assertThat(retrieved.complete()).isTrue();
    assertThat(retrieved.rows()).isEmpty();
    assertThat(new GovernedIdentityEngine().decide(two,incoming,retrieved).outcome())
        .isEqualTo(GovernedIdentityEngine.Outcome.NEW_OBJECT);
  }

  @Test void governedLookupExcludesIdenticalValuesFromOtherNaturesAndTenants(){
    clearObjects();
    UUID foreignNature=materialize("address","Same address"),foreignTenant=materialize("foreign","Same address");
    db.sql("update ouf_udp.urban_object_record set canonical_type='ouf:PostalAddress' where urban_object_id=:u")
        .param("u",foreignNature).update();
    db.sql("update ouf_udp.urban_object_record set tenant_id='another-ente' where urban_object_id=:u")
        .param("u",foreignTenant).update();
    UUID eligible=materialize("cinema","Same address");
    assertThat(backfill.rebuild(policy()).indexedObjects()).isOne();
    var retrieved=candidates.retrieve(policy(),subject("Same address"));
    assertThat(retrieved.complete()).isTrue();
    assertThat(retrieved.rows()).extracting(GovernedIdentityEngine.Candidate::objectId).containsExactly(eligible);
    var decision=new GovernedIdentityEngine().decide(policy(),subject("Same address"),retrieved);
    assertThat(decision.outcome()).isEqualTo(GovernedIdentityEngine.Outcome.MATCH);
    assertThat(decision.objectId()).isEqualTo(eligible);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.NullSource
  @org.junit.jupiter.params.provider.ValueSource(strings="urn:example:foreign-category")
  void unusableBindingKeepsBothWorkersInHumanReview(String objectCategory){
    clearObjects();
    UUID original=materialize("existing","Same address",objectCategory);
    db.sql("update ouf_udp.materialization_job set state='SUCCEEDED' where handoff_id='candidate-existing'").update();
    var mapping=new UdpPorts.MaterializationProfile("policy://authority/1",
        List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry"))));
    var legacy=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1","urn:example:policy","ouf:Road","code","name");
    var configuration=org.mockito.Mockito.mock(PublishedRuntimeConfiguration.class);
    var gate=org.mockito.Mockito.mock(MaterializationReferenceGate.class);
    org.mockito.Mockito.when(gate.verify(org.mockito.ArgumentMatchers.any())).thenReturn(true);
    var loop=new PublishedResolutionLoop(jobs,configuration,gate,resolver,materializer,null,db,tx,null,governed,backfill);
    for(String drift:List.of("nature","tenant","inactive")){
      db.sql("update ouf_udp.urban_object_record set tenant_id=:tenant,canonical_type=:type,status=:status where urban_object_id=:u")
          .param("tenant",drift.equals("tenant")?"another-ente":policy().tenantId())
          .param("type",drift.equals("nature")?"ouf:PostalAddress":policy().canonicalClass())
          .param("status",drift.equals("inactive")?"RETIRED":"ACTIVE")
          .param("u",original).update();
      for(boolean indexed:List.of(true,false)){
        var profiles=new PublishedRuntimeConfiguration.Profiles(Map.of(),legacy,mapping,null,null,indexed?policy():null);
        org.mockito.Mockito.when(configuration.resolve("bundle://road/1","ROAD")).thenReturn(profiles);
        String id="drift-"+drift+"-"+indexed;
        var incoming=envelope(id,"Same address");
        incoming.put("sourceIdentity",Map.of("sourceId","registry","typeCode","ROAD","sourceObjectId","existing",
            "observedAt","2026-09-12T00:00:00Z"));
        intake.accept(incoming);
        loop.tick();
        String handoff="candidate-"+id;
        assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id=:h")
            .param("h",handoff).query(String.class).single()).isEqualTo("QUARANTINED");
        assertThat(db.sql("select reason_code from ouf_udp.resolution_issue where handoff_id=:h and state='OPEN'")
            .param("h",handoff).query(String.class).single())
            .isEqualTo(indexed?"SOURCE_BINDING_CONFLICT":"UDP_SOURCE_BINDING_SCOPE_MISMATCH");
        if(indexed){
          var replay=governed.resolve(handoff,incoming,mapping,policy());
          assertThat(replay.outcome()).isEqualTo("REVIEW_REQUIRED");
          assertThat(replay.targetUrbanObjectId()).isNull();
          assertThat(replay.duplicate()).isTrue();
        }else{
          var replay=resolver.resolve(handoff,incoming,legacy);
          assertThat(replay.outcome()).isEqualTo("REVIEW_REQUIRED");
          assertThat(replay.targetUrbanObjectId()).isNull();
          assertThat(replay.duplicate()).isTrue();
        }
      }
    }
    assertThat(db.sql("select urban_object_id from ouf_udp.source_binding where source_object_id='existing'")
        .query(UUID.class).single()).isEqualTo(original);
    assertThat(db.sql("select count(*) from ouf_udp.urban_object_record").query(Long.class).single()).isOne();
  }

  @Test void approvedExistingObjectContinuesThroughPinnedPropertiesToCommit(){
    propertyContinuation("APPROVE");
  }
  @Test void approvedNewObjectContinuesThroughPinnedPropertiesToCommit(){
    propertyContinuation("CREATE_NEW");
  }
  private void propertyContinuation(String action){
    clearObjects();
    UUID existing=materializeWithAddress("property-seed","Alpha","Original address");
    db.sql("update ouf_udp.materialization_job set state='SUCCEEDED' where handoff_id='candidate-property-seed'").update();
    db.sql("update ouf_udp.handoff_intake set state='PROCESSED' where handoff_id='candidate-property-seed'").update();
    var policy=new GovernedIdentityEngine.Policy("policy://identity/property-continuation","1","default",
        "ouf:Road","registry",5,true,List.of(
        new GovernedIdentityEngine.Signal("ouf:name","ouf:name@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://name/1"),
        new GovernedIdentityEngine.Signal("ouf:address","ouf:address@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://address/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("both",Set.of("ouf:name","ouf:address"),
            "assertion://both/1")));
    backfill.rebuild(policy);
    var rule=new LinkedPropertyReconciler.Rule(LinkedPropertyReconciler.POLICY,"SINGLE","EXACT_TYPED",
        1,"SOURCE_INTERVAL",null,null);
    var mapping=new UdpPorts.MaterializationProfile(LinkedPropertyReconciler.POLICY,List.of(
        new UdpPorts.PropertyRule("name","ouf:name","http://www.w3.org/2001/XMLSchema#string","OPEN",List.of("registry"),rule),
        new UdpPorts.PropertyRule("address","ouf:address","http://www.w3.org/2001/XMLSchema#string","OPEN",List.of("registry"),rule),
        new UdpPorts.PropertyRule("note","ouf:note","http://www.w3.org/2001/XMLSchema#string","OPEN",List.of("registry"),rule)));
    String record="property-"+action.toLowerCase(Locale.ROOT),handoff="candidate-"+record;
    var incoming=envelope(record,"Alpha");
    incoming.put("canonicalPayload",Map.of("code",record,"name","Alpha","address","Incoming address","note","Complementary fact"));
    var configuration=org.mockito.Mockito.mock(PublishedRuntimeConfiguration.class);
    var gate=org.mockito.Mockito.mock(MaterializationReferenceGate.class);
    org.mockito.Mockito.when(gate.verify(org.mockito.ArgumentMatchers.any())).thenReturn(true);
    org.mockito.Mockito.when(configuration.resolve("bundle://road/1","ROAD"))
        .thenReturn(new PublishedRuntimeConfiguration.Profiles(Map.of(),null,mapping,null,null,policy));
    var loop=new PublishedResolutionLoop(jobs,configuration,gate,resolver,materializer,null,db,
        new org.springframework.transaction.support.TransactionTemplate(transactions),null,governed,backfill);
    intake.accept(incoming);
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id=:h").param("h",handoff)
        .query(String.class).single()).isEqualTo("QUARANTINED");
    assertThat(db.sql("select count(*) from ouf_udp.handoff_property_profile where handoff_id=:h").param("h",handoff)
        .query(Long.class).single()).isOne();
    var human=new TrustedHumanContext("HUMAN_USER","reviewer","default",
        Set.of("resolution.issue.read","resolution.match.approve"),"authz://property-continuation","property-continuation");
    var view=packages.prepare(human);
    assertThat(view.issues()).hasSize(1);
    var card=view.issues().getFirst();
    assertThat(card.propertyPreviews().get(existing.toString())).isInstanceOf(Map.class);
    assertThat(((Map<?,?>)card.propertyPreviews().get(existing.toString())).get("available")).isEqualTo(true);
    var choice=new ResolutionReviewPackageService.Choice(card.issueId(),card.version(),action,
        "Reviewed identity and property evidence","APPROVE".equals(action)?existing:null,card.reviewHash());
    packages.confirm(view.snapshotHash(),List.of(choice),human);
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id=:h").param("h",handoff)
        .query(String.class).single()).isEqualTo("READY");
    assertThat(db.sql("select count(*) from ouf_udp.materialization_observation where handoff_id=:h").param("h",handoff)
        .query(Long.class).single()).isZero();
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.materialization_job where handoff_id=:h").param("h",handoff)
        .query(String.class).single()).isEqualTo("SUCCEEDED");
    assertThat(db.sql("select state from ouf_udp.handoff_intake where handoff_id=:h").param("h",handoff)
        .query(String.class).single()).isEqualTo("PROCESSED");
    UUID target=db.sql("select urban_object_id from ouf_udp.source_binding where source_id='registry' and source_object_id=:id")
        .param("id",record).query(UUID.class).single();
    if("APPROVE".equals(action))assertThat(target).isEqualTo(existing);
    else assertThat(target).isNotEqualTo(existing);
    assertThat(db.sql("select count(*) from ouf_udp.materialization_observation o join ouf_udp.object_revision r on r.revision_id=o.revision_id and r.urban_object_id=o.urban_object_id where o.handoff_id=:h and o.urban_object_id=:u")
        .param("h",handoff).param("u",target).query(Long.class).single()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.property_contribution where handoff_id=:h and urban_object_id=:u")
        .param("h",handoff).param("u",target).query(Long.class).single()).isEqualTo(3);
    assertThat(db.sql("select canonical_payload::text from ouf_udp.urban_object_current_state where urban_object_id=:u")
        .param("u",target).query(String.class).single()).contains("Complementary fact");
    if("APPROVE".equals(action)){
      assertThat(db.sql("select count(*) from ouf_udp.property_conflict where urban_object_id=:u and property_iri='ouf:address'")
          .param("u",target).query(Long.class).single()).isOne();
      assertThat(db.sql("select count(*) from ouf_udp.property_contribution where urban_object_id=:u and property_iri='ouf:address'")
          .param("u",target).query(Long.class).single()).isEqualTo(2);
    }
    loop.tick();
    assertThat(db.sql("select count(*) from ouf_udp.materialization_observation where handoff_id=:h")
        .param("h",handoff).query(Long.class).single()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.human_resolution_decision where issue_id=:i")
        .param("i",card.issueId()).query(Long.class).single()).isOne();
  }

  @Test void writerLockBlocksOnlyTheSameScopeOnAnotherConnection(){
    var policy=categoryPolicy("registry","urn:example:kiosk");
    var second=new org.springframework.transaction.support.TransactionTemplate(transactions);
    second.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    tx.executeWithoutResult(outer->{
      db.sql("insert into ouf_udp.urban_object_record(urban_object_id,tenant_id,canonical_type,category_iri) values(gen_random_uuid(),:tenant,:type,:category)")
          .param("tenant",policy.tenantId()).param("type",policy.canonicalClass()).param("category",policy.categoryIri()).update();
      second.executeWithoutResult(inner->{
        for(String category:Arrays.asList(policy.categoryIri(),null,"urn:example:pharmacy")){
          boolean acquired=db.sql("select pg_try_advisory_xact_lock(ouf_udp.identity_scope_lock_id(:tenant,:type,:category))")
              .param("tenant",policy.tenantId()).param("type",policy.canonicalClass())
              .param("category",category,java.sql.Types.VARCHAR).query(Boolean.class).single();
          assertThat(acquired).isEqualTo(!Objects.equals(category,policy.categoryIri()));
        }
      });
      outer.setRollbackOnly();
    });
  }

  @Test void governedCreationAndIncrementalRefreshStayInTheObservedCategory(){
    clearObjects();
    var kiosk=categoryPolicy("registry","urn:example:kiosk");
    var legacy=policy();
    var mapping=new UdpPorts.MaterializationProfile("urn:example:authority",List.of(
        new UdpPorts.PropertyRule("ouf:name","ouf:name","string","OPEN",List.of("registry"))));
    backfill.rebuild(legacy);
    backfill.rebuild(kiosk);
    var record=identityRecord("created","registry","created");
    tx.executeWithoutResult(status->{
      var created=governed.resolve("candidate-created",record,mapping,kiosk);
      assertThat(created.outcome()).isEqualTo("NEW_OBJECT");
      materializer.materialize("candidate-created",created.targetUrbanObjectId(),record,mapping);
      backfill.refreshOne(kiosk,created.targetUrbanObjectId(),created.coverageRef());
      var subject=new GovernedIdentitySubjectMapper().map("candidate-created",record,mapping,kiosk);
      assertThat(candidates.retrieve(kiosk,subject).rows()).extracting(GovernedIdentityEngine.Candidate::objectId)
          .containsExactly(created.targetUrbanObjectId());
      assertThatThrownBy(()->candidates.retrieve(legacy,subject)).hasMessage("UDP_IDENTITY_SCOPE_INVALID");
      var legacyRows=candidates.retrieve(legacy,subject("Shared name"));
      assertThat(legacyRows.complete()).isTrue();
      assertThat(legacyRows.rows()).isEmpty();
    });
  }

  @Test void equalValuesAcrossSourcesConvergeOnlyWithinTheirCategory(){
    clearObjects();
    var base=policy();
    var mapping=new UdpPorts.MaterializationProfile("urn:example:authority",List.of(
        new UdpPorts.PropertyRule("ouf:name","ouf:name","string","OPEN",List.of("registry","survey"))));
    var weighted=new WeightedIdentity.Policy(List.of(new WeightedIdentity.Signal("ouf:name","EXACT",1,null)),
        List.of("ouf:name"),null,1,0.9,0.5,0.1,false);
    List<String> categories=Arrays.asList(null,"urn:example:kiosk","urn:example:pharmacy");
    List<UUID> ids=new ArrayList<>();
    for(int n=0;n<categories.size();n++){
      String id="seed-"+n;
      var seed=identityRecord(id,"registry",id);
      // The direct lookup and canonical uniqueness both see the same key in every scope.
      var profile=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1",base.ref(),base.canonicalClass(),
          "ouf:name","ouf:name",null,categories.get(n));
      var result=resolver.resolve("candidate-"+id,seed,profile);
      assertThat(result.outcome()).isEqualTo("NEW_OBJECT");
      ids.add(result.targetUrbanObjectId());
      materializer.materialize("candidate-"+id,ids.get(n),seed,mapping);
    }
    assertThat(ids).doesNotHaveDuplicates();
    for(int n=0;n<categories.size();n++){
      var policy=categoryPolicy("survey",categories.get(n));
      var incoming=identityRecord("governed-"+n,"survey","g-"+n);
      var subject=new GovernedIdentitySubjectMapper().map("candidate-governed-"+n,incoming,mapping,policy);
      // All categories reuse the same policy ref/version. Another scope cannot vouch for this one.
      assertThat(candidates.retrieve(policy,subject).complete()).isFalse();
      assertThat(backfill.rebuild(policy).indexedObjects()).isOne();
      var retrieved=candidates.retrieve(policy,subject);
      assertThat(retrieved.complete()).isTrue();
      assertThat(retrieved.rows()).extracting(GovernedIdentityEngine.Candidate::objectId).containsExactly(ids.get(n));
      var match=governed.resolve("candidate-governed-"+n,incoming,mapping,policy);
      assertThat(match.outcome()).isEqualTo("MATCH");
      assertThat(match.targetUrbanObjectId()).isEqualTo(ids.get(n));

      // No direct match key. The JSON blocking query must isolate the scope before LIMIT 2.
      var profile=new UdpPorts.ResolutionProfile("WEIGHTED","1",base.ref(),base.canonicalClass(),
          "key","missing",weighted,categories.get(n));
      var other=identityRecord("weighted-"+n,"survey","w-"+n);
      var scored=resolver.resolve("candidate-weighted-"+n,other,profile);
      assertThat(scored.outcome()).isEqualTo("MATCH");
      assertThat(scored.targetUrbanObjectId()).isEqualTo(ids.get(n));
    }
    assertThat(db.sql("select count(*) from ouf_udp.identity_lookup_coverage_all where complete").query(Long.class).single()).isEqualTo(3);
    var changed=identityRecord("changed","survey","g-1");
    assertThatThrownBy(()->governed.resolve("candidate-changed",changed,mapping,categoryPolicy("survey",categories.get(2))))
        .hasMessage("UDP_IDENTITY_CATEGORY_DRIFT");
    var uncategorized=new UdpPorts.ResolutionProfile("ATTRIBUTE_EXACT","1",base.ref(),base.canonicalClass(),"key","ouf:name");
    assertThatThrownBy(()->resolver.resolve("candidate-changed",changed,uncategorized)).hasMessage("UDP_IDENTITY_CATEGORY_DRIFT");
    assertThat(db.sql("select urban_object_id from ouf_udp.source_binding where source_object_id='g-1'").query(UUID.class).single())
        .isEqualTo(ids.get(1));
    assertThat(db.sql("select category_iri from ouf_udp.urban_object_record where urban_object_id=:id")
        .param("id",ids.get(1)).query(String.class).single()).isEqualTo(categories.get(1));
  }

  private Map<String,Object> identityRecord(String id,String source,String sourceObject){
    var record=envelope(id,"Shared name");
    record.put("sourceIdentity",Map.of("sourceId",source,"typeCode","ROAD","sourceObjectId",sourceObject,
        "observedAt","2026-09-12T00:00:00Z"));
    record.put("canonicalPayload",Map.of("ouf:name","Shared name"));
    intake.accept(record);
    return record;
  }

  private GovernedIdentityEngine.Policy categoryPolicy(String source,String concept){
    var base=policy();
    var category=concept==null?null:new IdentityCategory("urn:example:scheme",concept);
    return new GovernedIdentityEngine.Policy(base.ref(),base.version(),base.tenantId(),base.canonicalClass(),
        source,base.maxCandidates(),base.allowAutoNew(),base.signals(),base.sufficientRules(),base.distinctRules(),category);
  }

  private void clearObjects(){db.sql("truncate table ouf_udp.property_conflict,ouf_udp.property_value,ouf_udp.materialization_observation,ouf_udp.property_contribution_record,ouf_udp.object_revision,ouf_udp.resolution_issue,ouf_udp.resolution_decision,ouf_udp.source_binding,ouf_udp.urban_object_record,ouf_udp.materialization_job,ouf_udp.handoff_event,ouf_udp.handoff_intake restart identity cascade").update();}
  private GovernedIdentityEngine.Policy policy(){return new GovernedIdentityEngine.Policy("policy://identity/1","1","default","ouf:Road","registry",1,true,
        List.of(new GovernedIdentityEngine.Signal("ouf:name","ouf:name@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://name/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("name",Set.of("ouf:name"),"assertion://rule/1")));}
  private GovernedIdentityEngine.Subject subject(String value){return new GovernedIdentityEngine.Subject("default","ouf:Road","registry",Map.of("ouf:name",
      new GovernedIdentityEngine.Value("ouf:name@semantic://publication/1",value,"handoff://probe")));}
  private UUID materialize(String id,String name){
    return materialize(id,name,null);
  }
  private UUID materialize(String id,String name,String categoryIri){
    Map<String,Object> envelope=envelope(id,name);
    intake.accept(envelope);
    var profile=new UdpPorts.ResolutionProfile("CANONICAL_KEY","1","policy://resolution/1","ouf:Road","code","code",null,categoryIri);
    UUID object=resolver.resolve("candidate-"+id,envelope,profile).targetUrbanObjectId();
    materializer.materialize("candidate-"+id,object,envelope,new UdpPorts.MaterializationProfile("policy://authority/1",
        List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry")))));
    return object;
  }
  private UUID materializeWithAddress(String id,String name,String address){
    Map<String,Object> envelope=envelope(id,name);
    envelope.put("canonicalPayload",Map.of("code",id,"name",name,"address",address));
    intake.accept(envelope);
    UUID object=resolver.resolve("candidate-"+id,envelope,new UdpPorts.ResolutionProfile("CANONICAL_KEY","1","policy://resolution/1","ouf:Road","code","code")).targetUrbanObjectId();
    materializer.materialize("candidate-"+id,object,envelope,new UdpPorts.MaterializationProfile("policy://authority/1",
        List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry")),
            new UdpPorts.PropertyRule("address","ouf:address","string","OPEN",List.of("registry")))));
    return object;
  }
  private Map<String,Object> envelope(String id,String name){return new LinkedHashMap<>(Map.ofEntries(
        Map.entry("handoffId","candidate-"+id),Map.entry("ingestionRunId","run-1"),Map.entry("ingestionId","ing-"+id),
        Map.entry("sourceIdentity",Map.of("sourceId","registry","typeCode","ROAD","sourceObjectId",id,"observedAt","2026-09-12T00:00:00Z")),
        Map.entry("operation","UPSERT"),Map.entry("canonicalPayload",Map.of("code",id,"name",name)),
        Map.entry("rawObjectRef","raw://"+id),Map.entry("contractRefs",Map.of("sourceSchemaRef","schema://road/1","bundleRef","bundle://road/1","semanticPublicationSetRef","semantic://publication/1","adapterProfileRef","adapter://rest/1")),
        Map.entry("lineageId","lineage-"+id),Map.entry("contentHash","sha256:"+id),
        Map.entry("acquiredAt","2026-09-12T00:00:00Z"),Map.entry("changeRepresentation",Map.of("mode","FULL_SNAPSHOT"))));}
  private static String required(String n){String value=System.getenv(n);if(value==null)throw new IllegalStateException(n+" required");return value;}
}
