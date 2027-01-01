package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.CapabilityDescriptor;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.Grant;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.PolicyBundle;
import it.comune.trieste.ouf.authorization.LocalAuthorization;
import it.comune.trieste.ouf.authorization.PrincipalContext;
import it.comune.trieste.ouf.authorization.ServletAuthorization;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import it.comune.trieste.ouf.authorization.TrustedPrincipal;
import java.io.IOException;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;

/** Real intake, claims, projections and serving with fixture publications. */
@SpringBootTest(properties={"ouf.udp.lake.tenant-id=default","ouf.udp.property-provenance.enabled=true"})
@Import(HandoffLakeCommitRuntimeTest.Config.class)
class ApiObservationRuntimeTest {
  @Autowired JdbcClient db;
  @Autowired ObjectMapper json;
  @Autowired GovernedIdentityScopeLock identityScope;
  @Autowired HandoffIntakeService intake;
  @Autowired ResolutionRepository jobs;
  @Autowired ObjectResolutionService resolver;
  @Autowired CanonicalMaterializer canonical;
  @Autowired SpatialMaterializer spatial;
  @Autowired RelationshipReconciliation relationships;
  @Autowired TransactionTemplate tx;
  @Autowired GovernedServingService serving;
  @Autowired GovernedIdentityResolutionService governed;
  @Autowired GovernedIdentityIndexBackfill backfill;
  @Autowired ApiQuarantineService quarantine;
  @Autowired ApiConflictOccurrences conflicts;
  @Autowired LakeLifecycleService lake;
  @Autowired GeometryGovernanceService geometryGovernance;
  private PublishedResolutionLoop loop;
  private PublishedRuntimeConfiguration config;
  private MaterializationReferenceGate gate;
  private final Map<Integer,OnboardingV4ProvenanceFixture.Publication> provenancePublications=new HashMap<>();
  private final String objectKey=" road ";
  private int delivery;
  private final ServingAuthorizationContext reader=new ServingAuthorizationContext("HUMAN","reader","default",
      Set.of("urban.object.read","urban.object.history.read","urban.object.search"),Set.of("OPEN"),"authz://test","read");
  private final TrustedHumanContext operator = new TrustedHumanContext("HUMAN","operator","default",
      Set.of(ApiQuarantineService.READ,ApiQuarantineService.APPROVE,"authority.override"),"test-decision","test-correlation");

  @BeforeEach void setup(){
    db.sql("truncate ouf_udp.handoff_intake,ouf_udp.urban_object_record,ouf_udp.api_property_retirement restart identity cascade").update();
    gate=mock(MaterializationReferenceGate.class);
    when(gate.verify(any())).thenReturn(true);
    config=mock(PublishedRuntimeConfiguration.class);
    var identity=new UdpPorts.ResolutionProfile("CANONICAL_KEY","1","policy://test","Road","code","code");
    var order=List.of("registry","survey","edicole","cantieri");
    var name=new UdpPorts.PropertyRule("name","name","string","OPEN",order);
    var surface=new UdpPorts.PropertyRule("surface","surface","number","OPEN",order);
    when(config.resolveForSource(eq("bundle://road/1"),eq("ROAD"),anyString())).thenReturn(new PublishedRuntimeConfiguration.Profiles(
        Map.of("activatedAt","2026-10-01T00:00:00Z"),identity,
        new UdpPorts.MaterializationProfile("policy://road",List.of(name,surface)),null));
    when(config.resolveForSource(eq("bundle://road/2"),eq("ROAD"),anyString())).thenReturn(new PublishedRuntimeConfiguration.Profiles(Map.of(),identity,
        new UdpPorts.MaterializationProfile("policy://road",List.of(name)),null));
    useLoop(config);
  }

  private void useLoop(PublishedRuntimeConfiguration configuration){
    loop=new PublishedResolutionLoop(jobs,configuration,gate,resolver,canonical,spatial,db,tx,relationships);
    org.springframework.test.util.ReflectionTestUtils.setField(loop,"tenant","default");
  }

  private Map<String,Object> envelope(String source,String kind,int rev,Long generation,boolean delete,
      String rendering,String digest,int day,int bundle){
    String id="obs-"+ ++delivery;
    var row=CanonicalMaterializerRuntimeTest.handoff(id,source,objectKey,"R",source+"-"+rev,rev);
    var identity=HandoffIntakeService.object(row,"sourceIdentity");
    String time="2026-10-%02dT00:00:00Z".formatted(day);
    identity.put("sourceRevision",String.valueOf(rev));identity.put("observedAt",time);
    var change=new HashMap<String,Object>();change.put("mode","FULL_SNAPSHOT");change.put("eventSequence",generation);
    row.put("changeRepresentation",change);
    var obs=new HashMap<String,Object>();
    obs.put("kind",kind);obs.put("schema","ouf.api-observation.v1");obs.put("epoch","first");
    obs.put("generation",generation);obs.put("snapshotAt",generation==null?null:time);
    obs.put("renderedSchemaVersion",rendering);obs.put("itemSha256",digest.repeat(64));
    row.put("apiObservation",obs);
    if(delete){row.put("operation","TOMBSTONE");row.remove("canonicalPayload");}
    var refs=new HashMap<>(HandoffIntakeService.object(row,"contractRefs"));
    refs.put("bundleRef","bundle://road/"+bundle);row.put("contractRefs",refs);
    if ("ABSENCE".equals(kind)) {
      String proof="""
          {"generation":%d,"lastRevision":"%d","manifestSha256":"%s","op":"ABSENCE","schema":"ouf.absence-proof.v1","snapshotAt":"%s","snapshotId":"snapshot-%d","sourceObjectId":"%s"}
          """.formatted(generation,rev,digest.repeat(64),time,generation,objectKey).strip();
      var raw=storeRaw(proof,"OPEN");
      row.put("rawObjectRef","lake://"+raw.id());
      obs.put("itemSha256",raw.hash().substring(7));
    }
    return row;
  }
  private UUID apply(Map<String,Object> row,String expected){
    String id=(String)row.get("handoffId");
    var receipt=intake.accept(row);
    assertThat(receipt.durable()).isTrue();
    attachRawEvidence(id);
    assertThat(intake.handoff(id)).doesNotContainKey("outcome");
    loop.tick();
    assertThat(intake.handoff(id)).as("handoff %s",id).containsEntry("outcome",expected);
    assertThat(intake.accept(row).duplicate()).isTrue();
    return db.sql("select urban_object_id from ouf_udp.api_handoff_outcome where handoff_id=:id")
        .param("id",id).query((r,n)->r.getObject(1,UUID.class)).list().getFirst();
  }
  private UUID event(String source,int rev,boolean delete,String expected){
    return apply(envelope(source,"EVENT",rev,null,delete,"v1","a",rev,1),expected);
  }
  private UUID job(Map<String,Object> row){
    attachRawEvidence((String)row.get("handoffId"));
    return db.sql("select job_id from ouf_udp.materialization_job where handoff_id=:h")
        .param("h",row.get("handoffId")).query(UUID.class).single();
  }
  private void attachRawEvidence(String handoff){
    UUID raw=UUID.randomUUID();
    db.sql("""
        with evidence as (
          insert into ouf_udp.lake_object(lake_object_id,tenant_id,source_id,type_code,tier,content_hash,media_type,
            logical_size_bytes,locator,state,retention_class,access_label,retention_until)
          select :raw,'default',source_id,type_code,'RAW',:hash,'application/json',100,:locator,
            'VERIFIED','AUDIT','OPEN',transaction_timestamp()+interval '1 day'
          from ouf_udp.handoff_intake where handoff_id=:h and raw_lake_object_id is null
          returning lake_object_id
        )
        update ouf_udp.handoff_intake h set raw_lake_object_id=e.lake_object_id
        from evidence e where h.handoff_id=:h
        """).param("raw",raw).param("hash","sha256:"+raw.toString().replace("-","").repeat(2))
        .param("locator","fixture-"+raw).param("h",handoff).update();
  }
  private Map<String,Object> receipt(Map<String,Object> row){
    return intake.handoff((String)row.get("handoffId"));
  }
  private static String publication(int version){
    return "fixture-bundle:"+version+":sha256:"+Integer.toString(version).repeat(64);
  }
  private Map<String,Object> conversationEvent(String source,String key,String run,int revision,
      boolean deleted,int publicationVersion,String rendering){
    int profile=publicationVersion==3?2:1;
    var published=config.resolveForSource("bundle://road/"+profile,"ROAD",source);
    when(config.resolveForSource(publication(publicationVersion),"ROAD",source)).thenReturn(published);
    var row=envelope(source,"EVENT",revision,null,deleted,rendering,"a",revision,profile);
    row.put("ingestionRunId",run);
    HandoffIntakeService.object(row,"sourceIdentity").put("sourceObjectId",key);
    HandoffIntakeService.object(row,"contractRefs").put("bundleRef",publication(publicationVersion));
    if(!deleted)row.put("canonicalPayload",Map.of("code",key,"name",key+"-"+revision,"surface",revision));
    return row;
  }
  private GovernedServingService.SearchPage publicationPage(int version,int size,String cursor){
    return serving.search("Road",size,cursor,publication(version),reader);
  }

  @Test void d109TimeZeroOutcomesAndServingAreScopedToEachPublication(){
    var first=conversationEvent("edicole","edicola-1","time-zero-edicole",1,false,1,"v1");
    var second=conversationEvent("edicole","edicola-2","time-zero-edicole",1,false,1,"v1");
    assertThat(intake.accept(first).durable()).isTrue();
    assertThat(receipt(first)).doesNotContainKey("outcome");
    assertThat(publicationPage(1,10,null).items()).isEmpty();
    attachRawEvidence((String)first.get("handoffId"));
    loop.tick();
    assertThat(receipt(first)).containsEntry("outcome","APPLIED");
    assertThat(intake.accept(first).duplicate()).isTrue();
    UUID secondId=apply(second,"APPLIED");
    assertThat(publicationPage(2,10,null).items()).isEmpty();

    UUID cantieriId=apply(conversationEvent("cantieri","cantiere-1","time-zero-cantieri",1,false,2,"v1"),"APPLIED");
    var page=publicationPage(1,1,null);
    assertThat(page.publicationRef()).isEqualTo(publication(1));
    assertThat(page.outcome()).isEqualTo(SearchOutcome.PARTIAL);
    assertThat(page.nextCursor()).isNotBlank();
    var last=publicationPage(1,1,page.nextCursor());
    assertThat(last.outcome()).isEqualTo(SearchOutcome.COMPLETE);
    assertThat(last.nextCursor()).isNull();
    assertThat(List.of(page.items().getFirst().get("urbanObjectId"),last.items().getFirst().get("urbanObjectId")))
        .contains(secondId).doesNotContain(cantieriId).doesNotHaveDuplicates();
    assertThat(publicationPage(2,10,null).items()).extracting(item->item.get("urbanObjectId")).containsExactly(cantieriId);
    assertThat(serving.search("Road",10,null,reader).items()).hasSize(3);
    assertThat((List<?>)intake.outcomes("default","edicole","time-zero-edicole",0,10).get("items")).hasSize(2);
    assertThat((List<?>)intake.outcomes("default","cantieri","time-zero-cantieri",0,10).get("items")).hasSize(1);
    var otherTenant=new ServingAuthorizationContext("HUMAN","reader","other",reader.capabilities(),
        reader.allowedDataLabels(),"fixture","read");
    assertThat(serving.search("Road",10,null,publication(1),otherTenant).items()).isEmpty();
  }

  @Test void d109DeltaOutcomesMatchInsertsUpdatesAndExplicitDeletes(){
    UUID modified=apply(conversationEvent("edicole","edicola-1","time-zero",1,false,1,"v1"),"APPLIED");
    UUID deleted=apply(conversationEvent("edicole","edicola-2","time-zero",1,false,1,"v1"),"APPLIED");
    UUID inserted=apply(conversationEvent("edicole","edicola-3","delta",1,false,1,"v1"),"APPLIED");
    assertThat(apply(conversationEvent("edicole","edicola-1","delta",2,false,1,"v1"),"APPLIED")).isEqualTo(modified);
    assertThat(apply(conversationEvent("edicole","edicola-2","delta",2,true,1,"v1"),"RETIRED")).isEqualTo(deleted);

    var delta=intake.outcomes("default","edicole","delta",0,10);
    assertThat((List<?>)delta.get("items")).hasSize(3);
    assertThat(publicationPage(1,10,null).items()).extracting(item->item.get("urbanObjectId"))
        .containsExactlyInAnyOrder(modified,inserted);
    assertThat(serving.current(modified,reader)).containsEntry("properties",Map.of("name","edicola-1-2","surface",2));
    assertThat(serving.current(deleted,reader)).containsEntry("status","RETIRED").doesNotContainKey("properties");
  }

  @Test void d109RevisedPublicationContinuesIdentityAndAppliesTheResumedEventOnce(){
    UUID edicola=apply(conversationEvent("edicole","edicola-1","time-zero",1,false,1,"v1"),"APPLIED");
    UUID cantiere=apply(conversationEvent("cantieri","cantiere-1","time-zero",1,false,2,"v1"),"APPLIED");
    assertThat(apply(conversationEvent("cantieri","cantiere-1","delta",2,false,2,"v1"),"APPLIED")).isEqualTo(cantiere);
    assertThat(publicationPage(3,10,null).items()).isEmpty();
    assertThat(serving.current(edicola,reader)).containsEntry("properties",Map.of("name","edicola-1-1","surface",1));

    // The upstream checkpoint delivers the first new event under the approved revision.
    var resumed=conversationEvent("edicole","edicola-1","resumed",2,false,3,"v2");
    assertThat(apply(resumed,"APPLIED")).isEqualTo(edicola);
    loop.tick();
    assertThat(apply(conversationEvent("edicole","edicola-1","resumed",2,false,3,"v2"),"DUPLICATE")).isEqualTo(edicola);
    assertThat(apply(conversationEvent("edicole","edicola-1","resumed",1,false,3,"v2"),"DUPLICATE_REPUBLISHED")).isEqualTo(edicola);
    assertThat(serving.history(edicola,10,null,null,reader).items()).hasSize(2);
    assertThat(publicationPage(3,10,null).items()).singleElement()
        .satisfies(item->assertThat(item).containsEntry("urbanObjectId",edicola)
            .containsEntry("properties",Map.of("name","edicola-1-2")));
    assertThat(publicationPage(1,10,null).items()).isEmpty();
    assertThat(publicationPage(2,10,null).items()).singleElement()
        .satisfies(item->assertThat(item).containsEntry("urbanObjectId",cantiere)
            .containsEntry("properties",Map.of("name","cantiere-1-2","surface",2)));
  }
  private ApiQuarantineService.Decision decision(UUID job,String action,String proof){
    var review=quarantine.review(job,operator,resource->{});
    assertThat(review.actions()).contains(action);
    return new ApiQuarantineService.Decision(UUID.randomUUID(),review.version(),action,"SOURCE_REVIEW",proof,review.previousEpoch());
  }

  @Test void conflictDecisionAppendsAnOutcomeAndResumesOnlyItsSource() throws Exception {
    event("registry",1,false,"APPLIED");
    var rejected=envelope("registry","EVENT",1,null,false,"v1","b",1,1);
    apply(rejected,"CONFLICT");
    var queued=envelope("registry","EVENT",2,null,false,"v1","c",2,1);
    intake.accept(queued);
    loop.tick();
    assertThat(receipt(queued)).doesNotContainKey("outcome");
    long cursor=((Number)intake.outcomes("default","registry","run-1",0,100).get("nextAfter")).longValue();
    UUID job=job(rejected);
    var command=decision(job,"KEEP_PRIOR",null);
    assertThatThrownBy(()->quarantine.decide(job,command,operator,resource->{throw new SecurityException();}))
        .isInstanceOf(SecurityException.class);
    try(var threads=java.util.concurrent.Executors.newFixedThreadPool(2)){
      var first=threads.submit(()->quarantine.decide(job,command,operator,resource->{}));
      var second=threads.submit(()->quarantine.decide(job,command,operator,resource->{}));
      assertThat(first.get()).isEqualTo(command.decisionId());
      assertThat(second.get()).isEqualTo(command.decisionId());
    }
    assertThat(receipt(rejected)).containsEntry("outcome","SUPERSEDED").containsEntry("state","PROCESSED");
    assertThat(db.sql("select count(*) from ouf_udp.api_handoff_outcome where outcome='CONFLICT'").query(Integer.class).single()).isEqualTo(1);
    assertThat(db.sql("select count(*) from ouf_udp.api_quarantine_decision").query(Integer.class).single()).isEqualTo(1);
    assertThat(db.sql("select count(*) from ouf_udp.governance_audit where audit_id=:id and actor_type='HUMAN'")
        .param("id",command.decisionId()).query(Integer.class).single()).isEqualTo(1);
    assertThat(db.sql("select outcome from ouf_udp.api_handoff_outcome_feed where position>:p")
        .param("p",cursor).query(String.class).single()).isEqualTo("SUPERSEDED");
    loop.tick();
    assertThat(receipt(queued)).containsEntry("outcome","APPLIED");
    apply(envelope("registry","EVENT",1,null,false,"v1","b",1,1),"SUPERSEDED");
  }

  @Test void historicalConflictSelectionKeepsEvidenceAndNeverAppliesASecondEffect(){
    UUID target=event("registry",1,false,"APPLIED");
    var currentConflict=envelope("registry","EVENT",1,null,false,"v1","b",1,1);
    apply(currentConflict,"CONFLICT");
    UUID currentJob=job(currentConflict);
    assertThat(quarantine.review(currentJob,operator,resource->{}).actions()).containsExactly("KEEP_PRIOR","ACCEPT_INCOMING");
    quarantine.decide(currentJob,decision(currentJob,"KEEP_PRIOR",null),operator,resource->{});
    event("registry",2,false,"APPLIED");
    var incoming=envelope("registry","EVENT",1,null,false,"v1","b",1,1);
    HandoffIntakeService.object(incoming,"apiObservation").put("itemSha256","c".repeat(64));
    apply(incoming,"CONFLICT");
    UUID job=job(incoming);
    quarantine.decide(job,decision(job,"ACCEPT_INCOMING",null),operator,resource->{});
    assertThat(receipt(incoming)).containsEntry("outcome","SUPERSEDED");
    assertThat(serving.current(target,reader).get("properties")).isEqualTo(Map.of("name","registry-2","surface",2));
    apply(envelope("registry","EVENT",1,null,false,"v1","c",1,1),"DUPLICATE");
    apply(envelope("registry","EVENT",1,null,false,"v1","a",1,1),"SUPERSEDED");
    apply(envelope("registry","EVENT",1,null,false,"v1","d",1,1),"CONFLICT");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void selectingTheIncomingCurrentItemAppliesItsEffectBeforeUnblockingTheSource(boolean delete){
    UUID target=event("registry",1,false,"APPLIED");
    var incoming=envelope("registry","EVENT",1,null,delete,"v1","b",1,1);
    if(!delete)incoming.put("canonicalPayload",Map.of("code","R","name","corrected","surface",2));
    apply(incoming,"CONFLICT");
    UUID job=job(incoming);
    var command=decision(job,"ACCEPT_INCOMING",null);
    long cursor=((Number)intake.outcomes("default","registry","run-1",0,100).get("nextAfter")).longValue();
    quarantine.decide(job,command,operator,resource->{});
    assertThat(receipt(incoming)).containsEntry("outcome","CONFLICT").containsEntry("conclusions",
        List.of(conclusion(command.decisionId(),"RETRY_AUTHORIZED",null,null)));
    assertThat(db.sql("select evidence_handoff from ouf_udp.api_source_block").query(String.class).single())
        .isEqualTo(incoming.get("handoffId"));
    assertThat(jobs.claim("legacy",java.time.Duration.ofMinutes(2))).isEmpty();

    loop.tick();
    String definitive=delete?"RETIRED":"APPLIED";
    assertThat(receipt(incoming)).containsEntry("outcome",definitive).containsEntry("state","PROCESSED");
    assertThat(db.sql("select outcome from ouf_udp.api_handoff_outcome_feed where position>:p")
        .param("p",cursor).query(String.class).single()).isEqualTo(definitive);
    assertThat(db.sql("select count(*) from ouf_udp.api_source_block").query(Integer.class).single()).isZero();
    assertThat(serving.current(target,reader)).containsEntry("status",delete?"RETIRED":"ACTIVE");
    if(!delete)assertThat(serving.current(target,reader)).containsEntry("properties",Map.of("name","corrected","surface",2));
    assertThat(quarantine.decide(job,command,operator,resource->{})).isEqualTo(command.decisionId());
    apply(envelope("registry","EVENT",1,null,delete,"v1","b",1,1),"DUPLICATE");
    event("registry",1,false,"SUPERSEDED");
  }

  @Test void sameHistoryRequiresEvidenceAndKeepsRevisionAndFingerprintContinuity(){
    UUID target=event("registry",1,false,"APPLIED");
    var resumed=envelope("registry","PRESENCE",1,1L,false,"v1","a",2,1);
    HandoffIntakeService.object(resumed,"apiObservation").put("epoch","next");
    intake.accept(resumed);loop.tick();
    assertThat(receipt(resumed)).containsEntry("failure_code","UDP_SOURCE_EPOCH_CHANGED").doesNotContainKey("outcome");
    var queued=envelope("registry","PRESENCE",1,2L,false,"v1","a",3,1);
    HandoffIntakeService.object(queued,"apiObservation").put("epoch","next");
    intake.accept(queued);loop.tick();
    assertThat(receipt(queued)).containsEntry("failure_code","UDP_SOURCE_EPOCH_CHANGED");
    UUID job=job(resumed);
    assertThatThrownBy(()->quarantine.decide(job,decision(job,"SAME_HISTORY",null),operator,resource->{}))
        .hasMessageContaining("UDP_API_EPOCH_CONTINUITY_EVIDENCE_REQUIRED");
    quarantine.decide(job,decision(job,"SAME_HISTORY","sha256:"+"a".repeat(64)),operator,resource->{});
    loop.tick();
    assertThat(receipt(resumed)).containsEntry("outcome","SEEN");
    loop.tick();
    assertThat(receipt(queued)).containsEntry("outcome","SEEN");
    var duplicate=envelope("registry","EVENT",1,null,false,"v1","a",1,1);
    HandoffIntakeService.object(duplicate,"apiObservation").put("epoch","next");
    assertThat(apply(duplicate,"DUPLICATE")).isEqualTo(target);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void epochApprovalAlsoResumesAQuarantineRecordedAfterTheDecision(boolean predecessorIntake){
    event("registry",1,false,"APPLIED");
    var reviewed=envelope("registry","PRESENCE",1,1L,false,"v1","a",2,1);
    HandoffIntakeService.object(reviewed,"apiObservation").put("epoch","next");
    intake.accept(reviewed);loop.tick();
    var racing=envelope("registry","PRESENCE",1,2L,false,"v1","a",3,1);
    HandoffIntakeService.object(racing,"apiObservation").put("epoch","next");
    intake.accept(racing);
    if(predecessorIntake){
      attachRawEvidence((String)racing.get("handoffId"));
      db.sql("update ouf_udp.materialization_job set api_tenant_id=null where handoff_id=:h")
          .param("h",racing.get("handoffId")).update();
    }
    var claim=jobs.claimPublished("late-quarantine",java.time.Duration.ofMinutes(2)).orElseThrow();
    assertThat(claim.handoffId()).isEqualTo(racing.get("handoffId"));
    UUID job=job(reviewed);
    var command=decision(job,"SAME_HISTORY","sha256:"+"a".repeat(64));
    quarantine.decide(job,command,operator,resource->{});
    jobs.quarantine(claim,"UDP_SOURCE_EPOCH_CHANGED");
    assertThat(db.sql("""
        select safe_failure_code='UDP_SOURCE_EPOCH_CHANGED'
          from ouf_udp.materialization_job where job_id=:job
        """).param("job",claim.jobId()).query(Boolean.class).single()).isTrue();
    assertThat(db.sql("""
        select j.updated_at>d.decided_at from ouf_udp.materialization_job j cross join ouf_udp.api_quarantine_decision d
        where j.job_id=:job and d.decision_id=:decision
        """).param("job",claim.jobId()).param("decision",command.decisionId()).query(Boolean.class).single()).isTrue();

    if (predecessorIntake) {
      // V44's early-wake update cannot acquire an API lease, even after the epoch is approved.
      assertThat(db.sql("""
          update ouf_udp.materialization_job set state='RUNNING',state_version=state_version+1,claimed_by='v44',
            lease_until=transaction_timestamp()+interval '2 minutes',attempts=attempts+1,
            safe_failure_code=null,updated_at=transaction_timestamp() where job_id=:job
          returning state,claimed_by,attempts,safe_failure_code,lease_until<=transaction_timestamp() expired
          """).param("job",claim.jobId()).query().singleRow()).containsEntry("state","PAUSED")
          .containsEntry("claimed_by",null).containsEntry("attempts",1).containsEntry("expired",true)
          .containsEntry("safe_failure_code","UDP_SOURCE_EPOCH_CHANGED");
    }

    loop.tick();
    loop.tick();
    assertThat(receipt(reviewed)).containsEntry("outcome","SEEN");
    assertThat(receipt(racing)).containsEntry("outcome","SEEN").containsEntry("state","PROCESSED")
        .containsEntry("conclusions",List.of(conclusion(command.decisionId(),"APPLIED",null,null)));
  }

  @Test void newHistoryArchivesStateAndResolvesTheBindingAgain(){
    UUID old=event("registry",2,false,"APPLIED");
    var resumed=envelope("registry","PRESENCE",1,1L,false,"v1","a",3,1);
    HandoffIntakeService.object(resumed,"apiObservation").put("epoch","next");
    var canonicalPayload=new HashMap<>(HandoffIntakeService.object(resumed,"canonicalPayload"));
    canonicalPayload.put("code","S");
    resumed.put("canonicalPayload",canonicalPayload);
    intake.accept(resumed);loop.tick();
    UUID job=job(resumed);
    quarantine.decide(job,decision(job,"NEW_HISTORY",null),operator,resource->{});
    assertThat(db.sql("select state->>'epoch' from ouf_udp.api_source_object_archive").query(String.class).single()).isEqualTo("first");
    assertThat(serving.current(old,reader).get("properties")).isNotNull();
    loop.tick();
    assertThat(receipt(resumed)).containsEntry("outcome","APPLIED");
    assertThat(db.sql("select urban_object_id from ouf_udp.api_source_object").query(UUID.class).single()).isNotEqualTo(old);
    assertThat(serving.current(old,reader)).containsEntry("status","RETIRED");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"R8","R11","R12"})
  void occupiedCanonicalKeyEntersIdentityReviewAndCanResume(String rule){
    UUID retired=event("registry",1,false,"APPLIED");
    if(rule.equals("R8"))event("registry",2,true,"RETIRED");
    else apply(envelope("registry","ABSENCE",1,1L,true,"v1","b",2,1),"RETIRED");
    UUID occupant=event("survey",1,false,"APPLIED");
    assertThat(occupant).isNotEqualTo(retired);
    var row=switch(rule){
      case "R8" -> envelope("registry","EVENT",3,null,false,"v1","c",3,1);
      case "R11" -> envelope("registry","PRESENCE",1,2L,false,"v1","c",3,1);
      default -> envelope("registry","EVENT",2,null,false,"v1","c",3,1);
    };
    intake.accept(row);loop.tick();
    assertThat(receipt(row)).containsEntry("state","QUARANTINED").containsEntry("failure_code",ApiQuarantineService.KEY_COLLISION)
        .doesNotContainKey("outcome");
    UUID job=job(row);
    var review=quarantine.review(job,operator,resource->{});
    assertThat(review.occupyingObject()).isEqualTo(occupant);
    assertThat(review.canonicalKey()).isEqualTo("r");
    var command=decision(job,"RESUME_REACTIVATION",null);
    assertThatThrownBy(()->quarantine.decide(job,command,operator,resource->{})).hasMessageContaining(ApiQuarantineService.KEY_COLLISION);
    event("survey",2,true,"RETIRED");
    quarantine.decide(job,command,operator,resource->{});
    loop.tick();
    assertThat(receipt(row)).containsEntry("outcome","REACTIVATED").containsEntry("conclusions",
        List.of(conclusion(command.decisionId(),"APPLIED",null,null)));
    assertThat(db.sql("select urban_object_id from ouf_udp.api_source_object where source_id='registry'")
        .query(UUID.class).single()).isEqualTo(retired);
  }
  private static Map<String,Object> conclusion(UUID decision,String disposition,String occurrence,String hash){
    var result=new LinkedHashMap<String,Object>();
    result.put("decisionRef",decision.toString());
    result.put("disposition",disposition);
    result.put("occurrenceRef",occurrence);
    result.put("itemSha256",hash);
    return result;
  }

  @Test void r4TwoConflictingOccurrencesKeepIndependentConclusionsOnTheOriginalHandoff() throws Exception {
    var original=envelope("registry","EVENT",1,null,false,"v1","a",1,1);
    String handoff="api:"+"1".repeat(64);
    original.put("handoffId",handoff);
    attachSourceItem(original,sourceItem("registry-1"),"OPEN");
    UUID target=apply(original,"APPLIED");
    UUID jobId=job(original);
    var first=conflictReport(original,"first reread","2/0","OPEN");
    var second=conflictReport(original,"second reread","2/1","OPEN");
    var start=new java.util.concurrent.CyclicBarrier(2);
    java.util.concurrent.Callable<ApiConflictOccurrences.Receipt> report=()->{
      start.await();
      return conflicts.report("default",first);
    };
    try(var pool=java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()){
      var a=pool.submit(report);
      var b=pool.submit(report);
      assertThat(a.get()).isEqualTo(b.get()).isEqualTo(conflicts.report("default",first));
    }
    conflicts.report("default",second);
    assertThatThrownBy(()->conflicts.report("default",new ApiConflictOccurrences.Report(handoff,"registry","run-1",
        first.occurrenceRef(),second.itemSha256()))).hasMessageContaining("UDP_API_CONFLICT_OCCURRENCE_CHANGED");
    assertThatThrownBy(()->conflicts.report("other",first)).hasMessageContaining("UDP_HANDOFF_NOT_FOUND");
    assertThat(receipt(original)).containsEntry("outcome","APPLIED").containsEntry("failure_code","UDP_EVENT_CONFLICT");

    var queued=envelope("registry","EVENT",2,null,false,"v1","a",2,1);
    intake.accept(queued);
    var discard=new ApiConflictOccurrences.Discard(UUID.randomUUID(),first.occurrenceRef(),first.itemSha256(),"KEEP_ORIGINAL");
    assertThatThrownBy(()->quarantine.discardOccurrence(jobId,discard,operator,resource->{
      if ("api-source".equals(resource.resourceType())) throw new SecurityException();
    })).isInstanceOf(SecurityException.class);
    assertThat(receipt(original)).doesNotContainKey("conclusions");
    assertThat(quarantine.discardOccurrence(jobId,discard,operator,resource->{})).isEqualTo(discard.decisionId());
    assertThat(quarantine.discardOccurrence(jobId,discard,operator,resource->{})).isEqualTo(discard.decisionId());
    assertThat(receipt(original)).containsEntry("state","QUARANTINED").containsEntry("outcome","APPLIED")
        .containsEntry("conclusions",List.of(conclusion(discard.decisionId(),"TERMINAL_DISCARD",first.occurrenceRef(),first.itemSha256())));
    loop.tick();
    assertThat(receipt(queued)).doesNotContainKey("outcome");
    assertThat(event("survey",1,false,"APPLIED")).isEqualTo(target);
    var last=new ApiConflictOccurrences.Discard(UUID.randomUUID(),second.occurrenceRef(),second.itemSha256(),"KEEP_ORIGINAL");
    quarantine.discardOccurrence(jobId,last,operator,resource->{});
    assertThat(receipt(original)).containsEntry("outcome","APPLIED").containsEntry("state","PROCESSED");
    assertThat((List<?>)receipt(original).get("conclusions")).hasSize(2);
    loop.tick();
    assertThat(receipt(queued)).containsEntry("outcome","APPLIED");
  }

  @Test void r4ReportBeforeTheOriginalOutcomeDoesNotPreventItsCommit(){
    var original=envelope("registry","EVENT",1,null,false,"v1","a",1,1);
    String handoff="api:"+"2".repeat(64);
    original.put("handoffId",handoff);
    attachSourceItem(original,sourceItem("registry-1"),"OPEN");
    intake.accept(original);
    UUID jobId=job(original);
    var report=conflictReport(original,"early reread","3/0","OPEN");
    conflicts.report("default",new ApiConflictOccurrences.Report(handoff,"registry","run-1",
        report.occurrenceRef(),report.itemSha256()));
    var discard=new ApiConflictOccurrences.Discard(UUID.randomUUID(),report.occurrenceRef(),report.itemSha256(),"KEEP_ORIGINAL");
    assertThatThrownBy(()->quarantine.discardOccurrence(jobId,discard,operator,resource->{}))
        .hasMessageContaining("UDP_API_QUARANTINE_CHANGED");
    assertThat(receipt(original)).doesNotContainKey("outcome");
    loop.tick();
    assertThat(receipt(original)).containsEntry("outcome","APPLIED").containsEntry("state","QUARANTINED");
    assertThat(quarantine.reviewOccurrences(jobId,operator,resource->{})).containsEntry("actions",List.of());
    assertThatThrownBy(()->quarantine.discardOccurrence(jobId,discard,operator,resource->{}))
        .hasMessageContaining("UDP_API_CONFLICT_OCCURRENCE_CHANGED");
    conflicts.report("default",report);
    assertThat(quarantine.discardOccurrence(jobId,discard,operator,resource->{})).isEqualTo(discard.decisionId());
    assertThat(receipt(original)).containsEntry("state","PROCESSED");
  }

  @Test void r4HumanCanCompareAuthorizedItemsAndApplyTheRereadOnce(){
    var original=envelope("registry","EVENT",1,null,false,"v1","a",1,1);
    String handoff="api:"+"3".repeat(64);
    original.put("handoffId",handoff);
    attachSourceItem(original,sourceItem("registry-1"),"OPEN");
    UUID target=apply(original,"APPLIED");
    UUID jobId=job(original);

    var report=conflictReport(original,"valid reread","4/0","RESTRICTED");
    String digest=report.itemSha256();
    assertThat(conflicts.report("default",report)).isEqualTo(conflicts.report("default",report));
    assertThatThrownBy(()->quarantine.reviewOccurrences(jobId,operator,resource->{
      if (resource.attributes().containsValue("RESTRICTED")) throw new SecurityException();
    })).isInstanceOf(SecurityException.class);

    var review=quarantine.reviewOccurrences(jobId,operator,resource->{});
    var first=(Map<?,?>)review.get("original");
    assertThat(first.get("envelope")).isEqualTo(original);
    assertThat(first.get("item").toString()).contains("registry-1");
    var evidence=(ApiConflictOccurrences.Evidence)((List<?>)review.get("occurrences")).getFirst();
    assertThat(evidence.envelope().path("ingestionRunId").asText()).isEqualTo("run-2");
    assertThat(evidence.item().path("properties").path("name").asText()).isEqualTo("valid reread");
    assertThat(review.get("actions")).isEqualTo(List.of("KEEP_ORIGINAL","ACCEPT_REREAD"));

    var decision=new ApiConflictOccurrences.Discard(UUID.randomUUID(),report.occurrenceRef(),digest,"VALID_ITEM","ACCEPT_REREAD");
    assertThatThrownBy(()->quarantine.discardOccurrence(jobId,decision,operator,resource->{
      if (resource.attributes().containsValue("RESTRICTED")) throw new SecurityException();
    })).isInstanceOf(SecurityException.class);
    assertThat(quarantine.discardOccurrence(jobId,decision,operator,resource->{})).isEqualTo(decision.decisionId());
    assertThat(receipt(original)).containsEntry("state","QUARANTINED").containsEntry("outcome","APPLIED")
        .containsEntry("conclusions",List.of(conclusion(decision.decisionId(),"RETRY_AUTHORIZED",report.occurrenceRef(),digest)));
    loop.tick();
    assertThat(receipt(original)).containsEntry("state","PROCESSED").containsEntry("outcome","APPLIED")
        .containsEntry("conclusions",List.of(conclusion(decision.decisionId(),"APPLIED",report.occurrenceRef(),digest)));
    assertThat(quarantine.discardOccurrence(jobId,decision,operator,resource->{})).isEqualTo(decision.decisionId());
    loop.tick();
    assertThat(serving.current(target,reader).get("properties")).isEqualTo(Map.of("name","valid reread","surface",1));
    assertThat(db.sql("select count(*) from ouf_udp.object_revision where urban_object_id=:u")
        .param("u",target).query(Long.class).single()).isEqualTo(2);
    assertThat(intake.outcomes("default","registry","run-2",0,10)).containsEntry("items",List.of());
  }

  private ApiConflictOccurrences.Report conflictReport(Map<String,Object> original,String name,String ref,String label){
    var reread=envelope("registry","EVENT",1,null,false,"v1","b",1,1);
    String id=(String)original.get("handoffId");
    reread.put("handoffId",id);
    reread.put("ingestionRunId","run-2");
    reread.put("canonicalPayload",Map.of("code","R","name",name,"surface",1));
    String hash=attachSourceItem(reread,sourceItem(name),label);
    return new ApiConflictOccurrences.Report(id,"registry","run-1",
        "api-page:00000000-0000-0000-0000-000000000001/"+ref,hash,reread);
  }

  private String sourceItem(String name){
    return """
        {"changedAt":"2026-10-01T00:00:00Z","id":" road ","op":"UPSERT","properties":{"id":" road ","name":"%s"},"revision":1}
        """.formatted(name).strip();
  }

  private String attachSourceItem(Map<String,Object> handoff,String item,String label){
    var raw=storeRaw(item,label);
    handoff.put("rawObjectRef","lake://"+raw.id());
    String digest=HistoricalContractCatalog.hash(item.replace("\"revision\":1","\"revision\":\"1\"")).substring(7);
    HandoffIntakeService.object(handoff,"apiObservation").put("itemSha256",digest);
    return digest;
  }

  private LakeCatalogRepository.LakeObject storeRaw(String item,String label){
    return lake.store(item.getBytes(StandardCharsets.UTF_8),"default","registry","ROAD","RAW","application/json",
        "AUDIT",label,OffsetDateTime.now().plusDays(1),"test-correlation");
  }

  @Test void r4SameRenderingEvidenceWinsEvenAfterAnotherRenderingWasRecorded(){
    UUID target=event("registry",1,false,"APPLIED");
    apply(envelope("registry","EVENT",1,null,false,"v2","b",1,2),"DUPLICATE_REPUBLISHED");
    event("registry",2,false,"APPLIED");
    assertThat(apply(envelope("registry","EVENT",1,null,false,"v2","b",1,2),"DUPLICATE")).isEqualTo(target);
    apply(envelope("registry","EVENT",1,null,false,"v2","c",1,2),"CONFLICT");
    assertThat(serving.current(target,reader).get("properties")).isEqualTo(Map.of("name","registry-2","surface",2));
  }

  @Test void r13AdvancesOnceAndExactReplayHasZeroEffects(){
    UUID target=event("registry",1,false,"APPLIED");
    event("registry",2,true,"RETIRED");
    var tombstone=envelope("registry","EVENT",4,null,true,"v1","d",4,1);
    int revisions=db.sql("select count(*) from ouf_udp.object_revision").query(Integer.class).single();
    assertThat(apply(tombstone,"REVISION_ADVANCED")).isEqualTo(target);
    assertThat(intake.accept(tombstone).duplicate()).isTrue();
    loop.tick();
    assertThat(receipt(tombstone)).containsEntry("outcome","REVISION_ADVANCED");
    apply(envelope("registry","EVENT",4,null,true,"v1","d",4,2),"DUPLICATE");
    event("registry",3,false,"SUPERSEDED");
    assertThat(db.sql("select last_revision from ouf_udp.api_source_object").query(Long.class).single()).isEqualTo(4);
    assertThat(db.sql("select count(*) from ouf_udp.api_handoff_outcome where outcome='REVISION_ADVANCED'")
        .query(Integer.class).single()).isEqualTo(1);
    assertThat(db.sql("select count(*) from ouf_udp.object_revision").query(Integer.class).single()).isEqualTo(revisions);
    assertThat(serving.current(target,reader)).containsEntry("status","RETIRED");
  }

  @Test void r1ToR8AndR13_preserveEvidenceAndScopeConflict(){
    UUID id=event("registry",2,false,"APPLIED"); // R1
    assertThat(event("registry",2,false,"DUPLICATE")).isEqualTo(id); // R2
    apply(envelope("registry","EVENT",2,null,false,"v2","b",2,2),"DUPLICATE_REPUBLISHED"); // R3
    event("registry",1,false,"SUPERSEDED"); // R5, retained even though never current
    assertThat(event("registry",3,false,"APPLIED")).isEqualTo(id); // R6
    event("registry",4,true,"RETIRED"); // R7
    event("registry",5,true,"REVISION_ADVANCED"); // R13 advances the floor
    assertThat(db.sql("select last_revision from ouf_udp.api_source_object").query(Long.class).single()).isEqualTo(5);
    assertThat(event("registry",6,false,"REACTIVATED")).isEqualTo(id); // R8
    apply(envelope("registry","EVENT",1,null,false,"v1","b",1,1),"CONFLICT"); // R4 before R5
    assertThat(db.sql("select conflict_with from ouf_udp.api_handoff_outcome where outcome='CONFLICT'").query(String.class).single()).isEqualTo("obs-4");
    assertThat(db.sql("select count(*) from ouf_udp.resolution_decision").query(Integer.class).single()).isEqualTo(3);
    var blocked=envelope("registry","EVENT",7,null,false,"v1","a",7,1);
    intake.accept(blocked);loop.tick();
    assertThat(intake.handoff((String)blocked.get("handoffId"))).doesNotContainKey("outcome");
    assertThat(event("survey",1,false,"APPLIED")).isEqualTo(id);
    var page=intake.outcomes("default","registry","run-1",0,2);
    assertThat(page).isEqualTo(intake.outcomes("default","registry","run-1",0,2)).containsEntry("hasMore",true);
    assertThat(intake.outcomes("other","registry","run-1",0,2).get("items")).isEqualTo(List.of());
  }
  @Test void r9ThroughR12_snapshotEvidenceAndStrictCut(){
    UUID id=event("registry",1,false,"APPLIED");
    apply(envelope("registry","PRESENCE",1,1L,false,"v1","a",2,1),"SEEN"); // R9
    apply(envelope("registry","ABSENCE",1,2L,true,"v1","b",3,1),"RETIRED"); // R10
    assertThat(serving.current(id,reader)).containsEntry("status","RETIRED");
    var stale=envelope("registry","PRESENCE",1,2L,false,"v1","a",3,1);
    apply(stale,"SUPERSEDED");
    assertThat(serving.current(id,reader)).containsEntry("status","RETIRED");
    assertThat(apply(envelope("registry","PRESENCE",1,3L,false,"v1","a",4,1),"REACTIVATED")).isEqualTo(id); // R11
    apply(envelope("registry","ABSENCE",1,4L,true,"v1","c",5,1),"RETIRED");
    apply(envelope("registry","EVENT",2,null,false,"v1","d",5,1),"SUPERSEDED"); // R12 equality
    assertThat(apply(envelope("registry","EVENT",3,null,false,"v1","e",6,1),"REACTIVATED")).isEqualTo(id);
  }
  @Test void r14FirstSnapshotDeleteCreatesOnlyAnOrderingFloor(){
    assertThat(apply(envelope("registry","SNAPSHOT_DELETE",4,1L,true,"v1","a",5,1),"RETIRED")).isNull();
    assertThat(event("registry",2,false,"SUPERSEDED")).isNull();
    assertThat(db.sql("select count(*) from ouf_udp.urban_object_record").query(Integer.class).single()).isZero();
    assertThat(event("registry",5,false,"APPLIED")).isNotNull();
  }
  @Test void twoSourcesRetirementAndMappingChangeAreVisibleThroughServing(){
    UUID id=event("registry",1,false,"APPLIED");
    assertThat(event("survey",2,false,"APPLIED")).isEqualTo(id);
    apply(envelope("registry","EVENT",3,null,false,"v1","b",3,2),"APPLIED");
    assertThat(serving.current(id,reader).get("properties")).isEqualTo(Map.of("name","registry-3","surface",2));
    event("survey",4,true,"RETIRED");
    assertThat(serving.current(id,reader).get("properties")).isEqualTo(Map.of("name","registry-3"));
    event("registry",5,true,"RETIRED");
    assertThat(serving.current(id,reader)).containsEntry("status","RETIRED");
    assertThat(serving.search("Road",10,null,reader).items()).isEmpty();
    assertThat(serving.history(id,20,null,null,reader).items().getFirst()).containsEntry("status","RETIRED");
    assertThat(serving.history(id,20,null,null,reader).items()).anyMatch(
        row->Map.of("name","registry-1","surface",1).equals(row.get("properties")));
    assertThat(event("registry",6,false,"REACTIVATED")).isEqualTo(id);
    assertThat(serving.search("Road",10,null,reader).items()).hasSize(1);
    assertThat(db.sql("select distinct source_object_id from ouf_udp.source_binding").query(String.class).single()).isEqualTo(objectKey);
  }
  @Test void geometryAndEdgesFallBackToTheRemainingSource(){
    var marker=envelope("marker","EVENT",1,null,false,"v1","a",1,1);
    marker.put("canonicalPayload",Map.of("code","M","name","target"));
    apply(marker,"APPLIED");
    var order=List.of("registry","survey");
    var materialization=new UdpPorts.MaterializationProfile("policy://spatial-test",List.of(
        new UdpPorts.PropertyRule("geometry","shape","json","OPEN",order)));
    var mapping=new PublishedRuntimeConfiguration.Profiles(Map.of(),
        new UdpPorts.ResolutionProfile("CANONICAL_KEY","1","policy://test","Road","code","code"),materialization,
        new UdpPorts.SpatialProfile("policy://test",new UdpPorts.GeometryRule("geometry","EPSG:4326",4326,"test","OPEN"),List.of()),
        new UdpPorts.RelationshipProfile("policy://edges",List.of(new UdpPorts.RelationshipRule(
            "link","locatedOn","Road","name","CANONICAL_KEY","QUARANTINE_RELATION","OPEN",false))));
    when(config.resolveForSource(eq("bundle://road/3"),eq("ROAD"),anyString())).thenReturn(mapping);
    for(String source:order){
      var row=envelope(source,"EVENT",1,null,false,"v1","a",1,3);
      var point=Map.of("type","Point","coordinates",List.of(source.equals("registry")?12:14,45));
      row.put("canonicalPayload",Map.of("code","R","geometry",Map.of("crs","EPSG:4326","geoJson",point),"link","target"));
      apply(row,"APPLIED");
    }
    String x="select ST_X(g.geometry) from ouf_udp.urban_geometry_current c join ouf_udp.urban_geometry g using(geometry_revision_id)";
    assertThat(db.sql(x).query(Double.class).single()).isEqualTo(12d);
    apply(envelope("registry","EVENT",2,null,true,"v1","b",2,3),"RETIRED");
    assertThat(db.sql(x).query(Double.class).single()).isEqualTo(14d);
    assertThat(db.sql("select status from ouf_udp.urban_relationship").query(String.class).single()).isEqualTo("ACTIVE");
    apply(envelope("survey","EVENT",2,null,true,"v1","b",2,3),"RETIRED");
    assertThat(db.sql(x).query(Double.class).list()).isEmpty();
    assertThat(db.sql("select status from ouf_udp.urban_relationship").query(String.class).single()).isEqualTo("SUPERSEDED");
    assertThat(db.sql("select count(*) from ouf_udp.urban_geometry").query(Integer.class).single()).isEqualTo(2);
  }

  private void conflictingGeometrySurvivors(){
    var materialization=new UdpPorts.MaterializationProfile("policy://spatial-test",List.of(
        new UdpPorts.PropertyRule("geometry","shape","json","OPEN",List.of("registry"))));
    var mapping=new PublishedRuntimeConfiguration.Profiles(Map.of(),
        new UdpPorts.ResolutionProfile("CANONICAL_KEY","1","policy://test","Road","code","code"),materialization,
        new UdpPorts.SpatialProfile("policy://test",new UdpPorts.GeometryRule("geometry","EPSG:4326",4326,"test","OPEN"),List.of()));
    when(config.resolveForSource(eq("bundle://road/3"),eq("ROAD"),anyString())).thenReturn(mapping);
    spatialEvent("registry",1,12);
    spatialEvent("survey",1,13);
    spatialEvent("field",1,14);
  }

  private void spatialEvent(String source,int revision,int longitude){
    var row=envelope(source,"EVENT",revision,null,false,"v1","a",revision,3);
    var point=Map.of("type","Point","coordinates",List.of(longitude,45));
    row.put("canonicalPayload",Map.of("code","R","geometry",Map.of("crs","EPSG:4326","geoJson",point)));
    apply(row,"APPLIED");
  }

  @Test void retiringWithConflictingSurvivorsRequiresAGeometryDecision(){
    conflictingGeometrySurvivors();
    var withdrawal=envelope("registry","EVENT",2,null,true,"v1","b",2,3);
    intake.accept(withdrawal);loop.tick();
    assertThat(receipt(withdrawal)).containsEntry("failure_code","UDP_SPATIAL_AUTHORITY_CONFLICT").doesNotContainKey("outcome");
    assertThat(db.sql("select count(*) from ouf_udp.api_withdrawn_support").query(Integer.class).single()).isZero();
    // Reproduce the V42 quarantine, where the job persisted but the issue did not.
    db.sql("delete from ouf_udp.spatial_resolution_issue where handoff_id=:h")
        .param("h",withdrawal.get("handoffId")).update();
    UUID job=job(withdrawal);
    quarantine.decide(job,decision(job,"REASSESS_WITHDRAWAL",null),operator,resource->{});
    loop.tick();
    assertThat(receipt(withdrawal)).containsEntry("failure_code","UDP_SPATIAL_AUTHORITY_CONFLICT").doesNotContainKey("outcome");
    String geometry=" from ouf_udp.urban_geometry g where ST_X(g.geometry)=:longitude";
    UUID current=db.sql("select geometry_revision_id"+geometry).param("longitude",12).query(UUID.class).single();
    UUID survivor=db.sql("select geometry_revision_id"+geometry).param("longitude",14).query(UUID.class).single();
    UUID issue=db.sql("select issue_id from ouf_udp.spatial_resolution_issue where reason_code='SPATIAL_AUTHORITY_CONFLICT'")
        .query(UUID.class).single();
    var geometer=new ServingAuthorizationContext("HUMAN","operator","default",
        Set.of("authority.override","resolution.issue.read","urban.geometry.read"),Set.of("OPEN"),"test-decision","test-correlation");
    assertThat(geometryGovernance.review(issue,geometer)).containsKey("withdrawalCandidates");
    assertThatThrownBy(()->geometryGovernance.decide(issue,current,current,"SURVIVOR_SELECTION",operator,geometer))
        .hasMessageContaining("UDP_GEOMETRY_DECISION_CONFLICT");
    geometryGovernance.decide(issue,current,survivor,"SURVIVOR_SELECTION",operator,geometer);
    loop.tick();
    assertThat(receipt(withdrawal)).containsEntry("outcome","RETIRED");
    assertThat(db.sql("select geometry_revision_id from ouf_udp.urban_geometry_current").query(UUID.class).single()).isEqualTo(survivor);
    assertThat(db.sql("select count(*) from ouf_udp.human_geometry_decision where issue_id=:id")
        .param("id",issue).query(Integer.class).single()).isEqualTo(1);
  }

  @Test void withdrawalCanBeReassessedAfterTheGeometryAnchorChanges(){
    conflictingGeometrySurvivors();
    var withdrawal=envelope("registry","EVENT",3,null,true,"v1","b",3,3);
    intake.accept(withdrawal);loop.tick();
    UUID job=job(withdrawal);
    assertThat(quarantine.review(job,operator,resource->{}).actions()).containsExactly("DISCARD");
    UUID staleIssue=db.sql("select issue_id from ouf_udp.spatial_resolution_issue where state='OPEN'")
        .query(UUID.class).single();
    String currentSql="select geometry_revision_id from ouf_udp.urban_geometry_role_current where geometry_role='PRIMARY'";
    UUID oldAnchor=db.sql(currentSql).query(UUID.class).single();
    UUID survivor=db.sql("select geometry_revision_id from ouf_udp.urban_geometry where ST_X(geometry)=14")
        .query(UUID.class).single();
    var geometer=new ServingAuthorizationContext("HUMAN","operator","default",
        Set.of("authority.override","resolution.issue.read","urban.geometry.read"),Set.of("OPEN"),"test-decision","test-correlation");

    spatialEvent("registry",2,15);
    UUID newAnchor=db.sql(currentSql).query(UUID.class).single();
    assertThat(newAnchor).isNotEqualTo(oldAnchor);
    assertThatThrownBy(()->geometryGovernance.decide(staleIssue,oldAnchor,survivor,"SURVIVOR_SELECTION",operator,geometer))
        .hasMessageContaining("UDP_GEOMETRY_DECISION_CONFLICT");
    quarantine.decide(job,decision(job,"REASSESS_WITHDRAWAL",null),operator,resource->{});
    loop.tick();
    assertThat(db.sql("select state from ouf_udp.spatial_resolution_issue where issue_id=:id")
        .param("id",staleIssue).query(String.class).single()).isEqualTo("SUPERSEDED");
    UUID freshIssue=db.sql("select issue_id from ouf_udp.spatial_resolution_issue where state='OPEN'")
        .query(UUID.class).single();
    assertThat(receipt(withdrawal)).doesNotContainKey("outcome");
    geometryGovernance.decide(freshIssue,newAnchor,survivor,"SURVIVOR_SELECTION",operator,geometer);
    loop.tick();
    assertThat(receipt(withdrawal)).containsEntry("outcome","RETIRED");
    assertThat(db.sql(currentSql).query(UUID.class).single()).isEqualTo(survivor);
  }

  @Test void publicationMismatchAndBindingDriftStayVisibleWithoutSpeculativeOutcomes(){
    event("registry",1,false,"APPLIED");
    var wrongPublication=envelope("registry","EVENT",2,null,false,"v1","b",2,4);
    when(config.resolveForSource("bundle://road/4","ROAD","registry"))
        .thenThrow(new IllegalStateException("UDP_API_PUBLICATION_SOURCE_MISMATCH"));
    intake.accept(wrongPublication);loop.tick();
    assertThat(receipt(wrongPublication)).containsEntry("failure_code","UDP_API_PUBLICATION_SOURCE_MISMATCH").doesNotContainKey("outcome");
    assertThat(quarantine.review(job(wrongPublication),operator,resource->{}).actions()).containsExactly("RETRY_RECONCILED","DISCARD");
    db.sql("update ouf_udp.source_binding set state='UNRESOLVED' where source_id='registry'").update();
    var drift=envelope("registry","EVENT",3,null,false,"v1","b",3,1);
    intake.accept(drift);loop.tick();
    assertThat(receipt(drift)).containsEntry("failure_code","UDP_API_BINDING_DRIFT").doesNotContainKey("outcome");
    UUID driftJob=job(drift);
    var discard=decision(driftJob,"DISCARD",null);
    assertThat(quarantine.decide(driftJob,discard,operator,resource->{})).isEqualTo(discard.decisionId());
    assertThat(receipt(drift)).doesNotContainKey("outcome").containsEntry("conclusions",
        List.of(conclusion(discard.decisionId(),"TERMINAL_DISCARD",null,null)));
  }

  @Test void historicalOnlyGeometryIsQuarantinedWithoutAnInventedOutcome(){
    var profile=new PublishedRuntimeConfiguration.Profiles(Map.of(),
        new UdpPorts.ResolutionProfile("CANONICAL_KEY","1","policy://test","Road","code","code"),
        new UdpPorts.MaterializationProfile("policy://spatial-test",List.of(
            new UdpPorts.PropertyRule("geometry","shape","json","OPEN",List.of("registry")))),
        new UdpPorts.SpatialProfile("policy://test",new UdpPorts.GeometryRule("geometry","EPSG:4326",4326,"test","OPEN"),List.of()));
    when(config.resolveForSource("bundle://road/3","ROAD","registry")).thenReturn(profile);
    var row=envelope("registry","EVENT",1,null,false,"v1","a",1,3);
    HandoffIntakeService.object(row,"sourceIdentity").put("validTo","2026-10-02T00:00:00Z");
    var point=Map.of("type","Point","coordinates",List.of(12,45));
    row.put("canonicalPayload",Map.of("code","R","geometry",Map.of("crs","EPSG:4326","geoJson",point)));
    intake.accept(row);loop.tick();
    assertThat(receipt(row)).containsEntry("state","QUARANTINED").containsEntry("failure_code","UDP_API_SPATIAL_VALIDITY_REVIEW")
        .doesNotContainKey("outcome");
    assertThat(quarantine.review(job(row),operator,resource->{}).actions()).containsExactly("RETRY_RECONCILED","DISCARD");
  }

  @Test void failureAfterMaterializationRollsBackIdentityAndProgress(){
    var waits=mock(PublicationDependencyRecovery.class);
    var gate=spy(new MaterializationReferenceGate(mock(HistoricalContractCatalog.class),jobs,waits));
    doReturn(true).when(gate).verify(any());
    doNothing().when(gate).profilesReady(any());
    var edges=mock(RelationshipReconciliation.class);
    doThrow(new IllegalStateException("UDP_TEST_FAILURE")).when(edges).accept(anyString(),any(),anyMap(),any());
    loop=new PublishedResolutionLoop(jobs,config,gate,resolver,canonical,spatial,db,tx,edges);
    org.springframework.test.util.ReflectionTestUtils.setField(loop,"tenant","default");
    var row=envelope("registry","EVENT",1,null,false,"v1","a",1,1);
    intake.accept(row);loop.tick();
    assertThat(intake.handoff((String)row.get("handoffId"))).containsEntry("state","DURABLE").doesNotContainKey("outcome");
    // An unknown failure proves nothing about the data: the job waits, reported, and nothing is half written.
    verify(waits).defer(any(),any());
    for(String table:List.of("urban_object_record","source_binding","api_source_object","property_contribution","object_revision","api_handoff_outcome"))
      assertThat(db.sql("select count(*) from ouf_udp."+table).query(Integer.class).single()).as(table).isZero();
  }

  @Test void invalidApiInputsFailBeforeAdmission(){
    var row=envelope("registry","EVENT",1,null,true,"v1","a",1,1);
    row.put("canonicalPayload",Map.of());
    assertThatThrownBy(()->intake.accept(row)).isInstanceOf(FrozenContractValidator.ContractViolation.class);
    row.remove("canonicalPayload");
    var source=HandoffIntakeService.object(row,"sourceIdentity");
    source.put("sourceRevision","9223372036854775808");
    assertThatThrownBy(()->intake.accept(row)).isInstanceOf(FrozenContractValidator.ContractViolation.class);
    source.remove("sourceRevision");
    assertThatThrownBy(()->intake.accept(row)).isInstanceOf(FrozenContractValidator.ContractViolation.class);
    assertThat(db.sql("select count(*) from ouf_udp.handoff_intake").query(Integer.class).single()).isZero();
  }

  @Test void absenceProofUsesTheCanonicalExactRevisionAndVerifiedRawFingerprint(){
    var absence=envelope("registry","ABSENCE",1,3L,true,"v1","a",3,1);
    String canonical="""
        {"generation":3,"lastRevision":"9007199254740993","manifestSha256":"%s","op":"ABSENCE","schema":"ouf.absence-proof.v1","snapshotAt":"2026-11-29T08:00:00Z","snapshotId":"snapshot-3","sourceObjectId":" x "}
        """.formatted("a".repeat(64)).stripTrailing();
    String hash="5a2c53551596ae6599962f1cf5105fb0710f0157728f2b7c82ff63c4af1d433f";
    assertThat(HistoricalContractCatalog.hash(canonical)).isEqualTo("sha256:"+hash);
    assertThat(HistoricalContractCatalog.hash(canonical.replace("9007199254740993","9007199254740992")))
        .isEqualTo("sha256:b241750b577f90c34340485cc7889cdbeb7566bce7b83f9774cde12ff5b5d9b4");
    var identity=HandoffIntakeService.object(absence,"sourceIdentity");
    identity.put("sourceObjectId"," x ");
    identity.put("sourceRevision","9007199254740993");
    identity.put("observedAt","2026-11-29T08:00:00Z");
    var observation=HandoffIntakeService.object(absence,"apiObservation");
    observation.put("snapshotAt",identity.get("observedAt"));
    UUID raw=storeRaw(canonical,"OPEN").id();
    absence.put("rawObjectRef","lake://"+raw);
    assertThatThrownBy(()->intake.accept(absence)).hasMessageContaining("UDP_API_ABSENCE_PROOF_MISMATCH");
    observation.put("itemSha256",hash);
    identity.put("sourceObjectId","different object");
    assertThatThrownBy(()->intake.accept(absence)).hasMessageContaining("UDP_API_ABSENCE_PROOF_MISMATCH");
    identity.put("sourceObjectId"," x ");
    identity.put("sourceRevision","9007199254740992");
    assertThatThrownBy(()->intake.accept(absence)).hasMessageContaining("UDP_API_ABSENCE_PROOF_MISMATCH");
    identity.put("sourceRevision","9007199254740993");
    var change=HandoffIntakeService.object(absence,"changeRepresentation");
    observation.put("generation",4L);
    change.put("eventSequence",4L);
    assertThatThrownBy(()->intake.accept(absence)).hasMessageContaining("UDP_API_ABSENCE_PROOF_MISMATCH");
    observation.put("generation",3L);
    change.put("eventSequence",3L);
    assertThat(db.sql("select count(*) from ouf_udp.materialization_job").query(Long.class).single()).isZero();
    assertThat(ApiObservation.parse(absence).revision()).isEqualTo(9007199254740993L);
    assertThat(intake.accept(absence).durable()).isTrue();
    assertThat(db.sql("select source_raw_lake_object_id from ouf_udp.handoff_intake").query(UUID.class).single()).isEqualTo(raw);
  }

  @Test void propertyRemovedFromTheMappingWithoutOtherSupportMovesToHistory(){
    UUID id=event("registry",1,false,"APPLIED");
    assertThat(serving.current(id,reader).get("properties")).isEqualTo(Map.of("name","registry-1","surface",1));
    // Bundle 2 no longer maps surface: the first APPLIED revision under it closes the value (D-093 p.7).
    apply(envelope("registry","EVENT",2,null,false,"v1","b",2,2),"APPLIED");
    assertThat(serving.current(id,reader).get("properties")).isEqualTo(Map.of("name","registry-2"));
    assertThat(serving.history(id,20,null,null,reader).items()).anyMatch(
        row->Map.of("name","registry-1","surface",1).equals(row.get("properties")));
    assertThat(db.sql("select count(*) from ouf_udp.property_bitemporal_interval where urban_object_id=:u and property_iri='surface' and system_to is null")
        .param("u",id).query(Integer.class).single()).isZero();
  }

  @Test void ingestionCanRetirePropertyOfAnObjectThatIsNeverResentAtTheUdpEndpoint() throws Exception {
    UUID id=event("registry",1,false,"APPLIED");
    var service=retirements("registry",true,new RuntimeIntakeAuthorization("default","ingestion"));
    var command=retirement("registry");
    var http=MockMvcBuilders.standaloneSetup(service).build();
    String capability="udp.candidate.write";
    var actor=PrincipalContext.ActorType.SERVICE;
    var principal=new TrustedPrincipal(new PrincipalContext("ingestion","default",actor,"ingestion",
        "fixture-authentication","fixture-issuer","fixture-audience",Set.of(capability)));
    var now=Instant.now();
    var policy=new LocalAuthorization(Clock.systemUTC(),Duration.ofMinutes(5));
    TestAuthorization.install(policy,new PolicyBundle("retirement-test",1,now,
        List.of(new CapabilityDescriptor(capability,"EXECUTE",capability,Set.of(actor))),
        List.of(new Grant("ingestion-retirement",capability,"default","ingestion",null,null,
            now.minusSeconds(60),now.plusSeconds(300)))));
    var request=post("/api/internal/v1/handoffs/property-retirements")
        .contentType(MediaType.APPLICATION_JSON).content(json.writeValueAsBytes(command)).principal(principal)
        .with(servletRequest -> {
          servletRequest.getServletContext().setAttribute(ServletAuthorization.RUNTIME,policy);
          return servletRequest;
        });

    http.perform(request).andExpect(status().isOk())
        .andExpect(jsonPath("$.processedObjects").value(1)).andExpect(jsonPath("$.done").value(true));
    assertThat(serving.current(id,reader)).containsEntry("status","ACTIVE")
        .containsEntry("properties",Map.of("name","registry-1"));
    assertThat(serving.history(id,20,null,null,reader).items()).anyMatch(
        row->Map.of("name","registry-1","surface",1).equals(row.get("properties")));
    var revision=currentRevision(id);
    http.perform(request).andExpect(status().isOk())
        .andExpect(jsonPath("$.processedObjects").value(0)).andExpect(jsonPath("$.done").value(true));
    assertThat(currentRevision(id)).isEqualTo(revision);
    assertThat(db.sql("select publication_ref from ouf_udp.api_retired_property_contribution").query(String.class).single())
        .isEqualTo(command.publicationRef());
    assertThat(db.sql("select count(*) from ouf_udp.api_handoff_outcome").query(Long.class).single()).isEqualTo(1);
  }

  @Test void approvedBatchKeepsThePropertySupportedByAnotherSource(){
    UUID id=event("registry",1,false,"APPLIED");
    assertThat(event("survey",2,false,"APPLIED")).isEqualTo(id);
    var service=retirements("registry",true);
    assertThat(service.retire(retirement("registry"),null).getBody()).isEqualTo(new ApiPropertyRetirement.Result(1,true));
    assertThat(serving.current(id,reader)).containsEntry("properties",Map.of("name","registry-1","surface",2));
    assertThat(db.sql("select source_id from ouf_udp.current_property_contribution where property_iri='surface'")
        .query(String.class).single()).isEqualTo("survey");
  }

  @Test void retiringAMappedGeometryReprojectsSpatialSupportWithoutAResend(){
    var base=config.resolveForSource("bundle://road/2","ROAD","registry");
    var geometry=new UdpPorts.PropertyRule("geometry","geometry","json","OPEN",List.of("registry","survey"));
    var previous=new PublishedRuntimeConfiguration.Profiles(Map.of("activatedAt","2026-10-01T00:00:00Z"),
        base.resolution(),new UdpPorts.MaterializationProfile("policy://geometry-test",List.of(geometry)),
        new UdpPorts.SpatialProfile("policy://geometry-test",
            new UdpPorts.GeometryRule("geometry","EPSG:4326",4326,"test","OPEN"),List.of()));
    when(config.resolveForSource(eq("bundle://road/3"),eq("ROAD"),anyString())).thenReturn(previous);
    spatialEvent("registry",1,12);
    spatialEvent("survey",1,14);
    String current="select ST_X(g.geometry) from ouf_udp.urban_geometry_current c join ouf_udp.urban_geometry g using(geometry_revision_id)";
    assertThat(db.sql(current).query(Double.class).single()).isEqualTo(12d);

    var service=retirements("registry",false);
    when(config.resolveActiveForSource("bundle://road/2","ROAD","registry")).thenReturn(
        new PublishedRuntimeConfiguration.Profiles(Map.of("retiredPropertyMappings",List.of("geometry"),
            "activatedAt","2026-10-02T00:00:00Z"),base.resolution(),base.materialization(),null));
    var command=new ApiPropertyRetirement.Command("registry","ROAD","bundle://road/2","geometry");
    assertThat(service.retire(command,null).getBody()).isEqualTo(new ApiPropertyRetirement.Result(1,true));
    assertThat(db.sql(current).query(Double.class).single()).isEqualTo(14d);
    spatialEvent("registry",2,15);
    assertThat(db.sql(current).query(Double.class).single()).isEqualTo(14d);
    assertThat(db.sql("select count(*) from ouf_udp.urban_geometry").query(Long.class).single()).isEqualTo(2);
  }

  @Test void delayedOriginalPublicationCannotRestoreARetiredProperty(){
    UUID id=event("registry",1,false,"APPLIED");
    retirements("registry",true).retire(retirement("registry"),null);
    assertThat(event("registry",2,false,"APPLIED")).isEqualTo(id);
    assertThat(serving.current(id,reader)).containsEntry("properties",Map.of("name","registry-2"));
    assertThat(db.sql("select count(*) from ouf_udp.api_retired_property_contribution").query(Long.class).single()).isEqualTo(2);
  }

  @Test void aLaterApprovedPublicationCanReintroduceTheProperty(){
    UUID id=event("registry",1,false,"APPLIED");
    var service=retirements("registry",true);
    service.retire(retirement("registry"),null);
    var original=config.resolveForSource("bundle://road/1","ROAD","registry");
    when(config.resolveForSource("bundle://road/3","ROAD","registry")).thenReturn(new PublishedRuntimeConfiguration.Profiles(
        Map.of("activatedAt","2026-10-03T00:00:00Z"),original.resolution(),original.materialization(),null));
    assertThat(apply(envelope("registry","EVENT",3,null,false,"v3","c",3,3),"APPLIED")).isEqualTo(id);
    assertThat(service.retire(retirement("registry"),null).getBody()).isEqualTo(new ApiPropertyRetirement.Result(0,true));
    assertThat(serving.current(id,reader)).containsEntry("properties",Map.of("name","registry-3","surface",3));
  }

  @Test void predecessorContributionsWithNoPublicationTimestampRemainEligible(){
    UUID id=event("registry",1,false,"APPLIED");
    db.sql("update ouf_udp.api_property_profile set publication_activated_at=null").update();
    assertThat(retirements("registry",true).retire(retirement("registry"),null).getBody())
        .isEqualTo(new ApiPropertyRetirement.Result(1,true));
    assertThat(serving.current(id,reader)).containsEntry("properties",Map.of("name","registry-1"));
  }

  @Test void missingRetirementAuthorityDoesNotChangePublishedSupport(){
    UUID id=event("registry",1,false,"APPLIED");
    var service=retirements("registry",false);
    assertThatThrownBy(()->service.retire(retirement("registry"),null)).hasMessageContaining("UDP_PROPERTY_RETIREMENT_UNVERIFIED");
    assertThat(serving.current(id,reader)).containsEntry("properties",Map.of("name","registry-1","surface",1));
    assertThat(db.sql("select count(*) from ouf_udp.api_property_retirement").query(Long.class).single()).isZero();
  }

  @Test void rowProvenanceUsesThePinnedMappingAndUpdatesOnceOnACorrection() throws IOException {
    useApprovedOnboardingBundles(1,3);
    var original=provenanceEvent(1,"a",1,"cap","edition-1");
    UUID id=apply(original,"APPLIED");
    UUID initialRevision=currentRevision(id);
    var corrected=provenanceEvent(2,"b",3,"cap","edition-2");
    assertThat(apply(corrected,"APPLIED")).isEqualTo(id);
    assertThat(serving.current(id,reader)).containsEntry("properties",Map.of("name","unchanged","surface",1));
    assertThat(currentRevision(id)).isNotEqualTo(initialRevision);
    var citations=db.sql("""
        select c.provenance_json #>> '{propertyProvenance,sourceUrl,sourceField}',
          c.provenance_json #>> '{contractRefs,bundleRef}'
        from ouf_udp.property_value v join ouf_udp.property_contribution_record c using(contribution_id)
        join ouf_udp.object_revision r using(revision_id)
        where r.urban_object_id=:u and v.property_iri='name' order by r.revision_no
        """).param("u",id).query((rs,n)->List.of(rs.getString(1),rs.getString(2))).list();
    assertThat(citations).containsExactly(List.of("cap",provenancePublications.get(1).ref()),
        List.of("cap",provenancePublications.get(3).ref()));
    assertThat(intake.accept(original).duplicate()).isTrue();
    assertThat(intake.accept(corrected).duplicate()).isTrue();
    assertThat(db.sql("select count(*) from ouf_udp.object_revision where urban_object_id=:u")
        .param("u",id).query(Long.class).single()).isEqualTo(2);
  }

  @Test void fileRecalculationPreservesTheWinningApiProvenanceAndRevision() throws IOException {
    var configuration=useApprovedOnboardingBundles(1);
    UUID id=apply(provenanceEvent(1,"a",1,"cap","edition-1"),"APPLIED");
    UUID revision=currentRevision(id);
    String digest=winningNameProvenanceHash(id);
    assertThat(digest).startsWith("sha256:");

    var file=CanonicalMaterializerRuntimeTest.handoff("file-provenance","registry","file-record","R","file name",2);
    HandoffIntakeService.object(file,"sourceIdentity").put("typeCode","FILE");
    String handoffId=(String)file.get("handoffId");
    var profiles=configuration.resolveForSource(provenancePublications.get(1).ref(),"COLLECTION","s");
    assertThat(intake.accept(file).durable()).isTrue();
    assertThat(resolver.resolve(handoffId,file,profiles.resolution()).targetUrbanObjectId()).isEqualTo(id);
    var result=canonical.materialize(handoffId,id,file,profiles.materialization());

    assertThat(result).isEqualTo(new CanonicalMaterializer.Result(revision,false,false));
    assertThat(db.sql("select count(*) from ouf_udp.property_contribution_record where handoff_id=:h")
        .param("h",handoffId).query(Long.class).single()).isEqualTo(2);
    assertThat(currentRevision(id)).isEqualTo(revision);
    assertThat(winningNameProvenanceHash(id)).isEqualTo(digest);
    assertThat(db.sql("select count(*) from ouf_udp.object_revision where urban_object_id=:u")
        .param("u",id).query(Long.class).single()).isEqualTo(1);
  }

  private String winningNameProvenanceHash(UUID object){
    return db.sql("""
        select authority_state #>> '{name,rowProvenanceHash}'
        from ouf_udp.urban_object_current_state where urban_object_id=:u
        """).param("u",object).query(String.class).single();
  }

  @Test void propertyLineageShowsRowProvenanceToAnAuthorizedReader() throws IOException {
    String sourceField="cap";
    useApprovedOnboardingBundles(1);
    UUID id=apply(provenanceEvent(1,"a",1,sourceField,"edition-1"),"APPLIED");
    var lineageGrants=Set.of("lineage.property.read","lineage.source.read");
    var sourceReader=new ServingAuthorizationContext("HUMAN","reader","default",
        lineageGrants,Set.of("OPEN","SENSITIVE"),"authz://test","read");
    var openOnlyReader=new ServingAuthorizationContext("HUMAN","reader","default",
        lineageGrants,Set.of("OPEN"),"authz://test","read");
    var propertyReader=new ServingAuthorizationContext("HUMAN","reader","default",
        Set.of("lineage.property.read"),Set.of("OPEN","SENSITIVE"),"authz://test","read");

    assertThat(serving.lineage(id,"name",sourceReader)).singleElement().satisfies(item ->
        assertThat(item).containsEntry(RowPropertyProvenance.KEY,Map.of("sourceUrl",Map.of("value","https://publication.invalid/edition-1","sourceField",sourceField,"scope","ROW"))));
    assertThat(serving.lineage(id,"name",openOnlyReader)).singleElement().satisfies(item ->
        assertThat(item).doesNotContainKey(RowPropertyProvenance.KEY));
    assertThat(serving.lineage(id,"name",propertyReader)).singleElement().satisfies(item ->
        assertThat(item).doesNotContainKey(RowPropertyProvenance.KEY));
  }

  @Test void rowProvenanceFromADifferentMappingIsQuarantinedBeforeCanonicalWrites() throws IOException {
    useApprovedOnboardingBundles(1);
    var row=provenanceEvent(1,"a",1,"citation_from_other_mapping","edition-1");
    intake.accept(row);
    attachRawEvidence((String)row.get("handoffId"));
    loop.tick();
    assertThat(receipt(row)).containsEntry("failure_code","UDP_PROPERTY_PROVENANCE_UNVERIFIED").doesNotContainKey("outcome");
    assertThat(db.sql("select count(*) from ouf_udp.property_contribution").query(Long.class).single()).isZero();
  }

  @Test void changedRowProvenanceAtTheSameSourceRevisionIsAConflict() throws IOException {
    useApprovedOnboardingBundles(1);
    UUID id=apply(provenanceEvent(1,"a",1,"cap","edition-1"),"APPLIED");
    UUID revision=currentRevision(id);
    apply(provenanceEvent(1,"b",1,"cap","different-edition"),"CONFLICT");
    assertThat(currentRevision(id)).isEqualTo(revision);
  }

  private Map<String,Object> provenanceEvent(int revision,String digest,int version,String field,String edition){
    var row=envelope("s","EVENT",revision,null,false,"v1",digest,revision,version);
    HandoffIntakeService.object(row,"sourceIdentity").put("typeCode","COLLECTION");
    row.put("contractRefs",provenancePublications.get(version).contractRefs());
    row.put("canonicalPayload",Map.of("code","R","name","unchanged","surface",1));
    row.put(RowPropertyProvenance.KEY,Map.of("version",1,"row",
        Map.of("sourceUrl",Map.of("sourceField",field,"value","https://publication.invalid/"+edition))));
    return row;
  }

  private PublishedRuntimeConfiguration useApprovedOnboardingBundles(int... versions) throws IOException {
    var bodies=new HashMap<String,byte[]>();
    for (int version : versions) {
      var publication=OnboardingV4ProvenanceFixture.publication(json,version);
      provenancePublications.put(version,publication);
      bodies.put("/api/onboarding/v1/runtime/publications/resolve?bundleRef="
          +URLEncoder.encode(publication.ref(),StandardCharsets.UTF_8),publication.body());
    }
    var settings=new ReferenceBatchSettings(262144,1000,2049,3145728,3,1,1);
    var configuration=new PublishedRuntimeConfiguration(json,"http://gateway.invalid","unused","default",settings){
      @Override HttpResponse<byte[]> exchange(String path,byte[] requestBody){
        assertThat(requestBody).isNull();
        assertThat(bodies).containsKey(path);
        @SuppressWarnings("unchecked")
        HttpResponse<byte[]> response=mock(HttpResponse.class);
        when(response.body()).thenReturn(bodies.get(path));
        return response;
      }
    };
    useLoop(configuration);
    return configuration;
  }

  private UUID currentRevision(UUID object){
    return db.sql("select current_revision_id from ouf_udp.urban_object where urban_object_id=:u")
        .param("u",object).query(UUID.class).single();
  }

  private static ApiPropertyRetirement.Command retirement(String source){
    return new ApiPropertyRetirement.Command(source,"ROAD","bundle://road/2","surface");
  }

  private ApiPropertyRetirement retirements(String source,boolean approved){
    var authorization=mock(RuntimeIntakeAuthorization.class);
    when(authorization.requireOutcomes(null,source,null)).thenReturn("default");
    return retirements(source,approved,authorization);
  }

  private ApiPropertyRetirement retirements(String source,boolean approved,RuntimeIntakeAuthorization authorization){
    var profile=config.resolveForSource("bundle://road/2","ROAD",source);
    Map<String,Object> bundle=approved?Map.of("retiredPropertyMappings",List.of("surface"),
        "activatedAt","2026-10-02T00:00:00Z"):Map.of();
    when(config.resolveActiveForSource("bundle://road/2","ROAD",source)).thenReturn(
        new PublishedRuntimeConfiguration.Profiles(bundle,profile.resolution(),profile.materialization(),null));
    return new ApiPropertyRetirement(db,json,tx,config,canonical,spatial,authorization,identityScope,backfill);
  }

  /** The candidate predicate of the V39 claim of the supported predecessor (256a0ef), verbatim. */
  private static final String V39_CLAIM="with candidate as (select job_id from ouf_udp.materialization_job where state='READY' or (state='RUNNING' and lease_until<transaction_timestamp()) or (state='PAUSED' and next_integrity_check_at<=transaction_timestamp()) order by created_at for update skip locked limit 1) update ouf_udp.materialization_job j set state='RUNNING',state_version=state_version+1,claimed_by='v39',lease_until=transaction_timestamp()+interval '2 minutes',attempts=attempts+1,updated_at=transaction_timestamp() from candidate c where j.job_id=c.job_id returning j.handoff_id";
  @Test void d080PredecessorWorkersNeverClaimApiJobs(){
    var row=envelope("registry","EVENT",1,null,false,"v1","a",1,1);
    String id=(String)row.get("handoffId");
    intake.accept(row);
    String job="select state||':'||(next_integrity_check_at is null)||':'||(api_dispatch_at is null)||':'||(api_governed_dispatch_at is null)||':'||(api_delta_dispatch_at is not null)||':'||api_semantics from ouf_udp.materialization_job where handoff_id=:h";
    assertThat(db.sql(job).param("h",id).query(String.class).single()).isEqualTo("PAUSED:true:true:true:true:true");
    assertThat(db.sql(V39_CLAIM).query(String.class).list()).isEmpty();
    String v42ApiClaim="select handoff_id from ouf_udp.materialization_job where api_semantics and state in ('PAUSED','RUNNING') and api_dispatch_at<=transaction_timestamp()";
    assertThat(db.sql(v42ApiClaim).query(String.class).list()).isEmpty();
    assertThat(db.sql(v42ApiClaim.replace("api_dispatch_at","api_governed_dispatch_at"))
        .query(String.class).list()).isEmpty();
    assertThat(jobs.claim("legacy",java.time.Duration.ofMinutes(2))).isEmpty(); // candidate ResolutionWorker
    var claim=jobs.claimPublished("candidate",java.time.Duration.ofMinutes(2)).orElseThrow();
    assertThat(claim.handoffId()).isEqualTo(id);
    // A RUNNING API job keeps an infinite V39 lease; V45 owns the actual lease.
    assertThat(db.sql("select lease_until='infinity'::timestamptz from ouf_udp.materialization_job where handoff_id=:h").param("h",id).query(Boolean.class).single()).isTrue();
    db.sql("update ouf_udp.materialization_job set api_dispatch_at=transaction_timestamp()-interval '1 second' where handoff_id=:h").param("h",id).update();
    assertThat(db.sql(V39_CLAIM).query(String.class).list()).isEmpty();
    assertThat(db.sql(v42ApiClaim).query(String.class).list()).isEmpty();
    assertThat(db.sql(v42ApiClaim.replace("api_dispatch_at","api_governed_dispatch_at"))
        .query(String.class).list()).isEmpty();
    assertThat(jobs.claimPublished("candidate-2",java.time.Duration.ofMinutes(2)).orElseThrow().handoffId()).isEqualTo(id);
    // File handoffs keep the V39 semantics.
    var file=CanonicalMaterializerRuntimeTest.handoff("file-1","registry","file-object","F","file",1);
    intake.accept(file);
    assertThat(db.sql(V39_CLAIM).query(String.class).list()).containsExactly("file-1");
  }
  @Test void d080ApiHandoffAdmittedByThePredecessorIsAdoptedByTheCandidate(){
    var row=envelope("registry","EVENT",1,null,false,"v1","a",1,1);
    String id=(String)row.get("handoffId");
    intake.accept(row);
    // V39 intake does not know api_tenant_id; the V42 trigger still fences the job.
    db.sql("update ouf_udp.materialization_job set api_tenant_id=null where handoff_id=:h").param("h",id).update();
    assertThat(intake.handoff(id)).doesNotContainKey("outcome");
    assertThat(intake.accept(row).duplicate()).isTrue();
    loop.tick();
    assertThat(intake.handoff(id)).containsEntry("outcome","APPLIED");
    assertThat(db.sql("select api_tenant_id from ouf_udp.materialization_job where handoff_id=:h").param("h",id).query(String.class).single()).isEqualTo("default");
  }
  @Test void d080PredecessorEnvelopeIsRevalidatedBeforePublicationReads(){
    var invalid=envelope("registry","EVENT",1,null,true,"v1","a",1,1);
    intake.accept(invalid);
    db.sql("""
        update ouf_udp.handoff_intake set payload_json=payload_json || '{"canonicalPayload":{}}'::jsonb
          where handoff_id=:h
        """).param("h",invalid.get("handoffId")).update();
    loop.tick();
    verifyNoInteractions(gate);
    assertThat(receipt(invalid)).containsEntry("state","QUARANTINED")
        .containsEntry("failure_code","UDP_CONTRACT_INVALID").doesNotContainKey("outcome");
    assertThat(db.sql("select count(*) from ouf_udp.api_source_object").query(Integer.class).single()).isZero();
  }

  @Test void outcomePagesAreOrderedIdempotentAndScoped(){
    for(int rev=1;rev<=3;rev++)event("registry",rev,false,"APPLIED");
    var first=intake.outcomes("default","registry","run-1",0,2);
    assertThat(first).containsEntry("schema","ouf.udp-handoff-outcomes.v1").containsEntry("hasMore",true);
    @SuppressWarnings("unchecked") var items=(List<Map<String,Object>>)first.get("items");
    assertThat(items).extracting(i->i.get("sourceRevision")).containsExactly("1","2");
    var next=intake.outcomes("default","registry","run-1",((Number)first.get("nextAfter")).longValue(),2);
    assertThat(next).containsEntry("hasMore",false);
    assertThat((List<?>)next.get("items")).hasSize(1);
    assertThat(intake.outcomes("default","registry","run-1",0,2)).isEqualTo(first);
    assertThat((List<?>)intake.outcomes("default","survey","run-1",0,10).get("items")).isEmpty();
    assertThat((List<?>)intake.outcomes("default","registry","run-2",0,10).get("items")).isEmpty();
  }

  @Test void governedIdentityCoverageFollowsRetirementAndReactivation(){
    db.sql("truncate table ouf_udp.identity_lookup_token,ouf_udp.identity_lookup_shape,ouf_udp.identity_lookup_shape_catalog,ouf_udp.identity_lookup_coverage").update();
    var policy=new GovernedIdentityEngine.Policy("policy://identity/api","1","default","ouf:Road","registry",1,true,
        List.of(new GovernedIdentityEngine.Signal("ouf:name","ouf:name@semantic://publication/1",
            GovernedIdentityEngine.ComparatorKind.TEXT_V1,false,false,"assertion://name/1")),
        List.of(new GovernedIdentityEngine.SufficientRule("name",Set.of("ouf:name"),"assertion://rule/1")));
    assertThat(backfill.rebuild(policy).indexedObjects()).isZero();
    var mapping=new UdpPorts.MaterializationProfile("policy://authority/api",
        List.of(new UdpPorts.PropertyRule("name","ouf:name","string","OPEN",List.of("registry"))));
    when(config.resolveForSource(eq("bundle://road/9"),eq("ROAD"),anyString()))
        .thenReturn(new PublishedRuntimeConfiguration.Profiles(Map.of(),null,mapping,null,null,policy));
    loop=new PublishedResolutionLoop(jobs,config,gate,resolver,canonical,spatial,db,tx,relationships,governed,backfill);
    org.springframework.test.util.ReflectionTestUtils.setField(loop,"tenant","default");
    String indexed="select indexed_objects::text||':'||complete from ouf_udp.identity_lookup_coverage where policy_ref='policy://identity/api'";
    UUID id=apply(envelope("registry","EVENT",1,null,false,"v1","a",1,9),"APPLIED");
    assertThat(db.sql(indexed).query(String.class).single()).isEqualTo("1:true");
    apply(envelope("registry","EVENT",2,null,true,"v1","b",2,9),"RETIRED");
    assertThat(db.sql(indexed).query(String.class).single()).isEqualTo("0:true");
    assertThat(db.sql("select count(*) from ouf_udp.identity_lookup_shape where urban_object_id=:u").param("u",id).query(Integer.class).single()).isZero();
    assertThat(apply(envelope("registry","EVENT",3,null,false,"v1","c",3,9),"REACTIVATED")).isEqualTo(id);
    assertThat(db.sql(indexed).query(String.class).single()).isEqualTo("1:true");
    assertThat(serving.current(id,reader)).containsEntry("status","ACTIVE");
  }

  @Test void anotherSourceEpochIsQuarantinedWithoutEffects(){
    UUID id=event("registry",1,false,"APPLIED");
    var row=envelope("registry","EVENT",2,null,false,"v1","b",2,1);
    @SuppressWarnings("unchecked") var obs=(Map<String,Object>)row.get("apiObservation");
    obs.put("epoch","second");
    String handoff=(String)row.get("handoffId");
    intake.accept(row);loop.tick();
    assertThat(db.sql("""
        select state,safe_failure_code
          from ouf_udp.materialization_job where handoff_id=:h
        """).param("h",handoff).query().singleRow())
        .containsEntry("state","QUARANTINED")
        .containsEntry("safe_failure_code","UDP_SOURCE_EPOCH_CHANGED");
    assertThat(intake.handoff(handoff)).containsEntry("state","QUARANTINED")
        .containsEntry("failure_code","UDP_SOURCE_EPOCH_CHANGED").doesNotContainKey("outcome");
    assertThat(db.sql("select last_revision from ouf_udp.api_source_object").query(Long.class).single()).isOne();
    assertThat(serving.current(id,reader).get("properties")).isEqualTo(Map.of("name","registry-1","surface",1));
  }
}
