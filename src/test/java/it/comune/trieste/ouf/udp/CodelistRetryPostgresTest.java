package it.comune.trieste.ouf.udp;

import java.time.*;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static it.comune.trieste.ouf.udp.CodelistRetry.State.*;
import it.comune.trieste.ouf.udp.CodelistRetry.Cause;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.TENANT;

@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
@org.springframework.test.context.TestPropertySource(properties="ouf.udp.property-provenance.enabled=true")
@Transactional
class CodelistRetryPostgresTest extends LotPostgresContext {
  @Autowired JdbcClient db;
  @Autowired HandoffIntakeService intake;

  final Cause index=new Cause(hash("index-A"),"READ_ARTIFACT");

  private String profile(){
    String ref=UUID.randomUUID().toString();
    profile(ref,false);
    return ref;
  }

  private void profile(String ref,boolean api){
    String tenant=api?TENANT:ref;
    var b=JSON.createObjectNode().put("contract","ouf.mapping-bundle.v1").put("bundleHash",hash(ref));
    var scope=b.putObject("scope").put("tenant",tenant).put("sourceId",ref).put("bundleRef",ref);
    b.putObject("model").put("contract","ouf.row-model.v2");
    if(api){
      scope.put("typeCode","ROAD");
      b.putObject("source").put("mode","SCHEMA");
      b.put("changeRepresentationProfile","FULL_SNAPSHOT");
      b.putArray("include").addObject().put("field","/category").putObject("codelist")
          .put("contract","ouf.codelist.rule.v1").putObject("rule").put("node","record").put("propertyIri","category");
    }else b.putObject("source").put("mode","CSV").putObject("unitProfileRef").put("unitRef","table:0");
    db.sql("""
        insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
        values(:r,:tenant,:r,cast(:b as jsonb),'ouf.lot-outcome.v1')
        """).param("r",ref).param("tenant",tenant).param("b",b.toString()).update();
  }

  private UUID lastAttempt(CodelistRecoveryStore store,String ref){
    var id=store.create("LOT",ref,hash(ref));
    db.sql("update ouf_udp.codelist_recovery_operation set attempts=127 where id=:id").param("id",id).update();
    db.sql("update ouf_udp.codelist_recovery_session set attempts=127 where operation_id=:id").param("id",id).update();
    return id;
  }

  @Autowired ResolutionRepository jobs;
  @Autowired org.springframework.transaction.support.TransactionTemplate tx;

  private void age(UUID id){
    db.sql("update ouf_udp.codelist_recovery_session set started=clock_timestamp()-interval '48 hours' where operation_id=:id")
        .param("id",id).update();
  }

  private void due(UUID id){
    db.sql("""
        update ouf_udp.codelist_recovery_operation set due=clock_timestamp()-interval '1 second',
          lease_until=clock_timestamp()-interval '1 second' where id=:id
        """).param("id",id).update();
  }

  private void advanceSlot(UUID id){
    due(id);
    db.sql("update ouf_udp.codelist_probe set due=clock_timestamp()-interval '1 second' where owner_id=:id")
        .param("id",id).update();
  }

  private static Map<String,Object> observation(String ref,boolean row){
    var payload=CanonicalMaterializerRuntimeTest.handoff(ref,ref,"record","R","road",1);
    HandoffIntakeService.object(payload,"sourceIdentity").put("sourceRevision","1");
    var refs=new LinkedHashMap<>(HandoffIntakeService.object(payload,"contractRefs"));
    refs.put("bundleRef",ref);
    payload.put("contractRefs",refs);
    payload.put("apiObservation",LotIntake.map(read("""
        {"schema":"ouf.api-observation.v1","kind":"EVENT","epoch":"first","renderedSchemaVersion":"v1",
         "itemSha256":"%s","generation":null,"snapshotAt":null}
        """.formatted(hash(ref)))));
    if(row)payload.put("propertyProvenance",Map.of("version",1,"row",
        RowPropertyProvenanceTest.row(RowPropertyProvenanceTest.URL,RowPropertyProvenanceTest.DAY)));
    return payload;
  }

  @Test void existingProfileRequiresLotEvenForAnObservationWithoutCodeResolutions(){
    String ref=UUID.randomUUID().toString();
    profile(ref,true);
    var failure=assertThrows(org.springframework.dao.DataAccessException.class,
        ()->intake.accept(observation(ref,false)));
    assertTrue(failure.getMostSpecificCause().getMessage().contains("UDP_LOT_ROUTE_REQUIRED"));
  }

  private String admit(boolean row){
    String ref=UUID.randomUUID().toString();
    assertTrue(intake.accept(observation(ref,row)).durable());
    // claimPublished takes the oldest eligible job across the shared test database.
    // Order only our fixture, leaving the dispatch clocks and other jobs alone.
    assertEquals(1,db.sql("""
        update ouf_udp.materialization_job
        set created_at=(select min(created_at)-interval '1 second' from ouf_udp.materialization_job)
        where handoff_id=:h
        """).param("h",ref).update());
    return ref;
  }

  private ResolutionRepository.Claim take(String ref,String worker){
    var claim=jobs.claimPublished(worker,Duration.ofMinutes(2)).orElseThrow();
    assertEquals(ref,claim.handoffId());
    jobs.validateStoredApiHandoff(claim);
    assertEquals(ref,HandoffIntakeService.object(claim.payload(),"contractRefs").get("bundleRef"));
    assertFalse(claim.payload().containsKey("codeResolutions"));
    return claim;
  }

  // V75 forbids flat admission once the profile exists. An API job already
  // queued without codeResolutions discovers the rule at dispatch (forClaim).
  private ResolutionRepository.Claim deltaClaim(boolean row){
    var ref=admit(row);
    profile(ref,true);
    var claim=take(ref,"worker");
    assertEquals(row,claim.payload().containsKey("propertyProvenance"));
    return claim;
  }

  private ResolutionRepository.Claim resume(ResolutionRepository.Claim first){
    assertEquals(1,db.sql("""
        update ouf_udp.materialization_job set next_integrity_check_at=transaction_timestamp()-interval '1 minute'
        where job_id=:j and state='PAUSED' and api_delta_dispatch_at>transaction_timestamp()
        """).param("j",first.jobId()).update());
    var next=take(first.handoffId(),"restart");
    assertEquals(first.jobId(),next.jobId());
    assertEquals(first.payload(),next.payload());
    assertTrue(next.stateVersion()>first.stateVersion());
    return next;
  }

  @Test void mainPublicationQueriesCanDeferResumeAndCloseWithLotSchema(){
    var first=take(admit(false),"worker");
    assertNull(new CodelistJobRecovery(db,tx,jobs,null,null,null).forClaim(first,TENANT));
    // PublicationDependencyRecovery is unchanged from main (6e1108c).
    var main=new PublicationDependencyRecovery(db,128,86400000);
    assertTrue(main.beforeAttempt(first));
    main.defer(first,PublicationAccessFailure.network());
    var next=resume(first);
    assertTrue(main.beforeAttempt(next));
    assertTrue(main.recovered(next));
    assertEquals(2,db.sql("select dependency_cumulative_attempts from ouf_udp.materialization_job where job_id=:j")
        .param("j",first.jobId()).query(Integer.class).single());
  }

  @Test void malformed503PausesAndResumesTheSameDelta(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
    var first=deltaClaim(false);
    var catalog=mock(HistoricalContractCatalog.class);
    when(catalog.resolve(anyMap())).thenReturn(new HistoricalContractCatalog.Resolution(
        java.util.List.of(),java.util.List.of(),hash("baseline")));
    var owner=PublicationWaitTest.gateway(dir,503,"bad",null);
    var work=new CodelistJobRecovery(db,tx,jobs,catalog,owner,null).forClaim(first,TENANT);
    assertTrue(work.begin());
    work.fail(assertThrows(PublicationAccessFailure.class,()->owner.exchange(PublicationWaitTest.PATH,null)));
    var id=db.sql("""
        select r.id from ouf_udp.codelist_recovery_operation r join ouf_udp.materialization_job j using(handoff_id)
        where j.job_id=:j and j.state='PAUSED' and r.state='READY' and r.due>clock_timestamp()
        """).param("j",first.jobId()).query(UUID.class).single();
    due(id);
    var next=resume(first);
    var resumed=new CodelistJobRecovery(db,tx,jobs,catalog,owner,null).forClaim(next,TENANT);
    assertTrue(resumed.begin());
    assertEquals(200,owner.exchange(PublicationWaitTest.PATH,null).statusCode());
    resumed.complete();
    jobs.complete(next);
    assertEquals("SUCCEEDED",db.sql("select state from ouf_udp.materialization_job where job_id=:j")
        .param("j",first.jobId()).query(String.class).single());
    assertEquals("VERIFIED",db.sql("select state from ouf_udp.codelist_recovery_operation where id=:id")
        .param("id",id).query(String.class).single());
  }

  @Test void deltaWaitsOnTheFileAndSkipsTheCatalogOnProbe(){
    var claim=deltaClaim(false);
    var ref=claim.handoffId();
    var catalog=mock(HistoricalContractCatalog.class);
    var owner=mock(PublishedRuntimeConfiguration.class);
    var delta=mock(CodelistDelta.class);
    when(owner.routeId(ref)).thenReturn(hash(ref));
    var recovery=new CodelistJobRecovery(db,tx,jobs,catalog,owner,delta);
    var store=new CodelistRecoveryStore(db);
    var id=store.create("DELTA",ref,hash(ref));
    db.sql("update ouf_udp.codelist_recovery_operation set handoff_id=:h where id=:id")
        .param("id",id).param("h",ref).update();
    age(id);
    store.reserve(id,index);
    due(id);
    assertFalse(recovery.forClaim(claim,TENANT).begin());
    verify(delta).probeArtifact(index.dependency());
    verifyNoInteractions(catalog);
    assertEquals(2,store.lock(id,index).retry().number());
    assertEquals("PAUSED",db.sql("select state from ouf_udp.materialization_job where job_id=:j")
        .param("j",claim.jobId()).query(String.class).single());
  }

  @Test void jobPausedByTheFormerLimitRestartsWithoutReadingAnything(){
    var claim=deltaClaim(false);
    var ref=claim.handoffId();
    var catalog=mock(HistoricalContractCatalog.class);
    var owner=mock(PublishedRuntimeConfiguration.class);
    var delta=mock(CodelistDelta.class);
    when(owner.routeId(ref)).thenReturn(hash(ref));
    var recovery=new CodelistJobRecovery(db,tx,jobs,catalog,owner,delta);
    var store=new CodelistRecoveryStore(db);
    var id=store.create("DELTA",ref,hash(ref));
    db.sql("update ouf_udp.codelist_recovery_operation set handoff_id=:h where id=:id")
        .param("id",id).param("h",ref).update();
    age(id);
    var capacity=new Cause(hash(ref),"CHECK_CAPACITY");
    store.reserve(id,capacity);
    due(id);
    assertFalse(recovery.forClaim(claim,TENANT).begin());
    verifyNoInteractions(delta);
    assertEquals(READY,store.lock(id,capacity).retry().state());
    assertEquals(2,store.lock(id,capacity).retry().number());
  }

  @Test void restartCrashWrongResponseAndHistory(){
    var first=new CodelistRecoveryStore(db);
    var id=lastAttempt(first,profile());
    var lost=first.reserve(id,index);
    assertEquals(128,lost.retry().attempts());
    var worker=new CodelistRecoveryStore(db);
    due(id);
    var paused=worker.reserve(id,index);
    assertEquals(PROBE,paused.retry().state());
    assertNull(worker.finish(lost,index,PublicationAccessFailure.network()));
    assertNull(worker.reserve(id,index));
    due(id);
    var sent=worker.reserve(id,index);
    assertTrue(worker.dispatchProbe(sent));
    var wrong=worker.finish(sent,new Cause(hash("index-B"),"READ_ARTIFACT"),null);
    assertEquals(PROBE,wrong.retry().state());
    advanceSlot(id);
    var retry=worker.reserve(id,index);
    assertTrue(worker.dispatchProbe(retry));
    var negative=worker.finish(retry,index,PublicationAccessFailure.network());
    assertEquals(PROBE,negative.retry().state());
    advanceSlot(id);
    var crashed=worker.reserve(id,index);
    assertNull(first.reserve(id,index));
    advanceSlot(id);
    var fresh=first.reserve(id,index);
    assertTrue(first.dispatchProbe(fresh));
    assertFalse(worker.dispatchProbe(crashed));
    assertNull(worker.finish(crashed,index,null));
    var opened=first.finish(fresh,index,null);
    assertEquals(READY,opened.retry().state());
    assertEquals(2,opened.retry().number());
    assertEquals(128,opened.retry().total());
    assertEquals(4,opened.retry().probes());
    assertEquals("OPEN",db.sql("select status from ouf_udp.codelist_incident where incident_key=:key")
        .param("key",paused.incident()).query(String.class).single());
    assertEquals(129,worker.reserve(id,index).retry().total());
    assertEquals(java.util.List.of("128:4:true","1:0:false"),db.sql("""
        select attempts||':'||probes||':'||(exhausted_at is not null)::text
        from ouf_udp.codelist_recovery_session where operation_id=:id order by number
        """).param("id",id).query(String.class).list());
  }

  @Test void oneProbePerCauseAndIndependentLot(){
    var store=new CodelistRecoveryStore(db);
    var ref=profile();
    var a=lastAttempt(store,ref);
    var b=store.create("DELTA",ref,hash(ref+"delta"));
    var independent=store.create("LOT",profile(),hash(ref+"other"));
    age(a);
    age(b);
    var paused=store.reserve(a,index);
    var also=store.reserve(b,index);
    assertEquals(paused.incident(),also.incident());
    due(a);
    due(b);
    var sent=store.reserve(a,index);
    assertTrue(sent.probe());
    assertFalse(store.reserve(b,index).dispatch());
    assertEquals(RUNNING,store.reserve(independent,index).retry().state());
    assertTrue(store.dispatchProbe(sent));
    store.finish(sent,index,null);
    due(b);
    var follower=store.reserve(b,index);
    assertEquals(READY,follower.retry().state());
    assertEquals(0,follower.retry().probes());
    assertEquals(2,follower.retry().number());
  }

  @Test void delayedWorkerCannotSendAfterAnotherOperationTookTheSlot(){
    var store=new CodelistRecoveryStore(db);
    var ref=profile();
    var a=lastAttempt(store,ref);
    var b=store.create("DELTA",ref,hash(ref+"delta"));
    for(var id:java.util.List.of(a,b)){age(id);store.reserve(id,index);due(id);}
    var delayed=store.reserve(a,index);
    advanceSlot(a);
    var fresh=store.reserve(b,index);
    assertFalse(store.dispatchProbe(delayed));
    var before=store.now();
    assertTrue(store.dispatchProbe(fresh));
    assertFalse(store.dispatchProbe(fresh));
    assertFalse(store.dispatchProbe(delayed));
    assertTrue(db.sql("select due between :floor and clock_timestamp()+interval '15 minutes' from ouf_udp.codelist_probe where owner_id=:id")
        .param("floor",CodelistRecoveryStore.utc(before.plusSeconds(900))).param("id",b).query(Boolean.class).single());
    assertFalse(store.reserve(a,index).dispatch());
  }

  @Test void expiredWorkerCannotCompleteOrInvalidateAndRestartKeepsSteps(){
    var store=new CodelistRecoveryStore(db);
    var ref=profile();
    var id=store.create("LOT",ref,hash(ref));
    var lost=store.reserve(id,index);
    db.sql("update ouf_udp.codelist_recovery_operation set lease_until=clock_timestamp()+interval '10 seconds' where id=:id")
        .param("id",id).update();
    var before=store.now();
    assertTrue(store.renew(lost,index,JSON.createObjectNode().put("step",1)).isAfter(before.plusSeconds(110)));
    due(id);
    assertThrows(CodelistRecoveryStore.LeaseLost.class,()->store.complete(lost,"VERIFIED"));
    assertNull(store.finish(lost,index,invalid()));
    var fresh=store.reserve(id,index);
    assertThrows(CodelistRecoveryStore.LeaseLost.class,()->store.renew(lost,index,JSON.createObjectNode()));
    assertEquals(1,store.progress(fresh).path("step").asInt());
    store.complete(fresh,"VERIFIED");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void deltaLeaseLossLeavesClaimRecoverableAndDoesNotQuarantine(boolean row){
    var claim=deltaClaim(row);
    var ref=claim.handoffId();
    var catalog=mock(HistoricalContractCatalog.class);
    when(catalog.resolve(anyMap())).thenReturn(new HistoricalContractCatalog.Resolution(
        java.util.List.of(),java.util.List.of(),hash("baseline")));
    var owner=mock(PublishedRuntimeConfiguration.class);
    when(owner.routeId(ref)).thenReturn(hash(ref));
    var work=new CodelistJobRecovery(db,tx,jobs,catalog,owner,null).forClaim(claim,TENANT);
    assertTrue(work.begin());
    var id=db.sql("select id from ouf_udp.codelist_recovery_operation where handoff_id=:h")
        .param("h",ref).query(UUID.class).single();
    work.stage("READ_JOB");
    assertTrue(db.sql("""
        select r.lease_until=coalesce(j.api_provenance_dispatch_at,j.api_delta_dispatch_at)
            and r.lease_until>clock_timestamp()
        from ouf_udp.codelist_recovery_operation r join ouf_udp.materialization_job j using(handoff_id)
        where r.id=:id
        """).param("id",id).query(Boolean.class).single());
    due(id);
    work.fail(assertThrows(CodelistRecoveryStore.LeaseLost.class,work::complete));
    assertEquals(row?"ROW_RUNNING":"RUNNING",db.sql("select state from ouf_udp.materialization_job where job_id=:j")
        .param("j",claim.jobId()).query(String.class).single());
    assertEquals(2,new CodelistRecoveryStore(db).reserve(id,index).retry().total());
  }

  @Test void missingAuthorityAtSaveAndOnProbeNeverReopensOnJobLock(){
    var claim=deltaClaim(false);
    var ref=claim.handoffId();
    var store=new CodelistRecoveryStore(db);
    var id=store.create("DELTA",ref,hash(ref));
    db.sql("update ouf_udp.codelist_recovery_operation set handoff_id=:h,attempts=127 where id=:id")
        .param("h",ref).param("id",id).update();
    db.sql("update ouf_udp.codelist_recovery_session set attempts=127 where operation_id=:id").param("id",id).update();
    var bundle=read(db.sql("select bundle::text from ouf_udp.lot_profile where bundle_ref=:r")
        .param("r",ref).query(String.class).single());
    var failure=assertThrows(PublicationAccessFailure.class,()->new CodelistPendingRepository(db,"")
        .delta(bundle,UUID.randomUUID(),null,null));
    var job=new Cause(hash(ref),"READ_JOB");
    var paused=store.finish(store.reserve(id,job),CodelistRetry.cause(job,failure),failure);
    assertEquals(CodelistPendingRepository.authority(bundle),paused.retry().cause());
    due(id);
    var owner=mock(PublishedRuntimeConfiguration.class);
    when(owner.routeId(ref)).thenReturn(hash(ref));
    var work=new CodelistJobRecovery(db,tx,jobs,null,owner,null).forClaim(claim,TENANT);
    work.fail(assertThrows(PublicationAccessFailure.class,work::begin));
    var after=store.lock(id,index).retry();
    assertEquals(PROBE,after.state());
    assertEquals(1,after.number());
    assertEquals(128,after.total());
    assertEquals(1,after.probes());
  }
}
