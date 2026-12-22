package it.comune.trieste.ouf.udp;

import java.time.*;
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

@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
@Transactional
class CodelistRetryPostgresTest extends LotPostgresContext {
  @Autowired JdbcClient db;
  final Instant start=Instant.parse("2026-12-01T00:00:00Z");
  final Cause index=new Cause(hash("index-A"),"READ_ARTIFACT");

  private String profile(){
    String ref=UUID.randomUUID().toString();
    var b=JSON.createObjectNode().put("contract","ouf.mapping-bundle.v1").put("bundleHash",hash(ref));
    b.putObject("scope").put("tenant",ref).put("sourceId",ref).put("bundleRef",ref);
    b.putObject("model").put("contract","ouf.row-model.v2");
    b.putObject("source").put("mode","CSV").putObject("unitProfileRef").put("unitRef","table:0");
    db.sql("""
        insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
        values(:r,:r,:r,cast(:b as jsonb),'ouf.lot-outcome.v1')
        """).param("r",ref).param("b",b.toString()).update();
    return ref;
  }

  private UUID lastAttempt(CodelistRecoveryStore store,String ref){
    var id=store.create("LOT",ref,hash(ref),start);
    db.sql("update ouf_udp.codelist_recovery_operation set attempts=127 where id=:id").param("id",id).update();
    db.sql("update ouf_udp.codelist_recovery_session set attempts=127 where operation_id=:id").param("id",id).update();
    return id;
  }

  @Autowired ResolutionRepository jobs;
  @Autowired org.springframework.transaction.support.TransactionTemplate tx;

  @Test void deltaWaitsOnTheFileAndSkipsTheCatalogOnProbe(){
    String ref=profile();
    UUID job=UUID.randomUUID();
    var payload=java.util.Map.<String,Object>of("sourceIdentity",java.util.Map.of("sourceId",ref),
        "contractRefs",java.util.Map.of("bundleRef",ref),"apiObservation",java.util.Map.of(),"codeResolutions",java.util.Map.of());
    db.sql("""
        insert into ouf_udp.handoff_intake(handoff_id,ingestion_run_id,ingestion_id,source_id,type_code,
          source_object_id,content_hash,payload_json,receipt_ref)
        values(:r,:r,:r,:r,'TYPE',:r,:hash,'{}',:r)
        """).param("r",ref).param("hash",hash(ref)).update();
    db.sql("""
        insert into ouf_udp.materialization_job(job_id,handoff_id,state,claimed_by,lease_until,state_version)
        values(:j,:r,'RUNNING','worker',clock_timestamp()+interval '2 minutes',1)
        """).param("j",job).param("r",ref).update();
    var catalog=mock(HistoricalContractCatalog.class);
    var owner=mock(PublishedRuntimeConfiguration.class);
    var delta=mock(CodelistDelta.class);
    when(owner.routeId(ref)).thenReturn(hash(ref));
    var recovery=new CodelistJobRecovery(db,tx,jobs,catalog,owner,delta);
    var store=new CodelistRecoveryStore(db);
    var start=Instant.now().minusSeconds(172800);
    var id=store.create("DELTA",ref,hash(ref),start);
    db.sql("update ouf_udp.codelist_recovery_operation set handoff_id=:h where id=:id")
        .param("id",id).param("h",ref).update();
    store.reserve(id,index,start.plusSeconds(86400));
    var now=Instant.now();
    var claim=new ResolutionRepository.Claim(job,ref,"TYPE",payload,"worker",null,5,1,now,now.plusSeconds(120));
    assertFalse(recovery.forClaim(claim,ref).begin());
    verify(delta).probeArtifact(index.dependency());
    verifyNoInteractions(catalog);
    assertEquals(2,store.lock(id,index).retry().number());
    assertEquals("PAUSED",db.sql("select state from ouf_udp.materialization_job where job_id=:j")
        .param("j",job).query(String.class).single());
  }

  @Test void restartCrashWrongResponseAndHistory(){
    var first=new CodelistRecoveryStore(db);
    var id=lastAttempt(first,profile());
    var lost=first.reserve(id,index,start);
    assertEquals(128,lost.retry().attempts());
    var worker=new CodelistRecoveryStore(db);
    var paused=worker.reserve(id,index,lost.retry().due());
    assertEquals(PROBE,paused.retry().state());
    assertNull(worker.finish(lost,start,index,PublicationAccessFailure.network()));
    var due=paused.retry().due();
    assertNull(worker.reserve(id,index,due.minusSeconds(1)));
    var sent=worker.reserve(id,index,due);
    var wrong=worker.finish(sent,due,new Cause(hash("index-B"),"READ_ARTIFACT"),null);
    assertEquals(PROBE,wrong.retry().state());
    var next=wrong.retry().due();
    var negative=worker.finish(worker.reserve(id,index,next),next,index,PublicationAccessFailure.network());
    assertEquals(PROBE,negative.retry().state());
    var later=negative.retry().due();
    var crashed=worker.reserve(id,index,later);
    assertNull(first.reserve(id,index,later.plusSeconds(3599)));
    var at=crashed.retry().due();
    var fresh=first.reserve(id,index,at);
    assertNull(worker.finish(crashed,at,index,null));
    var opened=first.finish(fresh,at,index,null);
    assertEquals(READY,opened.retry().state());
    assertEquals(2,opened.retry().number());
    assertEquals(128,opened.retry().total());
    assertEquals(4,opened.retry().probes());
    assertEquals("OPEN",db.sql("select status from ouf_udp.codelist_incident where incident_key=:key")
        .param("key",paused.incident()).query(String.class).single());
    assertEquals(129,worker.reserve(id,index,at).retry().total());
    assertEquals(java.util.List.of("128:4:true","1:0:false"),db.sql("""
        select attempts||':'||probes||':'||(exhausted_at is not null)::text
        from ouf_udp.codelist_recovery_session where operation_id=:id order by number
        """).param("id",id).query(String.class).list());
  }

  @Test void oneProbePerCauseAndIndependentLot(){
    var store=new CodelistRecoveryStore(db);
    var ref=profile();
    var a=lastAttempt(store,ref);
    var b=store.create("DELTA",ref,hash(ref+"delta"),start);
    var independent=store.create("LOT",profile(),hash(ref+"other"),start);
    var tomorrow=start.plusSeconds(86400);
    var paused=store.reserve(a,index,tomorrow);
    var also=store.reserve(b,index,tomorrow);
    assertEquals(paused.incident(),also.incident());
    var due=paused.retry().due();
    var sent=store.reserve(a,index,due);
    assertTrue(sent.probe());
    assertFalse(store.reserve(b,index,due).dispatch());
    assertEquals(RUNNING,store.reserve(independent,index,start).retry().state());
    store.finish(sent,due,index,null);
    var follower=store.reserve(b,index,sent.retry().due());
    assertEquals(READY,follower.retry().state());
    assertEquals(0,follower.retry().probes());
    assertEquals(2,follower.retry().number());
  }
}
