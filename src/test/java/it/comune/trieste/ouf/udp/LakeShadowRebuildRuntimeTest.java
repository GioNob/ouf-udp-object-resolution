package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.server.ResponseStatusException;

@SpringBootTest(properties="spring.flyway.locations=classpath:db/migration,classpath:db/lot")
class LakeShadowRebuildRuntimeTest {
  @DynamicPropertySource static void properties(DynamicPropertyRegistry r){r.add("spring.datasource.url",()->required("OUF_UDP_DB_URL"));r.add("spring.datasource.username",()->required("OUF_UDP_DB_USER"));r.add("spring.datasource.password",()->required("OUF_UDP_DB_PASSWORD"));r.add("ouf.udp.lake.shadow.initial-delay-ms",()->3600000);r.add("ouf.udp.lake.maintenance.initial-delay-ms",()->3600000);r.add("ouf.udp.lake.shadow.worker-id",()->"shadow-test-worker");}
  @Autowired LakeLifecycleService lake;@Autowired LakeShadowRebuildService rebuild;@Autowired LakeShadowRebuildWorker worker;@Autowired ShadowStorage storage;@Autowired JdbcClient db;

  @Autowired it.comune.trieste.ouf.authorization.LocalAuthorization policy;
  private it.comune.trieste.ouf.authorization.PrincipalContext principal;
  @BeforeEach void clean(){
    principal=LakeCutoverAuthorityTest.install(policy,"tenant-a","operator",false);
    storage.data.clear();storage.pause=0;storage.proofs=0;db.sql("truncate table ouf_udp.lake_shadow_rebuild_event,ouf_udp.lake_shadow_rebuild_entry,ouf_udp.lake_shadow_rebuild_plan,ouf_udp.storage_reconciliation_finding,ouf_udp.compaction_manifest_entry,ouf_udp.compaction_manifest,ouf_udp.lake_object_event,ouf_udp.lake_object restart identity cascade").update();}

  @Test void shadowCopyIsVerifiedBeforeHumanCutoverAndLogicalIdsRemainStable(){var a=store("a","tenant-a");store("b","tenant-a");String oldA=a.locator();var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));assertThat(plan.expectedObjectCount()).isEqualTo(2);assertThat(worker.runOnce()).isTrue();var ready=rebuild.get(plan.id(),"tenant-a");assertThat(ready.state()).isEqualTo("READY");assertThat(ready.shadowDigest()).isEqualTo(ready.baselineDigest());var cutover=rebuild.cutover(plan.id(),ready.version(),"validated storage migration",human("tenant-a",Set.of("lake.shadow.cutover")),principal);assertThat(cutover.state()).isEqualTo("CUTOVER");Map<String,Object> object=db.sql("select lake_object_id,locator,previous_locator,content_hash from ouf_udp.lake_object where lake_object_id=:id").param("id",a.id()).query().singleRow();assertThat(object.get("lake_object_id")).isEqualTo(a.id());assertThat(object.get("previous_locator")).isEqualTo(oldA);assertThat(String.valueOf(object.get("locator"))).startsWith("shadow/"+plan.id());assertThat(object.get("content_hash")).isEqualTo(a.hash());assertThat(db.sql("select event_type from ouf_udp.lake_shadow_rebuild_event order by occurred_at").query(String.class).list()).containsExactly("SHADOW_REBUILD_PLANNED","SHADOW_REBUILD_READY","SHADOW_REBUILD_VERIFYING","SHADOW_REBUILD_CUTOVER");assertThat(storage.data).hasSize(4);}

  @Test void changedSourceLocatorBlocksCutoverWithoutPartialMutation(){var object=store("drift","tenant-a");var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));worker.runOnce();var ready=rebuild.get(plan.id(),"tenant-a");db.sql("update ouf_udp.lake_object set locator='lake/drifted',state_version=state_version+1 where lake_object_id=:id").param("id",object.id()).update();assertThatThrownBy(()->rebuild.cutover(plan.id(),ready.version(),"must fail",human("tenant-a",Set.of("lake.shadow.cutover")),principal)).hasMessageContaining("REFERENCE_GATE");assertThat(rebuild.get(plan.id(),"tenant-a").state()).isEqualTo("FAILED");assertThat(db.sql("select state from ouf_udp.lake_shadow_rebuild_entry where plan_id=:id").param("id",plan.id()).query(String.class).single()).isEqualTo("VERIFIED");}

  @Test void plansAreTenantScopedAndCutoverRequiresHumanCapability(){store("scope","tenant-a");var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));assertThatThrownBy(()->rebuild.get(plan.id(),"tenant-b")).isInstanceOf(ResponseStatusException.class);worker.runOnce();var ready=rebuild.get(plan.id(),"tenant-a");var machine=new TrustedHumanContext("SERVICE_IDENTITY","robot","tenant-a",Set.of("lake.shadow.cutover"),"authz://machine","corr-machine");assertThatThrownBy(()->rebuild.cutover(plan.id(),ready.version(),"machine forbidden",machine,principal)).isInstanceOf(SecurityException.class);}

  @Test void humanRollbackIsAtomicAndPreservesBothLocators(){var object=store("rollback","tenant-a");String source=object.locator();var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));worker.runOnce();var ready=rebuild.get(plan.id(),"tenant-a");var cutover=rebuild.cutover(plan.id(),ready.version(),"activate",human("tenant-a",Set.of("lake.shadow.cutover")),principal);String shadow=db.sql("select locator from ouf_udp.lake_object where lake_object_id=:id").param("id",object.id()).query(String.class).single();var rolled=rebuild.rollback(plan.id(),cutover.version(),"rollback validation",human("tenant-a",Set.of("lake.shadow.rollback")));assertThat(rolled.state()).isEqualTo("ROLLED_BACK");assertThat(db.sql("select locator from ouf_udp.lake_object where lake_object_id=:id").param("id",object.id()).query(String.class).single()).isEqualTo(source);assertThat(db.sql("select previous_locator from ouf_udp.lake_object where lake_object_id=:id").param("id",object.id()).query(String.class).single()).isEqualTo(shadow);assertThat(db.sql("select event_type from ouf_udp.lake_shadow_rebuild_event order by occurred_at").query(String.class).list()).contains("SHADOW_REBUILD_ROLLED_BACK");}

  @Test void resumeRepairsLostCheckpointAndCutoverRequiresCurrentBytes(){
    var a=store("A","tenant-a");
    var b=store("B","tenant-a");
    var first=a.id().toString().compareTo(b.id().toString())<0?a:b;
    var second=first==a?b:a;
    var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));
    var bytes=storage.data.remove(second.locator());
    assertThat(worker.runOnce()).isTrue();
    String key="shadow/"+plan.id()+"/"+first.id();
    assertThat(storage.data.remove(key)).isNotNull();
    storage.data.put(second.locator(),bytes);
    db.sql("update ouf_udp.lake_shadow_rebuild_plan set version=version+1,lease_until=now()-interval '1 second' where plan_id=:id")
        .param("id",plan.id()).update();
    assertThat(worker.runOnce()).isTrue();
    var ready=rebuild.get(plan.id(),"tenant-a");
    assertThat(ready.state()).isEqualTo("READY");
    assertThat(storage.data.get(key)).isEqualTo(storage.data.get(first.locator()));
    storage.data.put(key,bytes);
    assertThatThrownBy(()->rebuild.cutover(plan.id(),ready.version(),"activate",human("tenant-a",Set.of("lake.shadow.cutover")),principal))
        .hasMessageContaining("VERIFY_FAILED");
    assertThat(rebuild.get(plan.id(),"tenant-a").state()).isEqualTo("FAILED");
    assertThat(storage.data.get(key)).isSameAs(bytes);
    assertThat(rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan"))).id()).isNotEqualTo(plan.id());
  }

  @Test void lostStorageResumesTheSamePlanAndFencesTheFailedAttempt(){
    var object=store("wait","tenant-a");
    var bytes=storage.data.remove(object.locator());
    var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));
    var first=rebuild.claim("first",60).orElseThrow();
    assertThatThrownBy(()->rebuild.build(first)).hasMessage("UDP_LAKE_OBJECT_MISSING");
    assertThat(rebuild.get(plan.id(),"tenant-a").state()).isEqualTo("BUILDING");
    assertThat(worker.runOnce()).isFalse();
    assertThatThrownBy(()->rebuild.build(first)).hasMessageContaining("LEASE_LOST");
    db.sql("""
        update ouf_udp.lake_shadow_rebuild_plan set lease_generation=127,version=version+1,
          lease_until=transaction_timestamp()-interval '1 second' where plan_id=:id
        """).param("id",plan.id()).update();
    for(int attempt=0;attempt<2;attempt++){
      assertThat(worker.runOnce()).isTrue();
      assertThat(db.sql("""
          update ouf_udp.lake_shadow_rebuild_plan set version=version+1,lease_until=transaction_timestamp()-interval '1 second'
          where plan_id=:id and state='BUILDING' and lease_until between
            transaction_timestamp()+interval '14 minutes' and transaction_timestamp()+interval '15 minutes'
          """).param("id",plan.id()).update()).isOne();
    }
    assertThat(db.sql("""
        select count(*) from ouf_udp.lake_shadow_rebuild_event where plan_id=:id and event_type='SHADOW_REBUILD_ISSUE_OPEN'
        """).param("id",plan.id()).query(Long.class).single()).isOne();
    storage.data.put(object.locator(),bytes);
    assertThat(worker.runOnce()).isTrue();
    var ready=rebuild.get(plan.id(),"tenant-a");
    assertThat(ready.state()).isEqualTo("READY");
    assertThat(ready.safeErrorCode()).isNull();
  }

  @Test void lostPutReplyReconcilesAndDifferentBytesAreNeverOverwritten(){
    var object=store("lost-put","tenant-a");
    var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));
    String key="shadow/"+plan.id()+"/"+object.id();
    var written=storage.data.get(object.locator()).clone();
    storage.data.put(key,written);
    worker.runOnce();
    assertThat(rebuild.get(plan.id(),"tenant-a").state()).isEqualTo("READY");
    assertThat(storage.data.get(key)).isSameAs(written);

    var other=store("different","tenant-b");
    var second=rebuild.plan("RAW",human("tenant-b",Set.of("lake.shadow.plan")));
    String collision="shadow/"+second.id()+"/"+other.id();
    storage.data.put(collision,written);
    worker.runOnce();
    assertThat(rebuild.get(second.id(),"tenant-b").state()).isEqualTo("FAILED");
    assertThat(storage.data.get(collision)).isSameAs(written);
    assertThat(worker.runOnce()).isFalse();
  }

  @Test void expiredGenerationCannotCheckpointOrEmitFalseFailure(){store("fenced","tenant-a");var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));var stale=rebuild.claim("stale",60).orElseThrow();db.sql("update ouf_udp.lake_shadow_rebuild_plan set lease_until=transaction_timestamp()-interval '1 second',version=version+1 where plan_id=:id").param("id",plan.id()).update();var current=rebuild.claim("current",60).orElseThrow();assertThat(current.generation()).isGreaterThan(stale.generation());assertThatThrownBy(()->rebuild.build(stale)).hasMessageContaining("LEASE_LOST");assertThat(db.sql("select count(*) from ouf_udp.lake_shadow_rebuild_event where plan_id=:id and event_type='SHADOW_REBUILD_FAILED'").param("id",plan.id()).query(Integer.class).single()).isZero();assertThat(rebuild.build(current).state()).isEqualTo("READY");}

  private LakeCatalogRepository.LakeObject store(String value,String tenant){return lake.store(value.getBytes(StandardCharsets.UTF_8),tenant,"source","TYPE","RAW","application/json","ARCHIVAL","OPEN",OffsetDateTime.now().plusDays(30),"corr-"+value);}
  private static TrustedHumanContext human(String tenant,Set<String> caps){return new TrustedHumanContext("HUMAN_USER","operator",tenant,caps,"authz://shadow","corr-shadow");}
  @TestConfiguration static class Config {@Bean ShadowStorage storage(){return new ShadowStorage();}}
  static class ShadowStorage implements LakeObjectStoragePort {
    int pause,proofs;
    public Optional<StoredObject> prove(String key){
      proofs++;
      if(pause>0)throw PublicationAccessFailure.status(503,Integer.toString(pause),java.time.Instant.now());
      return LakeObjectStoragePort.super.prove(key);
    }
    final Map<String,byte[]> data=new ConcurrentHashMap<>();public StoredObject put(String key,byte[] content,String media,String hash){data.put(key,content.clone());return new StoredObject(key,hash,content.length,true);}public Optional<StoredObject> head(String locator){byte[] bytes=data.get(locator);return bytes==null?Optional.empty():Optional.of(new StoredObject(locator,hash(bytes),bytes.length,true));}public byte[] read(String locator){byte[] bytes=data.get(locator);if(bytes==null)throw new IllegalStateException("UDP_LAKE_OBJECT_MISSING");return bytes.clone();}public Collection<StoredObject> inventory(){return data.entrySet().stream().map(e->new StoredObject(e.getKey(),hash(e.getValue()),e.getValue().length,true)).toList();}public void delete(String locator){data.remove(locator);}private static String hash(byte[] bytes){try{return "sha256:"+HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes));}catch(Exception e){throw new IllegalStateException(e);}}}
  private static String required(String name){String value=System.getenv(name);if(value==null)throw new IllegalStateException(name+" required");return value;}

  @Test void finalVerificationRestartsWithoutAnotherHumanCommand(){
    var object=store("wait-final","tenant-a");
    var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));
    worker.runOnce();
    var ready=rebuild.get(plan.id(),"tenant-a");
    storage.pause=7200;
    var waiting=rebuild.cutover(plan.id(),ready.version(),"activate",human("tenant-a",Set.of("lake.shadow.cutover")),principal);
    assertThat(waiting.state()).isEqualTo("VERIFYING");
    assertThat(db.sql("select lease_until>now()+interval '119 minutes' from ouf_udp.lake_shadow_rebuild_plan").query(Boolean.class).single()).isTrue();
    assertThat(db.sql("select locator from ouf_udp.lake_object").query(String.class).single()).isEqualTo(object.locator());
    assertThatThrownBy(()->rebuild.cutover(plan.id(),ready.version(),"activate",human("tenant-a",Set.of("lake.shadow.cutover")),principal))
        .isInstanceOf(ResponseStatusException.class);
    storage.pause=0;
    var restart=new LakeShadowRebuildWorker(rebuild,new io.micrometer.core.instrument.simple.SimpleMeterRegistry(),"new",180);
    assertThat(restart.runOnce()).isFalse();
    db.sql("update ouf_udp.lake_shadow_rebuild_plan set version=version+1,lease_until=now()-interval '1 second'").update();
    assertThat(restart.runOnce()).isTrue();
    assertThat(rebuild.get(plan.id(),"tenant-a").state()).isEqualTo("CUTOVER");
    assertThat(db.sql("select previous_locator from ouf_udp.lake_object").query(String.class).single()).isEqualTo(object.locator());
  }

  @Test void reportLongWaitWithoutContactingStorage(){
    store("wait-day","tenant-a");
    var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));
    storage.pause=172800;
    worker.runOnce();
    db.sql("update ouf_udp.lake_shadow_rebuild_plan set version=version+1,waiting_since=now()-interval '24 hours 1 minute'").update();
    assertThat(worker.runOnce()).isFalse();
    assertThat(worker.runOnce()).isFalse();
    assertThat(storage.proofs).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.lake_shadow_rebuild_event where plan_id=:p and event_type='SHADOW_REBUILD_ISSUE_OPEN'")
        .param("p",plan.id()).query(Integer.class).single()).isOne();
    assertThat(db.sql("select lease_until>now()+interval '47 hours' from ouf_udp.lake_shadow_rebuild_plan").query(Boolean.class).single()).isTrue();
  }

  @Test void revocationWhileWaitingBlocksPublicationAndFencesTheOldWorker(){
    var object=store("wait-revoked","tenant-a");
    var plan=rebuild.plan("RAW",human("tenant-a",Set.of("lake.shadow.plan")));
    worker.runOnce();
    storage.pause=7200;
    var ready=rebuild.get(plan.id(),"tenant-a");
    rebuild.cutover(plan.id(),ready.version(),"activate",human("tenant-a",Set.of("lake.shadow.cutover")),principal);
    String expire="update ouf_udp.lake_shadow_rebuild_plan set version=version+1,lease_until=now()-interval '1 second'";
    db.sql(expire).update();
    var stale=rebuild.claim("stale",60).orElseThrow();
    db.sql(expire).update();
    LakeCutoverAuthorityTest.install(policy,"tenant-a","operator",true);
    storage.pause=0;
    int proofs=storage.proofs;
    assertThat(worker.runOnce()).isTrue();
    assertThatThrownBy(()->rebuild.build(stale)).hasMessageContaining("LEASE_LOST");
    assertThat(storage.proofs).isEqualTo(proofs);
    assertThat(rebuild.get(plan.id(),"tenant-a").state()).isEqualTo("FAILED");
    assertThat(db.sql("select locator from ouf_udp.lake_object").query(String.class).single()).isEqualTo(object.locator());
    assertThat(db.sql("select count(*) from ouf_udp.lake_shadow_rebuild_event where event_type='SHADOW_REBUILD_FAILED'")
        .query(Integer.class).single()).isOne();
  }
}
