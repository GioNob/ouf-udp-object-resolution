package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** What the database refuses in the rows of a prepared lot: the same answers as the foreign keys that V69 replaces. */
class LotBuildWritesTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lake;
  private LotRuntimeTest runtime;
  private long objects,edges;

  /** A lot prepared and still BUILDING, as after a sudden end. */
  @BeforeEach void setup() throws Exception {
    runtime=new LotRuntimeTest();
    beans.autowireBean(runtime);
    runtime.setup();
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    var outcome=runtime.event.deepCopy();
    var deliveries=runtime.deliveries(outcome);
    var lot=BulkLot.api(runtime,outcome,deliveries,List.of(deliveries.stream()
        .map(d->d.at("/payload/lotOccurrence/ordinal").longValue()).distinct().sorted().toList()));
    var api=new LotGroupApi(runtime.authorization,
        new LotGroupIntake(db,tx,runtime.intake,runtime.contract,runtime.nativeIntake,lake,BulkLot.originals(runtime),runtime.validator),16);
    assertThat(runtime.intake.outcome(lot.outcome,List.of(LotContract.str(lot.outcome,"outcomeHash"))).ref()).isNotNull();
    var groups=lot.groups(3);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups)assertThat(lot.send(api,group).status()).isEqualTo(200);
    new LotClosure(db,tx).run();
    var stopped=new IllegalStateException("stopped");
    var worker=new LotPromotion(BulkLot.tapped(db,sql->{if(sql.contains("set state='COMPLETE'"))throw stopped;}),tx,runtime.contract,
        runtime.owner,runtime.nativeIntake,runtime.materializer);
    worker.head=runtime.worker.head;
    assertThatThrownBy(()->worker.prepare(worker.claim())).isSameAs(stopped);
    objects=count("lot_object");
    edges=count("lot_edge");
    assertThat(objects).isPositive();
  }

  private long count(String table){return db.sql("select count(*) from ouf_udp."+table).query(Long.class).single();}

  private static void refusedByAKey(org.assertj.core.api.ThrowableAssert.ThrowingCallable work){
    assertThatThrownBy(work).isInstanceOf(DataAccessException.class).rootCause()
        .isInstanceOfSatisfying(SQLException.class,failure->assertThat(failure.getSQLState()).isEqualTo("23503"));
  }

  @ParameterizedTest @ValueSource(strings={
      "lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body) select h,gen_random_uuid(),gen_random_uuid(),'urn:x','{}'",
      "lot_stable_key(visible_hash,key_digest,binding,urban_object_id) select h,'k','b',gen_random_uuid()",
      "lot_external_edge(visible_hash,relationship_id,dependency_hash,source_object_id,relation_iri,target_object_id) "
          +"select h,gen_random_uuid(),(select visible_hash from ouf_udp.lot_generation),gen_random_uuid(),'urn:x',gen_random_uuid()"})
  void aRowNeedsItsGeneration(String row){
    String insert="insert into ouf_udp."+row+" from unnest(array[(select visible_hash from ouf_udp.lot_generation),:h]) h where h is not null";
    refusedByAKey(()->db.sql(insert).param("h","absent",java.sql.Types.VARCHAR).update());
    assertThat(db.sql(insert).param("h",null,java.sql.Types.VARCHAR).update()).isOne();
  }

  private int proof(String bundle,String partition,String visible){
    return db.sql("""
        insert into ouf_udp.codelist_property_state(tenant_id,source_id,unit_ref,bundle_ref,partition_id,visible_hash,urban_id,
          source_revision,handoff_id,field,iri,family,path,context,proof,observation_key)
        select 't','s','u',coalesce(:b,c.bundle_ref),coalesce(:p,g.partition_id),coalesce(:h,g.visible_hash),gen_random_uuid(),
          'run',gen_random_uuid()::text,'field','iri','family','[]','{}','{}','key'
        from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
        """).param("b",bundle,java.sql.Types.VARCHAR).param("p",partition,java.sql.Types.VARCHAR).param("h",visible,java.sql.Types.VARCHAR).update();
  }
  @Test void aProofNeedsItsProfileItsPartitionAndItsGeneration(){
    refusedByAKey(()->proof("absent",null,null));
    refusedByAKey(()->proof(null,"absent",null));
    refusedByAKey(()->proof(null,null,"absent"));
    assertThat(proof(null,null,null)).isOne();
    // Values without a generation, as those of a single record.
    assertThat(db.sql("""
        insert into ouf_udp.codelist_property_state(tenant_id,source_id,unit_ref,bundle_ref,urban_id,source_revision,handoff_id,field,iri,family,path,
          context,proof,observation_key) select 't','s','u',bundle_ref,gen_random_uuid(),'run','alone','field','iri','family','[]','{}','{}','key'
        from ouf_udp.lot_candidate
        """).update()).isOne();
  }

  /** An object without links, that a deletion may take. */
  private UUID spare(){
    return db.sql("""
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body)
        select visible_hash,gen_random_uuid(),gen_random_uuid(),'urn:x','{}' from ouf_udp.lot_generation returning urban_object_id
        """).query(UUID.class).single();
  }
  private int link(UUID from,UUID to){
    return db.sql("""
        insert into ouf_udp.lot_edge(visible_hash,relationship_id,source_object_id,relation_iri,target_object_id)
        select visible_hash,gen_random_uuid(),:a,'urn:x',:b from ouf_udp.lot_generation
        """).param("a",from).param("b",to).update();
  }
  private int delete(UUID object){return db.sql("delete from ouf_udp.lot_object where urban_object_id=:o").param("o",object).update();}

  @Test void aLinkNeedsBothItsObjects(){
    UUID a=spare(),b=spare();
    refusedByAKey(()->link(a,UUID.randomUUID()));
    refusedByAKey(()->link(UUID.randomUUID(),b));
    assertThat(link(a,b)).isOne();
    refusedByAKey(()->delete(a));
    refusedByAKey(()->delete(b));
    assertThat(delete(spare())).isOne();
    // Once complete nothing leaves, with links or without.
    UUID last=spare();
    db.sql("update ouf_udp.lot_build set state='COMPLETE'").update();
    assertThatThrownBy(()->delete(last)).hasMessageContaining("append-only");
  }

  /** Both statements see the other object only once the first transaction has ended. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aLinkAndTheDeletionOfItsObjectNeverBothPass(boolean linkFirst) throws Exception {
    UUID a=spare(),b=spare();
    Runnable link=()->link(a,b),delete=()->delete(b);
    try(var pool=Executors.newSingleThreadExecutor()){
      Future<?> second=tx.execute(status->{
        (linkFirst?link:delete).run();
        var waiting=pool.submit(linkFirst?delete:link);
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(()->db.sql("""
            select count(*) from pg_stat_activity where datname=current_database() and wait_event_type='Lock'
            """).query(Integer.class).single()==1);
        return waiting;
      });
      refusedByAKey(()->{
        try{second.get(20,TimeUnit.SECONDS);}
        catch(ExecutionException failure){throw failure.getCause();}
      });
    }
    assertThat(count("lot_edge")).isEqualTo(linkFirst?edges+1:edges);
    assertThat(count("lot_object")).isEqualTo(linkFirst?objects+2:objects+1);
  }

  @Test void twoPartsOfALotWriteTheirLinksTogetherWhileTheAttemptIsRenewed() throws Exception {
    UUID a=spare(),b=spare(),c=spare();
    try(var pool=Executors.newSingleThreadExecutor()){
      tx.executeWithoutResult(status->{
        link(a,b);
        try{
          assertThat(pool.submit(()->link(b,c)).get(10,TimeUnit.SECONDS)).isOne();
          assertThat(pool.submit(()->db.sql("update ouf_udp.lot_build set results_seen=results_seen").update()).get(10,TimeUnit.SECONDS)).isOne();
        }catch(Exception waited){throw new AssertionError(waited);}
      });
    }
  }

  @Test void anOldSnapshotNeverDecides(){
    UUID a=spare(),b=spare();
    var frozen=new TransactionTemplate(tx.getTransactionManager());
    frozen.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    refusedByAKey(()->frozen.executeWithoutResult(status->link(a,b)));
    refusedByAKey(()->frozen.executeWithoutResult(status->delete(b)));
  }
}
