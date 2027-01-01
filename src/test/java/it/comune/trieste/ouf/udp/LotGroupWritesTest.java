package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** What a group writes and what the database still refuses, with the indexes and the checks of V67. */
class LotGroupWritesTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lake;
  @Autowired org.flywaydb.core.Flyway flyway;
  private LotRuntimeTest runtime;
  private LotGroupApi api;
  private volatile Consumer<String> before=sql->{};

  @BeforeEach void setup() throws Exception {
    runtime=new LotRuntimeTest();
    beans.autowireBean(runtime);
    runtime.setup();
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    var client=BulkLot.tapped(db,sql->before.accept(sql));
    var single=new LotIntake(client,tx,runtime.nativeIntake,runtime.contract);
    single.head=runtime.intake.head;
    api=new LotGroupApi(runtime.authorization,new LotGroupIntake(client,tx,single,runtime.contract,runtime.nativeIntake,lake,
        BulkLot.originals(runtime),runtime.validator),16);
  }

  private BulkLot lot(int rows) throws Exception {
    var csv=CsvLotFixture.manyRows(runtime,"bulk",rows);
    csv.checkAndGrant();
    csv.enqueue();
    runtime.gate.installNext();
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    assertThat(runtime.intake.outcome(lot.outcome,List.of(LotContract.str(lot.outcome,"outcomeHash"))).ref()).isNotNull();
    return lot;
  }

  private long count(String table){return db.sql("select count(*) from ouf_udp."+table).query(Long.class).single();}

  // --- Statements of a group ---

  @Test void aGroupThatMeetsNothingIsWrittenWithoutLookingForConflicts() throws Exception {
    var lot=lot(4);
    var both=lot.group(lot.messages.subList(0,3));
    var half=lot.group(lot.messages.subList(1,2));
    assertThat(lot.announce(api,lot.manifest(true,List.of(both,half))).status()).isEqualTo(200);
    var statements=new ArrayList<String>();
    before=statements::add;
    assertThat(lot.send(api,both).status()).isEqualTo(200);
    assertThat(statements).filteredOn(s->s.contains("on conflict")).isEmpty();
    // The outcome of a file is long, and no check of a group depends on it.
    assertThat(statements).filteredOn(s->s.contains("outcome::text")).isEmpty();
    statements.clear();
    var again=lot.send(api,half);
    assertThat(again.status()).isEqualTo(200);
    assertThat(again.body().get("received").intValue()).isEqualTo(1);
    assertThat(statements).filteredOn(s->s.contains("on conflict")).hasSize(2);
    assertThat(List.of(count("lot_row"),count("lot_delivery"))).containsExactly(3L,3L);
  }

  /**
   * Every element is checked against its row by a foreign key, whose plan a connection keeps. A plan made while the table
   * is small would read it all, for each element, also when it has grown.
   */
  @Test void theRowOfAnElementIsNeverLookedForInTheWholeTable() throws Exception {
    var lot=lot(40);
    var groups=lot.groups(10);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    tx.executeWithoutResult(status->{
      assertThat(lot.send(api,groups.get(0)).status()).isEqualTo(200);
      // From here every plan is made again, for few rows.
      db.sql("analyze ouf_udp.lot_row").update();
      long before=read();
      for(var group:groups.subList(1,groups.size()))assertThat(lot.send(api,group).status()).isEqualTo(200);
      assertThat(read()-before).isZero();
    });
  }
  // By this transaction.
  private long read(){
    return db.sql("select seq_tup_read from pg_stat_xact_all_tables where relid='ouf_udp.lot_row'::regclass").query(Long.class).single();
  }

  @Test void aGroupOfTheSameLotDoesNotWaitForAnotherOneInside() throws Exception {
    var lot=lot(4);
    var groups=lot.groups(2);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    var inside=new CountDownLatch(1);
    var go=new CountDownLatch(1);
    before=sql->{
      if(!sql.contains("set state='RECEIVED'") || inside.getCount()==0)return;
      inside.countDown();
      try{assertThat(go.await(20,TimeUnit.SECONDS)).isTrue();}
      catch(InterruptedException stopped){throw new AssertionError(stopped);}
    };
    try(var pool=Executors.newSingleThreadExecutor()){
      var first=pool.submit(()->lot.send(api,groups.getFirst()).status());
      assertThat(inside.await(20,TimeUnit.SECONDS)).isTrue();
      assertThat(lot.send(api,groups.getLast()).status()).isEqualTo(200);
      assertThat(first.isDone()).isFalse();
      go.countDown();
      assertThat(first.get(20,TimeUnit.SECONDS)).isEqualTo(200);
    }
    assertThat(count("lot_delivery")).isEqualTo(4);
  }

  // --- Parents of a delivery: the same answers as the two foreign keys ---

  private static final String COPY="""
      insert into ouf_udp.lot_delivery(handoff_id,candidate_id,receipt,item,payload,raw_id,idempotency_key,key_digest,row_ref,
        occurrence_key,root_id)
      select handoff,coalesce(:candidate,candidate_id),gen_random_uuid(),item,payload,coalesce(cast(:raw as uuid),raw_id),
        handoff,key_digest||n,row_ref,occurrence_key||n,root_id
      from (select * from ouf_udp.lot_delivery order by handoff_id limit 1) d,generate_series(1,3) n,
        lateral (select 'api:'||md5(occurrence_key||n)||md5(occurrence_key||n) as handoff) h
      """;
  private int copy(String candidate,UUID raw){
    return db.sql(COPY).param("candidate",candidate,java.sql.Types.VARCHAR).param("raw",raw==null?null:raw.toString(),java.sql.Types.VARCHAR)
        .update();
  }

  private BulkLot received() throws Exception {
    var lot=lot(2);
    var groups=lot.groups(2);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    assertThat(lot.send(api,groups.getFirst()).status()).isEqualTo(200);
    return lot;
  }

  private static void refusedByAKey(org.assertj.core.api.ThrowableAssert.ThrowingCallable work){
    assertThatThrownBy(work).isInstanceOf(DataAccessException.class).rootCause()
        .isInstanceOfSatisfying(SQLException.class,failure->assertThat(failure.getSQLState()).isEqualTo("23503"));
  }

  /** A second lot without deliveries, and without rows in the other tables that name it. */
  private String spare(){return spare(99);}
  private String spare(int sequence){
    String id=LotContract.hash("spare"+UUID.randomUUID());
    db.sql("""
        insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot)
        select :id,partition_id,bundle_ref,jsonb_set(lot,'{sequenceNo}',to_jsonb(:n)) from ouf_udp.lot_candidate limit 1
        """).param("id",id).param("n",sequence).update();
    return id;
  }

  @Test void aDeliveryNeedsItsLotAndItsOriginal() throws Exception {
    received();
    refusedByAKey(()->copy("absent",null));
    refusedByAKey(()->copy(null,UUID.randomUUID()));
    assertThat(count("lot_delivery")).isEqualTo(2);
    assertThat(copy(null,null)).isEqualTo(3);
  }

  @Test void aParentWithDeliveriesStays() throws Exception {
    received();
    String spare=spare();
    copy(spare,null);
    refusedByAKey(()->db.sql("delete from ouf_udp.lot_candidate where id=:id").param("id",spare).update());
    refusedByAKey(()->db.sql("update ouf_udp.lot_candidate set id='other' where id=:id").param("id",spare).update());
    assertThat(db.sql("update ouf_udp.lot_candidate set id=id where id=:id").param("id",spare).update()).isOne();
    String empty=spare(98);
    assertThat(db.sql("delete from ouf_udp.lot_candidate where id=:id").param("id",empty).update()).isOne();
    assertThatThrownBy(()->db.sql("delete from ouf_udp.lake_object where lake_object_id=(select raw_id from ouf_udp.lot_delivery limit 1)")
        .update()).isInstanceOf(DataAccessException.class);
    // TRUNCATE follows the key on lot_row.
    db.sql("truncate ouf_udp.lot_candidate cascade").update();
    assertThat(count("lot_delivery")).isZero();
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aDeliveryAndTheDeletionOfItsLotNeverBothPass(boolean deliveryFirst) throws Exception {
    received();
    String spare=spare();
    Runnable deliver=()->copy(spare,null);
    Runnable delete=()->db.sql("delete from ouf_udp.lot_candidate where id=:id").param("id",spare).update();
    try(var pool=Executors.newSingleThreadExecutor()){
      Future<?> second=tx.execute(status->{
        (deliveryFirst?deliver:delete).run();
        var waiting=pool.submit(deliveryFirst?delete:deliver);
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
    assertThat(count("lot_delivery")).isEqualTo(deliveryFirst?5:2);
  }

  @Test void anOldSnapshotNeverDeletesALot() throws Exception {
    received();
    String spare=spare();
    var frozen=new TransactionTemplate(tx.getTransactionManager());
    frozen.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
    refusedByAKey(()->frozen.executeWithoutResult(status->
        db.sql("delete from ouf_udp.lot_candidate where id=:id").param("id",spare).update()));
  }

  // --- V67 ---

  @Test void theNewCheckAcceptsTheSameHashes(){
    String good="sha256:"+"0123456789abcdef".repeat(4);
    for(String value:List.of(good,good+"\n",good+"0",good.substring(1),good.substring(0,70),good.toUpperCase(Locale.ROOT),
        good.replace('a','g'),good.replace('a','\u00e0'),"x"+good,"\n"+good,good.replace("0123","01\n3"),"sha256:","",good.replace(":",";")))
      assertThat(db.sql("select (:v ~ '^sha256:[0-9a-f]{64}$')=(length(:v)=71 and :v ~ '^sha256:[0-9a-f]+$')").param("v",value)
          .query(Boolean.class).single()).as(value).isTrue();
    assertThat(db.sql("""
        select pg_get_constraintdef(oid) from pg_constraint
        where conrelid='ouf_udp.lot_row'::regclass and conname='lot_row_record_hash_check'
        """).query(String.class).single()).contains("length(record_hash) = 71","^sha256:[0-9a-f]+$");
  }

  /** From V66 with rows to V67: nothing is rewritten, every row is still there and readable, and the checks work. */
  @Test void theMigrationKeepsTheRowsAlreadyPresent() throws Exception {
    received();
    var url=System.getenv("OUF_UDP_DB_URL");
    String name="lot_v67_"+UUID.randomUUID().toString().replace("-","");
    db.sql("create database "+name).update();
    try{
      var source=new DriverManagerDataSource(url.substring(0,url.lastIndexOf('/')+1)+name,System.getenv("OUF_UDP_DB_USER"),
          System.getenv("OUF_UDP_DB_PASSWORD"));
      var old=JdbcClient.create(source);
      org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("66").load().migrate();
      var saved=new LinkedHashMap<String,String>();
      for(String table:List.of("lake_object","lot_candidate","lot_original","lot_row","lot_delivery"))
        saved.put(table,db.sql("select coalesce(jsonb_agg(to_jsonb(t)),'[]')::text from ouf_udp."+table+" t").query(String.class).single());
      // The rows of this test's lot, without the rest of the catalogue that they refer to.
      new TransactionTemplate(new org.springframework.jdbc.datasource.DataSourceTransactionManager(source)).executeWithoutResult(status->{
        old.sql("set local session_replication_role=replica").update();
        saved.forEach((table,rows)->old.sql("insert into ouf_udp."+table+" select * from jsonb_populate_recordset(null::ouf_udp."+table
            +",cast(:rows as jsonb))").param("rows",rows).update());
      });
      String files="select string_agg(relname||relfilenode,',' order by relname) from pg_class where oid in "
          +"('ouf_udp.lot_delivery'::regclass,'ouf_udp.lot_row'::regclass)";
      String content="select jsonb_agg(to_jsonb(d) order by handoff_id)::text from ouf_udp.lot_delivery d";
      String filesBefore=old.sql(files).query(String.class).single(),contentBefore=old.sql(content).query(String.class).single();
      org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("67").load().migrate();
      assertThat(old.sql(files).query(String.class).single()).isEqualTo(filesBefore);
      assertThat(old.sql(content).query(String.class).single()).isEqualTo(contentBefore);
      assertThatThrownBy(()->old.sql("delete from ouf_udp.lot_candidate where id=(select candidate_id from ouf_udp.lot_delivery limit 1)")
          .update()).isInstanceOf(DataAccessException.class);
      assertThat(old.sql(COPY).param("candidate",null,java.sql.Types.VARCHAR).param("raw",null,java.sql.Types.VARCHAR).update()).isEqualTo(3);
      old.sql("alter table ouf_udp.lot_row validate constraint lot_row_record_hash_check").update();
      // V73 changes only where the next elements are written.
      org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("72").load().migrate();
      filesBefore=old.sql(files).query(String.class).single();
      contentBefore=old.sql(content).query(String.class).single();
      org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("73").load().migrate();
      assertThat(old.sql(files).query(String.class).single()).isEqualTo(filesBefore);
      assertThat(old.sql(content).query(String.class).single()).isEqualTo(contentBefore);
      // A single column left behind would be moved out in place of the payload.
      assertThat(old.sql("select attname from pg_attribute where attrelid='ouf_udp.lot_delivery'::regclass and attnum>0 and not attisdropped and attstorage not in ('p','m')")
          .query(String.class).list()).isEmpty();
      // V74 leaves the rows as they are, and then refuses a key that is neither the handoff nor its occurrence.
      org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("74").load().migrate();
      assertThat(old.sql(files).query(String.class).single()).isEqualTo(filesBefore);
      assertThat(old.sql(content).query(String.class).single()).isEqualTo(contentBefore);
      old.sql("alter table ouf_udp.lot_delivery validate constraint lot_delivery_key").update();
      assertThatThrownBy(()->old.sql("""
          insert into ouf_udp.lot_delivery select r.* from (select * from ouf_udp.lot_delivery limit 1) d,
            jsonb_populate_record(null::ouf_udp.lot_delivery,to_jsonb(d)||'{"idempotency_key":"handoff:another"}') r
          """).update()).isInstanceOf(DataAccessException.class).hasMessageContaining("lot_delivery_key");
    }finally{db.sql("drop database "+name+" with (force)").update();}
  }
}
