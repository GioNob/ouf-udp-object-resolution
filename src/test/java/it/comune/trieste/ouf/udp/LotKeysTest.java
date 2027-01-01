package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.util.*;
import java.util.stream.LongStream;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;

/** The keys of V75: a load writes only in its own pages, and nothing enters twice. */
class LotKeysTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lake;
  @Autowired org.flywaydb.core.Flyway flyway;
  private LotRuntimeTest runtime;
  private LotGroupApi api;

  @BeforeEach void setup() throws Exception {
    runtime=new LotRuntimeTest();
    beans.autowireBean(runtime);
    runtime.setup();
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    api=api(db,tx);
  }
  private LotGroupApi api(JdbcClient client,TransactionTemplate work){
    var single=new LotIntake(client,work,runtime.nativeIntake,runtime.contract);
    single.head=runtime.intake.head;
    return new LotGroupApi(runtime.authorization,new LotGroupIntake(client,work,single,runtime.contract,runtime.nativeIntake,lake,
        BulkLot.originals(runtime),runtime.validator),16);
  }

  private BulkLot file(int rows) throws Exception {
    var csv=CsvLotFixture.manyRows(runtime,"bulk",rows);
    csv.checkAndGrant();
    csv.enqueue();
    runtime.gate.installNext();
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    assertThat(runtime.intake.outcome(lot.outcome,List.of(str(lot.outcome,"outcomeHash"))).ref()).isNotNull();
    return lot;
  }
  private BulkLot observations(){
    var outcome=runtime.event.deepCopy();
    var deliveries=runtime.deliveries(outcome);
    long last=deliveries.stream().mapToLong(d->d.at("/payload/lotOccurrence/ordinal").longValue()).max().orElseThrow();
    return BulkLot.api(runtime,outcome,deliveries,List.of(LongStream.rangeClosed(0,last).boxed().toList()));
  }
  private void received(BulkLot lot,boolean complete){
    var groups=lot.groups(1000);
    assertThat(lot.announce(api,lot.manifest(complete,groups)).status()).isEqualTo(200);
    for(var group:groups)assertThat(lot.send(api,group).status()).isEqualTo(200);
  }

  /** The same element once more, with some columns changed. */
  private int again(JdbcClient client,String changes){
    return client.sql("""
        insert into ouf_udp.lot_delivery select r.* from (select * from ouf_udp.lot_delivery order by handoff_id limit 1) d,
          jsonb_populate_record(null::ouf_udp.lot_delivery,to_jsonb(d)||jsonb_build_object('receipt',gen_random_uuid())||cast(:c as jsonb)) r
        """).param("c",changes).update();
  }
  private String other(){
    String id=hash("other"+UUID.randomUUID());
    db.sql("""
        insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot)
        select :id,partition_id,bundle_ref,jsonb_set(lot,'{sequenceNo}','99') from ouf_udp.lot_candidate limit 1
        """).param("id",id).update();
    return id;
  }
  private static void refused(String state,String constraint,org.assertj.core.api.ThrowableAssert.ThrowingCallable work){
    assertThatThrownBy(work).isInstanceOf(DataAccessException.class).rootCause().hasMessageContaining(constraint)
        .isInstanceOfSatisfying(SQLException.class,failure->assertThat(failure.getSQLState()).isEqualTo(state));
  }

  // --- Nothing enters twice ---

  @Test void anObservationEntersOneLotOnly(){
    received(observations(),false);
    String elsewhere="{\"row_ordinal\":null,\"candidate_id\":\""+other()+"\"}";
    refused("23505","lot_delivery_observation",()->again(db,elsewhere));
    refused("23505","duplicate key",()->again(db,"{}"));
  }

  @Test void anElementOfAFileCannotNameAnotherLot() throws Exception {
    received(file(2),true);
    refused("23505","duplicate key",()->again(db,"{}"));
    // An occurrence is a digest of its lot: the same element, or a forged one with its own handoff, stays out of another lot.
    refused("23514","with the occurrence of another lot",()->again(db,"{\"row_ordinal\":null,\"candidate_id\":\""+other()+"\"}"));
    String forged=hash("forged"),name=UUID.nameUUIDFromBytes(("[\""+forged+"\",\"handoff\"]").getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
    refused("23514","with the occurrence of another lot",()->again(db,"{\"row_ordinal\":null,\"occurrence_key\":\""+forged+"\",\"handoff_id\":\""+name
        +"\",\"idempotency_key\":\"handoff:"+forged.substring(7)+"\"}"));
    refused("23514","lot_delivery_handoff",()->again(db,"{\"occurrence_key\":\""+hash("another")+"\"}"));
    refused("23514","lot_delivery_handoff",()->again(db,"{\"handoff_id\":\""+UUID.randomUUID()+"\"}"));
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void theRouteOfSingleObjectsRefusesAnElementOfALot(boolean file) throws Exception {
    received(file?file(2):observations(),file);
    // Without the reference to the bundle: only the handoff says where the element is.
    refused("P0001","UDP_LOT_ROUTE_REQUIRED",()->db.sql("""
        insert into ouf_udp.handoff_intake select r.* from (select * from ouf_udp.lot_delivery limit 1) d,
          jsonb_populate_record(null::ouf_udp.handoff_intake,jsonb_build_object('handoff_id',d.handoff_id,'source_id',:s,'payload_json','{}'::jsonb)) r
        """).param("s",SOURCE).update());
  }

  /** The database and LotOccurrence must hash the same text, whatever the names of a source contain. */
  @Test void theDatabaseWritesTheSameCanonicalText() throws Exception {
    var node=JSON.createObjectNode().put("z","\u0001\b\t\n\f\r\"\\/ \u007f\u2028\u00e8\ud83d\ude00<&'").put("aa",-7).put("B",9007199254740991L).put("a b",true);
    node.putNull("null").putArray("list").add(2).add(1).addObject().put("b","").put("a","x");
    node.putObject("empty").putArray("none");
    assertThat(db.sql("select ouf_udp.canonical_text(cast(:v as jsonb))").param("v",node.toString()).query(String.class).single())
        .isEqualTo(canonicalText(node));
  }

  // --- The history does not weigh ---

  /** An index that does not begin with the lot is written all over, at random. Those that must be so are named here. */
  @Test void everyIndexOfTheLargeTablesBeginsWithTheLot(){
    assertThat(db.sql("""
        select c.relname from pg_index i join pg_class c on c.oid=i.indexrelid
        left join pg_attribute a on a.attrelid=i.indrelid and a.attnum=i.indkey[0]
        where i.indrelid in ('ouf_udp.lot_delivery'::regclass,'ouf_udp.lot_row'::regclass,'ouf_udp.lot_object'::regclass,
          'ouf_udp.lot_edge'::regclass,'ouf_udp.codelist_property_state'::regclass)
          and a.attname is distinct from 'candidate_id' and a.attname is distinct from 'visible_hash'
        """).query(String.class).list()).containsExactlyInAnyOrder(
            "lot_delivery_observation",      // only the elements of an interface
            "lot_source_rows",               // only the rows of an interface: the last event of a row may be in any earlier lot
            "codelist_property_state_pkey",  // identifiers in order of time
            "codelist_revision",             // only the objects without a lot
            "codelist_same_row");            // the same row of the source in different loads
  }

  /** Neither a scan nor another lot: an element, and what refers to it, come from the index of the lot. */
  @Test void anElementIsFoundInItsLot(){
    received(observations(),false);
    tx.executeWithoutResult(status->{
      db.sql("set local enable_seqscan=off").update();
      String plan=String.join("\n",db.sql("""
          explain select * from ouf_udp.lot_readable_delivery
          where candidate_id=(select candidate_id from ouf_udp.lot_observation where handoff_id='api:x') and handoff_id='api:x'
          """).query(String.class).list());
      assertThat(plan).contains("lot_delivery_observation").contains("lot_delivery_pkey");
    });
  }

  // --- A lot in progress when the migration arrives ---

  /** All the rows of the service, as V74 kept them, in a database of their own. */
  private void copied(JdbcClient old,DriverManagerDataSource source){
    new TransactionTemplate(new DataSourceTransactionManager(source)).executeWithoutResult(status->{
      old.sql("set local session_replication_role=replica").update();
      for(String table:old.sql("select tablename from pg_tables where schemaname='ouf_udp' and tablename not in ('flyway_schema_history','spatial_ref_sys') order by 1")
          .query(String.class).list()){
        String columns=old.sql("""
            select string_agg(quote_ident(attname),',' order by attnum) from pg_attribute
            where attrelid=cast('ouf_udp.'||quote_ident(:t) as regclass) and attnum>0 and not attisdropped and attgenerated=''
            """).param("t",table).query(String.class).single();
        String rows=db.sql("select jsonb_agg(to_jsonb(t))::text from ouf_udp.\""+table+"\" t").query(String.class).optional().orElse(null);
        if(rows==null)continue;
        old.sql("delete from ouf_udp.\""+table+"\"").update();
        old.sql("insert into ouf_udp.\""+table+"\"("+columns+") overriding system value select "+columns
            +" from jsonb_populate_recordset(null::ouf_udp.\""+table+"\",cast(:rows as jsonb))").param("rows",rows).update();
      }
    });
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aHalfReceivedLotGoesOnAfterTheMigration(boolean file) throws Exception {
    var lot=file?file(4):observations();
    var groups=file?lot.groups(2):List.of(lot.group(lot.messages.subList(0,1)),lot.group(lot.messages.subList(1,lot.messages.size())));
    assertThat(lot.announce(api,lot.manifest(file,groups)).status()).isEqualTo(200);
    assertThat(lot.send(api,groups.getFirst()).status()).isEqualTo(200);
    String url=System.getenv("OUF_UDP_DB_URL"),name="lot_v75_"+UUID.randomUUID().toString().replace("-","");
    db.sql("create database "+name).update();
    try{
      var source=new DriverManagerDataSource(url.substring(0,url.lastIndexOf('/')+1)+name,System.getenv("OUF_UDP_DB_USER"),
          System.getenv("OUF_UDP_DB_PASSWORD"));
      var old=JdbcClient.create(source);
      var work=new TransactionTemplate(new DataSourceTransactionManager(source));
      org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("74").load().migrate();
      copied(old,source);
      // One of each of the rows that refer to an element.
      if(!file)work.executeWithoutResult(status->{
        old.sql("set local session_replication_role=replica").update();
        for(String row:List.of(
            "lot_tombstone(partition_id,type_code,object_id,seq,handoff_id) select 'p','other','other',1,handoff_id",
            "lot_final(handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,revision,outcome) select handoff_id,'t','s','r','o',1,'CONFLICT'",
            "lot_page_evidence(handoff_id,occurrence_ref,item_sha256) select handoff_id,'o',repeat('0',64)",
            "lot_conclusion(decision_ref,handoff_id,occurrence_ref,item_sha256,disposition) select gen_random_uuid(),handoff_id,'api-page:'||gen_random_uuid()||'/1/1',repeat('0',64),'APPLIED'"))
          assertThat(old.sql("insert into ouf_udp."+row+" from ouf_udp.lot_delivery").update()).isOne();
      });
      String content="select jsonb_agg(to_jsonb(d) order by handoff_id)::text from ouf_udp.lot_delivery d";
      String files="select pg_relation_filenode('ouf_udp.lot_delivery')";
      var before=List.of(old.sql(content).query(String.class).single(),old.sql(files).query(String.class).single());
      org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("75").load().migrate();
      // The rows are neither changed nor written again, and those that refer to them have received their lot.
      assertThat(List.of(old.sql(content).query(String.class).single(),old.sql(files).query(String.class).single())).isEqualTo(before);
      for(String table:List.of("lot_tombstone","lot_final","lot_page_evidence","lot_conclusion"))
        assertThat(old.sql("select count(*) from ouf_udp."+table+" join ouf_udp.lot_delivery using(candidate_id,handoff_id)")
            .query(Integer.class).single()).as(table).isEqualTo(file?0:1);
      assertThat(old.sql("select tgenabled from pg_trigger where tgname in ('lot_final_immutable','lot_page_immutable','lot_conclusion_immutable')")
          .query(String.class).list()).containsOnly("O").hasSize(3);
      old.sql("alter table ouf_udp.lot_delivery validate constraint lot_delivery_handoff").update();
      refused(file?"23514":"23505",file?"lot_delivery_handoff":"duplicate key",
          ()->again(old,file?"{\"handoff_id\":\""+UUID.randomUUID()+"\"}":"{}"));

      // The service starts only after all the migrations: this code never writes in the tables as they were at V75.
      org.flywaydb.core.Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).load().migrate();

      // The sender did not get the first answer, and goes on.
      var next=api(old,work);
      var repeated=lot.send(next,groups.getFirst());
      assertThat(repeated.status()).as(repeated.toString()).isEqualTo(200);
      assertThat(repeated.body().get("duplicate").booleanValue()).isTrue();
      var rest=lot.send(next,groups.getLast());
      assertThat(rest.status()).as(rest.toString()).isEqualTo(200);
      if(file)new LotClosure(old,work).run();
      assertThat(old.sql("select state from ouf_udp.lot_candidate where id=:id").param("id",lot.id()).query(String.class).single())
          .isEqualTo(file?"READY":"WAITING");
      assertThat(old.sql("select count(*) from ouf_udp.lot_delivery").query(Integer.class).single()).isEqualTo(lot.messages.size());
    }finally{db.sql("drop database "+name+" with (force)").update();}
  }
}
