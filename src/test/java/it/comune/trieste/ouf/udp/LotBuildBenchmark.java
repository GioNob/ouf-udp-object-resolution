package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;

/**
 * From a closed lot to the readers. Not in the ordinary suite: its name does not end with Test. Run one method at a time
 * with -Dtest=LotBuildBenchmark#tenThousandRows. Every row has four objects and three links. The figures go to
 * target/lot-build-benchmark.txt too. The rows are placed in the database directly: the intake has its own benchmark.
 */
// The maintenance of the lake would look for the original in a storage that this context does not have.
@org.springframework.test.context.TestPropertySource(properties="ouf.udp.lake.maintenance.initial-delay-ms=86400000")
class LotBuildBenchmark extends LotHeadPostgresTest {
  @Test void tenThousandElements() throws Exception {measure(2_500);}
  @Test void tenThousandRows() throws Exception {measure(10_000);}
  @Test void hundredThousandElements() throws Exception {measure(25_000);}
  @Test void hundredThousandRows() throws Exception {measure(100_000);}
  @Test void hundredThousandRowsWithHeldRows() throws Exception {measure(100_000,1_000);}
  @Test void tenThousandRowsInProduction() throws Exception {production(10_000);}
  @Test void hundredThousandRowsInProduction() throws Exception {production(100_000);}
  @Test void tenThousandRowsWithAVocabulary() throws Exception {coded(9_500);}
  @Test void hundredThousandRowsWithAVocabulary() throws Exception {coded(100_000);}
  @Test void whatStaysInMemoryWithAVocabulary() throws Exception {
    var live=process("what stays in memory",ready(100_000,true),new LotBuildProcess.Setting("1g",300,0,true,1));
    assertThat(live.figures().get("live")).isLessThan(450L);
  }

  /** Four types and three links for each row, a value of a vocabulary, some cells it does not know: as a first lot, then warm. */
  private void coded(int rows) throws Exception {
    var csv=ready(rows,true);
    var result=process("first lot of the process, then the same again",csv,new LotBuildProcess.Setting("1g",300,0,false,3));
    say("  elements=%d objects=%d links=%d values=%d ms per 1,000 elements=%d",
        db.sql("select count(*) from ouf_udp.lot_delivery").query(Long.class).single(),
        db.sql("select count(*) from ouf_udp.lot_object").query(Long.class).single(),
        db.sql("select count(*) from ouf_udp.lot_edge").query(Long.class).single(),
        db.sql("select count(*) from ouf_udp.codelist_property_state").query(Long.class).single(),result.figures().get("ms")*1_000/(rows*4));
  }

  /** The preparation with the heap of the installation and 300 MB of vocabularies: what stays in memory, the time, a resume. */
  private void production(int rows) throws Exception {
    var publication=ready(rows,false);
    int parts=rows*4/fixture.worker.partSize;
    var live=process("what stays in memory",publication,new LotBuildProcess.Setting("1g",300,0,true,1));
    again();
    process("time",publication,new LotBuildProcess.Setting("1g",300,0,false,1));
    again();
    process("sudden end at half",publication,new LotBuildProcess.Setting("1g",300,parts/2,false,1));
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()").update();
    process("resume from half",publication,new LotBuildProcess.Setting("1g",300,0,false,1));
    assertThat(live.figures().get("live")).isLessThan(450L);
  }
  private LotBuildProcess.Result process(String name,CsvLotFixture csv,LotBuildProcess.Setting setting) throws Exception {
    var input=JSON.createObjectNode().set("publication",csv.candidate.get("publication"));
    var result=LotBuildProcess.run(((ObjectNode)input).set("vocabulary",csv.vocabulary()),setting);
    say("%s: %s %s",name,setting,result);
    assertThat(result.exit()).as(name).isZero();
    return result;
  }
  private void again(){again(db,tx);}
  /** Forgets the preparation. */
  static void again(org.springframework.jdbc.core.simple.JdbcClient db,org.springframework.transaction.support.TransactionTemplate tx){
    tx.executeWithoutResult(status->{
      // Nothing else may delete the rows of a generation.
      db.sql("set local session_replication_role=replica").update();
      for(String table:List.of("lot_build_part","lot_build_result","lot_build_dependency","lot_edge","lot_external_edge","lot_open_link","lot_suspended_edge",
          "lot_dependency","lot_stable_key","lot_local_concept","codelist_property_state","lot_waiting","lot_class","lot_presence","lot_link_class","lot_object","lot_build","lot_generation"))
        db.sql("delete from ouf_udp."+table).update();
    });
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()").update();
  }

  static void say(String format,Object... values) throws Exception {
    String line=String.format(Locale.ROOT,"BUILD "+format+"%n",values);
    System.out.print(line);
    Files.writeString(Path.of("target","lot-build-benchmark.txt"),line,StandardOpenOption.CREATE,StandardOpenOption.APPEND);
  }
  private interface Work<T>{T run() throws Exception;}
  private static <T> T timed(String name,Work<T> work) throws Exception {
    System.gc();
    var peak=new AtomicLong();
    var stop=new AtomicBoolean();
    var heap=java.lang.management.ManagementFactory.getMemoryMXBean();
    long before=heap.getHeapMemoryUsage().getUsed();
    var watch=Thread.ofPlatform().daemon().start(()->{
      while(!stop.get()){
        peak.accumulateAndGet(heap.getHeapMemoryUsage().getUsed(),Math::max);
        try{Thread.sleep(20);}catch(InterruptedException e){return;}
      }
    });
    long start=System.nanoTime();
    try{return work.run();}
    finally{
      long ms=(System.nanoTime()-start)/1_000_000;
      stop.set(true);
      watch.join();
      say("%s ms=%d heap before=%d MB peak=%d MB",name,ms,before>>20,peak.get()>>20);
    }
  }

  /** What a lot of other kinds adds under the lock, on synthetic rows: results of an interface and questions. */
  private void others(LotPromotion.Claim claim){
    var key=claim.scope();
    String visible=LotBuild.visible(claim.event());
    synthetic("results of an interface, one for each element","""
        insert into ouf_udp.lot_build_result(visible_hash,ordinal,handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,
          revision,outcome,urban_object_id)
        select '%1$s',row_number() over(order by handoff_id),handoff_id,'%2$s','%3$s','run',handoff_id,1,'APPLIED',urban_id
        from ouf_udp.lot_delivery;
        update ouf_udp.lot_build set epochs='["epoch"]'
        """.formatted(visible,key.tenant(),key.source()),db->{
      LotResults.settle(db,key,visible);
      db.sql("""
          select min(nextval(feed.sequence)) from
            (select pg_get_serial_sequence('ouf_udp.api_handoff_outcome','position')::regclass sequence offset 0) feed
            cross join generate_series(1,:n)
          """).param("n",claim.event().get("handoffCount").longValue()).query(Long.class).single();
    });
    synthetic("a question for each row, and those of the previous load closed","""
        insert into ouf_udp.codelist_property_state(tenant_id,source_id,unit_ref,bundle_ref,partition_id,visible_hash,urban_id,
          source_revision,handoff_id,field,iri,family,path,context,proof,observation_key,code_key,row_key)
        select '%2$s','%3$s','unit','%4$s','%5$s',v.h,d.urban_id,'run',v.h||d.handoff_id,'field','iri','family','[]','{}',
          '{"reason":"UNRESOLVED","ruleHash":"rule"}',v.h||d.handoff_id,'code '||d.row_ordinal%%1000,'row '||d.handoff_id
        from (select distinct on (row_ordinal) * from ouf_udp.lot_delivery order by row_ordinal,handoff_id) d
        cross join (values('previous'),('%1$s')) v(h);
        insert into ouf_udp.codelist_pending(code_key) select distinct code_key from ouf_udp.codelist_property_state;
        insert into ouf_udp.codelist_pending_occurrence(pending_id,observation_key,property_id,reason,checked_hash)
        select p.id,s.observation_key,s.id,'UNRESOLVED','rule' from ouf_udp.codelist_property_state s
        join ouf_udp.codelist_pending p using(code_key) where s.visible_hash='previous'
        """.formatted(visible,key.tenant(),key.source(),key.ref(),key.partition()),db->{
      var bundle=(ObjectNode)claim.bundle().deepCopy();
      bundle.putArray("include").addObject().putObject("codelist").putObject("rule");
      new CodelistPendingRepository(db,"").publish(bundle,key.partition(),visible);
    });
  }
  // The rows of the setting skip the constraints, the measured statements do not. Nothing stays.
  private void synthetic(String name,String setting,java.util.function.Consumer<org.springframework.jdbc.core.simple.JdbcClient> work){
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      db.sql("set local session_replication_role=replica").update();
      for(String one:setting.split(";\n"))db.sql(one).update();
      db.sql("set local session_replication_role=origin").update();
      var statements=new ArrayList<Map.Entry<Long,String>>();
      try{
        timed("  synthetic: "+name,()->{
          work.accept(BulkLot.tapped(db,sql->statements.add(Map.entry(System.nanoTime(),sql.strip().replaceAll("\\s+"," ")))));
          return null;
        });
        longest(statements,"end");
      }catch(Exception failure){throw new IllegalStateException(failure);}
    });
  }

  // The longest statements, each one up to the following.
  private static void longest(List<Map.Entry<Long,String>> statements,String end) throws Exception {
    statements.add(Map.entry(System.nanoTime(),end));
    var longest=new TreeMap<Long,String>(Comparator.reverseOrder());
    for(int i=1;i<statements.size();i++)
      longest.put(statements.get(i).getKey()-statements.get(i-1).getKey(),statements.get(i-1).getValue());
    for(var one:longest.entrySet().stream().limit(4).toList())
      say("    ms=%d %s",one.getKey()/1_000_000,one.getValue().substring(0,Math.min(160,one.getValue().length())));
  }

  /** Hears each statement of a group before it runs. */
  volatile java.util.function.Consumer<String> sending=sql->{};
  /** A lot whose groups are ready to be sent. */
  record Arriving(CsvLotFixture csv,BulkLot lot,LotGroupApi api,List<ObjectNode> groups){}
  /** @param entries of the vocabulary @param size elements of a group @param distinct as in CsvLotFixture */
  Arriving arriving(int rows,boolean coded,int entries,int size,int distinct) throws Exception {
    return arriving(rows,coded,entries,size,distinct,0);
  }
  private Arriving arriving(int rows,boolean coded,int entries,int size,int distinct,int held) throws Exception {
    var runtime=fixture;
    runtime.contract.linksChoice=true;
    runtime.gate.csvMaxRows=1_000_000;
    runtime.control.csvMaxRows=1_000_000;
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    // Equal rows have no code that tells them apart: UDP numbers them.
    if(coded && distinct<rows)runtime.gate.rowNumbers=true;
    var csv=coded?CsvLotFixture.manyCoded(runtime,head.partitionKey,rows,3,distinct):CsvLotFixture.manyLinked(runtime,head.partitionKey,rows,3);
    var codes=new HashMap<Integer,String>();
    for(int i=0;i<held;i++)codes.put(i*rows/held,"!KEY_MISSING");
    if(held>0)csv.codes(codes);
    // Content of its own: the same one cannot be kept both open and restricted, and other tests keep it open.
    csv.commonRaw=runtime.lake.store("{\"kept\":\"restricted\"}".getBytes(),TENANT,SOURCE,"row","RAW","application/json","AUDIT","RESTRICTED",
        OffsetDateTime.now().plusDays(365),"benchmark");
    installOwner(csv,configureOwner());
    var intake=new LotGroupIntake(BulkLot.tapped(db,sql->sending.accept(sql)),tx,runtime.intake,runtime.contract,runtime.nativeIntake,lakes,BulkLot.originals(runtime),runtime.validator);
    if(coded){
      csv.coded(CsvLotFixture.vocabulary(entries));
      csv.deliveries.clear();
      csv.prepare(1,null);
      when(runtime.owner.ownerRead(eq("lot-runs"),any())).thenAnswer(ownerRun(csv));
      intake.codelistRecovery=csv.recovery();
    }
    var lot=BulkLot.csv(csv);
    var api=new LotGroupApi(runtime.authorization,intake,16);
    if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
    return new Arriving(csv,lot,api,lot.groups(size));
  }
  void announce(Arriving a){
    fixture.intake.ownerAccept(a.lot().outcome,false,null,null,List.of(str(a.lot().outcome,"outcomeHash")),()->{});
    assertThat(a.lot().announce(a.api(),a.lot().manifest(true,a.groups())).status()).isEqualTo(200);
  }

  /** A closed lot, that nobody has prepared yet. */
  private CsvLotFixture ready(int rows,boolean coded) throws Exception {
    return ready(rows,coded,0);
  }
  private CsvLotFixture ready(int rows,boolean coded,int held) throws Exception {
    var arriving=arriving(rows,coded,8_000,1_000,Integer.MAX_VALUE,held);
    var csv=arriving.csv();
    var lot=arriving.lot();
    var api=arriving.api();
    announce(arriving);
    var groups=arriving.groups();
    say("--- rows=%d elements=%d groups=%d max heap=%d MB",rows,lot.messages.size(),groups.size(),Runtime.getRuntime().maxMemory()>>20);
    timed("receipt with four senders",()->{
      var waiting=new java.util.concurrent.ConcurrentLinkedQueue<>(groups);
      try(var pool=java.util.concurrent.Executors.newFixedThreadPool(4)){
        var senders=new ArrayList<java.util.concurrent.Future<?>>();
        for(int i=0;i<4;i++)senders.add(pool.submit(()->{
          for(var group=waiting.poll();group!=null;group=waiting.poll()){
            // A proof of the run lasts some seconds: the sender repeats the group that met its end.
            try{assertThat(lot.send(api,group).status()).isEqualTo(200);}
            catch(PublicationAccessFailure expired){assertThat(lot.send(api,group).status()).isEqualTo(200);}
          }
        }));
        for(var sender:senders)sender.get();
      }
      return null;
    });
    new LotClosure(db,tx).run();
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("READY");
    for(String table:List.of("lot_row","lot_delivery","lot_candidate"))db.sql("analyze ouf_udp."+table).update();
    csv.deliveries.clear();
    groups.clear();
    lot.messages.clear();
    return csv;
  }

  private void measure(int rows) throws Exception {
    measure(rows,0);
  }
  private void measure(int rows,int held) throws Exception {
    var csv=ready(rows,false,held);
    var runtime=fixture;
    var claim=runtime.worker.claim();
    var prepared=timed("preparation outside the lock",()->runtime.worker.prepare(claim));
    var statements=new ArrayList<Map.Entry<Long,String>>();
    org.springframework.test.util.ReflectionTestUtils.setField(runtime.worker,"db",
        BulkLot.tapped(db,sql->statements.add(Map.entry(System.nanoTime(),sql.strip().replaceAll("\\s+"," ")))));
    timed("publication under the lock",()->{
      tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
      return null;
    });
    longest(statements,"commit");
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
    say("objects=%d edges=%d document=%d bytes",db.sql("select count(*) from ouf_udp.lot_object").query(Long.class).single(),
        db.sql("select count(*) from ouf_udp.lot_edge").query(Long.class).single(),
        db.sql("select length(document::text) from ouf_udp.lot_generation").query(Long.class).single());
    others(claim);
    for(String table:List.of("lot_object","lot_edge"))db.sql("analyze ouf_udp."+table).update();
    // As approved, then as after a decision that leaves everything open, then with a column and the links closed.
    var receipt=reader().csvReceipt(csv.search,LotVisible.READER);
    assertThat(receipt.heldRows()).isEqualTo(held);
    assertThat(receipt.count()).isEqualTo(rows-held);
    readings("as approved",csv);
    var approved=CsvColumnAccess.classification(csv.mapping);
    var columns=new TreeSet<String>();
    var links=new TreeSet<String>();
    for(var e:approved.get("labels").properties())if("OPEN".equals(e.getValue().textValue()))columns.add(e.getKey());
    for(var e:approved.get("relations").properties())if("OPEN".equals(str(e.getValue(),"label")))links.add(e.getKey());
    for(int number=1;number<=2;number++){
      if(number==2){columns.remove(columns.last());links.clear();}
      db.sql("""
          insert into ouf_udp.publication_visibility(partition_id,number,origin,bundle_ref,columns,links,state_hash)
          select partition_id,:n,'VERSION',bundle_ref,cast(:c as jsonb),cast(:l as jsonb),'benchmark' from ouf_udp.lot_candidate
          """).param("n",number).param("c",JSON.valueToTree(columns).toString()).param("l",JSON.valueToTree(links).toString()).update();
      readings(number==1?"with a decision, all open":"with a column and the links closed",csv);
    }
    var lots=reader();
    var id=db.sql("select urban_object_id from ouf_udp.lot_object limit 1").query(UUID.class).single();
    timed("one object",()->lots.current(id,LotVisible.READER));
    var type=db.sql("select canonical_type from ouf_udp.lot_object where urban_object_id=:id").param("id",id).query(String.class).single();
    timed("one page of the objects of a type",()->lots.search(type,null,51,null,LotVisible.READER));
  }

  private LotServing reader(){
    var lots=LotHeadPostgresTest.serving(db);
    lots.csvMaxRows=1_000_000;
    lots.linksChoice=true;
    return lots;
  }
  private void readings(String state,CsvLotFixture csv) throws Exception {
    var lots=reader();
    ObjectNode first=((ObjectNode)csv.search.deepCopy()).put("contract","ouf.published-data.v1").put("pageSize",50);
    first.remove("limit");
    var middle=first.deepCopy();
    for(int page=0;page<100;page++)middle.put("cursor",lots.published(middle,LotVisible.READER).nextCursor());
    var linked=first.deepCopy().put("contract",CsvLinks.CONTRACT);
    for(int time=1;time<=2;time++){
      say("  %s, time %d",state,time);
      timed("receipt of the file",()->lots.csvReceipt(csv.search,LotVisible.READER));
      timed("one page of the table",()->lots.published(first,LotVisible.READER));
      timed("page 101 of the table",()->lots.published(middle,LotVisible.READER));
      timed("one page with links",()->lots.publishedV2(linked,LotVisible.READER));
      timed("count of the links",()->lots.relatedCount(csv.search,LotVisible.READER));
    }
  }
}
