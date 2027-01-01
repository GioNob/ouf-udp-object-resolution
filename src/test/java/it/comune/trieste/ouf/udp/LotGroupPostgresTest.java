package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Consumer;
import java.util.stream.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** Groups, manifests, closing and their races on a real PostgreSQL. */
class LotGroupPostgresTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lake;
  private LotRuntimeTest runtime;
  private LotGroupApi api;
  private LotClosure closure;
  private volatile Consumer<String> before=sql->{};

  @BeforeEach void setup() throws Exception {
    runtime=new LotRuntimeTest();
    beans.autowireBean(runtime);
    runtime.setup();
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    api=service(db);
    closure=new LotClosure(db,tx);
    runtime.worker.closure=closure;
    before=sql->{};
  }

  private LotGroupApi service(JdbcClient db){
    var client=BulkLot.tapped(db,sql->before.accept(sql));
    var single=new LotIntake(client,tx,runtime.nativeIntake,runtime.contract);
    single.head=runtime.intake.head;
    return new LotGroupApi(runtime.authorization,
        new LotGroupIntake(client,tx,single,runtime.contract,runtime.nativeIntake,lake,
            BulkLot.originals(runtime),runtime.validator),16);
  }

  private CsvLotFixture install(int rows) throws Exception {
    var csv=CsvLotFixture.manyRows(runtime,"bulk",rows);
    csv.checkAndGrant();
    csv.enqueue();
    runtime.gate.installNext();
    return csv;
  }

  private BulkLot csv(int rows) throws Exception {return csv(rows,lot->{});}

  private BulkLot csv(int rows,Consumer<BulkLot> change) throws Exception {
    var csv=install(rows);
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    change.accept(lot);
    lot.refresh();
    return opened(lot);
  }

  private BulkLot opened(BulkLot lot){
    assertThat(runtime.intake.outcome(lot.outcome,List.of(str(lot.outcome,"outcomeHash"))).ref()).isNotNull();
    return lot;
  }

  private BulkLot api(){
    var outcome=runtime.event.deepCopy();
    var deliveries=runtime.deliveries(outcome);
    long last=deliveries.stream().mapToLong(d->d.at("/payload/lotOccurrence/ordinal").longValue()).max().orElseThrow();
    return BulkLot.api(runtime,outcome,deliveries,List.of(List.of(0L),LongStream.rangeClosed(1,last).boxed().toList()));
  }

  private int count(String table,BulkLot lot){
    return db.sql("select count(*) from ouf_udp."+table+" where candidate_id=:id").param("id",lot.id()).query(Integer.class).single();
  }
  private int received(BulkLot lot){
    return db.sql("select count(*) from ouf_udp.lot_group where candidate_id=:id and state='RECEIVED'").param("id",lot.id())
        .query(Integer.class).single();
  }
  private String state(BulkLot lot){
    return db.sql("select state||coalesce(' '||reason,'') from ouf_udp.lot_candidate where id=:id").param("id",lot.id())
        .query(String.class).single();
  }
  private void announced(BulkLot lot,List<ObjectNode> groups){
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
  }
  private void accepted(BulkLot lot,JsonNode group){
    var answer=lot.send(api,group);
    assertThat(answer.status()).as(answer.toString()).isEqualTo(200);
    assertThat(answer.body().get("rejected")).isEmpty();
  }

  // --- 1, 20 ---

  @Test void aFileIsStoredExactlyAsItsSingleDeliveriesAndBecomesReady() throws Exception {
    var lot=csv(7);
    var groups=lot.groups(3);
    ((ObjectNode)groups.getFirst().at("/rows/0")).putArray("bytes").add(10).add(20);
    announced(lot,groups);
    Collections.reverse(groups);
    for(var g:groups){
      closure.run();
      assertThat(state(lot)).isEqualTo("WAITING");
      accepted(lot,g);
    }
    for(var message:lot.messages)assertThat(db.sql("""
        select d.payload=cast(:p as jsonb) and d.item=cast(:i as jsonb) and r.record_hash='sha256:'||encode(sha256(convert_to(r.record,'UTF8')),'hex')
          and d.key_digest is not null and r.ordinal=(d.payload#>>'{lotOccurrence,ordinal}')::bigint
        from ouf_udp.lot_delivery d join ouf_udp.lot_row r on r.candidate_id=d.candidate_id and r.ordinal=d.row_ordinal
        where d.handoff_id=:h
        """).param("p",message.get("payload").toString()).param("i",message.get("item").toString())
        .param("h",str(message.get("item"),"handoffId")).query(Boolean.class).single()).isTrue();
    assertThat(db.sql("select count(*) from ouf_udp.lot_row where byte_from=10 and byte_to=20").query(Integer.class).single()).isOne();
    closure.run();
    assertThat(state(lot)).isEqualTo("READY");
    assertThat(db.sql("select accepted from ouf_udp.lot_candidate where id=:id").param("id",lot.id()).query(Integer.class).single()).isEqualTo(7);
    // One reference to the original for the whole lot, not one for each element.
    assertThat(db.sql("select blocking_lineage_refs from ouf_udp.lake_object where lake_object_id=:id")
        .param("id",lot.parts().getFirst().lake()).query(Integer.class).single()).isOne();
    runtime.worker.tick();
    assertThat(state(lot)).isEqualTo("PROMOTED");
    assertThat(lot.send(api,groups.getFirst()).body().get("duplicate").booleanValue()).isTrue();
  }

  // --- 2, 4, 16 ---

  @ParameterizedTest @ValueSource(strings={"common","payload","item","record","part","source","run"})
  void anAlteredGroupWritesNothing(String what) throws Exception {
    var lot=csv(4);
    var groups=lot.groups(2);
    announced(lot,groups);
    accepted(lot,groups.getLast());
    ObjectNode g=groups.getFirst().deepCopy();
    var element=(ObjectNode)g.at("/elements/0");
    var request=lot.request(LotBulk.GROUPS,g);
    String code=switch(what){
      case "common" -> {
        ((ObjectNode)element.get("payload")).put("ingestionRunId",str(lot.lot(),"ingestionRunId"));
        yield "UDP_LOT_KEY_REPEATED";
      }
      case "payload" -> {((ObjectNode)element.get("payload")).put("contentHash",hash("other"));yield "UDP_LOT_HASH_MISMATCH";}
      case "item" -> {((ObjectNode)element.get("item")).put("lineageId",UUID.randomUUID().toString());yield "UDP_LOT_HASH_MISMATCH";}
      case "record" -> {
        ((ObjectNode)g.at("/rows/0")).put("record","{}").put("recordHash",LotBulkContractTest.sha("{}"));
        yield "UDP_LOT_HASH_MISMATCH";
      }
      case "part" -> {((ObjectNode)g.at("/rows/0")).put("part",2);yield "UDP_LOT_INVALID";}
      default -> "UDP_LOT_SCOPE_MISMATCH";
    };
    if(!what.equals("source") && !what.equals("run"))request=lot.request(LotBulk.GROUPS,g);
    else{
      String name=what.equals("source")?"X-OUF-Source-Id":"X-OUF-Run-Id";
      request.removeHeader(name);
      request.addHeader(name,what.equals("source")?"other":UUID.randomUUID().toString());
    }
    final var sent=request;
    var answer=BulkLot.send(()->api.group(sent));
    assertThat(answer.status()+" "+answer.code()).isEqualTo("422 "+code);
    assertThat(List.of(count("lot_row",lot),count("lot_delivery",lot),count("lot_rejection",lot),received(lot))).containsExactly(2,2,0,1);
    accepted(lot,groups.getFirst());
    closure.run();
    assertThat(state(lot)).isEqualTo("READY");
  }

  // --- 3 ---

  @Test void simultaneousManifestsAndGroupsHaveOneReceipt() throws Exception {
    var lot=csv(4);
    var groups=lot.groups(4);
    var manifest=lot.manifest(true,groups);
    for(boolean announce:List.of(true,false)){
      var start=new CyclicBarrier(2);
      Callable<JsonNode> request=()->{
        start.await();
        return (announce?lot.announce(api,manifest):lot.send(api,groups.getFirst())).body();
      };
      try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
        var a=pool.submit(request);
        var b=pool.submit(request);
        var first=(ObjectNode)a.get();
        var second=(ObjectNode)b.get();
        assertThat(first.get("duplicate")).isNotEqualTo(second.get("duplicate"));
        assertThat(first.put("duplicate",true)).isEqualTo(second.put("duplicate",true));
      }
    }
    assertThat(received(lot)).isOne();
    assertThat(count("lot_delivery",lot)).isEqualTo(4);
  }

  @Test void aLostResponseGivesTheSameReceipt() throws Exception {
    var lot=csv(4,l->spoil(l,1));
    var groups=lot.groups(4);
    var manifest=lot.manifest(true,groups);
    assertThat(lot.announce(api,manifest).body().get("duplicate").booleanValue()).isFalse();
    assertThat(lot.announce(api,manifest).body().get("duplicate").booleanValue()).isTrue();
    var first=(ObjectNode)read(lot.send(api,groups.getFirst()).body().toString());
    assertThat(first.get("received").intValue()).isEqualTo(3);
    var restarted=service(db);
    var changed=groups.getFirst().deepCopy();
    ((ObjectNode)changed.at("/elements/0")).put("idempotencyKey","other");
    assertThat(lot.send(restarted,changed).status()).isEqualTo(409);
    var other=lot.request(LotBulk.GROUPS,lot.groups(2).getFirst());
    other.removeHeader("Idempotency-Key");
    other.addHeader("Idempotency-Key","group:"+groups.getFirst().get("itemsHash").asText());
    assertThat(BulkLot.send(()->restarted.group(other)).status()).isEqualTo(409);
    for(boolean closed:List.of(false,true)){
      if(closed)closure.run();
      var again=lot.send(api,groups.getFirst()).body();
      assertThat(again).isEqualTo(first.deepCopy().put("duplicate",true));
      assertThat(List.of(count("lot_row",lot),count("lot_delivery",lot),count("lot_rejection",lot))).containsExactly(4,3,1);
      assertThat(lot.announce(api,manifest).body().get("duplicate").booleanValue()).isTrue();
    }
  }

  /** An element coherent in every hash whose position does not give its key: only its own content is wrong. */
  private static void spoil(BulkLot lot,int index){
    var message=lot.messages.get(index);
    ((ObjectNode)message.at("/payload/sourceIdentity")).put("sourceObjectId",hash("other"));
    ((ObjectNode)message.get("item")).put("sourceObjectId",hash("other"));
  }

  // --- 9 ---

  @Test void oneInvalidElementAmongAThousandDoesNotStopTheOthers() throws Exception {
    var lot=csv(1000,l->spoil(l,417));
    var groups=lot.groups(1000);
    announced(lot,groups);
    var body=lot.send(api,groups.getFirst()).body();
    assertThat(body.get("received").intValue()).isEqualTo(999);
    assertThat(body.path("rejectionPolicy").textValue()).isEqualTo("ouf.lot-quarantine.v1");
    assertThat(body.get("rejected")).hasSize(1);
    assertThat(body.at("/rejected/0/row").longValue()).isEqualTo(417);
    assertThat(body.at("/rejected/0/code").textValue()).isEqualTo("UDP_LOT_INVALID");
    assertThat(List.of(count("lot_delivery",lot),count("lot_rejection",lot),count("lot_row",lot))).containsExactly(999,1,1000);
    closure.run();
    assertThat(state(lot)).isEqualTo("READY");
    runtime.worker.tick();
    assertThat(state(lot)).isEqualTo("PROMOTED");
    assertThat(db.sql("select count(*) from ouf_udp.lot_visible_object").query(Integer.class).single()).isEqualTo(999);
    assertThat(db.sql("select held_rows from ouf_udp.lot_generation").query(Integer.class).single()).isOne();
    assertThat(db.sql("select code from ouf_udp.lot_rejection where ordinal=417").query(String.class).single()).isEqualTo("UDP_LOT_INVALID");
    assertThat(hash(lot.send(service(db),groups.getFirst()).body())).isEqualTo(hash(((ObjectNode)body).deepCopy().put("duplicate",true)));
  }

  @Test void aRejectedItemStillHasToMatchTheOriginalManifest() throws Exception {
    var lot=csv(3);
    var outcome=lot.outcome.deepCopy();
    spoil(lot,1);
    lot.refresh();
    lot.outcome.setAll(outcome);
    var groups=lot.groups(3);
    announced(lot,groups);
    assertThat(lot.send(api,groups.getFirst()).body().get("rejected")).hasSize(1);
    closure.run();
    assertThat(state(lot)).isEqualTo("HELD MANIFEST_MISMATCH");
  }

  // The database accepts both forms of key for every row: that an interface uses only its handoff is up to the service.
  @Test void anElementOfAnInterfaceIsRefusedWithAKeyInTheFormOfAFile() throws Exception {
    var lot=api();
    var groups=lot.groups(1000);
    var element=(ObjectNode)groups.getFirst().at("/elements/0");
    element.put("idempotencyKey","handoff:"+hash(element.get("item")).substring(7));
    assertThat(lot.announce(api,lot.manifest(false,groups)).status()).isEqualTo(200);
    var body=lot.send(api,groups.getFirst()).body();
    assertThat(body.get("rejected")).hasSize(1);
    assertThat(body.at("/rejected/0/code").textValue()).isEqualTo("UDP_LOT_INVALID");
    assertThat(count("lot_delivery",lot)).isEqualTo(groups.getFirst().get("elements").size()-1);
    for(var group:groups.subList(1,groups.size()))accepted(lot,group);
    assertThat(runtime.intake.accept(lot.outcome,false,null).ref()).isNotNull();
    announced(lot,groups);
    closure.run();
    assertThat(state(lot)).isEqualTo("READY");
  }

  @Test void aCharacterTheDatabaseRefusesIsTheFaultOfOneElement() throws Exception {
    var lot=csv(3,l->((ObjectNode)l.messages.get(1).get("payload")).putObject("qualitySummary").put("note","a\0b"));
    var groups=lot.groups(3);
    announced(lot,groups);
    assertThat(lot.send(api,groups.getFirst()).body().get("received").intValue()).isEqualTo(2);
  }

  // --- 5 ---

  @Test void aRevocationWaitsForTheGroupInsideAndStopsTheOneBehind() throws Exception {
    var csv=install(4);
    csv.prepare(1,null);
    var lot=opened(BulkLot.csv(csv));
    var groups=lot.groups(2);
    announced(lot,groups);
    var inside=new CountDownLatch(1);
    var go=new CountDownLatch(1);
    before=sql->{
      if(sql.contains("set state='RECEIVED'")){
        inside.countDown();
        await(go);
      }
    };
    try(var pool=Executors.newFixedThreadPool(3)){
      var first=pool.submit(()->lot.send(api,groups.getFirst()));
      await(inside);
      var revocation=pool.submit(()->csv.decide("ONBOARDING",2,true));
      waiting(1);
      var second=pool.submit(()->lot.send(api,groups.getLast()));
      waiting(2);
      assertThat(revocation.isDone() || second.isDone()).isFalse();
      go.countDown();
      assertThat(first.get(20,TimeUnit.SECONDS).status()).isEqualTo(200);
      assertThat(revocation.get(20,TimeUnit.SECONDS)).isEqualTo(200);
      assertThat(second.get(20,TimeUnit.SECONDS).status()).isEqualTo(403);
    }
    assertThat(received(lot)).isOne();
    runtime.worker.tick();
    assertThat(state(lot)).isEqualTo("HELD REVOKED");
  }

  private static void await(CountDownLatch latch){
    try{assertThat(latch.await(20,TimeUnit.SECONDS)).isTrue();}
    catch(InterruptedException stopped){throw new AssertionError(stopped);}
  }
  private void waiting(int sessions){
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(()->db.sql(
        "select count(*) from pg_stat_activity where datname=current_database() and wait_event_type='Lock'")
        .query(Integer.class).single()>=sessions);
  }

  @Test void noGroupCommitsAfterARevocationWithEightInFlight() throws Exception {
    var csv=install(320);
    csv.prepare(1,null);
    var lot=opened(BulkLot.csv(csv));
    var groups=lot.groups(10);
    announced(lot,groups);
    var queue=new ConcurrentLinkedQueue<>(groups);
    var running=new CountDownLatch(8);
    var statuses=ConcurrentHashMap.<Integer>newKeySet();
    try(var pool=Executors.newFixedThreadPool(9)){
      var senders=new ArrayList<Future<?>>();
      for(int i=0;i<8;i++)senders.add(pool.submit(()->{
        running.countDown();
        for(var g=queue.poll();g!=null;g=queue.poll())statuses.add(lot.send(api,g).status());
      }));
      await(running);
      org.awaitility.Awaitility.await().pollInterval(Duration.ofMillis(2)).until(()->received(lot)>=8);
      long start=System.nanoTime();
      assertThat(csv.decide("ONBOARDING",2,true)).isEqualTo(200);
      long waited=(System.nanoTime()-start)/1_000_000;
      int atRevocation=received(lot);
      for(var s:senders)s.get(30,TimeUnit.SECONDS);
      assertThat(received(lot)).isEqualTo(atRevocation).isLessThan(groups.size());
      assertThat(waited).isLessThan(5000);
      System.out.println("BULK revocation waited ms="+waited+" groups received="+atRevocation);
    }
    assertThat(statuses).isSubsetOf(200,403).contains(403);
  }

  // --- 6 ---

  @Test void theLastTwoGroupsTogetherAlwaysEndReady() throws Exception {
    var csv=install(4);
    try(var pool=Executors.newFixedThreadPool(3)){
      for(int n=0;n<200;n++){
        csv.query.put("partitionKey","bulk-"+n);
        csv.deliveries.clear();
        csv.prepare(1,null);
        var lot=opened(BulkLot.csv(csv));
        var groups=lot.groups(2);
        announced(lot,groups);
        var start=new CyclicBarrier(3);
        var one=pool.submit(()->{start.await();return lot.send(api,groups.getFirst());});
        var two=pool.submit(()->{start.await();return lot.send(api,groups.getLast());});
        var close=pool.submit(()->{start.await();closure.run();return null;});
        assertThat(List.of(one.get(20,TimeUnit.SECONDS).status(),two.get(20,TimeUnit.SECONDS).status())).containsOnly(200);
        close.get(20,TimeUnit.SECONDS);
        closure.run();
        assertThat(state(lot)).as("lot %s",n).isEqualTo("READY");
        // The source admits 128 lots not published yet.
        db.sql("update ouf_udp.lot_candidate set state='PROMOTED' where id=:id").param("id",lot.id()).update();
      }
    }
  }

  // --- 7 ---

  private static final class Crash extends RuntimeException {}

  /** Fails before the first statement, then before the second, until the work passes. Returns how many were tried. */
  private int crashAtEachStep(Runnable work,Runnable unchanged){
    for(int step=1;;step++){
      var left=new AtomicInteger(step);
      before=sql->{if(left.decrementAndGet()==0)throw new Crash();};
      try{
        work.run();
        before=sql->{};
        return step-1;
      }catch(Crash stopped){
        before=sql->{};
        unchanged.run();
      }
    }
  }

  @Test void aCrashAtAnyStatementLeavesTheMessageRepeatable() throws Exception {
    var lot=csv(6);
    var groups=lot.groups(3);
    var manifest=lot.manifest(true,groups);
    int announcing=crashAtEachStep(()->assertThat(lot.announce(api,manifest).status()).isEqualTo(200),()->{
      assertThat(List.of(count("lot_group",lot),count("lot_original",lot))).containsOnly(0);
      assertThat(db.sql("select transport from ouf_udp.lot_candidate where id=:id").param("id",lot.id()).query(String.class).single())
          .isEqualTo("SINGLE");
    });
    int receiving=0;
    for(int i=0;i<2;i++){
      int already=i;
      var g=groups.get(i);
      receiving+=crashAtEachStep(()->accepted(lot,g),()->assertThat(List.of(received(lot),count("lot_row",lot)/3,count("lot_delivery",lot)/3))
          .containsOnly(already));
    }
    closure=new LotClosure(BulkLot.tapped(db,sql->before.accept(sql)),tx);
    int closing=crashAtEachStep(()->closure.close(lot.id()),()->assertThat(state(lot)).isEqualTo("WAITING"));
    assertThat(state(lot)).isEqualTo("READY");
    assertThat(List.of(announcing,receiving/2,closing)).allMatch(n->n>4);
    assertThat(db.sql("select blocking_lineage_refs from ouf_udp.lake_object where lake_object_id=:id")
        .param("id",lot.parts().getFirst().lake()).query(Integer.class).single()).isOne();
  }

  @Test void closureBackoffSurvivesWorkerReplacement() throws Exception {
    var lot=csv(2);
    var groups=lot.groups(2);
    announced(lot,groups);
    for(var group:groups)accepted(lot,group);
    for(int attempt=1;attempt<=2;attempt++){
      db.sql("update ouf_udp.lot_candidate set due=now() where id=:id").param("id",lot.id()).update();
      new LotClosure(BulkLot.tapped(db,sql->{
        if(sql.contains("lot_rejection"))throw new org.springframework.dao.QueryTimeoutException("synthetic");
      }),tx).run();
    }
    assertThat(db.sql("select attempts from ouf_udp.lot_candidate where id=:id and state='WAITING' and due>now()+interval '10 seconds'")
        .param("id",lot.id()).query(Integer.class).list()).containsExactly(2);
  }

  @Test void aClosureThatFailsIsTriedAgainAndDoesNotStopAnotherLot() throws Exception {
    var csv=install(2);
    var lots=new ArrayList<BulkLot>();
    for(int n=0;n<2;n++){
      csv.query.put("partitionKey","bulk-"+n);
      csv.deliveries.clear();
      csv.prepare(1,null);
      var lot=opened(BulkLot.csv(csv));
      var groups=lot.groups(2);
      announced(lot,groups);
      accepted(lot,groups.getFirst());
      lots.add(lot);
    }
    var failed=new AtomicBoolean();
    var worker=new LotClosure(BulkLot.tapped(db,sql->{
      if(sql.contains("lot_rejection") && !failed.getAndSet(true))throw new org.springframework.dao.QueryTimeoutException("synthetic");
    }),tx);
    worker.run();
    assertThat(lots.stream().map(this::state)).containsExactlyInAnyOrder("WAITING","READY");
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()").update();
    worker.run();
    assertThat(lots.stream().map(this::state)).containsOnly("READY");
  }

  // --- 8 ---

  @Test void groupsWithCommonRowsInOppositeOrderNeverBlockEachOther() throws Exception {
    var lot=api();
    var all=lot.messages.stream().toList();
    var forward=lot.group(all.subList(0,all.size()-1));
    var backward=lot.group(all.subList(1,all.size()).reversed());
    assertThat(lot.announce(api,lot.manifest(false,List.of(forward,backward))).status()).isEqualTo(200);
    try(var pool=Executors.newFixedThreadPool(2)){
      for(int n=0;n<50;n++){
        var start=new CyclicBarrier(2);
        var one=pool.submit(()->{start.await();return lot.send(api,forward);});
        var two=pool.submit(()->{start.await();return lot.send(api,backward);});
        assertThat(one.get(20,TimeUnit.SECONDS).status()).isEqualTo(200);
        assertThat(two.get(20,TimeUnit.SECONDS).status()).isEqualTo(200);
        assertThat(count("lot_delivery",lot)).isEqualTo(all.size());
        tx.executeWithoutResult(status->{
          db.sql("set local session_replication_role=replica").update();
          for(String table:List.of("lot_delivery","lot_row"))
            db.sql("delete from ouf_udp."+table+" where candidate_id=:id").param("id",lot.id()).update();
          db.sql("update ouf_udp.lot_group set state='DECLARED',receipt=null,received=null,bytes=null,rules=null,response=null").update();
        });
      }
    }
  }

  // --- 11 ---

  @Test void groupsComposedAgainAfterARestartAreNotAConflict() throws Exception {
    var lot=csv(9);
    var before=lot.groups(2);
    announced(lot,before);
    accepted(lot,before.get(0));
    accepted(lot,before.get(2));
    var after=lot.groups(4);
    announced(lot,after);
    assertThat(lot.send(api,before.get(1)).code()).isEqualTo("UDP_LOT_GROUP_UNKNOWN");
    for(var g:after)accepted(lot,g);
    closure.run();
    assertThat(state(lot)).isEqualTo("READY");
    assertThat(count("lot_delivery",lot)).isEqualTo(9);
  }

  // The groups change while the closure is hashing: the hash is of fewer elements than the lot has under the lock.
  @Test void theClosureNeverUsesAHashOlderThanTheLastElement() throws Exception {
    var lot=csv(3);
    var two=lot.group(lot.messages.subList(0,2));
    var one=lot.group(lot.messages.subList(0,1));
    var last=lot.group(lot.messages.subList(2,3));
    announced(lot,List.of(two,one));
    accepted(lot,two);
    accepted(lot,one);
    var late=new AtomicBoolean();
    var slow=new LotClosure(BulkLot.tapped(db,sql->{
      if(!sql.contains("lock_timeout") || late.getAndSet(true))return;
      // In a transaction of its own, as in the process that receives it.
      java.util.concurrent.CompletableFuture.runAsync(()->{
        announced(lot,List.of(two,last));
        accepted(lot,last);
      }).orTimeout(20,TimeUnit.SECONDS).join();
    }),tx);
    slow.close(lot.id());
    assertThat(late).isTrue();
    assertThat(state(lot)).isEqualTo("WAITING");
    slow.run();
    assertThat(state(lot)).isEqualTo("READY");
  }

  @Test void twoGroupsWithTheSameElementDoNotHideAMissingOne() throws Exception {
    var lot=csv(3);
    var groups=List.of(lot.group(lot.messages.subList(0,2)),lot.group(lot.messages.subList(0,1)));
    announced(lot,groups);
    groups.forEach(g->accepted(lot,g));
    closure.run();
    assertThat(state(lot)).isEqualTo("HELD MANIFEST_MISMATCH");
  }

  // --- 18 ---

  @Test void elementsOfAnInterfaceEnterBeforeTheOutcome(){
    var lot=api();
    var first=lot.group(lot.messages.stream().filter(m->m.at("/payload/lotOccurrence/ordinal").asInt()==0).toList());
    var rest=lot.group(lot.messages.stream().filter(m->m.at("/payload/lotOccurrence/ordinal").asInt()>0).toList());
    assertThat(lot.send(api,first).code()).isEqualTo("UDP_LOT_MANIFEST_REQUIRED");
    assertThat(lot.announce(api,lot.manifest(true,List.of(first,rest))).code()).isEqualTo("UDP_LOT_OUTCOME_REQUIRED");
    var partial=lot.manifest(false,List.of(first),1);
    assertThat(lot.announce(api,partial).status()).isEqualTo(200);
    accepted(lot,first);
    assertThat(lot.send(api,rest).code()).isEqualTo("UDP_LOT_GROUP_UNKNOWN");
    assertThat(lot.announce(api,lot.manifest(false,List.of(first,rest))).status()).isEqualTo(200);
    // A late copy of the first manifest adds nothing and removes nothing.
    assertThat(lot.announce(api,partial).body().get("declared").intValue()).isEqualTo(2);
    accepted(lot,rest);
    closure.run();
    assertThat(state(lot)).isEqualTo("WAITING");
    assertThat(runtime.intake.accept(lot.outcome,false,null).ref()).isNotNull();
    closure.run();
    assertThat(state(lot)).isEqualTo("WAITING");
    announced(lot,List.of(first,rest));
    closure.run();
    assertThat(state(lot)).isEqualTo("READY");
    assertThat(db.sql("select bool_and(byte_to>byte_from) and count(distinct part)=2 from ouf_udp.lot_row where candidate_id=:id")
        .param("id",lot.id()).query(Boolean.class).single()).isTrue();
    assertThat(lot.announce(api,lot.manifest(true,List.of(rest,first))).code()).isEqualTo("UDP_LOT_CLOSED");
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aWithdrawalIsWrittenAtOnceEvenOnAStoppedLot(boolean stopped){
    var outcome=runtime.event.deepCopy();
    if(stopped){
      outcome.put("status","BLOCKED").putArray("blocks").addObject().put("code","QUALITY_FAILED").put("evidenceRef","trace");
      ((ObjectNode)outcome.get("lot")).put("lotId",UUID.randomUUID().toString()).put("partitionKey","stopped");
    }
    var upserts=runtime.deliveries(outcome);
    var all=new ArrayList<>(upserts);
    all.removeIf(m->m.at("/payload/lotOccurrence/ordinal").asInt()==upsertOrdinal(upserts));
    all.add(runtime.tombstone(outcome));
    var lot=BulkLot.api(runtime,outcome,all,List.of(all.stream().map(d->d.at("/payload/lotOccurrence/ordinal").longValue())
        .distinct().sorted().toList()));
    var gone=lot.group(List.of(lot.messages.getLast()));
    var live=lot.group(lot.messages.subList(0,all.size()-1));
    if(stopped)assertThat(runtime.intake.accept(lot.outcome,false,null).ref()).isNotNull();
    var answer=lot.announce(api,lot.manifest(false,stopped?List.of(gone):List.of(gone,live)));
    assertThat(answer.status()).as(answer.toString()).isEqualTo(200);
    accepted(lot,gone);
    assertThat(db.sql("select count(*) from ouf_udp.lot_tombstone where handoff_id=:h")
        .param("h",str(lot.messages.getLast().get("item"),"handoffId")).query(Integer.class).single()).isOne();
    if(stopped){
      assertThat(state(lot)).isEqualTo("HELD BLOCKED");
      assertThat(lot.announce(api,lot.manifest(false,List.of(gone,live))).code()).isEqualTo("UDP_LOT_CLOSED");
    }else accepted(lot,live);
  }
  private static int upsertOrdinal(List<ObjectNode> list){
    return list.stream().filter(m->m.at("/payload/lotOccurrence/step").asInt()==0).findFirst().orElseThrow()
        .at("/payload/lotOccurrence/ordinal").asInt();
  }

  @Test void aConflictOfAnInterfaceStopsTheLotWithEvidence(){
    var lot=api();
    var first=lot.group(lot.messages.subList(0,1));
    assertThat(lot.announce(api,lot.manifest(false,List.of(first))).status()).isEqualTo(200);
    accepted(lot,first);
    var changed=lot.messages.getFirst().deepCopy();
    ((ObjectNode)changed.get("payload")).put("acquiredAt","2026-01-02T01:00:00Z");
    ((ObjectNode)changed.get("item")).put("payloadHash",hash(changed.get("payload")));
    var second=lot.group(List.of(changed));
    assertThat(lot.announce(api,lot.manifest(false,List.of(first,second))).status()).isEqualTo(200);
    assertThat(lot.send(api,second).code()).isEqualTo("UDP_LOT_CONFLICT");
    assertThat(state(lot)).isEqualTo("HELD CONFLICT");
    assertThat(count("lot_conflict",lot)).isOne();
    assertThat(count("lot_delivery",lot)).isOne();
    assertThat(lot.send(api,first).body().get("duplicate").booleanValue()).isTrue();
  }

  // --- 19 and the choice of the route ---

  @Test void aLotKeepsTheRouteOfItsFirstElement() throws Exception {
    var csv=install(3);
    csv.prepare(1,null);
    var bulk=BulkLot.csv(csv);
    runtime.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash")));
    assertThat(csv.accept(csv.deliveries.getFirst()).pending()).isTrue();
    bulk.outcome.setAll(csv.outcome);
    assertThat(bulk.announce(api,bulk.manifest(true,bulk.groups(3))).code()).isEqualTo("UDP_LOT_CONFLICT");
    for(int turn=0;turn<2;turn++)csv.deliveries.forEach(csv::accept);
    assertThat(db.sql("select transport||' '||state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("SINGLE READY");
    runtime.worker.tick();
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");

    csv.query.put("partitionKey","other");
    csv.deliveries.clear();
    csv.prepare(1,null);
    var lot=opened(BulkLot.csv(csv));
    announced(lot,lot.groups(3));
    assertThat(csv.accept(csv.deliveries.getFirst())).isNull();
    accepted(lot,lot.groups(3).getFirst());
  }

  /** The outcome comes before the manifest, which alone says how the elements travel. */
  @ParameterizedTest @ValueSource(strings={"grouped","single","off"})
  void anOutcomeOfManyElementsWaitsToKnowTheirRoute(String route) throws Exception {
    runtime.intake.grouped=!route.equals("off");
    var csv=install(2);
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    lot.outcome.put("handoffCount",10_001).put("outcomeHash",unsigned(lot.outcome,"outcomeHash"));
    opened(lot);
    if(route.equals("off")){
      assertThat(state(lot)).isEqualTo("HELD CAPACITY");
      return;
    }
    assertThat(state(lot)).isEqualTo("WAITING");
    // Whoever asks for the visible generation meanwhile finds the origin, not a refusal.
    assertThat(runtime.intake.head.readHead(csv.query).path("sequenceNo").intValue()).isZero();
    if(route.equals("single"))assertThatThrownBy(()->csv.accept(csv.deliveries.getFirst())).hasMessageContaining("507");
  }

  @Test void moreThanTenThousandElementsAreHeldOnlyForTheSingleRoute() throws Exception {
    var lot=csv(2);
    db.sql("update ouf_udp.lot_candidate set state='HELD',reason='CAPACITY'").update();
    announced(lot,lot.groups(2));
    assertThat(state(lot)).isEqualTo("WAITING");
    db.sql("update ouf_udp.lot_candidate set state='HELD',reason='UDP_LOT_INVALID'").update();
    assertThat(lot.announce(api,lot.manifest(true,lot.groups(1))).code()).isEqualTo("UDP_LOT_CLOSED");
    assertThat(lot.send(api,lot.groups(2).getFirst()).code()).isEqualTo("UDP_LOT_CLOSED");
  }

  @ParameterizedTest @ValueSource(strings={"absent","other","hash","size"})
  void theOriginalMustBeTheOneInTheLake(String what) throws Exception {
    var lot=csv(2);
    var m=lot.manifest(true,lot.groups(2));
    var part=(ObjectNode)m.at("/originals/0");
    String expected=what.equals("absent")?"409 UDP_LOT_ORIGINAL_REQUIRED":what.equals("hash")?"422 UDP_LOT_HASH_MISMATCH":"409 UDP_LOT_CONFLICT";
    switch(what){
      case "absent" -> db.sql("update ouf_udp.lake_original set state='ABANDONED' where lake_object_id=:id")
          .param("id",lot.parts().getFirst().lake()).update();
      case "other" -> part.put("ref","lake://"+UUID.randomUUID());
      case "hash" -> {part.put("contentHash",hash("other"));m.put("fileHash",hash("other"));}
      default -> part.put("bytes",1);
    }
    var answer=lot.announce(api,m);
    assertThat(answer.status()+" "+answer.code()).isEqualTo(expected);
    assertThat(count("lot_group",lot)).isZero();
  }

  @Test void tooManyRequestsWaitWithoutReadingTheBody() throws Exception {
    var lot=csv(2);
    var one=new LotGroupApi(runtime.authorization,new LotGroupIntake(db,tx,runtime.intake,runtime.contract,runtime.nativeIntake,
        lake,BulkLot.originals(runtime),runtime.validator),0);
    var answer=one.group(lot.request(LotBulk.GROUPS,lot.groups(2).getFirst()));
    assertThat(answer.getStatusCode().value()).isEqualTo(503);
    assertThat(answer.getHeaders().getFirst("Retry-After")).isEqualTo("1");
  }
}
