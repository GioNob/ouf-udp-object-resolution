package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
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

/** A lot received in groups must show exactly what the same rows show when they arrive one by one. */
class LotBulkPromotionTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lake;
  @Autowired AcquisitionEvidenceService evidence;
  private LotRuntimeTest runtime;
  private LotGroupApi api;
  private LotClosure closure;

  @BeforeEach void setup() throws Exception {
    runtime=new LotRuntimeTest();
    beans.autowireBean(runtime);
    runtime.setup();
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    runtime.contract.linksChoice=true;
    api=new LotGroupApi(runtime.authorization,
        new LotGroupIntake(db,tx,runtime.intake,runtime.contract,runtime.nativeIntake,lake,BulkLot.originals(runtime),runtime.validator),16);
    closure=new LotClosure(db,tx);
    runtime.worker.closure=closure;
  }

  private void install(CsvLotFixture csv) throws Exception {
    csv.checkAndGrant();
    csv.enqueue();
    runtime.gate.installNext();
  }

  private String state(String id){
    return db.sql("select state||coalesce(' '||reason,'') from ouf_udp.lot_candidate where id=:id").param("id",id).query(String.class).single();
  }

  // The steps of the worker one by one: a refusal is reported here with its cause.
  private void promoted(String id){
    closure.run();
    var claim=Objects.requireNonNull(runtime.worker.claim());
    var prepared=runtime.worker.prepare(claim);
    tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(state(id)).isEqualTo("PROMOTED");
  }

  private void receive(BulkLot lot,int size){
    assertThat(runtime.intake.outcome(lot.outcome,List.of(str(lot.outcome,"outcomeHash"))).ref()).isNotNull();
    var groups=lot.groups(size);
    var announced=lot.announce(api,lot.manifest(true,groups));
    assertThat(announced.status()).as(announced.toString()).isEqualTo(200);
    for(var group:groups){
      var answer=lot.send(api,group);
      assertThat(answer.status()).as(answer.toString()).isEqualTo(200);
      assertThat(answer.body().get("rejected")).isEmpty();
    }
  }

  private Map<String,List<String>> visible(String id,CsvLotFixture csv){
    if(csv!=null)assertThat(LotReadings.same(db,tx,csv.search,"")).isPositive();
    return LotVisible.of(db,id,csv==null?null:csv.search);
  }

  private static void same(Map<String,List<String>> bulk,Map<String,List<String>> single){
    assertThat(bulk.keySet()).isEqualTo(single.keySet());
    single.forEach((view,rows)->assertThat(bulk.get(view)).as(view).isEqualTo(rows));
  }

  /** A worker of its own, as after a restart or in a second process, that tells each statement before it runs. */
  private LotPromotion worker(Consumer<String> before,int parallel){
    var other=new LotPromotion(BulkLot.tapped(db,before),tx,runtime.contract,runtime.owner,runtime.nativeIntake,runtime.materializer);
    other.head=runtime.worker.head;
    other.workers=parallel;
    other.partSize=5;
    return other;
  }
  private void due(){
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()-interval '1 second' where state='READY'").update();
  }
  private int count(String table){return db.sql("select count(*) from ouf_udp."+table).query(Integer.class).single();}
  private String current(){
    return db.sql("select visible_hash from ouf_udp.lot_current").query(String.class).optional().orElse(null);
  }
  private void publish(LotPromotion worker,LotPromotion.Claim claim,LotPromotion.Prepared prepared){
    tx.executeWithoutResult(status->worker.publish(claim,prepared));
  }

  private CsvLotFixture csv(int rows) throws Exception {
    var csv=CsvLotFixture.manyRows(runtime,"bulk",rows);
    install(csv);
    return csv;
  }
  /** The next load of the same file, received and closed. */
  private BulkLot ready(CsvLotFixture csv,int sequence,String base) throws Exception {
    csv.deliveries.clear();
    csv.prepare(sequence,base);
    var lot=BulkLot.csv(csv);
    receive(lot,7);
    closure.run();
    assertThat(state(lot.id())).isEqualTo("READY");
    return lot;
  }
  private BulkLot api(ObjectNode outcome,List<ObjectNode> deliveries){
    var lot=BulkLot.api(runtime,outcome,deliveries,List.of(deliveries.stream()
        .map(d->d.at("/payload/lotOccurrence/ordinal").longValue()).distinct().sorted().toList()));
    receive(lot,3);
    closure.run();
    return lot;
  }

  @Test void twoProcessesNeverReadTheSameLotTogetherToCloseIt() throws Exception {
    var csv=csv(8);
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    receive(lot,7);
    var reading=new java.util.concurrent.CountDownLatch(1);
    var done=new java.util.concurrent.CountDownLatch(1);
    var other=Thread.ofVirtual().start(()->tx.executeWithoutResult(status->{
      db.sql("select pg_advisory_xact_lock(hashtextextended('udp:lot-closure:'||:id,0))").param("id",lot.id()).query().singleRow();
      reading.countDown();
      try{done.await(60,TimeUnit.SECONDS);}catch(InterruptedException stopped){Thread.currentThread().interrupt();}
    }));
    try{
      assertThat(reading.await(20,TimeUnit.SECONDS)).isTrue();
      closure.run();
      assertThat(state(lot.id())).isEqualTo("WAITING");
    }finally{
      done.countDown();
      other.join();
    }
    // Whatever happened to the other process, the next cycle closes it.
    closure.run();
    assertThat(state(lot.id())).isEqualTo("READY");
  }

  /** The second process already has the lot in its list: it finds it being closed, and then closed. */
  @Test void theRowsOfALotAreReadOnceToCloseIt() throws Exception {
    var csv=csv(8);
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    receive(lot,7);
    var reads=new AtomicInteger();
    Consumer<String> counted=sql->{if(sql.contains("select item::text"))reads.incrementAndGet();};
    var second=new LotClosure(BulkLot.tapped(db,counted),tx);
    var during=new AtomicBoolean();
    var first=new LotClosure(BulkLot.tapped(db,sql->{
      counted.accept(sql);
      // Between the reading and the closing.
      if(sql.contains("lock_timeout") && !during.getAndSet(true))
        CompletableFuture.runAsync(()->second.close(lot.id())).orTimeout(20,TimeUnit.SECONDS).join();
    }),tx);
    first.close(lot.id());
    assertThat(during).isTrue();
    assertThat(state(lot.id())).isEqualTo("READY");
    second.close(lot.id());
    assertThat(state(lot.id())).isEqualTo("READY");
    assertThat(reads).hasValue(1);
  }

  // --- Prepared outside, visible at once ---

  @Test void theRowsAreWrittenBeforeAndAppearTogether() throws Exception {
    var lot=ready(csv(30),1,null);
    var worker=worker(sql->{},3);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    // Everything is there, and nobody can see it.
    assertThat(count("lot_object")).isEqualTo(30);
    assertThat(db.sql("select state from ouf_udp.lot_build").query(String.class).single()).isEqualTo("COMPLETE");
    for(String view:List.of("lot_current","lot_visible_object","codelist_visible_object","codelist_object_history","lot_result"))
      assertThat(count(view)).as(view).isZero();
    publish(worker,claim,prepared);
    assertThat(state(lot.id())).isEqualTo("PROMOTED");
    assertThat(count("lot_visible_object")).isEqualTo(30);
    // The generation does not grow with the lot.
    assertThat(db.sql("select length(document::text) from ouf_udp.lot_generation").query(Integer.class).single()).isLessThan(100);
  }

  @Test void thePublicationNeverWritesTheObjects() throws Exception {
    ready(csv(30),1,null);
    var statements=new ConcurrentLinkedQueue<String>();
    var worker=worker(statements::add,2);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    statements.clear();
    publish(worker,claim,prepared);
    assertThat(statements).isNotEmpty().noneMatch(sql->sql.contains("insert into ouf_udp.lot_object") || sql.contains("d.payload::text"));
  }

  @Test void aReaderSeesTheWholeOldVersionOrTheWholeNewOne() throws Exception {
    var csv=csv(40);
    var first=ready(csv,1,null);
    promoted(first.id());
    var seen=ConcurrentHashMap.<Set<String>>newKeySet();
    var stop=new AtomicBoolean();
    try(var pool=Executors.newFixedThreadPool(2)){
      var readers=new ArrayList<Future<?>>();
      for(int i=0;i<2;i++)readers.add(pool.submit(()->{
        while(!stop.get())seen.add(Set.copyOf(db.sql("select visible_hash||' '||urban_object_id from ouf_udp.codelist_visible_object")
            .query(String.class).list()));
      }));
      try{
        var second=ready(csv,2,current());
        var worker=worker(sql->{},2);
        var claim=worker.claim();
        publish(worker,claim,worker.prepare(claim));
        assertThat(state(second.id())).isEqualTo("PROMOTED");
        int turns=seen.size();
        assertThat(turns).isPositive();
        Thread.sleep(200);
      }finally{stop.set(true);}
      for(var reader:readers)reader.get(20,TimeUnit.SECONDS);
    }
    assertThat(seen).hasSize(2).allMatch(rows->rows.size()==40);
  }

  // --- Stops ---

  private static final class Crash extends RuntimeException {}

  /** Stops before the first statement, then before the second, until the work passes. Nothing is cleaned in between. */
  private int crashAtEachStep(int parallel,Consumer<LotPromotion> work,Runnable unchanged){
    for(int step=1;;step++){
      var left=new AtomicInteger(step);
      var stopped=new AtomicBoolean();
      // A process that stops takes all its threads with it.
      var worker=worker(sql->{if(stopped.get() || left.decrementAndGet()==0){stopped.set(true);throw new Crash();}},parallel);
      try{
        work.accept(worker);
        return step-1;
      }catch(Crash crash){
        due();
        unchanged.run();
      }
    }
  }

  private void stopsEverywhere(String id,int parallel){
    String before=current();
    Runnable unchanged=()->{
      assertThat(current()).isEqualTo(before);
      assertThat(state(id)).startsWith("READY");
    };
    int preparing=crashAtEachStep(parallel,worker->worker.prepare(Objects.requireNonNull(worker.claim())),unchanged);
    due();
    int publishing=crashAtEachStep(parallel,worker->{
      var claim=Objects.requireNonNull(worker.claim());
      publish(worker,claim,worker.prepare(claim));
    },unchanged);
    assertThat(preparing).isGreaterThan(20);
    assertThat(publishing).isGreaterThan(20);
    assertThat(state(id)).isEqualTo("PROMOTED");
  }

  @ParameterizedTest @ValueSource(ints={1,3})
  void aStopAtAnyStatementOfAFileLeavesTheOldVersionAndResumesAlone(int parallel) throws Exception {
    var csv=csv(24);
    String id=single(csv);
    var single=visible(id,csv);
    LotVisible.forget(db,tx);
    var lot=BulkLot.csv(csv);
    receive(lot,7);
    closure.run();
    stopsEverywhere(id,parallel);
    same(visible(id,csv),single);
  }

  @Test void aStopAtAnyStatementOfAnInterfaceLeavesNothingAndResumesAlone() throws Exception {
    var outcome=runtime.event.deepCopy();
    var deliveries=runtime.deliveries(outcome);
    deliveries.forEach(d->runtime.intake.accept(d,true,str(d.get("item"),"handoffId"),null));
    runtime.intake.outcome(outcome,List.of(str(outcome,"outcomeHash")));
    String id=LotIntake.Scope.of(outcome.get("lot")).id();
    promoted(id);
    var single=visible(id,null);
    LotVisible.forget(db,tx);
    api(outcome,deliveries);
    stopsEverywhere(id,1);
    same(visible(id,null),single);
  }

  @Test void anAttemptThatGoesOnWritesOnlyWhatIsMissing() throws Exception {
    var lot=ready(csv(30),1,null);
    var written=new AtomicInteger();
    var first=worker(sql->{if(sql.contains("insert into ouf_udp.lot_object") && written.incrementAndGet()==4)throw new Crash();},1);
    assertThatThrownBy(()->first.prepare(first.claim())).isInstanceOf(Crash.class);
    assertThat(count("lot_object")).isEqualTo(15);
    due();
    written.set(0);
    var second=worker(sql->{if(sql.contains("insert into ouf_udp.lot_object"))written.incrementAndGet();},2);
    var claim=second.claim();
    publish(second,claim,second.prepare(claim));
    assertThat(written.get()).isEqualTo(3);
    assertThat(state(lot.id())).isEqualTo("PROMOTED");
    assertThat(count("lot_visible_object")).isEqualTo(30);
  }

  // --- A version of the vocabularies switched off ---

  private static CodelistIndexCache off(){
    var codes=org.mockito.Mockito.mock(CodelistIndexCache.class,org.mockito.Mockito.withSettings().stubOnly());
    org.mockito.Mockito.doCallRealMethod().when(codes).version(any());
    return codes;
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aVersionSwitchedOffStopsNothingForGood(boolean grouped) throws Exception {
    var csv=CsvLotFixture.manyCoded(runtime,"bulk",6,1);
    install(csv);
    csv.coded(CsvLotFixture.vocabulary(20));
    var on=runtime.contract.codes;
    var intake=new LotGroupIntake(db,tx,runtime.intake,runtime.contract,runtime.nativeIntake,lake,BulkLot.originals(runtime),runtime.validator);
    intake.codelistRecovery=csv.recovery();
    api=new LotGroupApi(runtime.authorization,intake,16);
    String id;
    if(grouped)id=ready(csv,1,null).id();
    else{
      csv.prepare(1,null);
      runtime.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash")));
      csv.deliveries.forEach(csv::accept);
      csv.deliveries.forEach(d->assertThat(csv.accept(d).ref()).isNotNull());
      id=LotIntake.Scope.of(csv.outcome.get("lot")).id();
    }
    // The module restarts without the variable, and with two processes.
    runtime.contract.codes=off();
    for(int restart=0;restart<2;restart++){
      var worker=worker(sql->{},1);
      worker.pending=runtime.worker.pending;
      worker.tick();
      assertThat(state(id)).startsWith("READY");
      due();
    }
    runtime.contract.codes=on;
    var worker=worker(sql->{},1);
    worker.pending=runtime.worker.pending;
    worker.tick();
    assertThat(state(id)).isEqualTo("PROMOTED");
  }

  @Test void theReadingOfAVocabularyWaitsForItsVersion() throws Exception {
    var csv=CsvLotFixture.manyCoded(runtime,"bulk",6,1);
    install(csv);
    csv.coded(CsvLotFixture.vocabulary(20));
    var on=runtime.contract.codes;
    runtime.contract.codes=off();
    var recovery=new CodelistLotRecovery(db,tx,runtime.contract);
    assertThatThrownBy(()->recovery.prepare(csv.mapping,null)).isInstanceOf(RuntimeException.class);
    java.util.function.Supplier<String> operation=()->db.sql("select state from ouf_udp.codelist_recovery_operation").query(String.class).single();
    Runnable later=()->db.sql("update ouf_udp.codelist_recovery_operation set due=clock_timestamp()-interval '1 second'").update();
    assertThat(operation.get()).isEqualTo("READY");
    later.run();
    new CodelistLotRecovery(db,tx,runtime.contract).tick();
    assertThat(operation.get()).isEqualTo("READY");
    runtime.contract.codes=on;
    later.run();
    new CodelistLotRecovery(db,tx,runtime.contract).tick();
    assertThat(operation.get()).isEqualTo("VERIFIED");
  }

  // --- The new check of an old lot ---

  /** The lot waits since yesterday: its publication needs a new check, whose answer lasts seconds. */
  private String late(boolean grouped) throws Exception {
    var outcome=runtime.event.deepCopy();
    var deliveries=runtime.deliveries(outcome);
    if(grouped)api(outcome,deliveries);
    else{
      deliveries.forEach(d->runtime.intake.accept(d,true,str(d.get("item"),"handoffId"),null));
      runtime.intake.outcome(outcome,List.of(str(outcome,"outcomeHash")));
    }
    db.sql("update ouf_udp.lot_candidate set retry_since=clock_timestamp()-interval '30 hours'").update();
    return LotIntake.Scope.of(outcome.get("lot")).id();
  }
  private AtomicInteger rechecks(java.util.function.LongSupplier lasting,java.util.function.Supplier<String> answer){
    var asked=new AtomicInteger();
    doAnswer(call->{
      asked.incrementAndGet();
      var reply=JSON.createObjectNode().put("state",answer.get()).put("proofRef",UUID.randomUUID().toString())
          .put("validUntil",System.currentTimeMillis()+lasting.getAsLong()).putNull("consentExpiresAt");
      reply.set("request",call.<JsonNode>getArgument(1));
      return JSON.writeValueAsBytes(reply);
    }).when(runtime.owner).ownerRead(eq("lot-candidates"),any());
    return asked;
  }
  /** Once, in the middle of the preparation. */
  private static Consumer<String> during(AtomicBoolean passed,Runnable event){
    return sql->{
      if((sql.contains("insert into ouf_udp.lot_object") || sql.contains("jsonb_build_object('stableKeys'"))
          && !passed.getAndSet(true))event.run();
    };
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aPreparationLongerThanItsNewCheckIsPublishedAtTheFirstAttempt(boolean grouped) throws Exception {
    String id=late(grouped);
    var passed=new AtomicBoolean();
    var asked=rechecks(()->passed.get()?25_000:1_000,()->"APPROVED");
    worker(during(passed,()->{
      try{Thread.sleep(1_200);}catch(InterruptedException stopped){throw new IllegalStateException(stopped);}
    }),1).tick();
    assertThat(passed).isTrue();
    assertThat(state(id)).isEqualTo("PROMOTED");
    assertThat(asked).hasValue(1);
    assertThat(db.sql("select total_attempts from ouf_udp.lot_candidate").query(Integer.class).single()).isOne();
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aVetoDuringThePreparationIsNeverPublished(boolean grouped) throws Exception {
    String id=late(grouped);
    var passed=new AtomicBoolean();
    rechecks(()->25_000,()->passed.get()?"VETO":"APPROVED");
    worker(during(passed,()->{}),1).tick();
    assertThat(passed).isTrue();
    assertThat(state(id)).isEqualTo("HELD UDP_LOT_VETO");
    assertThat(current()).isNull();
    // Final, also for the next process and for an owner that changes its mind.
    rechecks(()->25_000,()->"APPROVED");
    worker(sql->{},1).tick();
    assertThat(state(id)).isEqualTo("HELD UDP_LOT_VETO");
    assertThat(current()).isNull();
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void theCheckOfAProcessLeftBehindPublishesNothing(boolean grouped) throws Exception {
    String id=late(grouped);
    var asked=rechecks(()->25_000,()->"APPROVED");
    var slow=worker(sql->{},1);
    var claim=slow.claim();
    var prepared=slow.prepare(claim);
    // The first process stops here, its reservation ends and another one starts from the beginning.
    due();
    worker(sql->{},1).tick();
    assertThat(state(id)).isEqualTo("PROMOTED");
    assertThat(asked).hasValue(2);
    publish(slow,claim,prepared);
    assertThat(count("lot_current")).isOne();
    assertThat(count("lot_recheck")).isOne();
  }

  // --- The list of the objects ---

  @Test void theListGoesPastWhatItsReaderCannotSee() throws Exception {
    promoted(ready(csv(30),1,null).id());
    var row=db.sql("select canonical_type from ouf_udp.lot_visible_object limit 1").query(String.class).single();
    var ids=db.sql("select urban_object_id from ouf_udp.lot_object order by 1").query(UUID.class).list();
    var serving=new GovernedServingService(db,JSON,evidence);
    org.springframework.test.util.ReflectionTestUtils.setField(serving,"lots",new LotServing(db));
    // Nothing readable: more than a page at the beginning, some in the middle, and all of the last ones.
    Consumer<List<UUID>> hide=hidden->tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("update ouf_udp.lot_object set body=jsonb_set(body,'{properties}','{}') where urban_object_id in (:ids)").param("ids",hidden).update();
    });
    var hidden=new ArrayList<>(ids.subList(0,12));
    hidden.add(ids.get(14));
    hidden.addAll(ids.subList(17,20));
    hidden.addAll(ids.subList(24,30));
    hide.accept(hidden);
    var shown=new ArrayList<>(ids);
    shown.removeAll(hidden);
    var found=new ArrayList<Object>();
    String cursor=null;
    do{
      var page=serving.search(row,4,cursor,LotVisible.READER);
      // Nothing in the answer tells that something was passed over, not even an empty page.
      assertThat(page.partial()).isFalse();
      assertThat(page.items()).hasSize(Math.min(4,shown.size()-found.size()));
      page.items().forEach(item->found.add(item.get("urbanObjectId")));
      cursor=page.nextCursor();
      if(cursor!=null)assertThat(new String(Base64.getUrlDecoder().decode(cursor))).isEqualTo(found.getLast().toString());
      assertThat(page.outcome()).isEqualTo(cursor==null?SearchOutcome.COMPLETE:SearchOutcome.PARTIAL);
    }while(cursor!=null);
    assertThat(found).isEqualTo(shown);
    hide.accept(ids);
    assertThat(serving.search(row,4,null,LotVisible.READER)).isEqualTo(serving.search("urn:nothing",4,null,LotVisible.READER));
  }

  // --- The other periodic work ---

  /** The scheduler has one thread for the whole module. */
  @Test void aLargeLotNeverHoldsTheThreadOfTheScheduler() throws Exception {
    var lot=ready(csv(12),1,null);
    var arrived=new CountDownLatch(1);
    var go=new CountDownLatch(1);
    var claims=new AtomicInteger();
    var worker=worker(sql->{
      if(sql.contains("set fence=fence+1,attempts=attempts+1"))claims.incrementAndGet();
      if(!sql.contains("select d.item::text"))return;
      arrived.countDown();
      try{go.await(60,TimeUnit.SECONDS);}catch(InterruptedException stopped){throw new IllegalStateException(stopped);}
    },1);
    var periodic=Arrays.stream(LotPromotion.class.getDeclaredMethods())
        .filter(m->m.isAnnotationPresent(org.springframework.scheduling.annotation.Scheduled.class)).findFirst().orElseThrow();
    periodic.setAccessible(true);
    try(var scheduler=Executors.newSingleThreadExecutor()){
      try{
        for(int turn=0;turn<3;turn++)
          scheduler.submit(()->periodic.invoke(worker)).get(20,TimeUnit.SECONDS);
        assertThat(arrived.await(30,TimeUnit.SECONDS)).isTrue();
        assertThat(state(lot.id())).startsWith("READY");
        // Never two lots together in one process.
        assertThat(claims).hasValue(1);
      }finally{go.countDown();}
      org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(60)).untilAsserted(()->assertThat(state(lot.id())).isEqualTo("PROMOTED"));
    }
  }

  // --- A long preparation ---

  /** The originals of a lot are read one by one: a slow storage must not make every attempt start again. */
  @Test void aSlowReadingKeepsItsReservation() throws Exception {
    var csv=csv(6);
    csv.prepare(1,null);
    runtime.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash")));
    csv.deliveries.forEach(csv::accept);
    String id=LotIntake.Scope.of(csv.outcome.get("lot")).id();
    assertThat(state(id)).isEqualTo("READY");
    var minutes=new java.util.concurrent.atomic.AtomicLong();
    var reads=new AtomicInteger();
    var worker=worker(sql->{
      // Four minutes pass at each row: one reservation lasts five.
      if(sql.contains("x.row_hashes ->> :n")){
        reads.incrementAndGet();
        minutes.addAndGet(4);
        db.sql("update ouf_udp.lot_candidate set due=due-interval '4 minutes' where id=:id").param("id",id).update();
      }
    },1);
    worker.worker.nanos=()->TimeUnit.MINUTES.toNanos(minutes.get());
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    assertThat(reads).hasValue(6);
    // Meanwhile another process finds nothing to take.
    assertThat(worker(sql->{},1).claim()).isNull();
    publish(worker,claim,prepared);
    assertThat(state(id)).isEqualTo("PROMOTED");
  }

  @Test void aReadingLeftBehindStopsWhenAnotherProcessHasTheLot() throws Exception {
    var csv=csv(6);
    csv.prepare(1,null);
    runtime.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash")));
    csv.deliveries.forEach(csv::accept);
    String id=LotIntake.Scope.of(csv.outcome.get("lot")).id();
    var minutes=new java.util.concurrent.atomic.AtomicLong();
    var reads=new AtomicInteger();
    var quick=worker(sql->{},1);
    var slow=worker(sql->{
      if(!sql.contains("x.row_hashes ->> :n") || reads.incrementAndGet()!=2)return;
      minutes.addAndGet(6);
      due();
      quick.tick();
    },1);
    slow.worker.nanos=()->TimeUnit.MINUTES.toNanos(minutes.get());
    slow.tick();
    assertThat(reads).hasValue(2);
    assertThat(state(id)).isEqualTo("PROMOTED");
    assertThat(count("lot_current")).isOne();
  }

  @Test void theTransactionOfThePublicationNeverGoesThroughTheElements() throws Exception {
    ready(csv(600),1,null);
    // Something else was withdrawn from this partition: the elements must still not be compared under the lock.
    db.sql("""
        insert into ouf_udp.lot_tombstone(partition_id,type_code,object_id,seq,handoff_id)
        select c.partition_id,'other','other',1,(select min(handoff_id) from ouf_udp.lot_delivery) from ouf_udp.lot_candidate c
        """).update();
    var worker=worker(sql->{},2);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    db.sql("analyze").update();
    tx.executeWithoutResult(status->{
      long touched=touched(),opened=opened();
      worker.publish(claim,prepared);
      assertThat(touched()-touched).as("rows of the lot").isLessThan(100);
      assertThat(opened()-opened).as("pieces of large columns").isBetween(1L,599L);
    });
    assertThat(count("lot_visible_object")).isEqualTo(600);
  }

  @Test void aReadingOpensTheLargeColumnsAFixedNumberOfTimes() throws Exception {
    promoted(ready(csv(600),1,null).id());
    db.sql("analyze").update();
    tx.executeWithoutResult(status->{
      long opened=opened();
      int shown=db.sql("select count(length(body::text)) from ouf_udp.codelist_visible_object").query(Integer.class).single();
      assertThat(shown).as(()->hidden()).isEqualTo(600);
      db.sql("select count(*) from ouf_udp.codelist_visible_edge").query().singleRow();
      db.sql("select count(*) from ouf_udp.lot_known_key").query().singleRow();
      assertThat(opened()-opened).as("less than one for each object").isBetween(0L,599L);
    });
  }

  /** Which condition hides a published lot. */
  private String hidden(){
    return db.sql("""
        select jsonb_build_object('now',clock_timestamp(),
          'current',(select count(*) from ouf_udp.lot_current),'authorized',(select count(*) from ouf_udp.lot_authorized),
          'candidates',(select jsonb_agg(jsonb_build_array(state,reason)) from ouf_udp.lot_candidate),
          'partitions',(select jsonb_agg(jsonb_build_array(visible_hash,denied)) from ouf_udp.lot_partition),
          'profiles',(select jsonb_agg(jsonb_build_array(tenant_id,source_id,enabled,revoked)) from ouf_udp.lot_profile),
          'blocks',(select jsonb_agg(to_jsonb(b)) from ouf_udp.api_source_block b),
          'retired',(select jsonb_agg(to_jsonb(r)) from ouf_udp.api_property_retirement r),
          'faults',(select jsonb_agg(to_jsonb(f)) from ouf_udp.lot_authority_fault f),
          'grants',(select jsonb_agg(jsonb_build_array(producer,seq,version,denied,effective_at,fresh_until)) from ouf_udp.lot_authority_event))::text
        """).query(String.class).single();
  }

  // Of this connection only, including what it has not reported yet: compare two readings in one transaction.
  private long touched(){
    return db.sql("""
        select sum(coalesce(seq_tup_read,0)+coalesce(idx_tup_fetch,0)) from pg_stat_xact_all_tables
        where schemaname='ouf_udp' and relname in ('lot_delivery','lot_row','lot_object','lot_edge')
        """).query(Long.class).single();
  }
  private long opened(){
    return db.sql("""
        select sum(coalesce(t.idx_tup_fetch,0)+coalesce(t.seq_tup_read,0)) from pg_stat_xact_all_tables t join pg_class c on c.reltoastrelid=t.relid
        join pg_namespace n on n.oid=c.relnamespace where n.nspname='ouf_udp' and c.relname not in ('lot_delivery','lot_row','lot_object')
        """).query(Long.class).single();
  }

  // --- Two at a time ---

  @ParameterizedTest @ValueSource(strings={"select d.item::text","insert into ouf_udp.lot_generation","set state='COMPLETE'",""})
  void theLaterOfTwoPromotersPublishesAndTheOtherWritesNothing(String place) throws Exception {
    var lot=ready(csv(24),1,null);
    var arrived=new CountDownLatch(1);
    var go=new CountDownLatch(1);
    var turns=new AtomicInteger();
    var late=new ConcurrentLinkedQueue<String>();
    var slow=worker(sql->{
      if(go.getCount()==0)late.add(sql);
      if(place.isEmpty() || !sql.contains(place) || turns.incrementAndGet()>1)return;
      arrived.countDown();
      try{go.await(30,TimeUnit.SECONDS);}catch(InterruptedException e){throw new IllegalStateException(e);}
    },2);
    var old=slow.claim();
    var other=new AtomicReference<Throwable>();
    try(var pool=Executors.newSingleThreadExecutor()){
      var running=pool.submit(()->{
        try{
          var prepared=slow.prepare(old);
          arrived.countDown();
          go.await(30,TimeUnit.SECONDS);
          publish(slow,old,prepared);
        }catch(Throwable refused){other.set(refused);}
      });
      assertThat(arrived.await(30,TimeUnit.SECONDS)).isTrue();
      due();
      var quick=worker(sql->{},2);
      var claim=quick.claim();
      assertThat(claim.fence()).isGreaterThan(old.fence());
      if(place.contains("COMPLETE")){
        // The old one is inside its last transaction: the new one waits for it, then has nothing to write again.
        try(var second=Executors.newSingleThreadExecutor()){
          var preparing=second.submit(()->quick.prepare(claim));
          org.awaitility.Awaitility.await().until(()->db.sql(
              "select exists(select from pg_locks where not granted)").query(Boolean.class).single());
          go.countDown();
          publish(quick,claim,preparing.get(30,TimeUnit.SECONDS));
        }
      }else publish(quick,claim,quick.prepare(claim));
      go.countDown();
      running.get(30,TimeUnit.SECONDS);
    }
    if(other.get()!=null)assertThat(other.get()).isInstanceOf(LotBuild.Lost.class);
    if(!place.contains("COMPLETE")){
      // Not even rows that would be equal: with other inputs they would not be.
      assertThat(late).isNotEmpty().noneMatch(sql->sql.contains("insert into") && !sql.contains(".lot_build(") && !sql.contains(".lot_generation("));
      if(place.contains("d.item"))assertThat(other.get()).isInstanceOf(LotBuild.Lost.class);
    }
    assertThat(state(lot.id())).isEqualTo("PROMOTED");
    assertThat(List.of(count("lot_generation"),count("lot_object"),count("lot_visible_object"))).containsExactly(1,24,24);
  }

  // --- Refusals between the preparation and the publication ---

  @ParameterizedTest @ValueSource(strings={"PROFILE","WITHDRAWAL","SOURCE_BLOCK","CONFLICT","TOMBSTONE"})
  void whatIsDeniedAfterThePreparationIsNeverPublished(String denial) throws Exception {
    var csv=csv(12);
    var lot=ready(csv,1,null);
    var worker=worker(sql->{},2);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    switch(denial){
      case "PROFILE" -> db.sql("update ouf_udp.lot_profile set revoked=true").update();
      case "WITHDRAWAL" -> assertThat(csv.decide("ONBOARDING",2,true)).isEqualTo(200);
      case "SOURCE_BLOCK" -> tx.executeWithoutResult(status->{
        db.sql("set local session_replication_role=replica").update();
        db.sql("insert into ouf_udp.api_source_block values(:t,:s,'other')").param("t",TENANT).param("s",SOURCE).update();
      });
      case "CONFLICT" -> db.sql("insert into ouf_udp.lot_conflict(candidate_id,digest) values(:id,'other')").param("id",lot.id()).update();
      default -> db.sql("""
          insert into ouf_udp.lot_tombstone(partition_id,type_code,object_id,seq,handoff_id)
          select c.partition_id,d.item->>'typeCode',d.item->>'sourceObjectId',1,d.handoff_id from ouf_udp.lot_candidate c
          join ouf_udp.lot_delivery d on d.candidate_id=c.id limit 1
          """).update();
    }
    try{publish(worker,claim,prepared);}
    catch(RuntimeException refused){assertThat(denial).isIn("SOURCE_BLOCK","WITHDRAWAL","TOMBSTONE");}
    finally{db.sql("delete from ouf_udp.api_source_block").update();}
    assertThat(state(lot.id())).isNotEqualTo("PROMOTED");
    assertThat(current()).isNull();
    assertThat(count("lot_visible_object")).isZero();
    if(denial.equals("TOMBSTONE")){
      // The comparison with the elements belongs to the preparation, repeated without writing anything again.
      due();
      worker(sql->{},2).tick();
      assertThat(state(lot.id())).isEqualTo("HELD RETIRED_OR_REVOKED");
    }
  }

  @Test void aRowRedactedAfterItsReceiptStopsTheLot() throws Exception {
    var lot=ready(csv(12),1,null);
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("update ouf_udp.lot_row set record=null,redaction_ref=gen_random_uuid() where ordinal=5").update();
    });
    worker(sql->{},2).tick();
    assertThat(state(lot.id())).isEqualTo("HELD UDP_LOT_INVALID");
    assertThat(current()).isNull();
  }

  // --- The following lots ---

  @Test void theNextLotReplacesTheWholeAndTheHistoryRemains() throws Exception {
    var csv=csv(12);
    promoted(ready(csv,1,null).id());
    String first=current();
    // A generation that nobody has seen does not count for the next ones.
    var stale=ready(csv,2,first);
    var worker=worker(sql->{},2);
    var claim=worker.claim();
    publish(worker,claim,worker.prepare(claim));
    assertThat(state(stale.id())).isEqualTo("PROMOTED");
    assertThat(current()).isNotEqualTo(first);
    assertThat(count("lot_visible_object")).isEqualTo(12);
    assertThat(count("codelist_object_history")).isEqualTo(24);
    // A base already replaced is refused, as one by one.
    var late=ready(csv,3,current());
    db.sql("update ouf_udp.lot_partition set seq=3").update();
    worker(sql->{},2).tick();
    assertThat(state(late.id())).isEqualTo("HELD STALE_BASE");
  }

  @Test void aLotStoppedAfterItsPreparationLeavesItsPlaceToAnotherGroupedOne() throws Exception {
    var csv=csv(12);
    promoted(ready(csv,1,null).id());
    String first=current();
    var stopped=ready(csv,2,first);
    var worker=worker(sql->{},2);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    LotIntake.hold(db,stopped.id(),"CONFLICT");
    var next=ready(csv,2,first);
    // The one that had prepared it goes on: it has lost the lot, and nothing appears.
    publish(worker,claim,prepared);
    assertThat(current()).isEqualTo(first);
    promoted(next.id());
    assertThat(current()).isEqualTo(LotBuild.visible(next.outcome));
    assertThat(state(stopped.id())).isEqualTo("HELD CONFLICT");
    assertThat(count("lot_generation")).isEqualTo(3);
    assertThat(count("lot_visible_object")).isEqualTo(12);
  }

  /** Too large for the single route, stopped until its groups are announced: another lot may arrive first. */
  @Test void anAnnouncementDoesNotReopenALotWhosePlaceIsTaken() throws Exception {
    var csv=csv(12);
    csv.prepare(1,null);
    var stopped=BulkLot.csv(csv);
    assertThat(runtime.intake.outcome(stopped.outcome,List.of(str(stopped.outcome,"outcomeHash"))).ref()).isNotNull();
    LotIntake.hold(db,stopped.id(),"CAPACITY");
    promoted(ready(csv,1,null).id());
    var answer=stopped.announce(api,stopped.manifest(true,stopped.groups(7)));
    assertThat(answer.status()).as(answer.toString()).isEqualTo(409);
    assertThat(state(stopped.id())).isEqualTo("HELD CAPACITY");
  }

  private static final String FIRST=UUID.randomUUID().toString(),SECOND=UUID.randomUUID().toString();

  /** Two lots of an interface: the second one repeats some records, and retires one. */
  private Map<String,List<String>> twoLots(boolean grouped,boolean mixed) throws Exception {
    var outcome=runtime.event.deepCopy();
    ((ObjectNode)outcome.get("lot")).put("lotId",FIRST).put("ingestionRunId",FIRST).putNull("baseVisibleHash");
    var deliveries=runtime.deliveries(outcome);
    load(outcome,deliveries,grouped);
    String base=current();
    var next=runtime.event.deepCopy();
    ((ObjectNode)next.get("lot")).put("lotId",SECOND).put("ingestionRunId",SECOND).put("sequenceNo",2).put("baseVisibleHash",base);
    var all=runtime.deliveries(next);
    var gone=runtime.tombstone(next);
    all.removeIf(m->m.at("/payload/lotOccurrence/ordinal").equals(gone.at("/payload/lotOccurrence/ordinal")));
    all.add(gone);
    load(next,all,grouped!=mixed);
    return visible(LotIntake.Scope.of(next.get("lot")).id(),null);
  }

  private void load(ObjectNode outcome,List<ObjectNode> deliveries,boolean grouped) throws Exception {
    var items=new ArrayList<JsonNode>();
    deliveries.forEach(d->items.add(d.get("item")));
    items.sort(Comparator.comparing(i->str(i,"handoffId")));
    outcome.put("handoffCount",items.size()).put("handoffsHash",hash(items));
    outcome.put("outcomeHash",unsigned(outcome,"outcomeHash"));
    String id=LotIntake.Scope.of(outcome.get("lot")).id();
    if(grouped)api(outcome,deliveries);
    else{
      for(var d:deliveries)assertThat(runtime.intake.accept(d,true,str(d.get("item"),"handoffId"),null).ref()).isNotNull();
      assertThat(runtime.intake.outcome(outcome,List.of(str(outcome,"outcomeHash"))).ref()).isNotNull();
    }
    promoted(id);
  }

  @Test void aRetiredRecordAndARepeatedOneHaveTheSameResultsWhateverTheRoute() throws Exception {
    var single=twoLots(false,false);
    assertThat(single.get("results").toString()).contains("RETIRED","DUPLICATE");
    for(boolean[] route:new boolean[][]{{true,false},{true,true},{false,true}}){
      LotVisible.forget(db,tx);
      same(twoLots(route[0],route[1]),single);
    }
  }

  /** The feed of two loads as a reader pages it: each result with the number of its page. */
  private List<String> feed(int size){
    var out=new ArrayList<String>();
    for(String run:List.of(FIRST,SECOND)){
      long after=0;
      for(int page=0;;page++){
        var answer=runtime.nativeIntake.outcomes(TENANT,SOURCE,run,after,size);
        for(var item:(List<?>)answer.get("items")){
          var row=(Map<?,?>)item;
          long position=((Number)row.get("position")).longValue();
          assertThat(position).isGreaterThan(after);
          after=position;
          out.add(run+" "+page+" "+row.get("handoffId")+" "+row.get("outcome")+" "+row.get("sourceRevision"));
        }
        if(!(Boolean)answer.get("hasMore"))break;
      }
    }
    return out;
  }

  @Test void theFeedOfTheResultsIsTheSameInOrderAndPagesWithoutARowForEachOneUnderTheLock() throws Exception {
    org.springframework.test.util.ReflectionTestUtils.setField(runtime.nativeIntake,"deferred",true);
    twoLots(false,false);
    var single=feed(2);
    // The feed hides what a later lot has withdrawn.
    int results=count("lot_final");
    assertThat(single).hasSizeGreaterThan(4).hasSizeLessThan(results);
    LotVisible.forget(db,tx);
    twoLots(true,false);
    assertThat(feed(2)).isEqualTo(single);
    assertThat(count("lot_final")).isZero();
    assertThat(count("lot_result")).isEqualTo(results);
    assertThatThrownBy(()->db.sql("update ouf_udp.lot_build_result set outcome='SEEN'").update()).hasMessageContaining("immutable");
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aLotIsWithdrawnTogetherWithTheOneItsLinksPointTo(boolean grouped) throws Exception {
    var one=runtime.event.deepCopy();
    ((ObjectNode)one.get("lot")).put("lotId",FIRST).put("ingestionRunId",FIRST).putNull("baseVisibleHash");
    load(one,runtime.deliveries(one),grouped);
    String first=current();
    var two=runtime.event.deepCopy();
    ((ObjectNode)two.get("lot")).put("lotId",SECOND).put("ingestionRunId",SECOND).put("partitionKey","other").putNull("baseVisibleHash");
    load(two,runtime.deliveries(two),grouped);
    String second=db.sql("select visible_hash from ouf_udp.lot_current where visible_hash<>:h").param("h",first).query(String.class).single();
    // The same link in the form of each route.
    UUID from=object(second),to=object(first);
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      if(grouped)db.sql("insert into ouf_udp.lot_build_dependency values(:v,:d)").param("v",second).param("d",first).update();
      db.sql("""
          insert into ouf_udp.%s(visible_hash,dependency_hash,relationship_id,source_object_id,relation_iri,target_object_id)
          values(:v,:d,gen_random_uuid(),:a,'urn:link',:b)
          """.formatted(grouped?"lot_external_edge":"lot_reference")).param("v",second).param("d",first).param("a",from).param("b",to).update();
    });
    var lots=new LotServing(db);
    var origin=lots.current(from,LotVisible.READER).orElseThrow();
    assertThat(lots.relationships(origin,false,null,50,LotVisible.READER).items()).anyMatch(e->"urn:link".equals(e.get("relation_iri")));
    int readable=count("lot_readable_delivery");
    db.sql("update ouf_udp.lot_partition set denied=true where visible_hash=:h").param("h",first).update();
    assertThat(count("lot_current")).isZero();
    assertThat(count("lot_readable_delivery")).isLessThan(readable).isZero();
    db.sql("update ouf_udp.lot_partition set denied=false").update();
    assertThat(count("lot_current")).isEqualTo(2);
  }
  private UUID object(String visible){
    return db.sql("select urban_object_id from ouf_udp.lot_object where visible_hash=:h order by 1 limit 1").param("h",visible).query(UUID.class).single();
  }

  @Test void thePartitionWaitsForTheQuestionsOfItsLastLot() throws Exception {
    var csv=csv(13);
    promoted(ready(csv,1,null).id());
    var next=ready(csv,2,current());
    db.sql("insert into ouf_udp.lot_question_work(visible_hash,partition_id) select visible_hash,id from ouf_udp.lot_partition").update();
    var worker=worker(sql->{},1);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    assertThatThrownBy(()->publish(worker,claim,prepared)).hasMessageContaining("UDP_LOT_QUESTIONS_UNFINISHED");
    due();
    // The worker finishes them by itself, then goes on with the lot.
    worker.pending=new CodelistPendingRepository(db,"");
    worker.tick();
    assertThat(count("lot_question_work")).isZero();
    assertThat(state(next.id())).isEqualTo("PROMOTED");
  }

  @Test void aResultPublishedInTheMeantimeIsConsideredUnderTheLock() throws Exception {
    var outcome=runtime.event.deepCopy();
    ((ObjectNode)outcome.get("lot")).put("lotId",FIRST).put("ingestionRunId",FIRST);
    var deliveries=runtime.deliveries(outcome);
    api(outcome,deliveries);
    var worker=worker(sql->{},1);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    assertThat(db.sql("select distinct outcome from ouf_udp.lot_build_result").query(String.class).list()).containsExactly("APPLIED");
    // The same records in another partition, published while this lot was ready.
    var other=runtime.event.deepCopy();
    ((ObjectNode)other.get("lot")).put("lotId",SECOND).put("ingestionRunId",SECOND).put("partitionKey","other");
    load(other,runtime.deliveries(other),false);
    publish(worker,claim,prepared);
    // Something new is available: the lot looks at it again, and finds its rows already written.
    assertThat(state(claim.scope().id())).isEqualTo("WAITING NO_MATCH");
    var statements=new ConcurrentLinkedQueue<String>();
    var again=worker(statements::add,1);
    var second=again.claim();
    publish(again,second,again.prepare(second));
    assertThat(statements).noneMatch(sql->sql.contains("insert into ouf_udp.lot_object"));
    var results=db.sql("""
        select f.outcome from ouf_udp.lot_result f join ouf_udp.lot_delivery d using(handoff_id) where d.candidate_id=:id
        """).param("id",claim.scope().id()).query(String.class).list();
    assertThat(results).hasSize(deliveries.size()).contains("DUPLICATE");
  }

  // --- Large files ---

  @Test void aFileOverTheBoundOfTheSingleRouteIsInstalledReceivedAndRead() throws Exception {
    int rows=10_001;
    var csv=CsvLotFixture.manyRows(runtime,"bulk",rows);
    csv.commonRaw=runtime.lake.store("{}".getBytes(),TENANT,SOURCE,"row","RAW","application/json","AUDIT","OPEN",
        java.time.OffsetDateTime.now().plusDays(365),"many");
    // Without a decision of the operator the bound is still the one of the single route.
    assertThatThrownBy(csv::checkAndGrant).isInstanceOf(IllegalArgumentException.class);
    runtime.gate.csvMaxRows=20_000;
    install(csv);
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    receive(lot,1_000);
    promoted(lot.id());
    var lots=new LotServing(db);
    lots.linksChoice=true;
    assertThatThrownBy(()->lots.csvReceipt(csv.search,LotVisible.READER)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    lots.csvMaxRows=20_000;
    assertThat(lots.csvReceipt(csv.search,LotVisible.READER).count()).isEqualTo(rows);
    var request=((ObjectNode)csv.search.deepCopy()).put("contract","ouf.published-data.v1").put("pageSize",50);
    request.remove("limit");
    var page=lots.published(request,LotVisible.READER);
    assertThat(page.count()).isEqualTo(rows);
    assertThat(page.items()).hasSize(50);
    var next=lots.published(request.put("cursor",page.nextCursor()),LotVisible.READER);
    assertThat(next.items().getFirst().id().toString()).isGreaterThan(page.items().getLast().id().toString());
    request.put("contract",CsvLinks.CONTRACT).remove("cursor");
    assertThat(lots.publishedV2(request,LotVisible.READER).get("count").asInt()).isEqualTo(rows);
  }

  @Test void theDatabaseKeepsOnlyThePhysicalBoundOfAFile(){
    db.sql("insert into ouf_udp.lot_asset select attestation_ref,'f','u',(select jsonb_agg(n) from generate_series(1,100000) n) from ouf_udp.lot_installation")
        .update();
    assertThatThrownBy(()->db.sql("""
        insert into ouf_udp.lot_asset select gen_random_uuid(),'f','u',(select jsonb_agg(n) from generate_series(1,1000001) n)
        """).update()).hasMessageContaining("lot_asset_row_hashes_check");
  }

  private void withoutClasses(){
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      for(String table:List.of("lot_presence","lot_link_class","lot_class"))db.sql("delete from ouf_udp."+table).update();
    });
  }

  @Test void aReadingInPagesIsTheSameWhateverTheirSize() throws Exception {
    var csv=csv(23);
    promoted(ready(csv,1,null).id());
    var request=((ObjectNode)csv.search.deepCopy()).put("contract","ouf.published-data.v1").put("pageSize",7);
    request.remove("limit");
    var seen=new ArrayList<JsonNode>();
    for(int size:new int[]{1_000,1,7,23,-1_000,-1,-7,-23}){
      if(size==-1_000)withoutClasses();
      var lots=new LotServing(db);
      lots.linksChoice=true;
      lots.roots=Math.abs(size);
      seen.add(JSON.valueToTree(List.of(lots.csvReceipt(csv.search,LotVisible.READER),lots.published(request,LotVisible.READER),
          lots.publishedV2(request.deepCopy().put("contract",CsvLinks.CONTRACT),LotVisible.READER),lots.relatedCount(csv.search,LotVisible.READER))));
    }
    assertThat(seen.getFirst().at("/0/count").asInt()).isEqualTo(23);
    assertThat(seen).allMatch(seen.getFirst()::equals);
  }

  /** With the counts of its classes, and row by row as for a generation written before them. */
  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={true,false})
  void aFileReplacedWhileItIsReadIsNeverMixed(boolean classes) throws Exception {
    var csv=csv(23);
    promoted(ready(csv,1,null).id());
    if(!classes)withoutClasses();
    ready(csv,2,current());
    var worker=worker(sql->{},2);
    var claim=worker.claim();
    var prepared=worker.prepare(claim);
    var pages=new AtomicInteger();
    var lots=new LotServing(BulkLot.tapped(db,sql->{
      if(sql.contains(classes?"from ouf_udp.lot_class":"codelist_visible_object") && pages.incrementAndGet()==(classes?1:3))
        publish(worker,claim,prepared);
    }));
    lots.roots=5;
    assertThatThrownBy(()->lots.csvReceipt(csv.search,LotVisible.READER)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    assertThat(pages.get()).isEqualTo(classes?1:3);
    assertThat(lots.csvReceipt(csv.search,LotVisible.READER).count()).isEqualTo(23);
  }

  // --- Inputs of the preparation ---

  @Test void anotherConfigurationOfThePublicationBuildsAgainFromTheStart() throws Exception {
    var lot=ready(csv(12),1,null);
    var worker=worker(sql->{},2);
    worker.prepare(worker.claim());
    // As if an earlier version of the service had written them.
    db.sql("update ouf_udp.lot_build set state='BUILDING'").update();
    db.sql("update ouf_udp.lot_build set inputs='earlier'").update();
    var before=Set.copyOf(db.sql("select ctid::text from ouf_udp.lot_object").query(String.class).list());
    due();
    promoted(lot.id());
    assertThat(db.sql("select ctid::text from ouf_udp.lot_object").query(String.class).list()).hasSize(12).doesNotContainAnyElementsOf(before);
    // What has been published can no longer be touched.
    for(String table:List.of("lot_object","lot_build","lot_generation"))
      assertThatThrownBy(()->db.sql("delete from ouf_udp."+table).update()).as(table).isInstanceOf(RuntimeException.class);
  }

  /** The object of each key in the previous generation, or the external one. */
  private List<Map.Entry<String,Object>> known(LotIntake.Scope key,String base,List<String> scoped,List<String> wanted){
    var index=new LotIndex(id->id);
    for(String one:scoped)index.canonical(hash("binding "+one),UUID.randomUUID(),one,true,false);
    wanted.forEach(index::wanted);
    var found=new ArrayList<Map.Entry<String,Object>>();
    LotBuild.known(db,key,base,index,(digest,urban)->found.add(Map.entry(digest,urban)),(digest,other)->found.add(Map.entry(digest,other)));
    return found;
  }
  @Test void stableIdentitiesAreFoundInBothFormsOfAGeneration() throws Exception {
    var lot=ready(csv(3),1,null);
    promoted(lot.id());
    var key=LotIntake.Scope.of(lot.lot());
    String visible=current();
    UUID one=UUID.randomUUID();
    String k1=hash("k1");
    tx.executeWithoutResult(status->{
      db.sql("insert into ouf_udp.lot_stable_key values(:h,:k,'b',:u)").param("h",visible).param("k",k1).param("u",one).update();
      var elsewhere=new LotIntake.Scope(key.tenant(),key.source(),"elsewhere",key.id(),key.ref());
      assertThat(known(key,visible,List.of(k1,hash("k2")),List.of(k1))).containsExactly(Map.entry(k1,one));
      assertThat(known(elsewhere,null,List.of(k1),List.of(k1,hash("k2")))).containsExactly(Map.entry(k1,new LotGraph.External(one,visible)));
      db.sql("set local session_replication_role=replica").update();
      db.sql("delete from ouf_udp.lot_stable_key").update();
      db.sql("update ouf_udp.lot_generation set document=jsonb_build_object('stableKeys',jsonb_build_object(cast(:k as text),jsonb_build_object('binding','b','urban',cast(:u as text))))")
          .param("k",k1).param("u",one.toString()).update();
      assertThat(known(key,visible,List.of(k1),List.of())).containsExactly(Map.entry(k1,one));
      status.setRollbackOnly();
    });
  }

  // --- Same rows, same result ---

  private String single(CsvLotFixture csv) throws Exception {
    csv.prepare(1,null);
    assertThat(runtime.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash"))).ref()).isNotNull();
    // The first round only proves the manifest.
    csv.deliveries.forEach(csv::accept);
    csv.deliveries.forEach(d->assertThat(csv.accept(d).ref()).isNotNull());
    String id=LotIntake.Scope.of(csv.outcome.get("lot")).id();
    promoted(id);
    return id;
  }

  private void compare(CsvLotFixture csv,int group) throws Exception {
    String id=single(csv);
    var single=visible(id,csv);
    LotVisible.forget(db,tx);
    var lot=BulkLot.csv(csv);
    receive(lot,group);
    promoted(lot.id());
    assertThat(lot.id()).isEqualTo(id);
    same(visible(id,csv),single);
    assertThat(single.get("objects")).hasSizeGreaterThanOrEqualTo(csv.rows.size());
  }

  /** The counts of a column whose values are not listed are those of the file, never of one of its parts. */
  @ParameterizedTest @ValueSource(ints={0,1})
  void theCountsOfAnUnlistedColumnAreThoseOfAllTheParts(int wrong) throws Exception {
    var csv=csv(30);
    csv.deliveries.clear();
    csv.prepare(1,null);
    for(var one:csv.outcome.get("measures")){
      var metric=(ObjectNode)one;
      var leaf=index(csv.mapping.get("include"),"field").get(str(metric,"field"));
      if(leaf.has("codelist") || metric.get("distinct").longValue()!=30 && metric.get("distinct").longValue()!=1)continue;
      metric.putArray("distribution");
      if(wrong==0 || metric.get("distinct").longValue()<2)continue;
      metric.put("distinct",metric.get("distinct").longValue()-wrong);
      var coverage=(ObjectNode)metric.get("coverage");
      coverage.put("matched",coverage.get("matched").longValue()-wrong);
    }
    // One column is different in every row, the other has one value that comes back in every part.
    assertThat(csv.outcome.get("measures")).filteredOn(m->m.get("distribution").isEmpty())
        .extracting(m->m.get("distinct").longValue()).containsExactlyInAnyOrder(30L-wrong,1L);
    var lot=BulkLot.csv(csv);
    receive(lot,7);
    closure.run();
    worker(sql->{},3).tick();
    assertThat(state(lot.id())).isEqualTo(wrong==0?"PROMOTED":"HELD UDP_LOT_INVALID");
  }

  @Test void aFileShowsTheSameObjects() throws Exception {
    var csv=CsvLotFixture.manyRows(runtime,"bulk",120);
    install(csv);
    compare(csv,17);
  }

  @Test void everyReaderShowsTheSameValues() throws Exception {
    var csv=CsvLotFixture.allReaders(runtime,"bulk");
    install(csv);
    compare(csv,1);
  }

  @Test void anInterfaceShowsTheSameObjectsLinksAndResults() throws Exception {
    var outcome=runtime.event.deepCopy();
    var deliveries=runtime.deliveries(outcome);
    deliveries.forEach(d->assertThat(runtime.intake.accept(d,true,str(d.get("item"),"handoffId"),null).ref()).isNotNull());
    assertThat(runtime.intake.outcome(outcome,List.of(str(outcome,"outcomeHash"))).ref()).isNotNull();
    String id=LotIntake.Scope.of(outcome.get("lot")).id();
    promoted(id);
    var single=visible(id,null);
    assertThat(single.get("edges")).isNotEmpty();
    assertThat(single.get("results")).hasSize(deliveries.size());
    LotVisible.forget(db,tx);
    long last=deliveries.stream().mapToLong(d->d.at("/payload/lotOccurrence/ordinal").longValue()).max().orElseThrow();
    var lot=BulkLot.api(runtime,outcome,deliveries,List.of(List.of(0L),LongStream.rangeClosed(1,last).boxed().toList()));
    receive(lot,3);
    promoted(lot.id());
    same(visible(id,null),single);
  }
}
