package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Consumer;
import java.util.stream.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** A file prepared while its groups arrive must have the very rows of one prepared after the last group, and be seen no earlier. */
class LotAheadTest extends LotPostgresContext {
  private static final int ROWS=24,GROUP=7;
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  private LotBuildBenchmark bench;
  private LotRuntimeTest runtime;
  private LotBuildBenchmark.Arriving file;

  /** Four elements for each row, in groups that divide the rows, some rows equal to others, a value of a vocabulary. */
  @BeforeEach void setup() throws Exception {
    bench=new LotBuildBenchmark();
    beans.autowireBean(bench);
    bench.setup();
    prepare(5);
  }
  private void prepare(int distinct) throws Exception {
    file=bench.arriving(ROWS,true,300,GROUP,distinct);
    runtime=bench.fixture;
    bench.announce(file);
  }

  // --- Helpers ---

  /** A process of its own, that tells each statement before it runs. */
  private LotPromotion promotion(Consumer<String> before){return promotion(before,tx);}
  private LotPromotion promotion(Consumer<String> before,TransactionTemplate tx){
    var other=new LotPromotion(BulkLot.tapped(db,before),tx,runtime.contract,runtime.owner,runtime.nativeIntake,runtime.materializer);
    other.head=runtime.worker.head;
    other.runs=runtime.worker.runs;
    other.pending=runtime.worker.pending;
    other.closure=new LotClosure(db,tx);
    other.workers=3;
    other.partSize=8;
    return other;
  }
  private LotAhead ahead(Consumer<String> before,int workers){
    var ahead=new LotAhead(BulkLot.tapped(db,before),tx,promotion(before));
    ahead.enabled=true;
    ahead.workers=workers;
    return ahead;
  }
  private void send(ObjectNode group){
    var answer=file.lot().send(file.api(),group);
    assertThat(answer.status()).as(answer.toString()).isEqualTo(200);
  }
  private List<ObjectNode> groups(){return file.groups();}
  private int count(String table){return db.sql("select count(*) from ouf_udp."+table).query(Integer.class).single();}
  private String state(){
    return db.sql("select state||coalesce(' '||reason,'') from ouf_udp.lot_candidate").query(String.class).single();
  }
  private String built(){return db.sql("select state from ouf_udp.lot_build").query(String.class).optional().orElse(null);}
  private void ready(){
    new LotClosure(db,tx).run();
    assertThat(state()).isEqualTo("READY");
  }
  private void due(){
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()-interval '1 second' where state='READY'").update();
    db.sql("update ouf_udp.lot_ahead set due=clock_timestamp()-interval '1 second' where due<'infinity'").update();
  }
  private void expired(){db.sql("update ouf_udp.lot_ahead set lease=clock_timestamp()-interval '1 second'").update();}
  private void visibleToNobody(){
    for(String view:List.of("lot_current","lot_visible_object","codelist_visible_object","codelist_object_history","codelist_visible_edge","lot_result"))
      assertThat(count(view)).as(view).isZero();
  }
  private void nothingWritten(){
    for(String table:LotBuild.TABLES)assertThat(count(table)).as(table).isZero();
  }

  /** Every column of every row of the preparation, but the moment, the attempt and the number given by a sequence. */
  private Map<String,List<String>> rows(){
    var out=new LinkedHashMap<String,List<String>>();
    var tables=new ArrayList<>(LotBuild.TABLES);
    tables.addAll(List.of("lot_build","lot_generation"));
    for(String table:tables)out.put(table,db.sql("select ((to_jsonb(t)-cast(:volatile as text[]))#-'{document,ahead}')::text from ouf_udp."+table+" t order by 1")
        .param("volatile",table.equals("codelist_property_state")?new String[]{"id","created_at","position"}
            :new String[]{"fence","results_seen","recorded_at","created_at"}).query(String.class).list());
    return out;
  }
  private static void same(Map<String,List<String>> one,Map<String,List<String>> other){
    assertThat(one.get("lot_object")).hasSize(ROWS*4);
    assertThat(one.get("lot_edge")).hasSize(ROWS*3);
    assertThat(one.get("codelist_property_state")).hasSize(ROWS);
    other.forEach((table,rows)->assertThat(one.get(table)).as(table).isEqualTo(rows));
  }
  /** The rows of the ordinary preparation of the same deliveries. */
  private Map<String,List<String>> ordinary(){
    LotBuildBenchmark.again(db,tx);
    db.sql("delete from ouf_udp.lot_ahead").update();
    var worker=promotion(sql->{});
    worker.prepare(worker.claim());
    return rows();
  }
  private Future<?> cycle(ExecutorService pool,LotAhead ahead){return pool.submit(ahead::cycle);}
  /** Only a lot with a group still to come is prepared ahead: the last ones are sent when it has been taken. */
  private void taken(){
    await(()->db.sql("select exists(select from ouf_udp.lot_ahead where lease>clock_timestamp())").query(Boolean.class).single());
  }
  private void await(java.util.concurrent.Callable<Boolean> until){org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).until(until);}
  private void publish(){
    var statements=new ConcurrentLinkedQueue<String>();
    promotion(statements::add).tick();
    assertThat(state()).isEqualTo("PROMOTED");
    assertThat(statements).noneMatch(sql->sql.contains("insert into ouf_udp.lot_object") || sql.contains("d.payload::text"));
    // Nor does it divide the lot again, or tell its equal rows apart.
    assertThat(statements).noneMatch(sql->sql.contains("select row_ordinal,handoff_id from") || sql.contains("from ouf_udp.lot_row"));
    assertThat(count("lot_visible_object")).isEqualTo(ROWS*4);
  }

  // --- The same rows, whatever the order ---

  @ParameterizedTest @CsvSource({"IN_ORDER,1","IN_ORDER,3","REVERSED,2","SHUFFLED,2","FIRST_IS_LATE,2","REPEATED,2","TOGETHER,3"})
  void theRowsAreThoseOfTheOrdinaryPreparation(String order,int workers) throws Exception {
    var sending=new ArrayList<>(groups());
    switch(order){
      case "REVERSED" -> Collections.reverse(sending);
      case "SHUFFLED" -> Collections.shuffle(sending,new Random(447));
      case "FIRST_IS_LATE" -> sending.add(sending.removeFirst());
      case "REPEATED" -> groups().forEach(g->sending.add(sending.indexOf(g),g));
      default -> {}
    }
    send(sending.removeFirst());
    var ahead=ahead(sql->{},workers);
    try(var pool=Executors.newFixedThreadPool(5)){
      var preparing=cycle(pool,ahead);
      await(()->"BUILDING".equals(built()));
      if(order.equals("TOGETHER"))for(var sent:sending.stream().map(g->pool.submit(()->send(g))).toList())sent.get();
      else for(var group:sending){
        send(group);
        Thread.sleep(30);
      }
      preparing.get(30,TimeUnit.SECONDS);
    }
    // Complete before the closure of the lot, and nobody sees anything.
    assertThat(built()).isEqualTo("COMPLETE");
    assertThat(state()).isEqualTo("WAITING");
    visibleToNobody();
    var arriving=rows();
    ready();
    same(arriving,ordinary());
    assertThat(db.sql("select count(distinct row_key) from ouf_udp.codelist_property_state").query(Integer.class).single()).isEqualTo(ROWS);
  }

  @Test void whatAReaderSeesIsTheSame() throws Exception {
    // The search needs different rows.
    LotVisible.forget(db,tx);
    bench=new LotBuildBenchmark();
    beans.autowireBean(bench);
    bench.setup();
    prepare(Integer.MAX_VALUE);
    var seen=new ArrayList<Map<String,List<String>>>();
    for(boolean arriving:new boolean[]{true,false}){
      if(!arriving){
        LotVisible.forget(db,tx);
        bench.announce(file);
      }
      send(groups().getFirst());
      try(var pool=Executors.newSingleThreadExecutor()){
        var preparing=arriving?cycle(pool,ahead(sql->{},2)):null;
        if(arriving)taken();
        groups().stream().skip(1).forEach(this::send);
        if(preparing!=null)preparing.get(30,TimeUnit.SECONDS);
      }
      assertThat(built()).isEqualTo(arriving?"COMPLETE":null);
      if(arriving)publish();
      else promotion(sql->{}).tick();
      assertThat(state()).isEqualTo("PROMOTED");
      seen.add(LotVisible.of(db,file.lot().id(),file.csv().search));
    }
    assertThat(seen.get(0).keySet()).isEqualTo(seen.get(1).keySet());
    seen.get(1).forEach((view,rows)->assertThat(seen.get(0).get(view)).as(view).isEqualTo(rows));
  }

  /** What the database believes about a table that is filling up is old: no plan may depend on it. */
  @Test void aPartTouchesOnlyItsRowsAlsoWhenTheTablesWereMeasuredEmpty() throws Exception {
    db.sql("vacuum analyze ouf_udp.lot_row,ouf_udp.lot_delivery").update();
    var most=new java.util.concurrent.atomic.AtomicLong();
    var reading=ThreadLocal.withInitial(()->false);
    var counting=new TransactionTemplate(tx.getTransactionManager()){
      @Override public <T> T execute(org.springframework.transaction.support.TransactionCallback<T> work){
        return super.execute(status->{
          long before=touched();
          var result=work.doInTransaction(status);
          if(reading.get())most.accumulateAndGet(touched()-before,Math::max);
          reading.remove();
          return result;
        });
      }
    };
    Consumer<String> heard=sql->{if(sql.contains("d.payload::text"))reading.set(true);};
    var ahead=new LotAhead(BulkLot.tapped(db,heard),tx,promotion(heard,counting));
    ahead.enabled=true;
    groups().stream().limit(groups().size()-1).forEach(this::send);
    try(var pool=Executors.newSingleThreadExecutor()){
      var preparing=cycle(pool,ahead);
      await(()->count("lot_build_part")>0);
      send(groups().getLast());
      preparing.get(30,TimeUnit.SECONDS);
    }
    assertThat(built()).isEqualTo("COMPLETE");
    // Eight elements, and for each one its row.
    assertThat(most.get()).isBetween(1L,16L);
  }
  // By this transaction.
  private long touched(){
    return db.sql("""
        select sum(seq_tup_read+coalesce(idx_tup_fetch,0))::bigint from pg_stat_xact_user_tables
        where relid in('ouf_udp.lot_row'::regclass,'ouf_udp.lot_delivery'::regclass)
        """).query(Long.class).single();
  }

  @Test void theRowsBeforeAMissingGroupAreWrittenAndNoOther() throws Exception {
    // All but the third: only the rows that no group can touch any more.
    var late=groups().get(2);
    groups().stream().filter(g->g!=late).forEach(this::send);
    long from=db.sql("select first_row from ouf_udp.lot_group where state='DECLARED'").query(Long.class).single();
    try(var pool=Executors.newSingleThreadExecutor()){
      var preparing=cycle(pool,ahead(sql->{},2));
      await(()->count("lot_build_part")>0);
      Thread.sleep(500);
      assertThat(db.sql("""
          select max(d.row_ordinal) from ouf_udp.lot_object o join ouf_udp.lot_delivery d on d.urban_id=o.urban_object_id
          """).query(Long.class).single()).isLessThan(from);
      visibleToNobody();
      send(late);
      preparing.get(30,TimeUnit.SECONDS);
    }
    ready();
    publish();
  }

  // --- Stops ---

  private static final class Crash extends RuntimeException {}

  // The last group, taken back and sent again without changing its elements: the same lot can stop at every step.
  private void missing(){
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          update ouf_udp.lot_group set state='DECLARED',receipt=null,received=null,bytes=null,rules=null,response=null
          where first_row=(select max(first_row) from ouf_udp.lot_group)
          """).update();
      db.sql("update ouf_udp.lot_candidate set state='WAITING',reason=null,accepted=0").update();
    });
  }
  private void arrived(){
    db.sql("""
        update ouf_udp.lot_group set state='RECEIVED',receipt=gen_random_uuid(),received=elements,bytes=1,rules=:rules,response='{}'
        where state='DECLARED'
        """).param("rules",LotBulk.RULES).update();
  }

  /** Stops before the first statement, then before the second. After each stop the ordinary way finishes the lot by itself. */
  @ParameterizedTest @ValueSource(ints={1,2})
  void aStopAtAnyStatementNeedsNobody(int workers) throws Exception {
    groups().forEach(this::send);
    ready();
    var expected=ordinary();
    int step=1,resumed=0;
    for(boolean stopped=true;stopped;step++){
      missing();
      LotBuildBenchmark.again(db,tx);
      db.sql("delete from ouf_udp.lot_ahead").update();
      var left=new AtomicInteger(step);
      var gone=new AtomicBoolean();
      // A process that stops takes all its threads with it.
      var ahead=ahead(sql->{
        if(gone.get() || left.decrementAndGet()==0){gone.set(true);throw new Crash();}
        if(sql.contains("insert into ouf_udp.lot_build_part"))arrived();
      },workers);
      try{ahead.cycle();}catch(Crash crash){assertThat(gone).isTrue();}
      stopped=gone.get();
      visibleToNobody();
      arrived();
      ready();
      var worker=promotion(sql->{});
      if(stopped && count("lot_ahead")>0 && db.sql("select lease>clock_timestamp() from ouf_udp.lot_ahead").query(Boolean.class).single()){
        assertThat(worker.claim()).as("another process may still be at work").isNull();
        expired();
      }
      if(count("lot_build_part")>0)resumed++;
      worker.prepare(Objects.requireNonNull(worker.claim()));
      same(rows(),expected);
    }
    assertThat(step).isGreaterThan(40);
    assertThat(resumed).isGreaterThan(10);
  }

  @Test void anAttemptAfterAnotherWritesOnlyWhatIsMissing() throws Exception {
    groups().subList(0,8).forEach(this::send);
    var written=new AtomicInteger();
    var first=ahead(sql->{if(sql.contains("insert into ouf_udp.lot_object") && written.incrementAndGet()==3)throw new Crash();},1);
    first.cycle();
    int parts=count("lot_build_part");
    assertThat(parts).isEqualTo(2);
    // A failure that can pass is a wait, never a verdict on the lot.
    assertThat(state()).isEqualTo("WAITING");
    assertThat(db.sql("select due>clock_timestamp() and due<'infinity' and lease<=clock_timestamp() from ouf_udp.lot_ahead").query(Boolean.class).single()).isTrue();
    assertThat(first.claim()).isNull();
    due();
    var again=new AtomicInteger();
    try(var pool=Executors.newSingleThreadExecutor()){
      var preparing=cycle(pool,ahead(sql->{if(sql.contains("insert into ouf_udp.lot_object"))again.incrementAndGet();},2));
      taken();
      groups().stream().skip(8).forEach(this::send);
      preparing.get(30,TimeUnit.SECONDS);
    }
    assertThat(built()).isEqualTo("COMPLETE");
    assertThat(again.get()).isEqualTo(count("lot_build_part")-parts);
    ready();
    publish();
  }

  @Test void whenNoGroupComesThePlaceIsGivenBackUntilAnotherOneDoes() throws Exception {
    groups().subList(0,6).forEach(this::send);
    var ahead=ahead(sql->{},2);
    ahead.idleSeconds=0;
    ahead.cycle();
    assertThat(count("lot_build_part")).isPositive();
    assertThat(built()).isEqualTo("BUILDING");
    assertThat(ahead.claim()).as("nothing new").isNull();
    send(groups().get(6));
    ahead.idleSeconds=60;
    try(var pool=Executors.newSingleThreadExecutor()){
      var preparing=cycle(pool,ahead);
      taken();
      groups().stream().skip(7).forEach(this::send);
      preparing.get(30,TimeUnit.SECONDS);
    }
    ready();
    publish();
    ahead.cycle();
    assertThat(count("lot_ahead")).isZero();
  }

  @Test void aServiceThatStopsLeavesTheLotToTheOthers() throws Exception {
    send(groups().getFirst());
    var ahead=ahead(sql->{},2);
    ahead.tick();
    await(()->"BUILDING".equals(built()));
    ahead.stop();
    assertThat(db.sql("select lease<=clock_timestamp() from ouf_udp.lot_ahead").query(Boolean.class).single()).isTrue();
    groups().stream().skip(1).forEach(this::send);
    ready();
    promotion(sql->{}).tick();
    assertThat(state()).isEqualTo("PROMOTED");
  }

  // --- Two processes ---

  @Test void onlyOneOfTwoProcessesPreparesALot() throws Exception {
    send(groups().getFirst());
    var one=ahead(sql->{},1);
    var two=ahead(sql->{},1);
    try(var pool=Executors.newFixedThreadPool(2)){
      var claims=pool.invokeAll(List.of(one::claim,two::claim));
      int taken=0;
      for(var claim:claims)if(claim.get()!=null)taken++;
      assertThat(taken).isOne();
    }
  }

  /** The first process is stopped in the middle for longer than its lease: whoever comes later wins, and it writes nothing. */
  @ParameterizedTest @CsvSource({"AHEAD,select d.item::text","AHEAD,insert into ouf_udp.lot_generation","AHEAD,from ouf_udp.lot_group where",
      "PUBLICATION,select d.item::text","PUBLICATION,insert into ouf_udp.lot_generation","PUBLICATION,from ouf_udp.lot_group where"})
  void aProcessThatWakesUpLateWritesNothing(String later,String place) throws Exception {
    groups().stream().limit(8).forEach(this::send);
    var arrived=new CountDownLatch(1);
    var go=new CountDownLatch(1);
    var turns=new AtomicInteger();
    var late=new ConcurrentLinkedQueue<String>();
    var slow=ahead(sql->{
      if(go.getCount()==0)late.add(sql);
      if(!sql.contains(place) || turns.incrementAndGet()>1)return;
      arrived.countDown();
      try{go.await(30,TimeUnit.SECONDS);}catch(InterruptedException e){throw new IllegalStateException(e);}
    },2);
    slow.beat=Duration.ofMinutes(1);
    try(var pool=Executors.newFixedThreadPool(2)){
      var sleeping=cycle(pool,slow);
      assertThat(arrived.await(30,TimeUnit.SECONDS)).isTrue();
      expired();
      if(later.equals("AHEAD")){
        var preparing=cycle(pool,ahead(sql->{},2));
        taken();
        groups().stream().skip(8).forEach(this::send);
        preparing.get(30,TimeUnit.SECONDS);
        ready();
      }else{
        groups().stream().skip(8).forEach(this::send);
        ready();
        promotion(sql->{}).tick();
        assertThat(state()).isEqualTo("PROMOTED");
      }
      go.countDown();
      sleeping.get(30,TimeUnit.SECONDS);
    }
    assertThat(late).isNotEmpty().noneMatch(sql->sql.contains("insert into") && !sql.contains(".lot_build(") && !sql.contains(".lot_generation("));
    if(later.equals("AHEAD"))publish();
    assertThat(List.of(count("lot_generation"),count("lot_object"),count("lot_visible_object"))).containsExactly(1,ROWS*4,ROWS*4);
  }

  // --- What is never published ---

  @Test void aRevocationWhileTheGroupsArriveStopsThePreparationAndRemovesItsRows() throws Exception {
    groups().stream().limit(8).forEach(this::send);
    var ahead=ahead(sql->{},2);
    ahead.beat=Duration.ofMillis(50);
    try(var pool=Executors.newSingleThreadExecutor()){
      var preparing=cycle(pool,ahead);
      await(()->count("lot_build_part")>0);
      db.sql("update ouf_udp.lot_profile set revoked=true").update();
      preparing.get(30,TimeUnit.SECONDS);
    }
    assertThat(built()).isEqualTo("BUILDING");
    promotion(sql->{}).tick();
    assertThat(state()).isEqualTo("HELD REVOKED");
    ahead.cycle();
    nothingWritten();
    assertThat(count("lot_ahead")).isZero();
    visibleToNobody();
  }

  @ParameterizedTest @ValueSource(strings={"REVOKED","CONFLICT","REJECTED","OVERDUE"})
  void theRowsOfALotThatIsNotPublishedAreRemovedAlsoWhenThePreparationIsOff(String end) throws Exception {
    groups().stream().limit(end.equals("OVERDUE")?8:groups().size()-1).forEach(this::send);
    var ahead=ahead(sql->{},2);
    if(end.equals("OVERDUE")){
      ahead.idleSeconds=0;
      ahead.cycle();
      db.sql("update ouf_udp.lot_candidate set deadline=clock_timestamp()-interval '1 second'").update();
      assertThat(count("lot_object")).isPositive();
    }else{
      try(var pool=Executors.newSingleThreadExecutor()){
        var preparing=cycle(pool,ahead);
        taken();
        send(groups().getLast());
        preparing.get(30,TimeUnit.SECONDS);
      }
      assertThat(built()).isEqualTo("COMPLETE");
      switch(end){
        case "REVOKED" -> db.sql("update ouf_udp.lot_profile set revoked=true").update();
        case "CONFLICT" -> tx.executeWithoutResult(status->LotIntake.hold(db,file.lot().id(),"CONFLICT"));
        default -> db.sql("""
            insert into ouf_udp.lot_rejection(candidate_id,handoff_id,ordinal,item,code)
            select id,'other',0,'{}','UDP_LOT_INVALID' from ouf_udp.lot_candidate
            """).update();
      }
      // Complete rows do not make a lot acceptable.
      promotion(sql->{}).tick();
      assertThat(state()).startsWith("HELD");
    }
    visibleToNobody();
    var off=ahead(sql->{},2);
    off.enabled=false;
    off.cycle();
    nothingWritten();
    assertThat(count("lot_ahead")).isZero();
    if(!end.equals("OVERDUE"))return;
    // The sender comes back after days: the ordinary way begins from nothing.
    groups().stream().skip(8).forEach(this::send);
    promotion(sql->{}).tick();
    assertThat(state()).isEqualTo("PROMOTED");
    assertThat(count("lot_visible_object")).isEqualTo(ROWS*4);
  }

  /** A change between the two moments: the publication looks at what holds now, and trusts the rows only if they agree. */
  @Test void anotherConfigurationAtThePublicationBuildsAgainFromTheStart() throws Exception {
    send(groups().getFirst());
    try(var pool=Executors.newSingleThreadExecutor()){
      var preparing=cycle(pool,ahead(sql->{},2));
      taken();
      groups().stream().skip(1).forEach(this::send);
      preparing.get(30,TimeUnit.SECONDS);
    }
    ready();
    // As if they came from what was published before.
    db.sql("update ouf_udp.lot_build set state='BUILDING'").update();
    db.sql("update ouf_udp.lot_build set inputs='earlier'").update();
    var before=Set.copyOf(db.sql("select ctid::text from ouf_udp.lot_object").query(String.class).list());
    promotion(sql->{}).tick();
    assertThat(state()).isEqualTo("PROMOTED");
    assertThat(db.sql("select ctid::text from ouf_udp.lot_object").query(String.class).list()).hasSize(ROWS*4).doesNotContainAnyElementsOf(before);
  }

  @Test void thePublicationAsksAgainForThePermissionAndTheConfiguration() throws Exception {
    send(groups().getFirst());
    try(var pool=Executors.newSingleThreadExecutor()){
      var preparing=cycle(pool,ahead(sql->{},2));
      taken();
      groups().stream().skip(1).forEach(this::send);
      preparing.get(30,TimeUnit.SECONDS);
    }
    ready();
    clearInvocations(runtime.owner);
    var denied=new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE);
    doThrow(denied).when(runtime.owner).csvPublication(any());
    promotion(sql->{}).tick();
    verify(runtime.owner,atLeastOnce()).csvPublication(any());
    // Not available now: the lot waits, and what is ready stays.
    assertThat(state()).startsWith("READY");
    assertThat(count("lot_object")).isEqualTo(ROWS*4);
    visibleToNobody();
  }

  // --- Lots prepared the ordinary way ---

  @Test void whenItIsOffNothingBegins() throws Exception {
    send(groups().getFirst());
    var off=ahead(sql->{},2);
    off.enabled=false;
    off.cycle();
    assertThat(List.of(count("lot_ahead"),count("lot_build"))).containsExactly(0,0);
  }

  @Test void aFileWhoseRowsReferToOthersOrTooLargeWaitsForItsLastGroup() throws Exception {
    send(groups().getFirst());
    var ahead=ahead(sql->{},2);
    ahead.maxElements=ROWS*4-1;
    assertThat(ahead.claim()).isNull();
    ahead.maxElements=ROWS*4;
    var claim=ahead.claim();
    var keyed=(ObjectNode)claim.bundle().deepCopy();
    ((ObjectNode)keyed.at("/nodes/0/path/0")).putArray("key").add("sigla");
    ahead.prepare(new LotPromotion.Claim(claim.scope(),claim.fence(),claim.attempt(),keyed,claim.event(),claim.owner(),true));
    assertThat(count("lot_build")).isZero();
    send(groups().get(1));
    assertThat(ahead.claim()).isNull();
    groups().stream().skip(2).forEach(this::send);
    ready();
    promotion(sql->{}).tick();
    assertThat(state()).isEqualTo("PROMOTED");
  }
}
