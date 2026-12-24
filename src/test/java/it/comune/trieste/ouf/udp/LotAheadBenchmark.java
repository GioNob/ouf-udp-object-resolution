package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.*;
import org.junit.jupiter.api.*;

/**
 * From the first group sent to the lot that everybody reads, prepared after its last group or while they arrive. The two
 * ways take turns on the same file. Not in the ordinary suite: run -Dtest=LotAheadBenchmark#hundredThousandRows.
 *
 * Settings: OUF_AHEAD_SECONDS, a list, how long the sender takes at least, 0 for as fast as it can; OUF_AHEAD_WORKERS, a
 * list, 0 for the preparation after the last group; OUF_AHEAD_TURNS; OUF_AHEAD_SENDERS.
 */
@org.springframework.test.context.TestPropertySource(properties="ouf.udp.lake.maintenance.initial-delay-ms=86400000")
class LotAheadBenchmark extends LotBuildBenchmark {
  @Test void hundredThousandRows() throws Exception {take(100_000);}
  @Test void tenThousandRows() throws Exception {take(10_000);}

  private static List<Integer> setting(String name,String otherwise){
    return Arrays.stream(Objects.requireNonNullElse(System.getenv("OUF_AHEAD_"+name),otherwise).split(",")).map(Integer::valueOf).toList();
  }

  /**
   * A connection that has just received a few rows goes on with large groups, with the plans of the foreign keys as they
   * were (kept) or as LotGroupIntake asks for them. Nobody measures the table again in the meantime: the worst case of the
   * minute between two rounds of the database.
   */
  @Test void receiptAfterFewRows() throws Exception {
    int rows=setting("ROWS","30000").getFirst(),senders=setting("SENDERS","6").getFirst();
    var whole=arriving(rows,true,8_000,1_000,Integer.MAX_VALUE);
    var messages=whole.lot().messages;
    var groups=new ArrayList<ObjectNode>();
    for(int from=0,size;from<messages.size();from+=size){
      size=Math.min(from<senders*80?40:1_000,messages.size()-from);
      groups.add(whole.lot().group(messages.subList(from,from+size)));
    }
    var arriving=new Arriving(whole.csv(),whole.lot(),whole.api(),groups);
    say("--- receipt after few rows rows=%d groups=%d senders=%d",rows,groups.size(),senders);
    earlier=60;
    db.sql("alter table ouf_udp.lot_row set (autovacuum_enabled=false)").update();
    try{
      for(int turn=0;turn<=setting("TURNS","3").getFirst();turn++)for(boolean kept:new boolean[]{true,false}){
        sending=sql->{if(kept && sql.contains("insert into ouf_udp.lot_"))db.sql("set local enable_seqscan=on").update();};
        once(arriving,(turn==0?"warm":"turn "+turn)+(kept?" kept":" asked"),0,0,senders);
      }
    }finally{
      sending=sql->{};
      earlier=100_000;
      db.sql("alter table ouf_udp.lot_row reset (autovacuum_enabled)").update();
    }
  }

  /** Where the time goes, as the service writes it. */
  private static void stages(){
    var log=(ch.qos.logback.classic.Logger)org.slf4j.LoggerFactory.getLogger(LotBuild.class);
    var lines=new ch.qos.logback.core.AppenderBase<ch.qos.logback.classic.spi.ILoggingEvent>(){
      @Override protected void append(ch.qos.logback.classic.spi.ILoggingEvent event){
        if(!event.getFormattedMessage().startsWith("UDP_LOT_BUILD_COMPLETE"))return;
        try{say("    %s",event.getFormattedMessage().replaceAll("lot=\\S+ ",""));}
        catch(Exception failure){throw new IllegalStateException(failure);}
      }
    };
    lines.setContext(log.getLoggerContext());
    lines.start();
    log.addAppender(lines);
  }

  private void take(int rows) throws Exception {
    stages();
    var arriving=arriving(rows,true,8_000,1_000,Integer.MAX_VALUE);
    int senders=setting("SENDERS","6").getFirst();
    say("--- rows=%d elements=%d groups=%d senders=%d max heap=%d MB",rows,arriving.lot().messages.size(),arriving.groups().size(),senders,
        Runtime.getRuntime().maxMemory()>>20);
    // The first load of the process is slower than all the others: it does not count.
    once(arriving,"warm",0,0,senders);
    for(int seconds:setting("SECONDS","0,65")){
      var times=new TreeMap<Integer,List<Long>>();
      for(int turn=1;turn<=setting("TURNS","3").getFirst();turn++)for(int workers:setting("WORKERS","0,2,4"))
        times.computeIfAbsent(workers,k->new ArrayList<>()).add(once(arriving,"turn "+turn,workers,seconds,senders));
      times.forEach((workers,all)->{
        var sorted=all.stream().sorted().toList();
        try{say("=== sender=%d s ahead=%d total ms median=%d min=%d max=%d",seconds,workers,sorted.get(sorted.size()/2),sorted.getFirst(),sorted.getLast());}
        catch(Exception failure){throw new IllegalStateException(failure);}
      });
    }
  }

  private long once(Arriving a,String name,int workers,int seconds,int senders) throws Exception {
    LotVisible.forget(db,tx);
    another();
    // Every run starts from a table without the room of the previous one, that would change its plans.
    db.sql("vacuum full ouf_udp.lot_row").update();
    db.sql("vacuum analyze").update();
    db.sql("checkpoint").update();
    System.gc();
    announce(a);
    var promotion=fixture.worker;
    var ahead=new LotAhead(db,tx,promotion);
    ahead.enabled=workers>0;
    ahead.workers=workers;
    promotion.closure=new LotClosure(db,tx);
    long start=System.nanoTime(),received;
    var times=new ConcurrentLinkedQueue<Long>();
    var again=new java.util.concurrent.atomic.AtomicInteger();
    try(var cycles=Executors.newScheduledThreadPool(1);var pool=Executors.newFixedThreadPool(senders)){
      // As the scheduler of the service: a second between the end of a turn and the next one.
      cycles.scheduleWithFixedDelay(promotion::tick,1,1,TimeUnit.SECONDS);
      cycles.scheduleWithFixedDelay(ahead::tick,1,1,TimeUnit.SECONDS);
      var waiting=new ConcurrentLinkedQueue<>(IntStream.range(0,a.groups().size()).boxed().toList());
      var sending=new ArrayList<Future<?>>();
      for(int i=0;i<senders;i++)sending.add(pool.submit(()->{
        for(var n=waiting.poll();n!=null;n=waiting.poll()){
          long at=start+TimeUnit.SECONDS.toNanos(seconds)*n/a.groups().size();
          for(long left=at-System.nanoTime();left>0;left=at-System.nanoTime())TimeUnit.NANOSECONDS.sleep(left);
          var group=a.groups().get(n);
          long one=System.nanoTime();
          again.addAndGet(sent(a,group));
          times.add((System.nanoTime()-one)/1_000_000);
        }
        return null;
      }));
      for(var one:sending)one.get();
      received=System.nanoTime();
      while(!db.sql("select state from ouf_udp.lot_candidate").query(String.class).single().equals("PROMOTED")){
        assertThat(System.nanoTime()-received).isLessThan(TimeUnit.MINUTES.toNanos(10));
        Thread.sleep(50);
      }
      long end=System.nanoTime();
      cycles.shutdown();
      var sorted=times.stream().sorted().toList();
      say("%s sender=%d s ahead=%d receipt=%d after=%d total=%d ms group median=%d p95=%d max=%d again=%d objects=%d links=%d values=%d",name,seconds,workers,
          (received-start)/1_000_000,(end-received)/1_000_000,(end-start)/1_000_000,sorted.get(sorted.size()/2),
          sorted.get(sorted.size()*95/100),sorted.getLast(),again.get(),count("lot_object"),count("lot_edge"),count("codelist_property_state"));
      return (end-start)/1_000_000;
    }finally{ahead.stop();}
  }
  /**
   * The rows of an earlier file. On empty tables the plan of a foreign key, kept by each connection, reads the whole table
   * until somebody measures it again: seconds for a group, whatever is being compared here.
   */
  private int earlier=100_000;
  private void another(){
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          insert into ouf_udp.lot_row(candidate_id,ordinal,part,group_id,record_hash,record)
          select 'another',n,0,'another','sha256:'||repeat('0',64),repeat('x',200) from generate_series(1,:rows) n
          """).param("rows",earlier).update();
    });
  }
  /** As a sender does: what fails for a moment is sent again. */
  private static int sent(Arriving a,ObjectNode group) throws InterruptedException {
    for(int again=0;;again++)try{
      send(a,group);
      return again;
    }catch(PublicationAccessFailure expired){
      if(again==20)throw expired;
      Thread.sleep(200);
    }
  }
  private static void send(Arriving a,ObjectNode group){
    var request=LotGroupBenchmark.inBlocks(a.lot().request(LotBulk.GROUPS,group));
    assertThat(BulkLot.send(()->a.api().group(request)).status()).isEqualTo(200);
  }
  private long count(String table){return db.sql("select count(*) from ouf_udp."+table).query(Long.class).single();}
}
