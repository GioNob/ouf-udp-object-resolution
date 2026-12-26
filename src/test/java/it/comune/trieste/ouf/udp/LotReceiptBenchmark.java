package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.*;

/**
 * Where the time of a group goes, from its body to the commit: statements of the database, the work between them, and the
 * methods that use the processor. Four elements for each row and a value of a vocabulary. Not in the ordinary suite: run
 * -Dtest=LotReceiptBenchmark. HTTP and the authorization service are not included.
 *
 * Settings: OUF_RECEIPT_ROWS, OUF_RECEIPT_SENDERS (a list), OUF_RECEIPT_TURNS, OUF_RECEIPT_METHODS (how many are listed).
 */
@org.springframework.test.context.TestPropertySource(properties="ouf.udp.lake.maintenance.initial-delay-ms=86400000")
class LotReceiptBenchmark extends LotBuildBenchmark {
  private static final String OURS="it.comune.trieste.ouf.udp.";
  private record Step(String name,long from){}
  private final ThreadLocal<List<Step>> steps=ThreadLocal.withInitial(ArrayList::new);

  private static List<Integer> setting(String name,String otherwise){
    return Arrays.stream(Objects.requireNonNullElse(System.getenv("OUF_RECEIPT_"+name),otherwise).split(",")).map(Integer::valueOf).toList();
  }

  /** In a process with the memory of an installation, on a database that waits for its disk or not. OUF_RECEIPT_HEAP, OUF_RECEIPT_GC,
   * OUF_RECEIPT_VOCABULARIES, OUF_RECEIPT_DISK_MS. */
  @Test void inAnInstallation() throws Exception {
    int rows=setting("ROWS","25000").getFirst();
    var arriving=arriving(rows,true,8_000,1_000,Integer.MAX_VALUE);
    announce(arriving);
    var directory=Files.createTempDirectory("lot-receipt");
    try{
      int n=0;
      for(var group:arriving.groups()){
        var request=arriving.lot().request(LotBulk.GROUPS,group);
        var body=directory.resolve(String.format("group%05d.json",n++));
        Files.write(body,request.getContentAsByteArray());
        Files.writeString(Path.of(body+".headers"),JSON.createObjectNode().put("hash",request.getHeader("X-OUF-Content-Hash"))
            .put("items",str(group,"itemsHash")).toString());
      }
      var lot=arriving.lot().lot();
      var input=JSON.createObjectNode().put("tenant",LotRuntimeTest.TENANT).put("source",str(lot.get("scope"),"sourceId"))
          .put("run",str(lot,"ingestionRunId")).put("lot",str(lot,"lotId")).put("bundle",arriving.csv().ref)
          .put("publication",db.sql("select event_id from ouf_udp.lot_control where bundle_ref=:r and kind='authority' and producer='ONBOARDING'")
              .param("r",arriving.csv().ref).query(UUID.class).single().toString());
      input.set("vocabulary",arriving.csv().vocabulary());
      say("--- in an installation rows=%d elements=%d groups=%d",rows,arriving.lot().messages.size(),n);
      arriving.groups().clear();
      arriving.lot().messages.clear();
      for(int senders:setting("SENDERS","8"))for(boolean durable:new boolean[]{true,false}){
        // The disk of the tests answers at once: this delay is the one of a disk that writes for true.
        db.sql("alter system set fsync="+(durable?"on":"off")).update();
        db.sql("alter system set commit_delay="+(durable?setting("DISK_MS","15").getFirst()*1000:0)).update();
        db.sql("alter system set commit_siblings=0").update();
        db.sql("select pg_reload_conf()").query().singleRow();
        forget(db,tx);
        say("  the database waits for its disk: %s",durable);
        LotReceiptProcess.run(directory,input,Objects.requireNonNullElse(System.getenv("OUF_RECEIPT_HEAP"),"1g"),
            setting("VOCABULARIES","200").getFirst(),senders,setting("TURNS","2").getFirst(),!durable);
      }
    }finally{
      for(String name:List.of("fsync","commit_delay","commit_siblings"))db.sql("alter system reset "+name).update();
      db.sql("select pg_reload_conf()").query().singleRow();
      try(var files=Files.list(directory)){for(var file:files.toList())Files.delete(file);}
      Files.delete(directory);
    }
  }

  /** The questions that every group asks about the approval of its lot. Their cost can depend on the size of the file. */
  @Test void approval() throws Exception {
    var arriving=arriving(setting("ROWS","25000").getFirst(),false,300,1_000,Integer.MAX_VALUE);
    announce(arriving);
    var lot=arriving.lot().lot();
    var key=LotIntake.Scope.of(lot);
    var runs=fixture.intake.runs;
    say("--- approval rows=%d",arriving.csv().rows.size());
    for(int turn=0;turn<3;turn++){
      boolean last=turn==2;
      each(last,"installed",()->fixture.intake.head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null));
      each(last,"profile",()->tx.execute(status->fixture.intake.profile(key)));
      each(last,"bind",()->runs.verifyGroup(runs.client.run(key.tenant(),key.source(),str(lot,"ingestionRunId"),CsvOwnerClient.Operation.HANDOFF),lot));
      each(last,"owner",()->CsvRunAuthority.ownerProfile(db,key.tenant(),key.source(),key.ref()));
      each(last,"authorized",()->db.sql("select exists(select from ouf_udp.lot_authorized where bundle_ref=:r)").param("r",key.ref()).query().singleRow());
      each(last,"rows of a group",()->db.sql("""
          select jsonb_path_query_array(x.row_hashes,'$[$a to $z]',i.range)::text,jsonb_path_query_array(a.capabilities->'rowGroups','$[$a to $z]',i.range)::text
          from (select attestation_ref,jsonb_build_object('a',1000,'z',1249) as range from ouf_udp.lot_installation where bundle_ref=:r) i
          join ouf_udp.lot_asset x using(attestation_ref) join ouf_udp.lot_attestation a using(attestation_ref)
          """).param("r",key.ref()).query().listOfRows());
    }
  }
  private void each(boolean last,String name,org.assertj.core.api.ThrowableAssert.ThrowingCallable work) throws Exception {
    long from=System.nanoTime();
    try{for(int n=0;n<20;n++)work.call();}
    catch(Throwable failure){throw new IllegalStateException(failure);}
    if(last)say("  %-16s ms=%.1f",name,(System.nanoTime()-from)/20e6);
  }

  @Test void receipt() throws Exception {
    int rows=setting("ROWS","10000").getFirst(),turns=setting("TURNS","3").getFirst();
    var arriving=arriving(rows,true,8_000,1_000,Integer.MAX_VALUE);
    announce(arriving);
    say("--- receipt rows=%d elements=%d groups=%d",rows,arriving.lot().messages.size(),arriving.groups().size());
    sending=sql->steps.get().add(new Step(sql.strip().replaceAll("\\s+"," "),System.nanoTime()));
    for(int turn=0;turn<3;turn++)turn(arriving,"warm",8,false);
    for(int senders:setting("SENDERS","1,8"))for(int turn=1;turn<=turns;turn++)turn(arriving,"turn "+turn,senders,turn==turns);
  }

  /** As if no group had arrived. */
  static void forget(org.springframework.jdbc.core.simple.JdbcClient db,org.springframework.transaction.support.TransactionTemplate tx){
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      for(String table:List.of("lot_delivery","lot_row"))db.sql("delete from ouf_udp."+table).update();
      db.sql("update ouf_udp.lot_group set state='DECLARED',receipt=null,received=null,bytes=null,rules=null,response=null").update();
    });
    db.sql("vacuum analyze").update();
    db.sql("checkpoint").update();
  }

  private void turn(Arriving a,String name,int senders,boolean detailed) throws Exception {
    forget(db,tx);
    org.mockito.Mockito.clearInvocations(fixture.authorization);
    var bodies=new ConcurrentLinkedQueue<>(a.groups().stream()
        .map(g->LotGroupBenchmark.inBlocks(a.lot().request(LotBulk.GROUPS,g))).toList());
    System.gc();
    var spent=new ConcurrentHashMap<String,LongAdder>();
    var times=new ConcurrentLinkedQueue<Long>();
    long log=log(),cpu=cpu(),start=System.nanoTime();
    var recording=detailed?record():null;
    var waits=new ConcurrentHashMap<String,Integer>();
    var watching=detailed?Thread.ofPlatform().daemon().start(()->{
      while(!Thread.currentThread().isInterrupted())
        for(String one:db.sql("""
            select left(regexp_replace(query,'\\s+',' ','g'),40)||' | '||coalesce(wait_event_type||' '||wait_event,'processor')
            from pg_stat_activity where datname=current_database() and state='active' and pid<>pg_backend_pid()
            """).query(String.class).list())waits.merge(one,1,Integer::sum);
    }):null;
    try(var pool=Executors.newFixedThreadPool(senders)){
      var working=new ArrayList<Future<?>>();
      for(int i=0;i<senders;i++)working.add(pool.submit(()->{
        for(var body=bodies.poll();body!=null;body=bodies.poll()){
          var request=body;
          var own=steps.get();
          own.clear();
          own.add(new Step("(body, hash, schema, items)",System.nanoTime()));
          assertThat(BulkLot.send(()->a.api().group(request)).status()).isEqualTo(200);
          long end=System.nanoTime();
          times.add(end-own.getFirst().from());
          for(int n=0;n<own.size();n++)spent.computeIfAbsent(own.get(n).name(),k->new LongAdder())
              .add((n+1<own.size()?own.get(n+1).from():end)-own.get(n).from());
        }
      }));
      for(var one:working)one.get();
    }
    long total=System.nanoTime()-start;
    var sorted=times.stream().sorted().toList();
    int groups=sorted.size();
    say("receipt %s senders=%d total ms=%d group ms median=%d max=%d processor ms per group=%d log=%d MB",name,senders,total/1_000_000,
        sorted.get(groups/2)/1_000_000,sorted.getLast()/1_000_000,(cpu()-cpu)/1_000_000/groups,(log()-log)>>20);
    if(detailed){
      watching.interrupt();
      watching.join();
      int seen=Math.max(1,waits.values().stream().mapToInt(Integer::intValue).sum());
      for(var one:waits.entrySet().stream().sorted(Map.Entry.<String,Integer>comparingByValue().reversed()).limit(12).toList())
        say("    %5.1f%% of the statements at work: %s",100.0*one.getValue()/seen,one.getKey());
      spent.entrySet().stream().sorted(Comparator.comparingLong(e->-e.getValue().sum())).limit(12).forEach(e->{
        try{say("    ms per group=%.1f until the next statement: %s",e.getValue().sum()/1e6/groups,
            e.getKey().substring(0,Math.min(110,e.getKey().length())));}
        catch(Exception failure){throw new IllegalStateException(failure);}
      });
      for(String line:methods(recording))say("    %s",line);
    }
  }

  private long log(){return db.sql("select pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint").query(Long.class).single();}
  static long cpu(){
    return ((com.sun.management.OperatingSystemMXBean)java.lang.management.ManagementFactory.getOperatingSystemMXBean()).getProcessCpuTime();
  }

  static jdk.jfr.Recording record(){
    var recording=new jdk.jfr.Recording();
    recording.enable("jdk.ExecutionSample").withPeriod(java.time.Duration.ofMillis(10));
    recording.enable("jdk.ObjectAllocationSample").with("throttle","2000/s").withStackTrace();
    recording.start();
    return recording;
  }

  /** Share of the samples of the groups in which each of our methods was on the stack, and where they ended. */
  static List<String> methods(jdk.jfr.Recording recording) throws Exception {
    var file=Files.createTempFile("lot-receipt",".jfr");
    var on=new HashMap<String,Integer>();
    var top=new HashMap<String,Integer>();
    // Where the memory is asked for: by our nearest method, and by class.
    var memory=new HashMap<String,Long>();
    int all=0;
    try{
      recording.stop();
      recording.dump(file);
      recording.close();
      try(var events=new jdk.jfr.consumer.RecordingFile(file)){
        while(events.hasMoreEvents()){
          var event=events.readEvent();
          var trace=event.getStackTrace();
          if(trace==null)continue;
          if(event.getEventType().getName().equals("jdk.ObjectAllocationSample")){
            long weight=event.getLong("weight");
            var ours=trace.getFrames().stream().map(f->f.getMethod()).filter(m->m.getType().getName().startsWith(OURS)).findFirst();
            if(ours.isEmpty())continue;
            memory.merge("by "+ours.get().getType().getName().substring(OURS.length())+"."+ours.get().getName(),weight,Long::sum);
            memory.merge("of "+event.getClass("objectClass").getName(),weight,Long::sum);
            memory.merge("all",weight,Long::sum);
            continue;
          }
          var names=new LinkedHashSet<String>();
          for(var frame:trace.getFrames()){
            String type=frame.getMethod().getType().getName(),method=frame.getMethod().getName();
            if(type.startsWith(OURS) && !type.contains("$$") && !method.startsWith("lambda$"))names.add(type.substring(OURS.length())+"."+method);
          }
          if(!names.contains("LotGroupApi.group"))continue;
          all++;
          for(String method:names)on.merge(method,1,Integer::sum);
          var first=trace.getFrames().getFirst().getMethod();
          top.merge(first.getType().getName()+"."+first.getName(),1,Integer::sum);
        }
      }
    }finally{Files.delete(file);}
    int samples=Math.max(1,all);
    var lines=new ArrayList<String>(List.of("samples="+all));
    int most=setting("METHODS","45").getFirst();
    for(var shares:List.of(on,top))
      shares.entrySet().stream().sorted(Map.Entry.<String,Integer>comparingByValue().reversed()).limit(shares==on?most:most/2)
          .forEach(one->lines.add(String.format(Locale.ROOT,"%5.1f%% %s%s",100.0*one.getValue()/samples,shares==on?"":"ends in ",one.getKey())));
    memory.entrySet().stream().sorted(Map.Entry.<String,Long>comparingByValue().reversed()).limit(most)
        .forEach(one->lines.add(String.format(Locale.ROOT,"%5.1f%% of the memory %s",100.0*one.getValue()/memory.get("all"),one.getKey())));
    return lines;
  }
}
