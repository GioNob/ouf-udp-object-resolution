package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestContextManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The preparation of the lot that LotBuildBenchmark left READY, in a process with the memory of a real installation: here
 * are the real context and the vocabularies, not the fixture of the benchmark.
 */
final class LotBuildProcess {
  @org.springframework.test.context.TestPropertySource(properties="ouf.udp.lake.maintenance.initial-delay-ms=86400000")
  static class Context extends LotPostgresContext {
    @Autowired AutowireCapableBeanFactory beans;
    @Autowired JdbcClient db;
    @Autowired TransactionTemplate tx;
  }
  /** @param vocabularies MB @param stopAt parts written before a sudden end, 0 for none @param live measures what stays in memory */
  record Setting(String heap,int vocabularies,int stopAt,boolean live){}
  record Result(int exit,Map<String,Long> figures){}

  static Result run(JsonNode publication,Setting setting) throws Exception {
    var input=Files.createTempFile("lot-build",".json");
    var arguments=Files.createTempFile("lot-build",".args");
    try{
      Files.writeString(input,publication.toString());
      // Serial is what the JVM chooses by itself in a container below 1792 MB.
      Files.writeString(arguments,String.join("\n","-Xmx"+setting.heap(),"-XX:+UseSerialGC","-XX:+ExitOnOutOfMemoryError","-cp",
          '"'+System.getProperty("java.class.path").replace("\\","\\\\")+'"',LotBuildProcess.class.getName(),
          '"'+input.toString().replace("\\","\\\\")+'"',setting.vocabularies()+"",setting.stopAt()+"",setting.live()+""));
      var process=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),"@"+arguments)
          .redirectErrorStream(true).start();
      var figures=new TreeMap<String,Long>();
      var last=new ArrayDeque<String>();
      try(var lines=process.inputReader()){
        for(String line=lines.readLine();line!=null;line=lines.readLine()){
          if(line.startsWith("FIGURE "))figures.put(line.split(" ")[1],Long.parseLong(line.split(" ")[2]));
          else if(line.startsWith("HEAP "))LotBuildBenchmark.say("  %s",line);
          last.add(line);
          if(last.size()>40)last.remove();
        }
      }
      var result=new Result(process.waitFor(),figures);
      if(result.exit()!=0)for(String line:last)LotBuildBenchmark.say("  %s",line);
      return result;
    }finally{
      Files.delete(input);
      Files.delete(arguments);
    }
  }

  private static void figure(String name,long value){System.out.println("FIGURE "+name+" "+value);}

  public static void main(String[] args){
    // The context leaves threads behind: only an explicit end stops the process.
    try{prepare(args);}
    catch(Throwable failure){
      failure.printStackTrace();
      Runtime.getRuntime().halt(1);
    }
    Runtime.getRuntime().halt(0);
  }
  private static void prepare(String[] args) throws Exception {
    var context=new Context();
    new TestContextManager(Context.class).prepareTestInstance(context);
    var runtime=new LotRuntimeTest();
    context.beans.autowireBean(runtime);
    var publication=(com.fasterxml.jackson.databind.node.ObjectNode)read(Files.readString(Path.of(args[0])));
    var profile=new PublishedRuntimeConfiguration.Profiles(LotIntake.map(publication),null,PublishedRuntimeConfiguration.materialization(
        JSON,LotIntake.map(publication.at("/extractionProfile/runtime/udp/materialization")),Map.of(),new PublishedValueTypes()),null);
    // Nothing may record its calls: they would be counted as memory of the preparation.
    var light=withSettings().stubOnly();
    var owner=mock(PublishedRuntimeConfiguration.class,light);
    when(owner.csvPublication(any())).thenReturn(profile);
    var client=mock(CsvOwnerClient.class,light);
    when(client.state(any())).thenReturn(CsvOwnerClient.State.CURRENT);
    var proof=new CsvOwnerClient.Proof(null,null,null,null,null,Long.MAX_VALUE,null);
    var runs=mock(CsvRunAuthority.class,light);
    org.springframework.test.util.ReflectionTestUtils.setField(runs,"client",client);
    when(runs.promotion(any(),any())).thenReturn(proof);
    var contract=new LotContract(runtime.validator);
    contract.linksChoice=true;
    var worker=new LotPromotion(context.db,context.tx,contract,owner,runtime.nativeIntake,runtime.materializer);
    worker.head=new LotHead(context.db,context.tx,new RuntimeIntakeAuthorization(LotRuntimeTest.TENANT));
    worker.runs=runs;

    int stopAt=Integer.parseInt(args[2]);
    boolean live=Boolean.parseBoolean(args[3]);
    var vocabularies=new CodelistMemory(()->1L<<30,CodelistMemory.TURN);
    int megabytes=Integer.parseInt(args[1]);
    vocabularies.use("vocabularies",charge->{
      charge.upTo((long)megabytes<<20);
      var bytes=new ArrayList<byte[]>();
      for(int i=0;i<megabytes;i++)bytes.add(new byte[(1<<20)-32]);
      return bytes;
    },loaded->loaded.size());
    var heap=ManagementFactory.getMemoryMXBean();
    System.gc();
    figure("before",heap.getHeapMemoryUsage().getUsed()>>20);
    var claim=worker.claim();
    if(claim==null)throw new IllegalStateException("No lot to prepare");
    var most=new AtomicLong();
    Thread.ofPlatform().daemon().start(()->{
      try{
        for(int n=1;;n++){
          Thread.sleep(live?1_000:200);
          if(stopAt>0 && context.db.sql("select count(*) from ouf_udp.lot_build_part").query(Integer.class).single()>=stopAt){
            System.out.flush();
            Runtime.getRuntime().halt(0);
          }
          if(!live)continue;
          System.gc();
          long used=heap.getHeapMemoryUsage().getUsed();
          if(used>most.getAndAccumulate(used,Math::max)*1.05)histogram(used);
        }
      }catch(Exception stopped){stopped.printStackTrace();}
    });
    long start=System.nanoTime();
    worker.prepare(claim);
    figure("ms",(System.nanoTime()-start)/1_000_000);
    figure("live",most.get()>>20);
    long collecting=0;
    for(var collector:ManagementFactory.getGarbageCollectorMXBeans())collecting+=collector.getCollectionTime();
    figure("collecting",collecting);
    if(vocabularies.bytes()==0)throw new IllegalStateException();
    System.out.flush();
  }

  private static void histogram(long used) throws Exception {
    System.out.println("HEAP used "+(used>>20));
    String all=(String)ManagementFactory.getPlatformMBeanServer().invoke(new javax.management.ObjectName(
        "com.sun.management:type=DiagnosticCommand"),"gcClassHistogram",new Object[]{null},new String[]{String[].class.getName()});
    all.lines().skip(2).limit(22).forEach(line->System.out.println("HEAP "+line));
  }
}
