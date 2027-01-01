package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.context.TestContextManager;

/**
 * The receipt of the groups that LotReceiptBenchmark left on the disk, in a process with the memory of a real
 * installation: its heap, its collector, its vocabularies, and nothing of the fixture. The first turn finds a cold process.
 */
final class LotReceiptProcess {
  private LotReceiptProcess(){}

  /** @param input run, tenant, source, publication, lot, scope and vocabulary, beside the bodies of the groups */
  static void run(Path directory,JsonNode input,String heap,int vocabularies,int senders,int turns,boolean profile) throws Exception {
    Files.writeString(directory.resolve("input.json"),input.toString());
    var arguments=directory.resolve("java.args");
    // Serial is what the JVM chooses by itself in a container below 1792 MB.
    Files.writeString(arguments,String.join("\n","-Xmx"+heap,Objects.requireNonNullElse(System.getenv("OUF_RECEIPT_GC"),"-XX:+UseSerialGC"),"-XX:+ExitOnOutOfMemoryError","-cp",
        '"'+System.getProperty("java.class.path").replace("\\","\\\\")+'"',LotReceiptProcess.class.getName(),
        '"'+directory.toString().replace("\\","\\\\")+'"',vocabularies+"",senders+"",turns+"",profile+""));
    var process=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),"@"+arguments)
        .redirectErrorStream(true).start();
    var last=new ArrayDeque<String>();
    try(var lines=process.inputReader()){
      for(String line=lines.readLine();line!=null;line=lines.readLine()){
        if(line.startsWith("RECEIPT "))LotBuildBenchmark.say("  %s",line.substring(8));
        else if(!line.contains(" INFO "))last.add(line);
        if(last.size()>40)last.remove();
      }
    }
    if(process.waitFor()==0)return;
    for(String line:last)LotBuildBenchmark.say("  %s",line);
    throw new IllegalStateException("The receipt ended with an error");
  }

  public static void main(String[] args){
    try{receive(Path.of(args[0]),Integer.parseInt(args[1]),Integer.parseInt(args[2]),Integer.parseInt(args[3]),Boolean.parseBoolean(args[4]));}
    catch(Throwable failure){
      failure.printStackTrace();
      Runtime.getRuntime().halt(1);
    }
    Runtime.getRuntime().halt(0);
  }

  /** The body comes from the disk while it is read, as from a connection. */
  private static HttpServletRequest request(Path body,JsonNode input) throws Exception {
    var headers=read(Files.readString(Path.of(body+".headers")));
    var request=new MockHttpServletRequest("POST",LotBulk.GROUPS);
    request.setContentType("application/json");
    long length=Files.size(body);
    request.addHeader("Content-Length",Long.toString(length));
    request.addHeader("X-OUF-Source-Id",str(input,"source"));
    request.addHeader("X-OUF-Run-Id",str(input,"run"));
    request.addHeader("X-OUF-Content-Hash",str(headers,"hash"));
    request.addHeader("Idempotency-Key","group:"+str(headers,"items"));
    return new HttpServletRequestWrapper(request){
      @Override public long getContentLengthLong(){return length;}
      @Override public ServletInputStream getInputStream() throws java.io.IOException {
        InputStream in=Files.newInputStream(body);
        return new ServletInputStream(){
          @Override public int read() throws java.io.IOException {return in.read();}
          @Override public int read(byte[] to,int from,int size) throws java.io.IOException {
            int count=in.read(to,from,size);
            if(count<0)in.close();
            return count;
          }
          @Override public boolean isFinished(){throw new UnsupportedOperationException();}
          @Override public boolean isReady(){return true;}
          @Override public void setReadListener(ReadListener listener){throw new UnsupportedOperationException();}
        };
      }
    };
  }

  private static void receive(Path directory,int megabytes,int senders,int turns,boolean profile) throws Exception {
    var context=new LotBuildProcess.Context();
    new TestContextManager(LotBuildProcess.Context.class).prepareTestInstance(context);
    var runtime=new LotRuntimeTest();
    context.beans.autowireBean(runtime);
    var input=JSON.readTree(directory.resolve("input.json").toFile());
    // Nothing may record its calls: they would be counted as memory of the receipt.
    var light=withSettings().stubOnly();
    var owner=mock(PublishedRuntimeConfiguration.class,light);
    when(owner.ownerRead(eq("lot-runs"),any())).thenAnswer(call->JSON.writeValueAsBytes(
        call.<ObjectNode>getArgument(1).deepCopy().put("contract","ouf.lot-run.v1").put("mode","CSV").put("state","ACTIVE")
            .put("validUntil",System.currentTimeMillis()+25000).put("publicationId",str(input,"publication"))
            .put("lotId",str(input,"lot")).put("grantHash",hash("grant "+str(input,"lot"))).put("bundleRef",str(input,"bundle"))));
    var authorization=mock(RuntimeIntakeAuthorization.class,light);
    when(authorization.ownerBound(any())).thenReturn(true);
    when(authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(str(input,"tenant"));
    var contract=new LotContract(runtime.validator);
    contract.linksChoice=true;
    contract.codes=CsvLotFixture.codes(input.get("vocabulary"));
    when(contract.codes.compiled(any())).thenReturn(true);
    ((ObjectNode)input).remove("vocabulary");
    var head=new LotHead(context.db,context.tx,new RuntimeIntakeAuthorization(str(input,"tenant")));
    var single=new LotIntake(context.db,context.tx,runtime.nativeIntake,contract);
    single.head=head;
    single.runs=new CsvRunAuthority(context.db,context.tx,head,new CsvOwnerClient(owner));
    var intake=new LotGroupIntake(context.db,context.tx,single,contract,runtime.nativeIntake,runtime.catalog,null,runtime.validator);
    intake.codelistRecovery=new CodelistLotRecovery(context.db,context.tx,contract);
    var api=new LotGroupApi(authorization,intake,senders);
    // The other vocabularies of the installation.
    var others=new ArrayList<byte[]>();
    for(int i=0;i<megabytes;i++)others.add(new byte[(1<<20)-32]);
    List<Path> bodies;
    try(var files=Files.list(directory)){bodies=files.filter(f->f.getFileName().toString().matches("group\\d+\\.json")).sorted().toList();}
    for(int turn=1;turn<=turns;turn++){
      if(turn>1)LotReceiptBenchmark.forget(context.db,context.tx);
      System.gc();
      var waiting=new ConcurrentLinkedQueue<>(bodies);
      var times=new ConcurrentLinkedQueue<Long>();
      var allocated=new LongAdder();
      var threads=(com.sun.management.ThreadMXBean)ManagementFactory.getThreadMXBean();
      long collected=collecting(),cpu=LotReceiptBenchmark.cpu(),start=System.nanoTime();
      var recording=profile && turn==turns?LotReceiptBenchmark.record():null;
      try(var pool=Executors.newFixedThreadPool(senders)){
        var working=new ArrayList<Future<?>>();
        for(int i=0;i<senders;i++)working.add(pool.submit(()->{
          long before=threads.getCurrentThreadAllocatedBytes();
          for(var body=waiting.poll();body!=null;body=waiting.poll()){
            var request=request(body,input);
            long one=System.nanoTime();
            var answer=BulkLot.send(()->api.group(request));
            if(answer.status()!=200 || !answer.body().get("rejected").isEmpty())throw new IllegalStateException(answer.toString());
            times.add(System.nanoTime()-one);
          }
          allocated.add(threads.getCurrentThreadAllocatedBytes()-before);
          return null;
        }));
        for(var one:working)one.get();
      }
      long total=System.nanoTime()-start;
      var sorted=times.stream().sorted().toList();
      int groups=sorted.size();
      System.out.printf(Locale.ROOT,"RECEIPT turn %d senders=%d groups=%d total ms=%d group ms median=%d p95=%d max=%d; per group: processor ms=%d "
          +"allocated MB=%d; collections ms=%d (%s)%n",turn,senders,groups,total/1_000_000,sorted.get(groups/2)/1_000_000,
          sorted.get(groups*95/100)/1_000_000,sorted.getLast()/1_000_000,(LotReceiptBenchmark.cpu()-cpu)/1_000_000/groups,
          (allocated.sum()>>20)/groups,collecting()-collected,counts());
      if(recording!=null)LotReceiptBenchmark.methods(recording).forEach(line->System.out.println("RECEIPT "+line));
    }
    if(others.size()!=megabytes)throw new IllegalStateException();
    System.out.flush();
  }

  private static long collecting(){
    return ManagementFactory.getGarbageCollectorMXBeans().stream().mapToLong(java.lang.management.GarbageCollectorMXBean::getCollectionTime).sum();
  }
  private static String counts(){
    var text=new StringJoiner(", ");
    for(var one:ManagementFactory.getGarbageCollectorMXBeans())text.add(one.getName()+" "+one.getCollectionCount()+" in all, ms "+one.getCollectionTime());
    return text.toString();
  }
}
