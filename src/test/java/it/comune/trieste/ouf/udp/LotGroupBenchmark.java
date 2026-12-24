package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Elements per second of the service, from the body of a group to its commit. Not in the ordinary suite: its name does
 * not end with Test. Run it with -Dtest=LotGroupBenchmark. HTTP and the authorization service are not included.
 */
class LotGroupBenchmark extends LotPostgresContext {
  private static final int ROWS=10_000,GROUP=1_000,PAYLOAD=3_072;
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lake;

  /** A server reads the body in blocks. The mock gives one byte at a time, which would take half of the processor. */
  private static HttpServletRequest inBlocks(MockHttpServletRequest request){
    var body=new java.io.ByteArrayInputStream(request.getContentAsByteArray());
    return new HttpServletRequestWrapper(request){
      @Override public ServletInputStream getInputStream(){
        return new ServletInputStream(){
          @Override public int read(){return body.read();}
          @Override public int read(byte[] to,int from,int length){return body.read(to,from,length);}
          @Override public boolean isFinished(){return body.available()==0;}
          @Override public boolean isReady(){return true;}
          @Override public void setReadListener(ReadListener listener){throw new UnsupportedOperationException();}
        };
      }
    };
  }

  @Test void elementsPerSecond() throws Exception {
    long begin=System.nanoTime();
    var runtime=new LotRuntimeTest();
    beans.autowireBean(runtime);
    runtime.setup();
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    var api=new LotGroupApi(runtime.authorization,
        new LotGroupIntake(db,tx,runtime.intake,runtime.contract,runtime.nativeIntake,lake,
            BulkLot.originals(runtime),runtime.validator),16);
    var csv=CsvLotFixture.manyRows(runtime,"bulk",ROWS);
    csv.checkAndGrant();
    csv.enqueue();
    runtime.gate.installNext();
    csv.commonRaw=runtime.lake.store("{}".getBytes(),TENANT,SOURCE,"row","RAW","application/json","AUDIT","OPEN",
        OffsetDateTime.now().plusDays(365),"benchmark");
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    for(var m:lot.messages){
      var payload=(ObjectNode)m.get("payload");
      payload.putObject("qualitySummary").put("note","x".repeat(Math.max(1,PAYLOAD-payload.toString().length()-30)));
    }
    lot.refresh();
    assertThat(runtime.intake.outcome(lot.outcome,List.of(LotContract.str(lot.outcome,"outcomeHash"))).ref()).isNotNull();
    var groups=lot.groups(GROUP);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    var requests=groups.stream().map(g->(java.util.function.Supplier<HttpServletRequest>)
        ()->inBlocks(lot.request(LotBulk.GROUPS,g))).toList();
    System.out.printf("BULK rows=%d payload=%d body=%d prepared ms=%d%n",ROWS,lot.messages.getFirst().get("payload").toString().length(),
        requests.getFirst().get().getContentLength(),(System.nanoTime()-begin)/1_000_000);
    for(int parallel:new int[]{4,1,2,4,8}){
      var bodies=new ConcurrentLinkedQueue<>(requests.stream().map(java.util.function.Supplier::get).toList());
      var times=new ConcurrentLinkedQueue<Long>();
      long start=System.nanoTime();
      try(var pool=Executors.newFixedThreadPool(parallel)){
        var senders=new ArrayList<Future<?>>();
        for(int i=0;i<parallel;i++)senders.add(pool.submit(()->{
          for(var body=bodies.poll();body!=null;body=bodies.poll()){
            var request=body;
            long one=System.nanoTime();
            assertThat(BulkLot.send(()->api.group(request)).status()).isEqualTo(200);
            times.add((System.nanoTime()-one)/1_000_000);
          }
        }));
        for(var s:senders)s.get();
      }
      double seconds=(System.nanoTime()-start)/1e9;
      var sorted=times.stream().sorted().toList();
      System.out.printf(Locale.ROOT,"BULK parallel=%d elements/s=%.0f group ms median=%d max=%d%n",parallel,ROWS/seconds,
          sorted.get(sorted.size()/2),sorted.getLast());
      assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Integer.class).single()).isEqualTo(ROWS);
      if(parallel==8)break;
      tx.executeWithoutResult(status->{
        db.sql("set local session_replication_role=replica").update();
        for(String table:List.of("lot_delivery","lot_row"))db.sql("delete from ouf_udp."+table).update();
        db.sql("update ouf_udp.lot_group set state='DECLARED',receipt=null,received=null,bytes=null,rules=null,response=null").update();
      });
    }
    long start=System.nanoTime();
    new LotClosure(db,tx).run();
    System.out.printf("BULK closure of %d ms=%d total ms=%d%n",ROWS,(System.nanoTime()-start)/1_000_000,(System.nanoTime()-begin)/1_000_000);
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("READY");
  }
}
