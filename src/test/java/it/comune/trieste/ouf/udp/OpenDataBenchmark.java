package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.OutputStream;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The three files of a table with linked objects, read from the database. Not in the ordinary suite: its name does not end
 * with Test. Run one method at a time with -Dtest=OpenDataBenchmark#aChain. The storage of the files is not included.
 */
class OpenDataBenchmark extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lakes;
  private static final int ROWS=Integer.getInteger("ouf.rows",100_000);

  /** Three objects for each row, one below the other. */
  @Test void aChain() throws Exception {measure(3,0);}
  /** Every some rows one object in common, and below it one for each row. */
  @Test void anObjectForFiftyRows() throws Exception {measure(1,50);}
  @Test void anObjectForFiveThousandRows() throws Exception {measure(1,5_000);}
  /** The rows refer to another row, and below it there is one object for each. */
  @Test void aRowForFiftyRows() throws Exception {measure(1,-50);}

  private record Published(CsvLotFixture csv,LotRuntimeTest runtime){
    ObjectNode rule(){
      var rule=OpenDataFixture.draft();
      for(var leaf:csv.mapping.get("include"))rule.withArray("columns").addObject().put("node",str(leaf.get("target"),"node"))
          .put("iri",str(leaf.get("target"),"propertyIri")).put("header","record".equals(str(leaf.get("target"),"node"))?"first":"second");
      return rule;
    }
  }
  /** @param doubtful one row every so many says something that a person has to look at, 0 for none */
  private Published published(int linked,int together,int doubtful) throws Exception {
    var base=new LotHeadPostgresTest();
    beans.autowireBean(base);
    base.setup();
    var runtime=base.fixture;
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    runtime.contract.linksChoice=true;
    runtime.intake.grouped=true;
    runtime.control.visibility=true;
    runtime.worker.visibility=true;
    runtime.gate.csvMaxRows=1_000_000;
    runtime.control.csvMaxRows=1_000_000;
    var csv=together==0?CsvLotFixture.manyLinked(runtime,base.head.partitionKey,ROWS,linked):
        new CsvLotFixture(runtime,base.head.partitionKey,ROWS,true,(mapping,plan,data)->{
          LotCsvHeldRowsTest.further(mapping,plan,data);
          String key=str(mapping.at("/include/0"),"field"),ref=str(mapping.at("/include/1"),"field");
          int size=Math.abs(together);
          for(int i=0;i<data.size();i++)((ObjectNode)data.get(i)).put(key,"M"+i+(doubtful>0 && i%doubtful==7?" persona@ente.example":"")).put(ref,"M"+(i%size==0?i==0?1:0:i/size*size));
          if(together>0){
            for(var hop:List.of(mapping.at("/nodes/0/path/0"),plan.at("/nodes/0/path/0")))
              ((ObjectNode)hop).put("classIri","urn:linked").remove("recordGroup");
            ((ObjectNode)mapping.at("/projections/1")).put("classIri","urn:linked");
          }
        });
    csv.commonRaw=runtime.lake.store("{\"kept\":\"restricted\"}".getBytes(),TENANT,SOURCE,"row","RAW","application/json","AUDIT",
        "RESTRICTED",OffsetDateTime.now().plusDays(365),"benchmark");
    base.installOwner(csv,base.configureOwner());
    var lot=BulkLot.csv(csv);
    if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
    var api=new LotGroupApi(runtime.authorization,new LotGroupIntake(db,tx,runtime.intake,runtime.contract,runtime.nativeIntake,
        lakes,BulkLot.originals(runtime),runtime.validator),16);
    runtime.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var groups=lot.groups(1_000);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups){
      // A proof of the run lasts some seconds: the sender repeats the group that met its end.
      try{assertThat(lot.send(api,group).status()).isEqualTo(200);}
      catch(PublicationAccessFailure expired){assertThat(lot.send(api,group).status()).isEqualTo(200);}
    }
    new LotClosure(db,tx).run();
    for(String table:List.of("lot_row","lot_delivery"))db.sql("analyze ouf_udp."+table).update();
    csv.deliveries.clear();
    groups.clear();
    lot.messages.clear();
    var claim=runtime.worker.claim();
    var prepared=runtime.worker.prepare(claim);
    tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
    for(String table:List.of("lot_object","lot_edge"))db.sql("analyze ouf_udp."+table).update();
    return new Published(csv,runtime);
  }

  private void measure(int linked,int together) throws Exception {
    var published=published(linked,together,0);
    var runtime=published.runtime();
    var statements=new TreeMap<String,long[]>();
    var last=new AtomicReference<String>();
    var since=new AtomicLong();
    var lots=LotHeadPostgresTest.serving(BulkLot.tapped(db,sql->{
      ended(statements,last,since);
      last.set(sql.strip().replaceAll("\\s+"," "));
    }));
    lots.linksChoice=true;
    lots.csvMaxRows=1_000_000;
    var state=new OpenDataState(lots,OpenDataFixture.config(Map.of("tenant",TENANT)));
    var rows=new OpenDataRows(tx,state,runtime.contract,lakes,runtime.nativeIntake);
    var rule=published.rule();
    String partition=db.sql("select partition_id from ouf_udp.lot_candidate").query(String.class).single();
    var memory=java.lang.management.ManagementFactory.getMemoryMXBean();
    var peak=new AtomicLong();
    System.gc();
    long before=memory.getHeapMemoryUsage().getUsed();
    long start=System.nanoTime();
    var sink=OutputStream.nullOutputStream();
    var report=rows.snapshot.execute(status->{
      var source=OpenDataSource.current(lots,partition,TENANT);
      var files=new OpenDataFiles(state.config,state.rule(rule),rows.table(source));
      var read=rows.rows(source,files.selection).iterator();
      var n=new AtomicInteger();
      Iterable<OpenDataTable.Row> counted=()->new Iterator<>(){
        @Override public boolean hasNext(){return read.hasNext();}
        @Override public OpenDataTable.Row next(){
          // What is still alive in the middle of a page, a few times in all.
          if(n.incrementAndGet()%(ROWS/5)==ROWS/10){
            System.gc();
            peak.accumulateAndGet(memory.getHeapMemoryUsage().getUsed()-before,Math::max);
          }
          return read.next();
        }
      };
      try{return files.write(counted,source.generation().represented(),source.generation().heldRows(),
          Map.of(OpenDataFiles.Format.csv,sink,OpenDataFiles.Format.ttl,sink,OpenDataFiles.Format.jsonld,sink));}
      catch(java.io.IOException failure){throw new java.io.UncheckedIOException(failure);}
    });
    long ms=(System.nanoTime()-start)/1_000_000;
    ended(statements,last,since);
    assertThat(report.rows()).isEqualTo(ROWS);
    System.out.printf("OPENDATA rows=%d linked=%d together=%d ms=%d live MB=%d files=%s%n",ROWS,linked,together,ms,peak.get()>>20,report.files());
    statements.entrySet().stream().sorted(Comparator.comparingLong(e->-e.getValue()[1])).limit(5).forEach(e->
        System.out.printf("OPENDATA   times=%d ms=%d %s%n",e.getValue()[0],e.getValue()[1]/1_000_000,e.getKey().substring(0,Math.min(140,e.getKey().length()))));
  }
  /** The pages that a person opens on a draft: the rows of the file, the few to decide and the few left out. */
  @Test void thePagesOfADraft() throws Exception {
    int every=ROWS/20;
    var published=published(1,-50,every);
    var lots=LotHeadPostgresTest.serving(db);
    lots.linksChoice=true;
    lots.csvMaxRows=1_000_000;
    var state=new OpenDataState(lots,OpenDataFixture.config(Map.of("tenant",TENANT,"min-interval","0s")));
    var rows=new OpenDataRows(tx,state,published.runtime().contract,lakes,published.runtime().nativeIntake);
    var stored=new java.util.concurrent.ConcurrentHashMap<String,byte[]>();
    var lake=org.mockito.Mockito.mock(LakeObjectStoragePort.class);
    org.mockito.Mockito.doAnswer(call->stored.put(call.getArgument(0),call.<java.io.InputStream>getArgument(1).readAllBytes()))
        .when(lake).putOriginal(anyString(),any(),anyLong(),anyString(),anyString());
    when(lake.open(anyString(),nullable(LakeObjectStoragePort.Range.class)))
        .thenAnswer(call->new java.io.ByteArrayInputStream(stored.get(call.<String>getArgument(0))));
    @SuppressWarnings("unchecked") org.springframework.beans.factory.ObjectProvider<LakeObjectStoragePort> store=
        org.mockito.Mockito.mock(org.springframework.beans.factory.ObjectProvider.class);
    when(store.getObject()).thenReturn(lake);
    var worker=new OpenDataWorker(rows,tx,store);
    String partition=db.sql("select partition_id from ouf_udp.lot_candidate").query(String.class).single();
    db.sql("insert into ouf_udp.open_data(partition_id,tenant_id) values(:p,:t)").param("p",partition).param("t",TENANT).update();
    db.sql("insert into ouf_udp.open_data_name(tenant_id,name,partition_id) values(:t,'items',:p)").param("p",partition).param("t",TENANT).update();
    var rule=published.rule();
    // Some rows left out one by one, taken anywhere.
    for(var id:db.sql("""
        select urban_object_id from ouf_udp.open_data_root where type_code=:type order by md5(urban_object_id::text) limit 20
        """).param("type",published.csv().type).query(UUID.class).list())
      rule.withArray("rows").addObject().put("id",id.toString()).put("valueHash","sha256:"+"0".repeat(64)).put("publish",false);
    var auth=new ServingAuthorizationContext("HUMAN","reader",TENANT,
        Set.of("urban.object.search","urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","r");
    for(int round=0;round<2;round++){
      tx.executeWithoutResult(status->OpenDataState.cancel(db,partition,true));
      state.enqueue(partition,1,rule,"sha256:"+"0".repeat(64));
      long start=System.nanoTime();
      worker.execute(worker.claim());
      System.out.printf("PREVIEW draft ms=%d%n",(System.nanoTime()-start)/1_000_000);
      String hash=db.sql("select draft_hash from ouf_udp.open_data_edition where state='READY'").query(String.class).single();
      for(var part:OpenDataSelection.Part.values()){
        var selector=JSON.createObjectNode().put("sourceId",SOURCE).put("canonicalType",published.csv().type)
            .put("publicationRef",published.csv().ref).put("practiceRef",published.csv().practice).put("part",part.name())
            .put("contract",OpenDataState.CONTRACT).put("draftHash",hash);
        com.fasterxml.jackson.databind.JsonNode cursor=JSON.nullNode();
        for(int n=1;n<4;n++){
          var from=cursor;
          start=System.nanoTime();
          var preview=new OpenDataPreview(rows);
          var page=rows.snapshot.execute(status->preview.page(selector,from,part,auth));
          // As in the answer to the person, the draft is checked again at the end.
          long check=System.nanoTime();
          preview.current(selector,auth);
          long end=System.nanoTime();
          System.out.printf("PREVIEW rows=%d part=%s page=%d items=%d ms=%d last check ms=%d%n",ROWS,part,n,
              page.get("items").size(),(end-start)/1_000_000,(end-check)/1_000_000);
          cursor=page.get("nextCursor");
          if(cursor.isNull())break;
        }
      }
    }
  }
  // Each statement up to the following one, with the work done on its answer.
  private static void ended(Map<String,long[]> statements,AtomicReference<String> last,AtomicLong since){
    long now=System.nanoTime(),begun=since.getAndSet(now);
    if(last.get()==null)return;
    var sum=statements.computeIfAbsent(last.get(),k->new long[2]);
    sum[0]++;
    sum[1]+=now-begun;
  }
}
