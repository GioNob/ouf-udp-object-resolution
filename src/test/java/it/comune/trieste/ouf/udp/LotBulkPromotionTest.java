package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import java.util.*;
import java.util.stream.*;
import org.junit.jupiter.api.*;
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

  private Map<String,List<String>> visible(String id,CsvLotFixture csv){return LotVisible.of(db,id,csv==null?null:csv.search);}

  private static void same(Map<String,List<String>> bulk,Map<String,List<String>> single){
    assertThat(bulk.keySet()).isEqualTo(single.keySet());
    single.forEach((view,rows)->assertThat(bulk.get(view)).as(view).isEqualTo(rows));
  }

  // --- Same rows, same result ---

  private void compare(CsvLotFixture csv,int group) throws Exception {
    csv.prepare(1,null);
    assertThat(runtime.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash"))).ref()).isNotNull();
    // The first round only proves the manifest.
    csv.deliveries.forEach(csv::accept);
    csv.deliveries.forEach(d->assertThat(csv.accept(d).ref()).isNotNull());
    String id=LotIntake.Scope.of(csv.outcome.get("lot")).id();
    promoted(id);
    var single=visible(id,csv);
    LotVisible.forget(db,tx);
    var lot=BulkLot.csv(csv);
    receive(lot,group);
    promoted(lot.id());
    assertThat(lot.id()).isEqualTo(id);
    same(visible(id,csv),single);
    assertThat(single.get("objects")).hasSizeGreaterThanOrEqualTo(csv.rows.size());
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
