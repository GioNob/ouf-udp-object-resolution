package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.sql.SQLTransientConnectionException;
import java.time.OffsetDateTime;
import java.util.*;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.transaction.support.TransactionTemplate;

class LotDatabaseRecoveryTest {
  private final JdbcClient db=mock(JdbcClient.class);
  private final JdbcClient.StatementSpec sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);

  private static CannotCreateTransactionException outage(){
    return new CannotCreateTransactionException("tx",new SQLTransientConnectionException("connect","08001",new java.net.ConnectException()));
  }

  enum Worker {
    LotPromotion, LotCompatibility;

    Runnable start(DataSource source,java.util.concurrent.atomic.AtomicLong nanos){
      var jdbc=JdbcClient.create(source);
      return switch(this){
        case LotPromotion -> {
          var worker=new LotPromotion(jdbc,null,null,null,null,null);
          worker.worker.nanos=nanos::get;
          yield worker::tick;
        }
        case LotCompatibility -> {
          var worker=new LotCompatibility(null,mock(LotContract.class),null,jdbc,null);
          worker.worker.nanos=nanos::get;
          yield worker::installNext;
        }
      };
    }
  }

  private static void seconds(java.util.concurrent.atomic.AtomicLong nanos,long seconds){
    nanos.addAndGet(java.util.concurrent.TimeUnit.SECONDS.toNanos(seconds));
  }

  static java.util.stream.Stream<Arguments> acquisitionFailures(){
    return Arrays.stream(Worker.values()).flatMap(worker->java.util.stream.Stream.of(
        new SQLTransientConnectionException(),
        new PSQLException("Invalid sslmode value: fixture-only",PSQLState.CONNECTION_UNABLE_TO_CONNECT),
        new java.sql.SQLException("fixture-only","28P01")).map(failure->Arguments.of(worker,failure)));
  }

  @ParameterizedTest @MethodSource("acquisitionFailures") @ExtendWith(OutputCaptureExtension.class)
  void acquisitionRetriesForeverWithGrowingWait(Worker worker,java.sql.SQLException failure,CapturedOutput output) throws Exception {
    var source=mock(DataSource.class);
    when(source.getConnection()).thenThrow(failure);
    var nanos=new java.util.concurrent.atomic.AtomicLong(Long.MAX_VALUE-5); // nanoTime may overflow
    var cycle=worker.start(source,nanos);
    cycle.run();
    cycle.run();
    verify(source).getConnection();
    // 1, 2, 4, 8, 16, 32 and then 60 seconds, plus at most 20 percent.
    int calls=1;
    for(long wait:List.of(1L,2L,4L,8L,16L,32L,60L,60L)){
      seconds(nanos,wait-1);
      cycle.run();
      verify(source,times(calls)).getConnection();
      seconds(nanos,1+wait/5+1);
      cycle.run();
      verify(source,times(++calls)).getConnection();
    }
    for(int i=0;i<2000;i++){ // more than one day
      seconds(nanos,73);
      cycle.run();
    }
    verify(source,times(calls+2000)).getConnection();
    assertThat(output.getAll()).contains("UDP_LOT_WORKER_RETRY",worker.name()).doesNotContain("fixture-only");
    assertThat(output.getAll().lines().filter(line->line.contains("UDP_LOT_WORKER_RETRY")).count()).isLessThan(40);
  }

  @Test void oneSuccessfulCycleResetsTheWait(){
    var nanos=new java.util.concurrent.atomic.AtomicLong();
    var cycle=new LotWorkerCycle(LotPromotion.class);
    cycle.nanos=nanos::get;
    var runs=new java.util.concurrent.atomic.AtomicInteger();
    Runnable failing=()->{runs.incrementAndGet();throw outage();};
    for(int i=0;i<5;i++){cycle.run(failing);seconds(nanos,80);}
    cycle.run(runs::incrementAndGet);
    cycle.run(runs::incrementAndGet);
    assertThat(runs).hasValue(7);
    cycle.run(failing);
    seconds(nanos,2);
    cycle.run(runs::incrementAndGet);
    assertThat(runs).hasValue(9);
  }

  static java.util.stream.Stream<Arguments> outcomeFailures(){
    return java.util.stream.Stream.of(
        Arguments.of(outage()),
        Arguments.of(new TransactionTimedOutException("timeout",new java.sql.SQLException("denied","42501"))));
  }

  @ParameterizedTest @MethodSource("outcomeFailures")
  void promotionSurvivesAFailedHold(RuntimeException failure){
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.update()).thenThrow(failure);
    var worker=spy(new LotPromotion(db,null,null,null,null,null));
    var scope=new LotIntake.Scope("tenant","source","partition","candidate","bundle");
    var claim=new LotPromotion.Claim(scope,7,2,null,null,true,false);
    doReturn(claim).doReturn(null).when(worker).claim();
    doThrow(new IllegalArgumentException()).when(worker).prepare(claim);
    var nanos=new java.util.concurrent.atomic.AtomicLong();
    worker.worker.nanos=nanos::get;
    worker.tick();
    seconds(nanos,2);
    worker.tick();
    verify(db).sql(contains("state='HELD',reason=:r"));
    verify(sql).update();
    verify(worker,times(2)).claim();
  }

  private JdbcClient.ResultQuerySpec installationQueries(){
    when(db.sql(anyString())).thenReturn(sql);
    JdbcClient.MappedQuerySpec<String> held=mock();
    when(sql.query(String.class)).thenReturn(held);
    when(held.list()).thenReturn(List.of());
    var results=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(results);
    return results;
  }

  @ParameterizedTest @MethodSource("outcomeFailures")
  void installationSurvivesAFailedOutcome(RuntimeException failure){
    var results=installationQueries();
    Map<String,Object> invalid=Map.of("attempts",1,"attestation_ref",UUID.randomUUID(),
        "mapping","{}","expected_hash","expected","candidate_hash","changed");
    when(results.listOfRows()).thenReturn(List.of(invalid)).thenReturn(List.of());
    when(sql.update()).thenReturn(0,0).thenThrow(failure).thenReturn(0);
    var worker=new LotCompatibility(null,mock(LotContract.class),null,db,null);
    var nanos=new java.util.concurrent.atomic.AtomicLong();
    worker.worker.nanos=nanos::get;
    worker.installNext();
    seconds(nanos,2);
    worker.installNext();
    verify(sql).param("retry",false);
    verify(sql,times(5)).update();
    verify(results,times(2)).listOfRows();
  }

  // proven outage (HTTP 503 to callers), temporary for our own workers
  static java.util.stream.Stream<Arguments> failures(){
    return java.util.stream.Stream.of(
        Arguments.of(outage(),true,true),
        Arguments.of(new TransactionTimedOutException("timeout"),true,true),
        Arguments.of(new IllegalStateException(new TransactionTimedOutException("timeout")),true,true),
        Arguments.of(new org.springframework.dao.DataAccessResourceFailureException("read",
            new PSQLException("read",PSQLState.CONNECTION_FAILURE,new java.io.EOFException())),true,true),
        Arguments.of(new CannotCreateTransactionException("tx",new SQLTransientConnectionException("unknown","08001")),false,true),
        Arguments.of(new CannotCreateTransactionException("tx",new PSQLException("configuration",PSQLState.CONNECTION_FAILURE)),false,true),
        Arguments.of(new TransactionTimedOutException("timeout",new java.sql.SQLException("integrity","23505")),false,false),
        Arguments.of(new CannotCreateTransactionException("tx",new SecurityException("configuration")),false,true),
        Arguments.of(new CannotCreateTransactionException("tx",new IllegalArgumentException("configuration")),false,true),
        Arguments.of(new RuntimeException(new java.sql.SQLException("auth","28P01")),false,true));
  }

  private void verifySecondAttempt(OffsetDateTime start){
    var due=ArgumentCaptor.forClass(OffsetDateTime.class);
    verify(sql).param(eq("due"),due.capture());
    assertThat(due.getValue()).isBetween(start.plusSeconds(15),OffsetDateTime.now().plusSeconds(18));
  }

  @ParameterizedTest @MethodSource("failures")
  void referenceInstallationOnlyStopsOnRejectedData(RuntimeException failure,boolean outage,boolean retry){
    when(db.sql(anyString())).thenReturn(sql);
    var install=new LotReferenceInstallation(db,null);
    var start=OffsetDateTime.now();
    install.failed(new LotReferenceInstallation.Work("tenant","rule",7,1,null,null),failure);
    verify(db).sql(contains("fence=:f"));
    verify(sql).param("tenant","tenant");
    verify(sql).param("rule","rule");
    verify(sql).param("f",7L);
    verify(sql).param("held",!retry);
    verify(sql).param("reason",retry?"UDP_DATABASE_UNAVAILABLE":"UDP_LOT_DATA_REJECTED");
    verifySecondAttempt(start);
    verify(sql).update();
  }

  @ParameterizedTest @MethodSource("failures")
  void promotionOnlyStopsOnRejectedData(RuntimeException failure,boolean outage,boolean retry){
    when(db.sql(anyString())).thenReturn(sql);
    var worker=spy(new LotPromotion(db,null,null,null,null,null));
    var scope=new LotIntake.Scope("tenant","source","partition","candidate","bundle");
    var claim=new LotPromotion.Claim(scope,7,2,LotContractTest.vector("esempi/bundle-liste"),null,true,false);
    doReturn(claim).doReturn(null).when(worker).claim();
    doThrow(failure).when(worker).prepare(claim);
    var start=OffsetDateTime.now();
    worker.tick();
    if(retry){
      verify(db).sql(contains("retry_after=case when deadline<=now() then greatest(:due,now()+interval '15 minutes') else :due end"));
      verifySecondAttempt(start);
    }else{
      verify(db).sql(contains("state='HELD',reason=:r"));
      verify(sql).param("r","UDP_LOT_DATA_REJECTED");
      verify(sql,never()).param(eq("due"),any());
    }
    verify(sql).param("id","candidate");
    verify(sql).param("f",7L);
    verify(sql).update();
    worker.tick();
    verify(worker,times(2)).claim();
  }

  @ParameterizedTest @MethodSource("failures")
  void installOnlyStopsOnRejectedData(RuntimeException failure,boolean outage,boolean retry) throws Exception {
    var runtime=new LotRuntimeTest();
    runtime.owner=mock(PublishedRuntimeConfiguration.class);
    var csv=new CsvLotFixture(runtime,"partition");
    var mapping=csv.mapping;
    var ref=UUID.randomUUID();
    var digest=hash(csv.candidate);
    var udp=JSON.createObjectNode().put("consumer","UDP").put("attestationRef",ref.toString())
        .put("compatible",true).put("expiresAt",OffsetDateTime.now().plusHours(1).toString());
    for(String key:List.of("configurationHash","configRevision","bundleHash"))udp.set(key,mapping.get(key));
    var ingestion=udp.deepCopy().put("consumer","INGESTION_RUNTIME").put("attestationRef","ingestion:"+digest.substring(7));
    Map<String,Object> row=Map.of("attempts",2,"attestation_ref",ref,"mapping",mapping.toString(),
        "attestations",JSON.createArrayNode().add(udp).add(ingestion).toString(),"candidate_hash",digest,
        "expected_hash",digest,"bundle_hash",str(mapping,"bundleHash"),"publication_hash",hash(csv.candidate.get("publication")));
    var results=installationQueries();
    when(results.listOfRows()).thenReturn(List.of(row)).thenReturn(List.of());
    TransactionTemplate tx;
    var source=mock(DataSource.class);
    if(failure instanceof CannotCreateTransactionException){
      when(source.getConnection()).thenThrow(failure.getCause());
      tx=new TransactionTemplate(new DataSourceTransactionManager(source));
    }else{
      tx=mock(TransactionTemplate.class);
      doThrow(failure).when(tx).executeWithoutResult(any());
    }
    var gate=new LotCompatibility(null,mock(LotContract.class),runtime.owner,db,tx);
    var start=OffsetDateTime.now();
    gate.installNext();
    if(failure instanceof CannotCreateTransactionException)verify(source).getConnection();
    else verify(tx).executeWithoutResult(any());
    verify(sql).param("retry",retry);
    verify(sql).param("ref",ref);
    verify(sql).param("attempt",2);
    if(retry)verifySecondAttempt(start);
    else verify(sql).param("reason","UDP_LOT_DATA_REJECTED");
    verify(sql,times(3)).update();
    gate.installNext();
    verify(results,times(2)).listOfRows();
  }

  @Test void quarantineRequiresOnboardingAndRetriesAnUnavailableRead() throws Exception {
    var auth=mock(RuntimeIntakeAuthorization.class);
    var head=mock(LotHead.class);
    var api=new LotHeadApi(auth,head);
    var query=JSON.createObjectNode().put("partitionKey","partition");
    var scope=LotContractTest.vector("esempi/bundle-liste").get("scope");
    query.set("scope",scope);
    String cap="ouf.udp.lot.onboarding.quarantine.read";
    when(auth.ownerBound(any())).thenReturn(true);
    when(auth.require(any(),eq(cap),eq(str(scope,"sourceId")),isNull()))
        .thenReturn("another",str(scope,"tenant"));
    when(head.quarantine(query)).thenThrow(outage()).thenReturn(JSON.createObjectNode());
    for(int status:List.of(403,503,200)){
      var request=new MockHttpServletRequest();
      request.setContent(JSON.writeValueAsBytes(query));
      var result=api.quarantine(request);
      verify(auth).admitPeriodic(request,"ONBOARDING",cap);
      assertThat(result.getStatusCode().value()).isEqualTo(status);
      assertThat(result.getHeaders().getCacheControl()).isEqualTo("no-store");
      if(status==503)assertThat(result.getHeaders().getFirst("Retry-After")).isEqualTo("5");
      if(status==200)verify(auth,times(2)).require(request,cap,str(scope,"sourceId"),null);
    }
    verify(head,times(2)).requireOwner(scope);
    verify(head,times(2)).quarantine(query);
  }

  @Test void headReturnsUnavailableWithDelayOnWrappedConnectionFailure() throws Exception {
    var auth=mock(RuntimeIntakeAuthorization.class);
    var head=mock(LotHead.class);
    var query=JSON.createObjectNode().put("partitionKey","partition");
    query.set("scope",LotContractTest.vector("esempi/bundle-liste").get("scope"));
    var request=new MockHttpServletRequest();
    request.setContent(JSON.writeValueAsBytes(query));
    when(auth.require(eq(request),anyString(),anyString(),isNull())).thenReturn(str(query.get("scope"),"tenant"));
    when(head.readHead(any())).thenThrow(outage());
    var response=new LotHeadApi(auth,head).read("INGESTION",request);
    assertThat(response.getStatusCode().value()).isEqualTo(503);
    assertThat(response.getHeaders().getFirst("Retry-After")).isEqualTo("5");
    assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
    assertThat(response.getBody()).isNull();
  }

  @ParameterizedTest @MethodSource("failures")
  void springSelectsDatabaseHandlerAcrossOwnerRoutes(RuntimeException failure,boolean retry,boolean ignored) throws Exception {
    var auth=mock(RuntimeIntakeAuthorization.class);
    doThrow(failure).when(auth).admitMapping(any());
    doThrow(failure).when(auth).admitOwner(any(),anyString(),anyString());
    doThrow(failure).when(auth).admitIngestion(any(),anyString());
    doThrow(failure).when(auth).admitPeriodic(any(),anyString(),anyString());
    when(auth.ownerBound(any())).thenThrow(failure);
    var gate=new LotCompatibility(auth,mock(LotContract.class),null,db,null);
    gate.head=mock(LotHead.class);
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(
        gate,new LotControl(auth,null,db,null),new LotHeadApi(auth,gate.head),
        new LotApi(auth,null,null),new RuntimeLakeApi(auth,null,1,"AUDIT","OPEN"))
        .setControllerAdvice(new OwnerAuthorizationErrors(),new CsvOwnerFailures()).build();
    for(String path:List.of(LotCompatibility.PATH,LotCompatibility.PATH+"/installed/ONBOARDING",
        "/api/internal/v1/udp/lot-control/ONBOARDING/install",LotApi.HANDOFFS,LotApi.OUTCOMES,
        "/api/internal/v1/udp/lot-head/INGESTION","/api/internal/v1/lake/objects")){
      var request=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(path)
          .contentType("application/json").content("{\"runId\":\""+UUID.randomUUID()+"\",\"zone\":\"RAW\"}");
      if(path.endsWith("/objects"))request.header(RuntimeLakeApi.RECEIPT_HEADER,RuntimeLakeApi.RAW_RECEIPT);
      var response=mvc.perform(request).andReturn().getResponse();
      assertThat(response.getStatus()).as(path).isEqualTo(retry?503:500);
      assertThat(response.getHeader("Retry-After")).isEqualTo(retry?"5":null);
      assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
      assertThat(response.getContentAsByteArray()).isEmpty();
    }
  }

  @Test void genuineDenialAndMalformedInputKeepTheirHandlers() throws Exception {
    var auth=mock(RuntimeIntakeAuthorization.class);
    doThrow(new SecurityException(),new IllegalArgumentException()).when(auth).admitIngestion(any(),anyString());
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(new LotApi(auth,null,null))
        .setControllerAdvice(new OwnerAuthorizationErrors(),new CsvOwnerFailures()).build();
    for(int status:List.of(403,422)){
      var request=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(LotApi.HANDOFFS)
          .contentType("application/json").content("{}");
      assertThat(mvc.perform(request).andReturn().getResponse().getStatus()).isEqualTo(status);
    }
  }

  @Test void permanentDatabaseFailuresAreNotConvertedToServiceOutages(){
    for(String state:List.of("23505","28P01","42P01")){
      var error=new CannotCreateTransactionException("tx",new SQLTransientConnectionException("fixture",state));
      assertThat(CsvOwnerFailures.database(error).getStatusCode().value()).isEqualTo(500);
      assertThat(LotHeadApi.response(()->{throw error;}).getStatusCode().value()).isEqualTo(500);
    }
  }
}
