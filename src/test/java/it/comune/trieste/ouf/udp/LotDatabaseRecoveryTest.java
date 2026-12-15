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

    Runnable start(DataSource source){
      var jdbc=JdbcClient.create(source);
      return switch(this){
        case LotPromotion -> new LotPromotion(jdbc,null,null,null,null,null)::tick;
        case LotCompatibility -> new LotCompatibility(null,null,null,jdbc,null)::installNext;
      };
    }
  }

  @ParameterizedTest @EnumSource @ExtendWith(OutputCaptureExtension.class)
  void permanentAcquisitionStopsUntilRestart(Worker worker,CapturedOutput output) throws Exception {
    var source=mock(DataSource.class);
    when(source.getConnection()).thenThrow(new PSQLException("Invalid sslmode value: fixture-only",
        PSQLState.CONNECTION_UNABLE_TO_CONNECT));
    var cycle=worker.start(source);
    var first=catchThrowable(cycle::run);
    var second=catchThrowable(cycle::run);
    verify(source).getConnection();
    assertThat(first).isNull();
    assertThat(second).isNull();
    assertThat(output.getAll()).containsOnlyOnce("UDP_LOT_DATABASE_BLOCKED").contains(worker.name())
        .doesNotContain("fixture-only");
    var restarted=worker.start(source);
    restarted.run();
    restarted.run();
    verify(source,times(2)).getConnection();
  }

  @ParameterizedTest @EnumSource
  void temporaryAcquisitionAllowsNextCycle(Worker worker) throws Exception {
    var source=mock(DataSource.class);
    when(source.getConnection()).thenThrow(new SQLTransientConnectionException());
    var cycle=worker.start(source);
    cycle.run();
    cycle.run();
    verify(source,times(2)).getConnection();
  }

  static java.util.stream.Stream<Arguments> outcomeFailures(){
    return java.util.stream.Stream.of(
        Arguments.of(outage(),2),
        Arguments.of(new TransactionTimedOutException("timeout",new java.sql.SQLException("denied","42501")),1));
  }

  @ParameterizedTest @MethodSource("outcomeFailures")
  void promotionClassifiesFailedHold(RuntimeException failure,int cycles){
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.update()).thenThrow(failure);
    var worker=spy(new LotPromotion(db,null,null,null,null,null));
    var scope=new LotIntake.Scope("tenant","source","partition","candidate","bundle");
    var claim=new LotPromotion.Claim(scope,7,2,null,null,true);
    doReturn(claim).doReturn(null).when(worker).claim();
    doThrow(new IllegalArgumentException()).when(worker).prepare(claim);
    worker.tick();
    worker.tick();
    verify(db).sql(contains("state='HELD',reason=:r"));
    verify(sql).update();
    verify(worker,times(cycles)).claim();
  }

  @ParameterizedTest @MethodSource("outcomeFailures")
  void installationClassifiesFailedOutcome(RuntimeException failure,int cycles){
    when(db.sql(anyString())).thenReturn(sql);
    var results=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(results);
    Map<String,Object> invalid=Map.of("attempts",1,"attestation_ref",UUID.randomUUID(),
        "mapping","{}","expected_hash","expected","candidate_hash","changed");
    when(results.listOfRows()).thenReturn(List.of(invalid)).thenReturn(List.of());
    when(sql.update()).thenReturn(0).thenThrow(failure).thenReturn(0);
    var worker=new LotCompatibility(null,null,null,db,null);
    worker.installNext();
    worker.installNext();
    verify(sql).param("retry",false);
    verify(sql,times(cycles+1)).update();
    verify(results,times(cycles)).listOfRows();
  }

  static java.util.stream.Stream<Arguments> failures(){
    return java.util.stream.Stream.of(
        Arguments.of(outage(),true),
        Arguments.of(new TransactionTimedOutException("timeout"),true),
        Arguments.of(new IllegalStateException(new TransactionTimedOutException("timeout")),true),
        Arguments.of(new org.springframework.dao.DataAccessResourceFailureException("read",
            new PSQLException("read",PSQLState.CONNECTION_FAILURE,new java.io.EOFException())),true),
        Arguments.of(new CannotCreateTransactionException("tx",new SQLTransientConnectionException("unknown","08001")),false),
        Arguments.of(new CannotCreateTransactionException("tx",new PSQLException("configuration",PSQLState.CONNECTION_FAILURE)),false),
        Arguments.of(new TransactionTimedOutException("timeout",new java.sql.SQLException("integrity","23505")),false),
        Arguments.of(new CannotCreateTransactionException("tx",new SecurityException("configuration")),false),
        Arguments.of(new CannotCreateTransactionException("tx",new IllegalArgumentException("configuration")),false),
        Arguments.of(new RuntimeException(new java.sql.SQLException("auth","28P01")),false));
  }

  private void verifySecondAttempt(OffsetDateTime start){
    var due=ArgumentCaptor.forClass(OffsetDateTime.class);
    verify(sql).param(eq("due"),due.capture());
    assertThat(due.getValue()).isBetween(start.plusSeconds(15),OffsetDateTime.now().plusSeconds(18));
  }

  @ParameterizedTest @MethodSource("failures")
  void promotionOnlyPausesOnProvenOutage(RuntimeException failure,boolean retry){
    when(db.sql(anyString())).thenReturn(sql);
    var worker=spy(new LotPromotion(db,null,null,null,null,null));
    var scope=new LotIntake.Scope("tenant","source","partition","candidate","bundle");
    var claim=new LotPromotion.Claim(scope,7,2,LotContractTest.vector("esempi/bundle-liste"),null,true);
    doReturn(claim).doReturn(null).when(worker).claim();
    doThrow(failure).when(worker).prepare(claim);
    var start=OffsetDateTime.now();
    worker.tick();
    if(retry){
      verify(db).sql(contains("retry_after=:due"));
      verifySecondAttempt(start);
    }else{
      verify(db).sql(contains("state='HELD',reason=:r"));
      verify(sql).param("r","UDP_LOT_PROOF_FAILED");
      verify(sql,never()).param(eq("due"),any());
    }
    verify(sql).param("id","candidate");
    verify(sql).param("f",7L);
    verify(sql).update();
    worker.tick();
    verify(worker,times(retry?2:1)).claim();
  }

  @ParameterizedTest @MethodSource("failures")
  void installOnlyPausesOnProvenOutage(RuntimeException failure,boolean retry) throws Exception {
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
    when(db.sql(anyString())).thenReturn(sql);
    var results=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(results);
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
    var gate=new LotCompatibility(null,null,runtime.owner,db,tx);
    var start=OffsetDateTime.now();
    gate.installNext();
    if(failure instanceof CannotCreateTransactionException)verify(source).getConnection();
    else verify(tx).executeWithoutResult(any());
    verify(sql).param("retry",retry);
    verify(sql).param("ref",ref);
    verify(sql).param("attempt",2);
    if(retry)verifySecondAttempt(start);
    verify(sql,times(2)).update();
    gate.installNext();
    verify(results,times(retry?2:1)).listOfRows();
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
  void springSelectsDatabaseHandlerAcrossOwnerRoutes(RuntimeException failure,boolean retry) throws Exception {
    var auth=mock(RuntimeIntakeAuthorization.class);
    doThrow(failure).when(auth).admitMapping(any());
    doThrow(failure).when(auth).admitOwner(any(),anyString(),anyString());
    doThrow(failure).when(auth).admitIngestion(any(),anyString());
    doThrow(failure).when(auth).admitPeriodic(any(),anyString(),anyString());
    when(auth.ownerBound(any())).thenThrow(failure);
    var gate=new LotCompatibility(auth,null,null,db,null);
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
