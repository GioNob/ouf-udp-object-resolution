package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.sql.SQLTransientConnectionException;
import java.time.OffsetDateTime;
import java.util.*;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.support.TransactionTemplate;

class LotDatabaseRecoveryTest {
  private final JdbcClient db=mock(JdbcClient.class);
  private final JdbcClient.StatementSpec sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);

  private static CannotCreateTransactionException outage(){
    return new CannotCreateTransactionException("tx",new SQLTransientConnectionException("connect","08001"));
  }

  private void verifySecondAttempt(OffsetDateTime start){
    var due=ArgumentCaptor.forClass(OffsetDateTime.class);
    verify(sql).param(eq("due"),due.capture());
    assertThat(due.getValue()).isBetween(start.plusSeconds(15),OffsetDateTime.now().plusSeconds(18));
  }

  @Test void promotionPausesOnWrappedConnectionFailureDuringPreparation(){
    when(db.sql(anyString())).thenReturn(sql);
    var worker=spy(new LotPromotion(db,null,null,null,null,null));
    var scope=new LotIntake.Scope("tenant","source","partition","candidate","bundle");
    var claim=new LotPromotion.Claim(scope,7,2,LotContractTest.vector("esempi/bundle-liste"),null,true);
    doReturn(claim).when(worker).claim();
    doThrow(outage()).when(worker).prepare(claim);
    var start=OffsetDateTime.now();
    worker.tick();
    verify(db).sql(contains("retry_after=:due"));
    verify(sql).param("id","candidate");
    verify(sql).param("f",7L);
    verifySecondAttempt(start);
    verify(sql).update();
  }

  @Test void installPausesWhenOpeningItsTransactionFails() throws Exception {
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
    when(results.listOfRows()).thenReturn(List.of(row));
    var source=mock(DataSource.class);
    when(source.getConnection()).thenThrow(new SQLTransientConnectionException("connect","08001"));
    var tx=new TransactionTemplate(new DataSourceTransactionManager(source));
    var gate=new LotCompatibility(null,null,runtime.owner,db,tx);
    var start=OffsetDateTime.now();
    gate.installNext();
    verify(source).getConnection();
    verify(sql).param("retry",true);
    verify(sql).param("ref",ref);
    verify(sql).param("attempt",2);
    verifySecondAttempt(start);
    verify(sql,times(2)).update();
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

  @Test void databaseAdviceCoversCheckInstallReceiptsAndRaw() throws Exception {
    var auth=mock(RuntimeIntakeAuthorization.class);
    doThrow(outage()).when(auth).admitMapping(any());
    doThrow(outage()).when(auth).admitOwner(any(),anyString(),anyString());
    doThrow(outage()).when(auth).admitIngestion(any(),anyString());
    when(auth.ownerBound(any())).thenThrow(outage());
    var gate=new LotCompatibility(auth,null,null,db,null);
    gate.head=mock(LotHead.class);
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(
        gate,new LotControl(auth,null,db,null),
        new LotApi(auth,null,null),new RuntimeLakeApi(auth,null,1,"AUDIT","OPEN"))
        .setControllerAdvice(new CsvOwnerFailures()).build();
    for(String path:List.of(LotCompatibility.PATH,LotCompatibility.PATH+"/installed/ONBOARDING",
        "/api/internal/v1/udp/lot-control/ONBOARDING/install",LotApi.HANDOFFS,LotApi.OUTCOMES,
        "/api/internal/v1/lake/objects")){
      var request=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(path)
          .contentType("application/json").content("{\"runId\":\""+UUID.randomUUID()+"\",\"zone\":\"RAW\"}");
      if(path.endsWith("/objects"))request.header(RuntimeLakeApi.RECEIPT_HEADER,RuntimeLakeApi.RAW_RECEIPT);
      var response=mvc.perform(request).andReturn().getResponse();
      assertThat(response.getStatus()).as(path).isEqualTo(503);
      assertThat(response.getHeader("Retry-After")).isEqualTo("5");
      assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
      assertThat(response.getContentAsByteArray()).isEmpty();
    }
  }

  @Test void permanentDatabaseFailuresAreNotConvertedToServiceOutages(){
    for(String state:List.of("23505","28P01","42P01")){
      var error=new CannotCreateTransactionException("tx",new SQLTransientConnectionException("fixture",state));
      assertThatThrownBy(()->CsvOwnerFailures.database(error)).isSameAs(error);
      assertThatThrownBy(()->LotHeadApi.response(()->{throw error;})).isSameAs(error);
    }
  }
}
