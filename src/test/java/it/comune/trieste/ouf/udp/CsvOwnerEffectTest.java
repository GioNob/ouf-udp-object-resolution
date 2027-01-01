package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CsvOwnerClient.Operation.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

class CsvOwnerEffectTest {
  final String run=UUID.randomUUID().toString();
  final PublishedRuntimeConfiguration owner=mock(PublishedRuntimeConfiguration.class);
  final Clock clock=mock(Clock.class);
  final long now=1770000000000L;
  final CsvOwnerClient client=new CsvOwnerClient(owner,clock);
  final ObjectNode lot=JSON.createObjectNode().put("ingestionRunId",run).put("lotId",UUID.randomUUID().toString());
  final LakeObjectStoragePort storage=mock(LakeObjectStoragePort.class);
  final LakeCatalogRepository catalog=mock(LakeCatalogRepository.class);
  final byte[] bytes={1,2};
  final String digest=RuntimeLakeApi.hash(bytes);
  final LakeCatalogRepository.LakeObject staged=new LakeCatalogRepository.LakeObject(UUID.randomUUID(),
      "tenant","source","root","RAW",digest,"application/json",2,"saved",null,"STAGED","AUDIT","OPEN",
      OffsetDateTime.now().plusDays(1),false,0,false,0,null,null,0,1);
  CsvRunAuthority runs;
  CsvOwnerClient.Proof proof;
  LakeLifecycleService lake;
  JdbcClient.StatementSpec sql;

  @BeforeEach void setup() throws Exception {
    var ds=mock(javax.sql.DataSource.class);
    when(ds.getConnection()).thenReturn(mock(java.sql.Connection.class));
    var tx=new TransactionTemplate(new DataSourceTransactionManager(ds));
    var db=mock(JdbcClient.class);
    sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(mock(JdbcClient.ResultQuerySpec.class));
    var allowed=mock(JdbcClient.MappedQuerySpec.class);
    when(allowed.single()).thenReturn(true);
    when(sql.query(Boolean.class)).thenReturn(allowed);
    var head=mock(LotHead.class);
    var mapping=JSON.createObjectNode();
    lot.set("scope",mapping.putObject("scope").put("typeCode","root").put("tenant","tenant")
        .put("sourceId","source").put("bundleRef","ref"));
    var projections=mapping.putArray("projections");
    projections.addObject().put("typeCode","root").put("step",0);
    projections.addObject().put("typeCode","child").put("step",1);
    when(head.csvInstalled("tenant","source","ref",null,null)).thenReturn(mapping);
    when(clock.millis()).thenReturn(now);
    var pub=UUID.randomUUID().toString();
    when(owner.ownerRead(eq("lot-runs"),any())).thenAnswer(call->{
      var request=call.<ObjectNode>getArgument(1);
      if(!Set.of("RAW","PROMOTE").contains(request.path("operation").asText()))
        throw PublicationAccessFailure.status(403,null,Instant.now());
      return JSON.writeValueAsBytes(request.deepCopy().put("contract","ouf.lot-run.v1").put("mode","CSV")
          .put("state","ACTIVE").put("validUntil",clock.millis()+29000).put("publicationId",pub)
          .put("lotId",str(lot,"lotId")).put("grantHash",hash("grant")).put("bundleRef","ref"));
    });
    runs=new CsvRunAuthority(db,tx,head,client);
    proof=client.run("tenant","source",run,RAW);
    var provider=mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(storage);
    lake=new LakeLifecycleService(catalog,provider);
    when(catalog.get(staged.id())).thenReturn(staged);
  }

  @Test void keyPinsFullRequestAndRejectsDifferentMetadataBeforeRestaging(){
    var db=mock(JdbcClient.class);
    when(db.sql(anyString())).thenReturn(sql);
    var repo=spy(new LakeCatalogRepository(db,JSON));
    doReturn(staged).when(repo).get(staged.id());
    var first=new RuntimeLakeApi.Write(run,"source","root","one","RAW","AQI=",digest,"raw:test");
    var other=new RuntimeLakeApi.Write(run,"source","root","two","RAW","AQI=",digest,"raw:test");
    when(sql.query().listOfRows()).thenReturn(List.of(Map.of("request_hash",hash(first),"lake_object_id",staged.id())));
    java.util.function.Supplier<LakeCatalogRepository.LakeObject> forbidden=()->{throw new AssertionError("restaged");};
    assertThat(repo.ownerRaw(proof.key(),"raw:test",hash(first),forbidden)).isSameAs(staged);
    assertThatThrownBy(()->repo.ownerRaw(proof.key(),"raw:test",hash(other),forbidden))
        .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(409));
  }

  @Test void childUsesRootPinAndUnknownProjectionIsRejected(){
    assertThat(runs.raw(proof,"child",()->{},()->true)).isTrue();
    verify(sql,never()).param("type","child");
    verify(sql,atLeastOnce()).param("type","root");
    assertThatThrownBy(()->runs.raw(proof,"other",()->{},()->true)).isInstanceOf(ResponseStatusException.class);
  }

  @Test void denialDuringPreparationStopsDispatchEvenAfterFreshSuccess() throws Exception {
    var entered=new CountDownLatch(1);
    var resume=new CountDownLatch(1);
    var put=mock(LakeObjectStoragePort.RawPut.class);
    when(put.start()).thenThrow(new AssertionError("late dispatch"));
    when(storage.prepareRaw(eq("saved"),any(),any(),any())).thenAnswer(call->{
      entered.countDown();
      assertThat(resume.await(5,TimeUnit.SECONDS)).isTrue();
      return put;
    });
    try(var pool=Executors.newSingleThreadExecutor()){
      var pending=pool.submit(()->lake.finishRaw(staged,bytes,runs,proof,()->{}));
      try{
        assertThat(entered.await(5,TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(()->client.run("tenant","source",run,OUTCOME)).isInstanceOf(PublicationAccessFailure.class);
        assertThat(client.run("tenant","source",run,RAW)).isNotSameAs(proof);
      }finally{resume.countDown();}
      assertThatThrownBy(()->pending.get(5,TimeUnit.SECONDS)).hasCauseInstanceOf(ResponseStatusException.class);
      verify(put,never()).start();
    }
  }

  @Test void denialWhilePutIsPendingPreventsVerification() throws Exception {
    var started=new CountDownLatch(1);
    var response=new CompletableFuture<Void>();
    when(storage.prepareRaw(any(),any(),any(),any())).thenReturn(()->{
      started.countDown();
      return response;
    });
    try(var pool=Executors.newSingleThreadExecutor()){
      var pending=pool.submit(()->lake.finishRaw(staged,bytes,runs,proof,()->{}));
      try{
        assertThat(started.await(5,TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(()->client.run("tenant","source",run,HANDOFF)).isInstanceOf(PublicationAccessFailure.class);
      }finally{response.complete(null);}
      assertThatThrownBy(()->pending.get(5,TimeUnit.SECONDS)).hasCauseInstanceOf(ResponseStatusException.class);
      verify(storage,times(1)).head("saved");
      verify(catalog,never()).transition(any(),anyLong(),any(),any(),any(),any(),any(),any());
    }
  }

  @Test void denialDuringSqlRollsBackBeforeCommit(){
    assertThatThrownBy(()->runs.raw(proof,"root",()->{},()->{
      assertThatThrownBy(()->client.run("tenant","source",run,OUTCOME)).isInstanceOf(PublicationAccessFailure.class);
      return true;
    })).isInstanceOf(ResponseStatusException.class);
  }

  @Test void policyChangeDuringLastCatalogReadStopsPut(){
    var revoked=new java.util.concurrent.atomic.AtomicBoolean();
    var put=mock(LakeObjectStoragePort.RawPut.class);
    when(storage.prepareRaw(any(),any(),any(),any())).thenReturn(put);
    when(catalog.get(staged.id())).thenAnswer(call->{revoked.set(true);return staged;});
    Runnable authorize=()->{if(revoked.get())throw LotHead.denied();};
    assertThatThrownBy(()->lake.finishRaw(staged,bytes,runs,proof,authorize)).isInstanceOf(ResponseStatusException.class);
    verifyNoInteractions(put);
  }

  @Test void permanentPutDenialAndCorruptStorageNeverBecomeWaits(){
    var denied=PublicationAccessFailure.status(403,null,Instant.now());
    when(storage.prepareRaw(any(),any(),any(),any())).thenReturn(()->CompletableFuture.failedFuture(denied));
    assertThatThrownBy(()->lake.finishRaw(staged,bytes,runs,proof,()->{})).isSameAs(denied);
    when(storage.head("saved")).thenReturn(Optional.of(new LakeObjectStoragePort.StoredObject("saved",digest,2,true)));
    when(storage.read("saved")).thenReturn(new byte[]{1,3});
    assertThatThrownBy(()->lake.finishRaw(staged,bytes,runs,proof,()->{}))
        .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(422));
    verify(storage,times(1)).prepareRaw(any(),any(),any(),any());
  }

  private void waitForConfirmation(Throwable failure){
    assertThat(failure).isInstanceOfSatisfying(PublicationAccessFailure.class,f->{
      var response=new CsvOwnerFailures().failure(f);
      assertThat(response.getStatusCode().value()).isEqualTo(503);
      assertThat(response.getHeaders().getFirst("Retry-After")).isEqualTo("5");
    });
  }

  @Test void originalRenewsAnExpiredAnswerButNeverAcrossADenial(){
    assertThat(runs.renew(proof)).isSameAs(proof);
    when(clock.millis()).thenReturn(proof.until());
    var renewed=runs.renew(proof);
    assertThat(renewed).isNotSameAs(proof);
    assertThat(runs.original(renewed,()->{},()->true)).isTrue();
    verify(sql,atLeastOnce()).param("type","root");
    // A closed run is not refused here: the part may be known already.
    verify(sql,atLeastOnce()).param("raw",false);
    waitForConfirmation(catchThrowable(()->runs.original(proof,()->{},()->true)));
    assertThatThrownBy(()->runs.original(renewed,()->{},()->{
      assertThatThrownBy(()->client.run("tenant","source",run,OUTCOME)).isInstanceOf(PublicationAccessFailure.class);
      return true;
    })).isInstanceOf(ResponseStatusException.class);
    assertThatThrownBy(()->runs.renew(renewed)).isInstanceOfSatisfying(ResponseStatusException.class,
        e->assertThat(e.getStatusCode().value()).isEqualTo(403));
  }

  @Test void expiryAtCommitRollsBackAndCanBeRenewed(){
    waitForConfirmation(catchThrowable(()->runs.raw(proof,"root",()->{},()->{
      when(clock.millis()).thenReturn(proof.until());
      return true;
    })));
    var renewed=client.run("tenant","source",run,RAW);
    assertThat(runs.raw(renewed,"root",()->{},()->true)).isTrue();
    waitForConfirmation(catchThrowable(()->client.dispatch(proof,()->{},()->{throw new AssertionError();})));
  }

  @Test void promotionRenewsAcrossFullCacheCleanupButNeverAcrossDenial(){
    var original=runs.promotion(lot,null);
    assertThat(client.state(original)).isEqualTo(CsvOwnerClient.State.CURRENT);
    String other=UUID.randomUUID().toString();
    var evicted=client.run("tenant","source",other,PROMOTE);
    for(int i=3;i<4096;i++)client.run("tenant","source",UUID.randomUUID().toString(),RAW);
    waitForConfirmation(catchThrowable(()->client.run("tenant","source",UUID.randomUUID().toString(),RAW)));
    when(clock.millis()).thenReturn(original.until());
    assertThat(client.state(original)).isEqualTo(CsvOwnerClient.State.EXPIRED);
    client.run("tenant","source",UUID.randomUUID().toString(),RAW);
    assertThat(client.state(original)).isEqualTo(CsvOwnerClient.State.EVICTED);
    assertThat(client.state(evicted)).isEqualTo(CsvOwnerClient.State.EVICTED);
    assertThatThrownBy(()->client.run("tenant","source",other,OUTCOME)).isInstanceOf(PublicationAccessFailure.class);
    assertThat(client.state(evicted)).isEqualTo(CsvOwnerClient.State.DENIED);
    var renewed=runs.promotion(lot,original);
    assertThat(client.state(renewed)).isEqualTo(CsvOwnerClient.State.CURRENT);
    waitForConfirmation(catchThrowable(()->client.checkCurrent(original)));
    assertThat(renewed.until()).isGreaterThan(original.until());
    assertThatThrownBy(()->client.run("tenant","source",run,OUTCOME)).isInstanceOf(PublicationAccessFailure.class);
    assertThat(runs.promotion(lot,null)).isNotSameAs(renewed);
    assertThat(client.state(original)).isEqualTo(CsvOwnerClient.State.DENIED);
    assertThat(client.state(renewed)).isEqualTo(CsvOwnerClient.State.DENIED);
    for(var stale:List.of(original,renewed))
      assertThatThrownBy(()->runs.promotion(lot,stale)).isInstanceOfSatisfying(ResponseStatusException.class,
          e->assertThat(e.getStatusCode().value()).isEqualTo(403));
  }

  @Test void deadlineAfterDispatchLeavesTheSameLocatorForReconciliation()throws Exception{
    var time=new java.util.concurrent.atomic.AtomicLong();
    var filter=new OwnerResponseFilter(time::get);
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST",RuntimeLakeApi.PATH);
    var response=new org.springframework.mock.web.MockHttpServletResponse();
    var pending=new CompletableFuture<Void>();
    when(storage.prepareRaw(eq("saved"),any(),any(),any())).thenReturn(()->{
      time.set(TimeUnit.SECONDS.toNanos(30));
      return pending;
    });
    filter.doFilter(request,response,(req,out)->lake.finishRaw(staged,bytes,runs,proof,()->{}));
    assertThat(response.getStatus()).isEqualTo(503);
    assertThat(response.getHeader("Retry-After")).isEqualTo("5");
    pending.complete(null);
    verify(storage).head("saved");
    verify(storage,never()).read(any());
    verify(catalog,never()).transition(any(),anyLong(),any(),any(),any(),any(),any(),any());

    when(clock.millis()).thenReturn(now+3600000);
    when(storage.head("saved")).thenReturn(Optional.of(new LakeObjectStoragePort.StoredObject("saved",digest,2,true)));
    when(storage.read("saved")).thenReturn(bytes);
    var verified=mock(LakeCatalogRepository.LakeObject.class);
    when(verified.state()).thenReturn("VERIFIED");
    when(catalog.transition(eq(staged.id()),anyLong(),eq("STAGED"),eq("DURABLE"),any(),any(),any(),any()))
        .thenReturn(verified);
    var retry=new org.springframework.mock.web.MockHttpServletResponse();
    filter.doFilter(request,retry,(req,out)->{
      var renewed=client.run("tenant","source",run,RAW);
      assertThat(lake.finishRaw(staged,bytes,runs,renewed,()->{})).isSameAs(verified);
    });
    assertThat(retry.getStatus()).isEqualTo(200);
    verify(storage,times(1)).prepareRaw(any(),any(),any(),any());
  }

  @Test void successfulPutOutlivingProofDoesNotAuthorizeAnotherRead(){
    when(storage.prepareRaw(any(),any(),any(),any())).thenReturn(()->{
      when(clock.millis()).thenReturn(proof.until());
      return CompletableFuture.completedFuture(null);
    });
    waitForConfirmation(catchThrowable(()->lake.finishRaw(staged,bytes,runs,proof,()->{})));
    verify(storage).head("saved");
    verify(storage,never()).read(any());
    verify(catalog,never()).transition(any(),anyLong(),any(),any(),any(),any(),any(),any());
  }

  @Test void denialDuringTransientPutWinsOverExpiryAndRetryAfter(){
    when(storage.prepareRaw(any(),any(),any(),any())).thenReturn(()->{
      when(clock.millis()).thenReturn(proof.until());
      assertThatThrownBy(()->client.run("tenant","source",run,OUTCOME)).isInstanceOf(PublicationAccessFailure.class);
      return CompletableFuture.failedFuture(PublicationAccessFailure.status(503,"7200",Instant.now()));
    });
    assertThatThrownBy(()->lake.finishRaw(staged,bytes,runs,proof,()->{})).isInstanceOfSatisfying(
        ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(403));
    verify(storage).head("saved");
    verify(storage,never()).read(any());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void transientPutPausesAndReconcilesOriginalLocator(boolean expires){
    var failure=PublicationAccessFailure.status(503,"7200",Instant.now());
    when(clock.millis()).thenReturn(proof.until()-1000);
    // Others already use a newer answer: this one is good until its own end.
    assertThat(client.run("tenant","source",run,RAW)).isNotSameAs(proof);
    client.checkCurrent(proof);
    when(storage.prepareRaw(eq("saved"),any(),any(),any())).thenReturn(()->{
      if(expires)when(clock.millis()).thenReturn(proof.until()+1000);
      return CompletableFuture.failedFuture(failure);
    });
    assertThatThrownBy(()->lake.finishRaw(staged,bytes,runs,proof,()->{}))
        .isInstanceOfSatisfying(PublicationAccessFailure.class,f->{
          var response=new CsvOwnerFailures().failure(f);
          assertThat(f.retryNotBefore()).isEqualTo(failure.retryNotBefore());
          assertThat(response.getStatusCode().value()).isEqualTo(503);
          assertThat(Long.parseLong(response.getHeaders().getFirst("Retry-After"))).isGreaterThan(7100);
        });
    verify(storage).head("saved");
    verify(storage,never()).read(any());
    when(clock.millis()).thenReturn(now+7200000);
    var next=client.run("tenant","source",run,RAW);
    when(storage.head("saved")).thenReturn(Optional.of(new LakeObjectStoragePort.StoredObject("saved",digest,2,true)));
    when(storage.read("saved")).thenReturn(bytes);
    var verified=mock(LakeCatalogRepository.LakeObject.class);
    when(verified.state()).thenReturn("VERIFIED");
    when(catalog.transition(eq(staged.id()),anyLong(),eq("STAGED"),eq("DURABLE"),any(),any(),any(),any()))
        .thenReturn(verified);
    assertThat(lake.finishRaw(staged,bytes,runs,next,()->{})).isSameAs(verified);
    verify(storage,times(1)).prepareRaw(any(),any(),any(),any());
  }
}
