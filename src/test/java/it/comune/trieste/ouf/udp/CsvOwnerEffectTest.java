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
  final CsvOwnerClient client=new CsvOwnerClient(owner);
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
    mapping.putObject("scope").put("typeCode","root");
    var projections=mapping.putArray("projections");
    projections.addObject().put("typeCode","root").put("step",0);
    projections.addObject().put("typeCode","child").put("step",1);
    when(head.csvInstalled("tenant","source","ref",null,null)).thenReturn(mapping);
    var lot=UUID.randomUUID().toString();
    var pub=UUID.randomUUID().toString();
    when(owner.ownerRead(eq("lot-runs"),any())).thenAnswer(call->{
      var request=call.<ObjectNode>getArgument(1);
      if(!request.path("operation").asText().equals("RAW"))throw PublicationAccessFailure.status(403,null,Instant.now());
      return JSON.writeValueAsBytes(request.deepCopy().put("contract","ouf.lot-run.v1").put("mode","CSV")
          .put("state","ACTIVE").put("validUntil",System.currentTimeMillis()+29000).put("publicationId",pub)
          .put("lotId",lot).put("grantHash",hash("grant")).put("bundleRef","ref"));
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
      assertThatThrownBy(()->client.run("tenant","source",run,PROMOTE)).isInstanceOf(PublicationAccessFailure.class);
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

  @Test void transientPutThenAbsentHeadPausesAndReconcilesOriginalLocator(){
    var failure=PublicationAccessFailure.status(503,"7200",Instant.now());
    when(storage.prepareRaw(eq("saved"),any(),any(),any())).thenReturn(()->CompletableFuture.failedFuture(failure));
    assertThatThrownBy(()->lake.finishRaw(staged,bytes,runs,proof,()->{}))
        .isInstanceOfSatisfying(PublicationAccessFailure.class,f->{
          var response=new CsvOwnerFailures().failure(f);
          assertThat(response.getStatusCode().value()).isEqualTo(503);
          assertThat(Long.parseLong(response.getHeaders().getFirst("Retry-After"))).isGreaterThan(7100);
        });
    when(storage.head("saved")).thenReturn(Optional.of(new LakeObjectStoragePort.StoredObject("saved",digest,2,true)));
    when(storage.read("saved")).thenReturn(bytes);
    var verified=mock(LakeCatalogRepository.LakeObject.class);
    when(verified.state()).thenReturn("VERIFIED");
    when(catalog.transition(eq(staged.id()),anyLong(),eq("STAGED"),eq("DURABLE"),any(),any(),any(),any()))
        .thenReturn(verified);
    assertThat(lake.finishRaw(staged,bytes,runs,proof,()->{})).isSameAs(verified);
    verify(storage,times(1)).prepareRaw(any(),any(),any(),any());
  }
}
