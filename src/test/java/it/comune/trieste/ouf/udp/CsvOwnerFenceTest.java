package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.CsvOwnerClient.Operation.*;
import static it.comune.trieste.ouf.udp.LotContract.JSON;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.transaction.support.*;

/** The commits under one permission go together. A denial comes after those already begun and before all the others. */
class CsvOwnerFenceTest {
  private static final String RUN="10000000-0000-4000-8000-000000000001";
  private final PublishedRuntimeConfiguration owner=mock(PublishedRuntimeConfiguration.class);
  private final CsvOwnerClient client=new CsvOwnerClient(owner);
  private final ExecutorService pool=Executors.newCachedThreadPool();
  private volatile boolean denied;
  private CsvOwnerClient.Proof proof;

  @BeforeEach void setup(){
    when(owner.ownerRead(eq("lot-runs"),any())).thenAnswer(call->{
      if(denied)throw PublicationAccessFailure.invalid();
      return JSON.writeValueAsBytes(call.<ObjectNode>getArgument(1).deepCopy().put("contract","ouf.lot-run.v1").put("mode","CSV")
          .put("state","ACTIVE").put("validUntil",System.currentTimeMillis()+25000).put("publicationId",UUID.randomUUID().toString())
          .put("lotId",UUID.randomUUID().toString()).put("grantHash","sha256:"+"0".repeat(64)).put("bundleRef","bundle"));
    });
    proof=client.run("tenant","source",RUN,HANDOFF);
  }
  @AfterEach void stop(){pool.shutdownNow();}

  /** What a transaction does around its commit. */
  private Future<?> commit(Runnable inside){
    return pool.submit(()->{
      TransactionSynchronizationManager.initSynchronization();
      try{
        client.protectCommit(proof,()->{});
        var protection=TransactionSynchronizationManager.getSynchronizations().getFirst();
        int status=TransactionSynchronization.STATUS_ROLLED_BACK;
        try{
          protection.beforeCommit(false);
          inside.run();
          status=TransactionSynchronization.STATUS_COMMITTED;
        }finally{protection.afterCompletion(status);}
      }finally{TransactionSynchronizationManager.clearSynchronization();}
    });
  }
  private Future<?> denial(){
    denied=true;
    return pool.submit(()->assertThatThrownBy(()->client.run("tenant","source",RUN,RAW)).isInstanceOf(PublicationAccessFailure.class));
  }
  private static void await(CountDownLatch latch){
    try{assertThat(latch.await(20,TimeUnit.SECONDS)).isTrue();}
    catch(InterruptedException stopped){throw new AssertionError(stopped);}
  }

  @Test void commitsOfTheSameRunGoTogether() throws Exception {
    var together=new CountDownLatch(8);
    var commits=new java.util.ArrayList<Future<?>>();
    for(int n=0;n<8;n++)commits.add(commit(()->{
      together.countDown();
      await(together);
    }));
    for(var one:commits)one.get(20,TimeUnit.SECONDS);
  }

  @Test void aDenialWaitsForTheCommitInsideAndStopsTheNextOnes() throws Exception {
    var inside=new CountDownLatch(1);
    var go=new CountDownLatch(1);
    var first=commit(()->{
      inside.countDown();
      await(go);
    });
    await(inside);
    var denial=denial();
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(()->proof.generation().fence.getQueueLength()==1);
    assertThat(client.state(proof)).isEqualTo(CsvOwnerClient.State.CURRENT);
    // It comes after the denial, though a commit is still inside.
    var second=commit(()->{throw new AssertionError("committed after a denial");});
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(20)).until(()->proof.generation().fence.getQueueLength()==2 || second.isDone());
    assertThat(denial.isDone()).isFalse();
    go.countDown();
    first.get(20,TimeUnit.SECONDS);
    denial.get(20,TimeUnit.SECONDS);
    assertThatThrownBy(()->second.get(20,TimeUnit.SECONDS)).hasRootCauseMessage(LotHead.denied().getMessage());
    assertThat(client.state(proof)).isEqualTo(CsvOwnerClient.State.DENIED);
  }

  @Test void aDenialInsideItsOwnCommitDoesNotWaitForItself() throws Exception {
    commit(()->{
      denied=true;
      assertThatThrownBy(()->client.run("tenant","source",RUN,RAW)).isInstanceOf(PublicationAccessFailure.class);
      assertThat(client.state(proof)).isEqualTo(CsvOwnerClient.State.DENIED);
    }).get(20,TimeUnit.SECONDS);
    assertThat(proof.generation().fence.getReadLockCount()).isZero();
  }
}
