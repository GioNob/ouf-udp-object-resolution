package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CsvOwnerClient.Operation.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.concurrent.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class CsvOwnerClientTest {
  final PublishedRuntimeConfiguration gateway=mock(PublishedRuntimeConfiguration.class);
  final Clock clock=mock(Clock.class);
  final CsvOwnerClient client=new CsvOwnerClient(gateway,clock);
  final String run=UUID.randomUUID().toString(),lot=UUID.randomUUID().toString(),publication=UUID.randomUUID().toString();
  final String ref="bundle:1:"+hash("bundle");
  final long now=1770000000000L;
  final ObjectNode reply=JSON.createObjectNode().put("contract","ouf.lot-run.v1").put("mode","CSV").put("state","ACTIVE")
      .put("ingestionRunId",run).put("sourceId","roads").put("operation","RAW").put("lotId",lot)
      .put("publicationId",publication).put("grantHash",hash("grant")).put("bundleRef",ref).put("validUntil",now+30000);

  CsvOwnerClientTest(){
    when(clock.millis()).thenReturn(now);
    when(gateway.ownerRead(eq("lot-runs"),any())).thenAnswer(call->{
      var body=call.<ObjectNode>getArgument(1);
      LotCompatibility.exact(body,"ingestionRunId","sourceId","operation");
      return JSON.writeValueAsBytes(reply.deepCopy().set("operation",body.get("operation")));
    });
  }

  @Test void denialCancelsLateSuccessAndCannotResurrectAnOldProof() throws Exception {
    var entered=new CountDownLatch(1);
    var resume=new CountDownLatch(1);
    var old=client.run("tenant","roads",run,RAW);
    doAnswer(call->{
      var op=call.<ObjectNode>getArgument(1).path("operation").asText();
      if(op.equals("OUTCOME"))throw PublicationAccessFailure.status(403,null,Instant.now());
      if(op.equals("HANDOFF")){
        entered.countDown();
        assertThat(resume.await(5,TimeUnit.SECONDS)).isTrue();
      }
      return JSON.writeValueAsBytes(reply.deepCopy().put("operation",op));
    }).when(gateway).ownerRead(eq("lot-runs"),any());
    try(var pool=Executors.newSingleThreadExecutor()){
      var late=pool.submit(()->client.run("tenant","roads",run,HANDOFF));
      try{
        assertThat(entered.await(5,TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(()->client.run("tenant","roads",run,OUTCOME)).isInstanceOf(PublicationAccessFailure.class);
        assertThat(client.run("tenant","roads",run,RAW)).isNotSameAs(old);
      }finally{resume.countDown();}
      assertThatThrownBy(()->late.get(5,TimeUnit.SECONDS)).hasCauseInstanceOf(PublicationAccessFailure.class);
      assertThat(client.run("tenant","roads",run,HANDOFF).lot()).isEqualTo(lot);
    }
    verify(gateway,times(5)).ownerRead(eq("lot-runs"),any());
  }

  @Test void manyObjectsOneReadPerOperationAndNoReuseAtExpiry(){
    for(var op:CsvOwnerClient.Operation.values()){
      for(int i=0;i<2000;i++)assertThat(client.run("tenant","roads",run,op).grant()).isEqualTo(hash("grant"));
      verify(gateway).ownerRead("lot-runs",JSON.createObjectNode().put("sourceId","roads").put("ingestionRunId",run).put("operation",op.name()));
    }
    when(clock.millis()).thenReturn(now+30000);
    assertThatThrownBy(()->client.run("tenant","roads",run,RAW)).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).isTrue());
    verify(gateway,times(5)).ownerRead(any(),any());
  }

  @Test void thePermissionIsRenewedBeforeItsEndAndTheOldOneStaysGood(){
    var first=client.run("tenant","roads",run,HANDOFF);
    when(clock.millis()).thenReturn(now+19999);
    assertThat(client.run("tenant","roads",run,HANDOFF)).isSameAs(first);
    when(clock.millis()).thenReturn(now+20000);
    reply.put("validUntil",now+50000);
    var second=client.run("tenant","roads",run,HANDOFF);
    assertThat(second.until()).isEqualTo(now+50000);
    assertThat(client.run("tenant","roads",run,HANDOFF)).isSameAs(second);
    // A group sent just before is still being written.
    client.checkCurrent(first);
    when(clock.millis()).thenReturn(now+30000);
    assertThat(client.state(first)).isEqualTo(CsvOwnerClient.State.EXPIRED);
    assertThat(client.state(second)).isEqualTo(CsvOwnerClient.State.CURRENT);
    verify(gateway,times(2)).ownerRead(eq("lot-runs"),any());
    doThrow(PublicationAccessFailure.status(403,null,Instant.now())).when(gateway).ownerRead(any(),any());
    assertThatThrownBy(()->client.run("tenant","roads",run,OUTCOME)).isInstanceOf(PublicationAccessFailure.class);
    for(var proof:List.of(first,second))assertThat(client.state(proof)).isEqualTo(CsvOwnerClient.State.DENIED);
  }

  @Test void anOwnerThatDoesNotAnswerDoesNotTakeBackThePermission(){
    var first=client.run("tenant","roads",run,HANDOFF);
    when(clock.millis()).thenReturn(now+25000);
    doThrow(PublicationAccessFailure.network()).when(gateway).ownerRead(any(),any());
    assertThat(client.run("tenant","roads",run,HANDOFF)).isSameAs(first);
    client.checkCurrent(first);
    when(clock.millis()).thenReturn(now+30000);
    assertThatThrownBy(()->client.run("tenant","roads",run,HANDOFF)).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).isTrue());
    // Refused while it is being renewed: at once, whatever time was left.
    doThrow(PublicationAccessFailure.status(403,null,Instant.now())).when(gateway).ownerRead(any(),any());
    assertThatThrownBy(()->client.run("tenant","roads",run,HANDOFF)).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).isFalse());
  }

  /** The token file disappears for a moment while it is being replaced, with several deliveries under way. */
  @Test void aTokenBeingReplacedDoesNotTakeBackAnyPermission(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory) throws Exception {
    var real=new PublishedRuntimeConfiguration(new com.fasterxml.jackson.databind.ObjectMapper(),"https://gateway.invalid","legacy",
        "tenant",new ReferenceBatchSettings(100,10,10,100,1,1,1));
    real.csvTokens=directory.toString();
    var raw=client.run("tenant","roads",run,RAW);
    doAnswer(call->{real.csvCredential("ouf.onboarding.lot-run.read");throw new AssertionError();}).when(gateway).ownerRead(any(),any());
    try(var pool=java.util.concurrent.Executors.newFixedThreadPool(8)){
      var asked=new ArrayList<java.util.concurrent.Future<?>>();
      for(int i=0;i<40;i++){
        var operation=i%2==0?HANDOFF:PROMOTE;
        asked.add(pool.submit(()->assertThatThrownBy(()->client.run("tenant","roads",run,operation))
            .isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue())));
      }
      for(var each:asked)each.get();
    }
    assertThat(client.state(raw)).isEqualTo(CsvOwnerClient.State.CURRENT);
    assertThat(client.run("tenant","roads",run,RAW)).isSameAs(raw);
  }

  @Test void a03AndA15NoCrossSourceRunOrOperation(){
    client.run("tenant","roads",run,RAW);
    assertThatThrownBy(()->client.run("tenant","other",run,RAW)).isInstanceOf(PublicationAccessFailure.class);
    assertThatThrownBy(()->client.run("tenant","roads",UUID.randomUUID().toString(),RAW)).isInstanceOf(PublicationAccessFailure.class);
    doReturn(reply.toString().getBytes()).when(gateway).ownerRead(any(),any());
    assertThatThrownBy(()->client.run("tenant","roads",run,HANDOFF)).isInstanceOf(PublicationAccessFailure.class);
  }

  @Test void sameOperationIsCoalescedAcrossConcurrentRequests() throws Exception {
    try(var pool=java.util.concurrent.Executors.newFixedThreadPool(12)){
      var reads=new ArrayList<java.util.concurrent.Future<CsvOwnerClient.Proof>>();
      for(int i=0;i<200;i++)reads.add(pool.submit(()->client.run("tenant","roads",run,HANDOFF)));
      for(var read:reads)assertThat(read.get().lot()).isEqualTo(lot);
    }
    verify(gateway,times(1)).ownerRead(eq("lot-runs"),any());
  }

  @Test void candidateConfirmationUsesBothHashesAndTheWholeScope(){
    var scope=JSON.createObjectNode().put("sourceId","roads").put("tenant","tenant").put("bundleRef",ref);
    var result=JSON.createObjectNode().put("contract","ouf.lot-candidate.v1").put("mode","CSV").put("state","APPROVED")
        .put("candidateHash",hash("candidate")).put("evidenceHash",hash("evidence")).put("validUntil",now+5000);
    result.set("scope",scope);
    doReturn(result.toString().getBytes()).when(gateway).ownerRead(eq("lot-candidates"),any());
    assertThat(client.candidate(scope,hash("candidate"),hash("evidence"))).isEqualTo(now+5000);
    assertThatThrownBy(()->client.candidate(scope,hash("candidate"),hash("other"))).isInstanceOf(PublicationAccessFailure.class);
    assertThatThrownBy(()->client.candidate(scope.deepCopy().put("tenant","other"),hash("candidate"),hash("evidence")))
        .isInstanceOf(PublicationAccessFailure.class);
    when(clock.millis()).thenReturn(now+5000);
    assertThatThrownBy(()->client.candidate(scope,hash("candidate"),hash("evidence")))
        .isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
  }

  @Test void expiredReplyDoesNotCancelOtherOperationsButDenialFencesExpiredProofs(){
    var raw=client.run("tenant","roads",run,RAW);
    reply.put("validUntil",now);
    assertThatThrownBy(()->client.run("tenant","roads",run,HANDOFF))
        .isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
    assertThat(client.run("tenant","roads",run,RAW)).isSameAs(raw);
    when(clock.millis()).thenReturn(raw.until());
    assertThat(client.state(raw)).isEqualTo(CsvOwnerClient.State.EXPIRED);
    doThrow(PublicationAccessFailure.status(403,null,Instant.now())).when(gateway).ownerRead(any(),any());
    assertThatThrownBy(()->client.run("tenant","roads",run,PROMOTE)).isInstanceOf(PublicationAccessFailure.class);
    assertThat(client.state(raw)).isEqualTo(CsvOwnerClient.State.DENIED);
  }

  /** The two modules can be on two machines, whose clocks never agree to the millisecond. */
  @Test void anOwnerWhoseClockIsAheadIsBelievedAndNeverForLonger(){
    var other=spy(new PublishedRuntimeConfiguration(new com.fasterxml.jackson.databind.ObjectMapper(),"https://gateway.invalid","legacy",
        "tenant",new ReferenceBatchSettings(100,10,10,100,1,1,1)));
    doAnswer(call->gateway.ownerRead(call.getArgument(0),call.getArgument(1))).when(other).ownerRead(any(),any());
    var client=new CsvOwnerClient(other,clock);
    for(long ahead:new long[]{1,2000,5000}){
      reply.put("validUntil",now+30000+ahead);
      var each=UUID.randomUUID().toString();
      reply.put("ingestionRunId",each);
      var proof=client.run("tenant","roads",each,RAW);
      assertThat(proof.until()).isEqualTo(now+30000);
      assertThat(client.state(proof)).isEqualTo(CsvOwnerClient.State.CURRENT);
    }
    // Further than that the permission is not used, but nobody has refused it: it waits for the clocks to agree.
    reply.put("ingestionRunId",run).put("validUntil",now+30000);
    var raw=client.run("tenant","roads",run,RAW);
    reply.put("validUntil",now+35001);
    assertThatThrownBy(()->client.run("tenant","roads",run,HANDOFF)).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).isTrue());
    assertThat(client.state(raw)).isEqualTo(CsvOwnerClient.State.CURRENT);
  }

  @Test void a21ClosedResponseAndNoPositiveCacheOnFailure(){
    for(var bad:List.of(reply.deepCopy().put("validUntil",0),
        reply.deepCopy().put("validUntil","1770000000001"),reply.deepCopy().put("state","REVOKED"),
        reply.deepCopy().put("mode","API"),reply.deepCopy().put("grantHash","invalid"),
        reply.deepCopy().put("lotId",run),reply.deepCopy().put("publicationId","x"),reply.deepCopy().put("extra",1))){
      doReturn(bad.toString().getBytes()).when(gateway).ownerRead(any(),any());
      assertThatThrownBy(()->client.run("tenant","roads",run,RAW)).isInstanceOfSatisfying(PublicationAccessFailure.class,
          e->assertThat(e.retryable()).isFalse());
    }
    doThrow(PublicationAccessFailure.network()).when(gateway).ownerRead(any(),any());
    assertThatThrownBy(()->client.run("tenant","roads",run,RAW)).isInstanceOfSatisfying(PublicationAccessFailure.class,
        e->assertThat(e.retryable()).isTrue());
  }
}
