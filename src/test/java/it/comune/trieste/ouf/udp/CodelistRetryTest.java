package it.comune.trieste.ouf.udp;

import java.time.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static it.comune.trieste.ouf.udp.CodelistRetry.*;
import static it.comune.trieste.ouf.udp.CodelistRetry.State.*;

class CodelistRetryTest {
  private final Instant start=Instant.parse("2026-12-01T00:00:00Z");
  private final Cause index=new Cause("digest-A","READ_ARTIFACT");
  @Test void crossingBothReportingThresholdsKeepsTheSameIncident(){
    var now=start.plus(Duration.ofHours(48));
    var prior=new CodelistRetry(READY,1,start,127,127,0,now,index);
    var ticket=new CodelistRecoveryStore.Ticket(java.util.UUID.randomUUID(),42,"scope","already-open",prior,true);
    assertEquals("already-open",ticket.reportingKey(index,now));
    assertEquals(ticket.key(index),ticket.reportingKey(index,start.plusSeconds(60)));
  }

  @Test void lotAndVocabularyKeepTheOwnerDelayBeyondTheLocalCeiling(){
    var wait=new CodelistWait(Duration.ofHours(2));
    assertEquals(start.plusSeconds(7200),LotRetry.next(128,wait,start).toInstant());
  }

  private CodelistRetry last(){
    return new CodelistRetry(READY,1,start,127,127,0,start,index).reserve(start);
  }
  private CodelistRetry paused(){
    return last().failed(start,index,PublicationAccessFailure.network());
  }
  @Test void unusableDelayKeepsTransientResponsesRetryable(){
    var running=new CodelistRetry(READY,1,start,0,0,0,start,index).reserve(start);
    for(int status:new int[]{202,408,429,500,503,599}){
      for(var values:java.util.List.of(java.util.List.<String>of(),java.util.List.of("0"),
          java.util.List.of("bad"),
          java.util.List.of("1","2"),java.util.List.of("999999999999999999"),java.util.List.of("32000000000000000"),
          java.util.List.of("9999999999999"))){
        var headers=java.net.http.HttpHeaders.of(java.util.Map.of("Retry-After",values,
            "Cache-Control",java.util.List.of("no-store")),(k,v)->true);
        var failure=assertThrows(RuntimeException.class,()->
            CodelistExchange.RECHECK.receive(null,status,headers,new byte[0],start));
        var retry=running.failed(start,index,failure);
        assertEquals(READY,retry.state(),status+" "+values);
        assertFalse(retry.due().isBefore(start.plusSeconds(5)));
        assertFalse(retry.due().isAfter(start.plusSeconds(6)));
        assertSame(retry,retry.reserve(retry.due().minusMillis(1)));
        assertEquals(RUNNING,retry.reserve(retry.due()).state());
        var probe=paused();
        assertEquals(PROBE,probe.reserve(probe.due()).failed(probe.due(),index,failure).state());
      }
    }
  }

  @Test void datedRetryAfterAlsoBindsTheLegacyProbe(){
    var floor=start.plus(Duration.ofHours(48));
    var pressure=PublicationAccessFailure.codelist(503,"Thu, 03 Dec 2026 00:00:00 GMT",start);
    var retry=last().failed(start,index,pressure);
    assertEquals(floor,retry.due());
    assertSame(retry,retry.reserve(floor.minusSeconds(1)));
    assertEquals(PROBING,retry.reserve(floor).state());
  }

  @Test void ownerRefusalsAndProtocolDriftRemainDefinitive(){
    var headers=java.net.http.HttpHeaders.of(java.util.Map.of("Cache-Control",java.util.List.of("no-store"),
        "Retry-After",java.util.List.of("0")),(k,v)->true);
    for(int status:new int[]{400,401,403,404,409,410,413,415,422}){
      var refusal=assertThrows(PublicationAccessFailure.class,()->
          CodelistExchange.RECHECK.receive(null,status,headers,new byte[0],start));
      assertFalse(temporary(refusal));
    }
    assertThrows(IllegalArgumentException.class,()->
        CodelistExchange.RECHECK.receive(null,202,headers,new byte[]{1},start));
    assertThrows(IllegalArgumentException.class,()->
        CodelistExchange.PROBE_RECHECK.receive(null,202,headers,new byte[0],start));
  }

  @Test void thresholdSchedulesAnAutomaticProbe(){
    var p=paused();
    assertEquals(PROBE,p.state());
    assertEquals(128,p.total());
    assertEquals(start.plusSeconds(900),p.due());
    assertEquals(p,p.reserve(start.plusSeconds(899)));
  }
  @Test void crashDuring128CannotBook129(){
    var crash=last();
    assertEquals(RUNNING,crash.state());
    var resumed=crash.reserve(crash.due());
    assertEquals(PROBE,resumed.state());
    assertEquals(128,resumed.attempts());
    assertEquals(128,resumed.total());
    assertEquals(index,resumed.cause());
  }
  @Test void restartAtDeadlineAndIndependentLot(){
    var tomorrow=start.plus(Duration.ofHours(24));
    var expired=new CodelistRetry(READY,1,start,2,2,0,tomorrow,index);
    var other=new CodelistRetry(READY,1,tomorrow,0,0,0,tomorrow,index);
    assertEquals(PROBE,expired.reserve(tomorrow).state());
    assertEquals(RUNNING,other.reserve(tomorrow).state());
    assertEquals(2,expired.reserve(tomorrow).total());
  }
  @Test void negativeAndCrashedProbesRespectTheNextSlot(){
    var p=paused();
    var sent=p.reserve(p.due());
    assertEquals(PROBING,sent.state());
    assertEquals(1,sent.probes());
    assertEquals(sent,sent.reserve(p.due().plusSeconds(899)));
    var floor=p.due().plusSeconds(7200);
    var negative=sent.failed(p.due(),index,PublicationAccessFailure.deferred(floor));
    assertEquals(PROBE,negative.state());
    assertFalse(negative.due().isBefore(floor));
    assertEquals(128,negative.total());
    assertEquals(1,negative.number());
    assertEquals(2,sent.reserve(sent.due()).probes());
  }
  @Test void wrongDependencyOrOperationCannotReopen(){
    var p=paused();
    var sent=p.reserve(p.due());
    for(var wrong:java.util.List.of(new Cause("digest-B","READ_ARTIFACT"),new Cause("digest-A","RECHECK"))){
      var rejected=sent.positive(p.due(),wrong);
      assertEquals(PROBE,rejected.state());
      assertEquals(index,rejected.cause());
      assertEquals(1,rejected.number());
    }
  }
  @Test void fortyEightHoursOfProbesThenAutomaticRecovery(){
    var p=paused();
    for(int tick=1;tick<=192;tick++){
      assertEquals(start.plusSeconds(900L*tick),p.due());
      var sent=p.reserve(p.due());
      p=sent.failed(p.due(),index,PublicationAccessFailure.network());
      assertEquals(PROBE,p.state());
      assertEquals(tick,p.probes());
      assertEquals(128,p.total());
    }
    var now=p.due();
    var next=p.reserve(now).positive(now,index);
    for(int attempt=1;attempt<=128;attempt++){
      var at=next.due();
      next=next.reserve(at);
      if(attempt==128)next=next.failed(at,index,PublicationAccessFailure.network());
    }
    assertEquals(PROBE,next.state());
    assertEquals(256,next.total());
    assertEquals(2,next.number());
    assertEquals(193,next.probes());
  }

  @Test void revocationAndIntegrityAreTerminal(){
    var p=paused();
    var probe=p.reserve(p.due());
    for(var permanent:java.util.List.of(PublicationAccessFailure.status(403,null,start),
        new IllegalArgumentException("UDP_LOT_INVALID"))){
      var stopped=probe.failed(p.due(),index,permanent);
      assertEquals(INVALID,stopped.state());
      assertSame(stopped,stopped.reserve(start.plusSeconds(864000)));
    }
  }

  @Test void retryAfterBeyondDeadlinePersistsThroughPause(){
    var floor=start.plusSeconds(100000);
    var first=new CodelistRetry(READY,1,start,0,0,0,start,index).reserve(start);
    var p=first.failed(start,index,PublicationAccessFailure.deferred(floor));
    assertEquals(PROBE,p.state());
    assertSame(p,p.reserve(floor.minusSeconds(1)));
    assertEquals(PROBING,p.reserve(floor).state());
  }

  @Test void exactSuccessResumesWorkWithoutLosingHistory(){
    var p=paused();
    var next=p.reserve(p.due()).positive(p.due(),index);
    assertEquals(READY,next.state());
    assertEquals(2,next.number());
    assertEquals(p.due(),next.started());
    assertEquals(0,next.attempts());
    assertEquals(128,next.total());
    assertEquals(1,next.probes());
    var attempt=next.reserve(next.due());
    assertEquals(1,attempt.attempts());
    assertEquals(129,attempt.total());
    assertEquals(PROBE,attempt.reserve(next.started().plusSeconds(86400)).state());
  }
}
