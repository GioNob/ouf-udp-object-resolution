package it.comune.trieste.ouf.udp;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionTemplate;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistRetry.*;
import static it.comune.trieste.ouf.udp.CodelistRetry.State.*;

class CodelistFenceTest {
  final JdbcClient db=mock(JdbcClient.class);
  final JdbcClient.StatementSpec sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
  final Instant at=Instant.parse("2026-12-01T10:00:00Z");
  final Cause file=new Cause(hash("file"),"READ_ARTIFACT");
  final UUID id=UUID.randomUUID();

  CodelistFenceTest(){when(db.sql(anyString())).thenReturn(sql);}

  private CodelistRecoveryStore.Ticket ticket(State state){
    return new CodelistRecoveryStore.Ticket(id,7,"scope","incident",
        new CodelistRetry(state,1,at,128,128,1,at.plusSeconds(3600),file));
  }

  @Test void expiredCompletionCannotQuarantineHealthyWork(){
    when(sql.update()).thenReturn(0);
    var running=ticket(RUNNING);
    var failure=assertThrows(RuntimeException.class,()->new CodelistRecoveryStore(db).complete(running,"VERIFIED"));
    assertTrue(temporary(failure));
    assertEquals(PROBE,running.retry().failed(at,file,failure).state());
    assertFalse(temporary(invalid()));
  }

  @Test void expiredAuthorityAtSaveSurvivesRollbackAsExactCause(){
    var result=mock(JdbcClient.MappedQuerySpec.class);
    when(sql.query(Boolean.class)).thenReturn(result);
    when(result.single()).thenReturn(false);
    var bundle=read("{\"scope\":{\"bundleRef\":\"ref\",\"tenant\":\"t\",\"sourceId\":\"s\"}}");
    var pending=new CodelistPendingRepository(db,"",10);
    var failure=assertThrows(PublicationAccessFailure.class,()->pending.delta(bundle,id,null,null));
    var actual=cause(new Cause(hash("handoff"),"READ_JOB"),failure);
    assertEquals(new Cause(hash(bundle),"CHECK_AUTHORITY"),actual);
    assertEquals(actual,ticket(RUNNING).retry().failed(at,actual,failure).cause());
  }

  @Test void checkpointKeepsOnlyVerifiedNestedInputs(){
    var bundle=read("""
        {"include":[{"field":"/nested/code","dependsOn":["/nested/date"]}]}
        """);
    var payload=read("""
        {"codeResolutions":{"iri":{"field":"/nested/code"}},"sourceIdentity":{"observedAt":"now"}}
        """);
    var raw=read("""
        {"nested":{"code":"sample","date":"today","unrelated":"excluded"}}
        """);
    assertEquals(read("""
        {"iri":{"original":"sample","observedAt":"now","/nested/date":"today"}}
        """),CodelistDelta.contexts(bundle,payload,raw));
  }

  @Test void definitiveTransportVerdictsSurviveBothPaths(){
    for(var failure:java.util.List.of(PublicationAccessFailure.invalid(),PublicationAccessFailure.credential(),
        PublicationAccessFailure.status(403,null,at))){
      assertFalse(failure.retryable());
      for(var state:java.util.List.of(RUNNING,PROBING))
        assertEquals(INVALID,ticket(state).retry().failed(at,file,failure.at(file)).state());
    }
  }

  @Test void lastGatewayCheckFencesEvenAfterPacing(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)throws Exception{
    try(var peer=new ReferenceBatchFixture(directory,3,"fenced",0);
        var window=GatewayReadPacing.recovery(()->at,()->{throw new CodelistRecoveryStore.LeaseLost();})){
      var client=peer.client();
      assertEquals(at,GatewayReadPacing.now());
      assertThrows(CodelistRecoveryStore.LeaseLost.class,()->client.resolveContracts(peer.refs));
      assertEquals(0,peer.publications.get());
    }
  }

  @Test void restartSkipsOnlyCompletedRulesForThePinnedBundle(){
    var store=mock(CodelistRecoveryStore.class);
    var tx=mock(TransactionTemplate.class);
    var saved=JSON.createObjectNode();
    when(store.progress(any())).thenAnswer(call->saved.deepCopy());
    when(store.renew(any(),any(),any())).thenAnswer(call->{
      saved.setAll((com.fasterxml.jackson.databind.node.ObjectNode)call.getArgument(2));
      return at.plusSeconds(120);
    });
    doAnswer(call->{
      call.<java.util.function.Consumer<org.springframework.transaction.TransactionStatus>>getArgument(0).accept(null);
      return null;
    }).when(tx).executeWithoutResult(any());
    var bundle=JSON.createObjectNode().put("bundleHash",hash("pin"));
    var leaf=read("""
        {"field":"code","codelist":{"verification":{"receiptHash":"receipt"}}}
        """);
    var verifyRule=mock(Runnable.class);
    var first=new CodelistProgress(tx,store,ticket(RUNNING),()->{},until->{});
    first.mapping(bundle,leaf,verifyRule);
    var restart=new CodelistProgress(tx,store,ticket(RUNNING),()->{},until->{});
    restart.mapping(bundle,leaf,verifyRule);
    verify(verifyRule).run();
    restart.mapping(bundle.put("bundleHash",hash("other")),leaf,verifyRule);
    verify(verifyRule,times(2)).run();
    verify(store,times(4)).renew(any(),any(),any());
  }

  @Test void staleOutboxClaimDoesNoArtifactIo(){
    var contract=mock(LotContract.class);
    contract.codes=mock(CodelistIndexCache.class);
    var tx=mock(TransactionTemplate.class);
    // The preflight transaction finds no current reservation.
    when(tx.execute(any())).thenReturn(false);
    var worker=new CodelistRecoveryOutbox(db,tx,null,contract,null,CodelistExchange.RECHECK.path());
    var empty=JSON.createObjectNode();
    var claim=new CodelistRecoveryOutbox.Claim(id,7,empty,empty,empty,empty,ticket(PROBING));
    ReflectionTestUtils.invokeMethod(worker,"probe",claim);
    verifyNoInteractions(contract.codes);
  }
}
