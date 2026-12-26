package it.comune.trieste.ouf.udp;

import java.nio.file.*;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;
import static it.comune.trieste.ouf.udp.LotContract.*;

class CodelistProbeTest {
  @Test void exhaustedRotationProbesOnlyTheLocalCredential(@TempDir Path directory)throws Exception{
    try(var peer=new ReferenceBatchFixture(directory,3,"probe",0)){
      var client=peer.client();
      Files.writeString(peer.token,"  \n");
      var failure=assertThrows(PublicationAccessFailure.class,()->client.resolveContracts(peer.refs));
      var now=java.time.Instant.EPOCH;
      var stage=new CodelistRetry.Cause(hash(peer.refs),"SEMANTIC_BATCH");
      var cause=CodelistRetry.cause(stage,failure.at(stage));
      var last=new CodelistRetry(CodelistRetry.State.READY,1,now,127,127,0,now,stage).reserve(now);
      var paused=last.failed(now,cause,failure);
      assertEquals(CodelistRetry.State.PROBE,paused.state());
      var probe=paused.reserve(paused.due());
      var missing=assertThrows(PublicationAccessFailure.class,()->client.probeCredential(probe.cause()));
      var waiting=probe.failed(paused.due(),cause,missing);
      assertEquals(CodelistRetry.State.PROBE,waiting.state());
      Files.writeString(peer.token,"fixture");
      var next=waiting.reserve(waiting.due());
      client.probeCredential(next.cause());
      assertEquals(0,peer.publications.get());
      var resumed=next.positive(waiting.due(),cause);
      assertEquals(CodelistRetry.State.READY,resumed.state());
      assertEquals(128,resumed.total());
      assertTrue(client.resolveContracts(peer.refs).ready());
    }
  }

  @Test void invalidTokenIsTerminalAndRedacted(@TempDir Path directory)throws Exception{
    try(var peer=new ReferenceBatchFixture(directory,3,"invalid",0)){
      var client=peer.client();
      Files.writeString(peer.token,"synthetic\u0000invalid");
      var failure=assertThrows(PublicationAccessFailure.class,()->client.resolveContracts(peer.refs));
      assertFalse(CodelistRetry.temporary(failure));
      assertEquals("UDP_PUBLICATION_CREDENTIAL_UNAVAILABLE",failure.getMessage());
      assertNull(failure.getCause());
      assertEquals(0,peer.publications.get());
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"missing","empty","unreadable"})
  void tokenRotationResumesOnNextAttempt(String fault,@TempDir Path directory)throws Exception{
    try(var peer=new ReferenceBatchFixture(directory,3,"rotation",0)){
      var client=peer.client();
      Files.delete(peer.token);
      if(fault.equals("empty"))Files.createFile(peer.token);
      if(fault.equals("unreadable"))Files.createDirectory(peer.token);
      var now=java.time.Instant.EPOCH;
      var stage=new CodelistRetry.Cause(hash(peer.refs),"RESOLVE_REFERENCES");
      var first=new CodelistRetry(CodelistRetry.State.READY,1,now,0,0,0,now,stage).reserve(now);
      var failure=assertThrows(PublicationAccessFailure.class,()->client.resolveContracts(peer.refs));
      var pending=first.failed(now,CodelistRetry.cause(stage,failure),failure);
      assertEquals(CodelistRetry.State.READY,pending.state());
      assertEquals("READ_CREDENTIAL",pending.cause().operation());
      assertEquals(1,pending.attempts());
      assertSame(pending,pending.reserve(now));
      assertEquals(0,peer.publications.get());
      if(fault.equals("unreadable"))Files.delete(peer.token);
      Files.writeString(peer.token,"fixture");
      var retry=pending.reserve(pending.due());
      assertEquals(CodelistRetry.State.RUNNING,retry.state());
      assertEquals(2,retry.total());
      assertTrue(client.resolveContracts(peer.refs).ready());
    }
  }

  @Test void artifactRequiresExactDigestAndPreservesTemporaryClassification(@TempDir Path directory)throws Exception{
    var cache=new CodelistIndexCache(directory.toString(),true);
    String expected=hash(read("{\"value\":1}"));
    Files.writeString(directory.resolve(hash("other").substring(7)+".json"),"\"other\"");
    var missing=assertThrows(CodelistIndexCache.Unavailable.class,()->cache.probe(expected));
    assertEquals(503,missing.getStatusCode().value());
    assertTrue(LotRetry.of(missing).temporary());
    assertEquals(new CodelistRetry.Cause(expected,"READ_ARTIFACT"),CodelistRetry.cause(null,missing));
    var file=directory.resolve(expected.substring(7)+".json");
    Files.writeString(file,"{}");
    var drift=assertThrows(IllegalArgumentException.class,()->cache.probe(expected));
    assertFalse(CodelistRetry.temporary(drift));
    Files.writeString(file,"{\"value\":1}");
    cache.probe(expected);
  }

  @Test void semanticProbeNeverDownloadsThePublicationOrFallsBack(@TempDir Path directory)throws Exception{
    try(var peer=new ReferenceBatchFixture(directory,3,"probe",0)){
      peer.transientAt=0;
      var client=peer.client();
      var failed=assertThrows(PublicationAccessFailure.class,()->client.resolveContracts(peer.refs));
      var cause=failed.failedRead;
      assertEquals("SEMANTIC_BATCH",cause.operation());
      peer.unsupported=404;
      assertThrows(PublicationAccessFailure.class,()->peer.client().probeReference(cause));
      assertEquals(0,peer.legacyReads.get());
      peer.unsupported=0;
      peer.sizes.clear();
      peer.client().probeReference(cause);
      assertEquals(List.of(1),peer.sizes);
      assertEquals(1,peer.publications.get());
    }
  }

  @Test void missingPinCanOnlyRecoverOnItsOwnRoute(@TempDir Path directory)throws Exception{
    try(var peer=new ReferenceBatchFixture(directory,3,"pin",0)){
      peer.missing=2;
      var client=peer.client();
      var missing=assertThrows(SemanticReferenceFailure.class,()->client.resolveContracts(peer.refs));
      var cause=CodelistRetry.cause(null,missing);
      assertEquals("SEMANTIC_BATCH",cause.operation());
      assertThrows(PublicationAccessFailure.class,()->client.probeReference(cause));
      peer.missing=-1;
      client.probeReference(cause);
      assertEquals(List.of(0,2,2),peer.starts);
      assertEquals(1,peer.publications.get());
    }
  }
}
