package it.comune.trieste.ouf.udp;

import java.nio.file.*;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;
import static it.comune.trieste.ouf.udp.LotContract.*;

class CodelistProbeTest {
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
