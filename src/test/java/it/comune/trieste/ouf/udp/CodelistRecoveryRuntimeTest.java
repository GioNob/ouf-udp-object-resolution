package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static it.comune.trieste.ouf.udp.CodelistValueVerifierTest.vector;

class CodelistRecoveryRuntimeTest {
  @Test void restartThresholdsAndBackoff()throws Exception{
    var start=Instant.EPOCH;
    for(var row:vector("17-").path("restart")){
      var now=start.plusSeconds(row.path("elapsedSeconds").asLong());
      String state=!row.path("authorized").asBoolean()?"REVOKED":
          CodelistRecoveryOutbox.exhausted(row.path("attempts").asLong(),start,now)?"OPEN":"RESUME";
      assertEquals(row.path("expected").asText(),state);
    }
    int attempt=0;
    for(long base:List.of(5L,15L,60L,300L,900L,900L)){
      var due=LotRetry.next(++attempt,PublicationAccessFailure.network(),start).toInstant();
      assertFalse(due.isBefore(start.plusSeconds(base)));
      assertFalse(due.isAfter(start.plusMillis(1200*base)));
    }
    var floor=start.plusSeconds(3600);
    var remote=PublicationAccessFailure.status(503,"3600",start,floor);
    assertFalse(LotRetry.next(1,remote,start).toInstant().isBefore(floor));
  }

  @Test void effectIdentitySurvivesRestartAndRejectsLateRevision()throws Exception{
    var v=CodelistExchangeTest.vectors().get("RECHECK");
    var request=v.at("/request/body");
    var response=v.at("/response/body");
    CodelistRecoveryApi.reconcile(request,response);
    assertEquals(str(request,"idempotencyKey"),CodelistRecoveryApi.key(read(request.toString())));
    ObjectNode changed=response.deepCopy();
    changed.put("expectedSourceRevision","9");
    assertThrows(IllegalArgumentException.class,()->CodelistRecoveryApi.reconcile(request,changed));
    var stale=vector("14-");
    CodelistValueVerifier.validate("recovery",stale.get("request"));
    CodelistValueVerifier.validate("recovery",stale.get("completion"));
    CodelistRecoveryApi.correlate(stale.get("request"),stale.get("completion"));
    assertFalse(stale.get("completion").has("value"));
  }

  @Test void groupingScopeAndAdmission()throws Exception{
    var repo=new CodelistPendingRepository(null,Base64.getEncoder().encodeToString(new byte[32]),5100);
    var groups=new HashSet<String>();
    var occurrences=new HashSet<String>();
    var capacity=vector("18-").get("capacity");
    for(int i=0;i<capacity.path("retained").asInt();i++){
      groups.add(repo.protect(List.of("a","source","unit","field","property","family","code")));
      occurrences.add(repo.protect(List.of("a","source",i,"8","property","path","observation")));
    }
    assertEquals(1,groups.size());
    assertEquals(5000,occurrences.size());
    assertFalse(groups.contains(repo.protect(List.of("b","source","unit","field","property","family","code"))));
    assertFalse(CodelistPendingRepository.admits(5000,capacity.path("incoming").asInt(),capacity.path("limit").asInt()));
  }
}
