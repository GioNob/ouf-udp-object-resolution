package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import java.util.concurrent.Semaphore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

/** Bulk routes of ouf.lot-bulk.v1. Off by default: without this bean the paths do not exist. */
@RestController
@ConditionalOnProperty(name={"ouf.udp.deferred-visibility.enabled","ouf.udp.lot-bulk.enabled"},havingValue="true")
final class LotGroupApi implements CsvOwnerFailures.DatabaseHandler {
  private static final String CAPABILITY="udp.candidate.write";
  private final RuntimeIntakeAuthorization auth;
  private final LotGroupIntake intake;
  // Each request holds its whole body in memory, and a connection while it writes.
  private final Semaphore slots;

  LotGroupApi(RuntimeIntakeAuthorization auth,LotGroupIntake intake,@Value("${ouf.udp.lot-bulk.max-in-flight:8}") int inFlight){
    this.auth=auth;
    this.intake=intake;
    slots=new Semaphore(inFlight);
  }

  @PostMapping(path=LotBulk.MANIFESTS)
  ResponseEntity<?> manifest(HttpServletRequest request){
    return admitted(request,LotBulk.MANIFEST_BYTES,(body,headers)->{
      String tenant=tenant(request,headers);
      var m=intake.bulk.manifest(body,headers);
      return intake.announce(m,tenant,auth.ownerBound(request),()->tenant(request,headers));
    });
  }

  @PostMapping(path=LotBulk.GROUPS)
  ResponseEntity<?> group(HttpServletRequest request){
    return admitted(request,LotBulk.GROUP_BYTES,(body,headers)->{
      String tenant=tenant(request,headers);
      var g=intake.bulk.group(body,headers,lot->intake.issued(lot,headers,tenant));
      return intake.receive(g,headers,body.length,tenant,auth.ownerBound(request),()->tenant(request,headers));
    });
  }

  private interface Work { JsonNode run(byte[] body,LotBulk.Headers headers); }

  private ResponseEntity<?> admitted(HttpServletRequest request,int limit,Work work){
    auth.admitIngestion(request,CAPABILITY);
    if(!slots.tryAcquire())return ResponseEntity.status(503).cacheControl(CacheControl.noStore())
        .header(HttpHeaders.RETRY_AFTER,"1").build();
    try{
      byte[] body=LotBulk.body(request,limit);
      return ResponseEntity.ok(work.run(body,LotBulk.headers(request,body)));
    }finally{slots.release();}
  }

  private String tenant(HttpServletRequest request,LotBulk.Headers headers){
    return auth.require(request,CAPABILITY,headers.source(),headers.run());
  }

  @ExceptionHandler(LotBulk.Refused.class)
  ResponseEntity<?> refused(LotBulk.Refused failure){
    return ResponseEntity.status(failure.status).body(Map.of("code",failure.code));
  }

  @ExceptionHandler({IllegalArgumentException.class,FrozenContractValidator.ContractViolation.class})
  ResponseEntity<?> invalid(){
    return ResponseEntity.unprocessableEntity().body(Map.of("code","UDP_LOT_INVALID"));
  }
}
