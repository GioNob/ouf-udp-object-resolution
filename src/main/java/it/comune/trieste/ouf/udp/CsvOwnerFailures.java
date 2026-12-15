package it.comune.trieste.ouf.udp;

import java.time.*;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

/** Let the submitting durable job own its retry budget. No nested retries or credential details. */
@RestControllerAdvice(assignableTypes={RuntimeLakeApi.class,LotApi.class,LotCompatibility.class})
final class CsvOwnerFailures {
  @ExceptionHandler(PublicationAccessFailure.class)
  ResponseEntity<Void> failure(PublicationAccessFailure failure){
    if(!failure.retryable())return ResponseEntity.status(403).cacheControl(CacheControl.noStore()).build();
    var due=failure.retryNotBefore();
    long seconds=due==null?5:Math.max(5,Duration.between(Instant.now(),due).getSeconds()+1);
    return ResponseEntity.status(503).cacheControl(CacheControl.noStore())
        .header(HttpHeaders.RETRY_AFTER,Long.toString(seconds)).build();
  }
}