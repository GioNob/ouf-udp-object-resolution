package it.comune.trieste.ouf.udp;

import java.time.*;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

/** Let the submitting durable job own its retry budget. No nested retries or credential details. */
@RestControllerAdvice(assignableTypes={RuntimeLakeApi.class,LotApi.class,LotCompatibility.class,LotControl.class})
final class CsvOwnerFailures {
  @ExceptionHandler({org.springframework.dao.DataAccessException.class,
      org.springframework.transaction.TransactionException.class,java.sql.SQLException.class})
  static <E extends Exception> ResponseEntity<Void> database(E failure) throws E{
    if(!LotDatabaseFailure.transientDatabase(failure))throw failure;
    return unavailable(5);
  }

  @ExceptionHandler(PublicationAccessFailure.class)
  ResponseEntity<Void> failure(PublicationAccessFailure failure){
    if(!failure.retryable())return ResponseEntity.status(403).cacheControl(CacheControl.noStore()).build();
    var due=failure.retryNotBefore();
    long seconds=due==null?5:Math.max(5,Duration.between(Instant.now(),due).getSeconds()+1);
    return unavailable(seconds);
  }

  private static ResponseEntity<Void> unavailable(long seconds){
    return ResponseEntity.status(503).cacheControl(CacheControl.noStore())
        .header(HttpHeaders.RETRY_AFTER,Long.toString(seconds)).build();
  }
}
