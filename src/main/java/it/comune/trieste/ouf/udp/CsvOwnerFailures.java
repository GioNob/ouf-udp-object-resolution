package it.comune.trieste.ouf.udp;

import java.time.*;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

/** Let the submitting durable job own its retry budget. No nested retries or credential details. */
@RestControllerAdvice(assignableTypes={RuntimeLakeApi.class,LotApi.class,LotGroupApi.class,LotCompatibility.class,LotControl.class,
    LakeOriginalCustodyApi.class})
final class CsvOwnerFailures {
  // Spring searches local handlers (including nested causes) before advice.
  // Resolve the database exception before a nested validation or authorization error.
  interface DatabaseHandler {
    @ExceptionHandler({CsvComparison.Refusal.class,CsvComparison.Revoked.class})
    default ResponseEntity<?> csvRefusal(RuntimeException failure){
      return CsvVersionApi.rejected(failure.getMessage());
    }

    @ExceptionHandler(CsvComparison.Wait.class)
    default ResponseEntity<?> csvWait(CsvComparison.Wait failure){
      return CsvVersionApi.waiting(failure.seconds);
    }

    @ExceptionHandler(CodelistV2.Unsupported.class)
    default ResponseEntity<?> unsupported(){
      return ResponseEntity.unprocessableEntity().cacheControl(CacheControl.noStore())
          .body(java.util.Map.of("code",CodelistV2.UNSUPPORTED));
    }

    @ExceptionHandler(CodelistV2.MemoryLimit.class)
    default ResponseEntity<?> memoryLimit(CodelistV2.MemoryLimit failure){
      return ResponseEntity.unprocessableEntity().cacheControl(CacheControl.noStore())
          .body(java.util.Map.of("code",failure.getMessage()));
    }

    @ExceptionHandler(CsvColumnAccess.Conflict.class)
    default ResponseEntity<?> propertyConflict(CsvColumnAccess.Conflict failure){
      return ResponseEntity.unprocessableEntity().body(java.util.Map.of("code",failure.getMessage(),"reason",failure.reason));
    }

    @ExceptionHandler({org.springframework.dao.DataAccessException.class,
        org.springframework.transaction.TransactionException.class,java.sql.SQLException.class})
    default ResponseEntity<Void> databaseFailure(Exception failure){
      return database(failure);
    }
  }

  static ResponseEntity<Void> database(Exception failure){
    return LotDatabaseFailure.transientDatabase(failure) ? unavailable(5)
        : ResponseEntity.internalServerError().cacheControl(CacheControl.noStore()).build();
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
