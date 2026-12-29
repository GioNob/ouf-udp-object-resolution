package it.comune.trieste.ouf.udp;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.*;
@RestControllerAdvice
public class OwnerAuthorizationErrors {
 @ExceptionHandler(ReadPolicy.Denied.class)
 ResponseEntity<?> readDenied(){
   return ResponseEntity.status(403).cacheControl(CacheControl.noStore())
       .body(java.util.Map.of("code",ReadPolicy.Denied.CODE));
 }
 @ExceptionHandler(SecurityException.class) ResponseEntity<ProblemDetail> denied(SecurityException error){return ResponseEntity.status(403).body(ProblemDetail.forStatusAndDetail(HttpStatus.FORBIDDEN,"Owner authorization denied"));}
}
