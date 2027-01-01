package it.comune.trieste.ouf.udp;

import jakarta.servlet.http.HttpServletRequest;
import java.util.*;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/**
 * The sender must tell a conflict that ends alone from a definitive one. Adds the code to the body of the
 * 409 answers of the RAW and row routes: same status, same other fields as the standard error page.
 * Temporary: UDP_RAW_REFERENCE_CHANGED, UDP_LOT_PREDECESSOR_PENDING. Every other code is definitive.
 */
@RestControllerAdvice(assignableTypes={RuntimeLakeApi.class,LotApi.class,LotGroupApi.class,HandoffApi.class})
final class RuntimeConflicts {
  @ExceptionHandler(ResponseStatusException.class)
  ResponseEntity<Map<String,Object>> conflict(ResponseStatusException failure,HttpServletRequest request){
    if(failure.getStatusCode().value()!=409)throw failure; // Spring continues with the usual handling.
    String reason=failure.getReason();
    var body=new LinkedHashMap<String,Object>();
    body.put("timestamp",new Date());
    body.put("status",409);
    body.put("error",HttpStatus.CONFLICT.getReasonPhrase());
    body.put("path",request.getRequestURI());
    body.put("code",reason!=null && reason.matches("UDP_[A-Z0-9_]{1,80}")?reason:"UDP_CONFLICT");
    return ResponseEntity.status(409).contentType(MediaType.APPLICATION_JSON).body(body);
  }
}
