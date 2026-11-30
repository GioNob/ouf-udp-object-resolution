package it.comune.trieste.ouf.udp;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController @RequestMapping("/api/internal/v1/handoffs")
public class HandoffApi {
  private final HandoffIntakeService service;private final RuntimeIntakeAuthorization authorization;public HandoffApi(HandoffIntakeService service,RuntimeIntakeAuthorization authorization){this.service=service;this.authorization=authorization;}
  @PostMapping ResponseEntity<HandoffIntakeService.Receipt> accept(@RequestBody byte[] body,HttpServletRequest request){
    var payload=service.decode(body);
    var source=payload.get("sourceIdentity") instanceof Map<?,?> identity?identity:null;
    authorization.require(request,"udp.candidate.write",source==null?null:String.valueOf(source.get("sourceId")),HandoffIntakeService.text(payload,"ingestionRunId"));
    var receipt=service.accept(payload);
    return ResponseEntity.created(URI.create("/api/internal/v1/handoffs/"+payload.get("handoffId"))).body(receipt);
  }
  @ExceptionHandler(RowPropertyProvenance.Failure.class)
  ResponseEntity<Map<String,String>> invalidProvenance(RowPropertyProvenance.Failure failure){
    int status="UDP_HANDOFF_JSON_INVALID".equals(failure.getMessage())?400:422;
    return ResponseEntity.status(status).body(Map.of("code",failure.getMessage(),"message",failure.description()));
  }
  @ExceptionHandler(PublicationAccessFailure.class)
  ResponseEntity<Map<String,String>> publicationFailure(PublicationAccessFailure failure){
    var response=ResponseEntity.status(failure.retryable()?503:422);
    if(failure.retryable()&&failure.retryNotBefore()!=null){
      long delay=Duration.between(Instant.now(),failure.retryNotBefore()).toSeconds()+1;
      response.header("Retry-After",Long.toString(Math.max(0,delay)));
    }
    return response.body(Map.of("code",failure.getMessage(),"message",
        failure.retryable()?"Il bundle approvato è temporaneamente indisponibile.":"Impossibile verificare il bundle approvato."));
  }
  @GetMapping("/{handoffId}") Map<String,Object> get(@PathVariable String handoffId,HttpServletRequest request){authorization.admit(request,"udp.candidate.write");var row=service.handoff(handoffId);authorization.require(request,"udp.candidate.write",String.valueOf(row.get("source_id")),String.valueOf(row.get("ingestion_run_id")));return row;}
}
