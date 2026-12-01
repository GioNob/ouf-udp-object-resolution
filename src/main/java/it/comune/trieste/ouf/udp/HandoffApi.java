package it.comune.trieste.ouf.udp;

import java.time.Duration;
import java.time.Instant;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.util.UriComponentsBuilder;

@RestController
public class HandoffApi {
  static final String LEGACY_PATH = "/api/internal/v1/handoffs";
  static final String ROW_V1_PATH = "/rc3/row/v1/handoff";

  private final HandoffIntakeService service;private final RuntimeIntakeAuthorization authorization;public HandoffApi(HandoffIntakeService service,RuntimeIntakeAuthorization authorization){this.service=service;this.authorization=authorization;}
  @PostMapping(LEGACY_PATH)
  ResponseEntity<HandoffIntakeService.Receipt> accept(@RequestBody byte[] body,HttpServletRequest request){
    var payload=authorizedPayload(body,request);
    return created(payload,service.accept(payload));
  }
  @PostMapping(ROW_V1_PATH)
  ResponseEntity<HandoffIntakeService.Receipt> acceptRowV1(@RequestBody byte[] body,HttpServletRequest request){
    var payload=authorizedPayload(body,request);
    return created(payload,service.acceptRowV1(payload));
  }
  private Map<String,Object> authorizedPayload(byte[] body,HttpServletRequest request){
    var payload=service.decode(body);
    var source=payload.get("sourceIdentity") instanceof Map<?,?> identity?identity:null;
    authorization.require(request,"udp.candidate.write",source==null?null:String.valueOf(source.get("sourceId")),HandoffIntakeService.text(payload,"ingestionRunId"));
    return payload;
  }
  private ResponseEntity<HandoffIntakeService.Receipt> created(Map<String,Object> payload,HandoffIntakeService.Receipt receipt){
    return ResponseEntity.created(UriComponentsBuilder.fromPath(LEGACY_PATH)
        .pathSegment((String)payload.get("handoffId")).build().encode().toUri()).body(receipt);
  }
  @ExceptionHandler(FrozenContractValidator.ContractViolation.class)
  ResponseEntity<Map<String,String>> invalidHandoff(FrozenContractValidator.ContractViolation failure){
    int status="UDP_CONTRACT_INVALID".equals(failure.safeCode())?422:500;
    return ResponseEntity.status(status).body(Map.of("code",failure.safeCode()));
  }
  @ExceptionHandler(org.springframework.http.converter.HttpMessageNotReadableException.class)
  ResponseEntity<Map<String,String>> unreadableHandoff(){
    return ResponseEntity.badRequest().body(Map.of("code","UDP_HANDOFF_JSON_INVALID"));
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
  @GetMapping(LEGACY_PATH+"/{handoffId}") Map<String,Object> get(@PathVariable String handoffId,HttpServletRequest request){authorization.admit(request,"udp.candidate.write");var row=service.handoff(handoffId);authorization.require(request,"udp.candidate.write",String.valueOf(row.get("source_id")),String.valueOf(row.get("ingestion_run_id")));return row;}
}
