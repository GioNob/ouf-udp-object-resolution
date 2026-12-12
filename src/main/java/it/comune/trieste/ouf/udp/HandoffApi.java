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
  static final String OUTCOMES_PATH = "/api/internal/v1/handoff-outcomes";
  static final String ROW_V1_PATH = "/rc3/row/v1/handoff";

  private final HandoffIntakeService service;
  private final RuntimeIntakeAuthorization authorization;
  private final ApiConflictOccurrences conflicts;
  public HandoffApi(HandoffIntakeService service,RuntimeIntakeAuthorization authorization,ApiConflictOccurrences conflicts){
    this.service=service;this.authorization=authorization;this.conflicts=conflicts;
  }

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
  @GetMapping(OUTCOMES_PATH) Map<String,Object> outcomes(@RequestParam String sourceId,@RequestParam String ingestionRunId,
      @RequestParam(defaultValue="0") long after,@RequestParam(defaultValue="100") int limit,HttpServletRequest request){
    if(sourceId.isBlank() || ingestionRunId.isBlank() || after<0 || limit<1 || limit>200)
      throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.BAD_REQUEST,"UDP_OUTCOME_PAGE_INVALID");
    String tenant=authorization.requireOutcomes(request,sourceId,ingestionRunId);
    return service.outcomes(tenant,sourceId,ingestionRunId,after,limit);
  }
  @PostMapping(LEGACY_PATH+"/{handoffId}/conflicts")
  ResponseEntity<ApiConflictOccurrences.Receipt> conflict(@PathVariable String handoffId,
      @RequestBody ApiConflictOccurrences.Report report,HttpServletRequest request){
    if (report==null || !handoffId.matches("api:[a-f0-9]{64}") || !handoffId.equals(report.handoffId())
        || report.sourceId()==null || report.sourceId().isBlank() || report.ingestionRunId()==null || report.ingestionRunId().isBlank())
      throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.BAD_REQUEST,
          "UDP_API_CONFLICT_EVIDENCE_INVALID");
    String tenant=authorization.requireOutcomes(request,report.sourceId(),report.ingestionRunId());
    if (report.envelope()!=null) {
      if (!(report.envelope().get("ingestionRunId") instanceof String run) || run.isBlank())
        throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.BAD_REQUEST,
            "UDP_API_CONFLICT_EVIDENCE_INVALID");
      authorization.requireOutcomes(request,report.sourceId(),run);
    }
    if(authorization.deferred && service.recordLotPage(tenant,report))
      return ResponseEntity.status(201).cacheControl(org.springframework.http.CacheControl.noStore())
          .body(new ApiConflictOccurrences.Receipt(handoffId,report.occurrenceRef(),report.itemSha256(),true));
    return ResponseEntity.status(201).body(conflicts.report(tenant,report));
  }

  @ModelAttribute
  void preventCaching(jakarta.servlet.http.HttpServletResponse response){
    response.setHeader("Cache-Control","no-store");
  }

  @GetMapping(LEGACY_PATH+"/{handoffId}") Map<String,Object> get(@PathVariable String handoffId,HttpServletRequest request){
    boolean apiId=handoffId.startsWith("api:");
    if(apiId)authorization.admitOutcomes(request);
    else authorization.admit(request,"udp.candidate.write");
    var row=service.handoff(handoffId);
    String source=String.valueOf(row.get("source_id")),run=String.valueOf(row.get("ingestion_run_id"));
    if(apiId || row.containsKey("job_id") || row.containsKey("outcome"))
      authorization.requireOutcomes(request,source,run);
    else authorization.require(request,"udp.candidate.write",source,run);
    return row;
  }
}
