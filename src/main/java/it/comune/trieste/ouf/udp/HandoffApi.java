package it.comune.trieste.ouf.udp;

import java.net.URI;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController @RequestMapping("/api/internal/v1/handoffs")
public class HandoffApi {
  private final HandoffIntakeService service;
  private final RuntimeIntakeAuthorization authorization;
  private final ApiConflictOccurrences conflicts;
  public HandoffApi(HandoffIntakeService service,RuntimeIntakeAuthorization authorization,ApiConflictOccurrences conflicts){
    this.service=service;this.authorization=authorization;this.conflicts=conflicts;
  }
  @PostMapping ResponseEntity<HandoffIntakeService.Receipt> accept(@RequestBody Map<String,Object> payload,HttpServletRequest request){var source=HandoffIntakeService.object(payload,"sourceIdentity");authorization.require(request,"udp.candidate.write",source==null?null:HandoffIntakeService.text(source,"sourceId"),HandoffIntakeService.text(payload,"ingestionRunId"));var receipt=service.accept(payload);return ResponseEntity.created(URI.create("/api/internal/v1/handoffs/"+payload.get("handoffId"))).body(receipt);}
  @GetMapping("/outcomes") Map<String,Object> outcomes(@RequestParam String sourceId,@RequestParam String ingestionRunId,
      @RequestParam(defaultValue="0") long after,@RequestParam(defaultValue="100") int limit,HttpServletRequest request){
    if(sourceId.isBlank() || ingestionRunId.isBlank() || after<0 || limit<1 || limit>200)
      throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.BAD_REQUEST,"UDP_OUTCOME_PAGE_INVALID");
    String tenant=authorization.requireOutcomes(request,sourceId,ingestionRunId);
    return service.outcomes(tenant,sourceId,ingestionRunId,after,limit);
  }
  @PostMapping("/{handoffId}/conflicts")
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
    return ResponseEntity.status(201).body(conflicts.report(tenant,report));
  }

  @GetMapping("/{handoffId}") Map<String,Object> get(@PathVariable String handoffId,HttpServletRequest request){
    boolean apiId=handoffId.startsWith("api:");
    if(apiId)authorization.admitOutcomes(request);
    else authorization.admit(request,"udp.candidate.write");
    var row=service.handoff(handoffId);
    String source=String.valueOf(row.get("source_id")),run=String.valueOf(row.get("ingestion_run_id"));
    if(!apiId && (row.containsKey("job_id") || row.containsKey("outcome")))
      authorization.requireOutcomes(request,source,run);
    else authorization.require(request,"udp.candidate.write",source,run);
    return row;
  }
}
