package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.OwnerAuthorization;
import jakarta.servlet.http.HttpServletRequest;
import java.util.UUID;
import org.springframework.web.bind.annotation.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

@RestController
@ConditionalOnProperty(name="ouf.udp.materialization-recovery.enabled",havingValue="true")
@RequestMapping("/api/udp/v1/governance/materialization/jobs")
public class MaterializationRecoveryApi {
  private final MaterializationRecoveryService recovery;
  public MaterializationRecoveryApi(MaterializationRecoveryService recovery){this.recovery=recovery;}
  @ExceptionHandler(MaterializationRecoveryService.Unavailable.class)
  org.springframework.http.ResponseEntity<?> unavailable(MaterializationRecoveryService.Unavailable failure){
    return org.springframework.http.ResponseEntity.status(503).headers(failure.getHeaders())
        .body(java.util.Map.of("code",failure.getReason()));
  }
  @GetMapping
  MaterializationRecoveryService.Page list(@RequestParam(defaultValue="20") int limit,
      @RequestParam(required=false) String cursor,HttpServletRequest request){
    var trusted=TrustedHumanApi.trusted(request);var owner=OwnerAuthorization.bind(request);
    return recovery.list(limit,cursor,admission(trusted,owner),
        resource->owner.decide(MaterializationRecoveryService.CAPABILITY,resource).allowed());
  }
  @GetMapping("/{id}")
  MaterializationRecoveryService.Review review(@PathVariable UUID id,HttpServletRequest request){
    var trusted=TrustedHumanApi.trusted(request);var owner=OwnerAuthorization.bind(request);
    var actor=admission(trusted,owner);
    return recovery.review(id,actor,resource->owner.require(MaterializationRecoveryService.CAPABILITY,resource));
  }
  @PostMapping("/{id}/retry")
  MaterializationRecoveryService.Receipt retry(@PathVariable UUID id,
      @RequestBody MaterializationRecoveryService.Request body,HttpServletRequest request){
    var trusted=TrustedHumanApi.trusted(request);var owner=OwnerAuthorization.bind(request);
    var actor=admission(trusted,owner);
    return recovery.retry(id,body,actor,resource->owner.require(MaterializationRecoveryService.CAPABILITY,resource));
  }
  /** Descriptor/scope admission only; the service must require the exact job and RAW label. */
  private static TrustedHumanContext admission(TrustedHumanContext trusted,OwnerAuthorization owner){
    return new TrustedHumanContext(trusted.actorType(),trusted.subject(),trusted.tenantId(),
        owner.candidates(),trusted.authorizationDecisionRef(),trusted.correlationId());
  }
}
