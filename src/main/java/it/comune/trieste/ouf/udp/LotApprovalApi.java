package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.OwnerAuthorization;
import jakarta.servlet.http.HttpServletRequest;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotApprovalApi {
  private final HumanReviewBrowserGuard browser;
  private final ApiQuarantineService service;

  LotApprovalApi(HumanReviewBrowserGuard browser,ApiQuarantineService service){
    this.browser=browser;
    this.service=service;
  }

  @PostMapping(path="/api/udp/v1/governance/api-quarantine/lots/approvals",consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> approve(HttpServletRequest request){
    browser.require(request,ApiQuarantineService.APPROVE);
    if(Collections.list(request.getHeaders("X-OUF-CSRF")).size()!=1 || request.getQueryString()!=null)
      throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    var input=LotControl.boundedBody(request,65536);
    var owner=OwnerAuthorization.bind(request);
    var actor=TrustedHumanApi.trusted(request);
    var id=service.approveLot(LotContract.decode(input),actor,r->owner.require(ApiQuarantineService.APPROVE,r));
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(Map.of("decisionRef",id));
  }

  @ExceptionHandler(IllegalArgumentException.class)
  ResponseEntity<?> invalid(){return ResponseEntity.unprocessableEntity().build();}
}
