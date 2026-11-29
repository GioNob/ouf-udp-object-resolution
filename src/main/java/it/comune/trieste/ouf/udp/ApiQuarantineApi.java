package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.OwnerAuthorization;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.util.Map;
import java.util.UUID;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/udp/v1/governance/api-quarantine/jobs")
public class ApiQuarantineApi {
  private final ApiQuarantineService service;
  private final HumanReviewBrowserGuard browser;

  public ApiQuarantineApi(ApiQuarantineService service, HumanReviewBrowserGuard browser) {
    this.service = service;
    this.browser = browser;
  }

  @ModelAttribute
  void noStore(HttpServletResponse response) {
    response.setHeader("Cache-Control","no-store");
    response.setHeader("Vary","Authorization, Cookie");
  }

  @GetMapping("/{id}")
  Map<String,Object> review(@PathVariable UUID id, HttpServletRequest request) {
    var owner = OwnerAuthorization.bind(request);
    var actor = admission(request, owner);
    var review = service.review(id, actor, resource->owner.require(ApiQuarantineService.READ,resource));
    String token = browser.token(request);
    return token == null ? Map.of("review",review) : Map.of("review",review,"csrfToken",token);
  }

  @PostMapping("/{id}/decisions")
  Map<String,UUID> decide(@PathVariable UUID id, @RequestBody ApiQuarantineService.Decision body, HttpServletRequest request) {
    browser.require(request);
    var owner = OwnerAuthorization.bind(request);
    var actor = admission(request, owner);
    return Map.of("decisionId",service.decide(id,body,actor,resource->owner.require(ApiQuarantineService.capability(body),resource)));
  }

  private static TrustedHumanContext admission(HttpServletRequest request, OwnerAuthorization owner) {
    var trusted = TrustedHumanApi.trusted(request);
    return new TrustedHumanContext(trusted.actorType(),trusted.subject(),trusted.tenantId(),owner.candidates(),
        trusted.authorizationDecisionRef(),trusted.correlationId());
  }
}
