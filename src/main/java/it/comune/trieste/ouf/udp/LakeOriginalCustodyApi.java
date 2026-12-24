package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotCompatibility.*;
import static it.comune.trieste.ouf.udp.LotContract.*;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

/** Tells Onboarding whether the original of one run is safe here. Hash and size, never the bytes. */
@RestController
@ConditionalOnProperty(name={"ouf.udp.deferred-visibility.enabled","ouf.udp.lot-bulk.enabled"},havingValue="true")
final class LakeOriginalCustodyApi implements CsvOwnerFailures.DatabaseHandler {
  static final String PATH="/api/internal/v1/lake/original-custody";
  private static final String CONTRACT="ouf.original-custody.v1",READ="ouf.udp.original-custody.read";
  private final RuntimeIntakeAuthorization auth;
  private final LakeOriginals originals;

  LakeOriginalCustodyApi(RuntimeIntakeAuthorization auth,LakeOriginals originals){
    this.auth=auth;
    this.originals=originals;
  }

  @PostMapping(path=PATH,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> read(HttpServletRequest request){
    return LotHeadApi.response(()->{
      auth.admitPeriodic(request,"ONBOARDING",READ);
      var query=LotHeadApi.body(request);
      exact(query,"contract","sourceId","ingestionRunId");
      check(CONTRACT.equals(str(query,"contract")));
      String source=str(query,"sourceId"),run=uuid(query,"ingestionRunId");
      var custody=originals.custody(auth.requireGranted(request,READ,source),source,run);
      var answer=JSON.createObjectNode().put("contract",CONTRACT).put("sourceId",source).put("ingestionRunId",run)
          .put("state",custody.safe()?"SAFE":"PENDING");
      var list=answer.putArray("originals");
      custody.parts().forEach(part->list.addObject().put("part",part.part()).put("contentHash",part.hash()).put("bytes",part.bytes()));
      return answer;
    });
  }
}
