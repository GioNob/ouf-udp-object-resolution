package it.comune.trieste.ouf.udp;

import jakarta.servlet.http.HttpServletRequest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.regex.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController @RequestMapping("/api/udp/v1")
public class ServingApi {
  private static final Pattern PUBLICATION_REF=Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.:-]*:[A-Za-z0-9][A-Za-z0-9_.-]*:sha256:[0-9a-f]{64}");
  private static final List<String> FORBIDDEN=List.of("X-Principal-Type","X-Principal-Subject","X-Tenant-Id","X-Capabilities","X-Allowed-Data-Labels","X-Authorization-Decision-Ref");
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.enabled:false}") private boolean deferred;
  private final GovernedServingService service;public ServingApi(GovernedServingService service){this.service=service;}
  @ExceptionHandler(PageCursor.Invalid.class)
  @ResponseStatus(HttpStatus.BAD_REQUEST)
  void invalidCursor(){}
  @GetMapping("/objects/{id}") Map<String,Object> current(@PathVariable UUID id,HttpServletRequest r){return service.current(id,context(r));}
  @GetMapping("/objects/{id}/history") GovernedServingService.Page<Map<String,Object>> history(@PathVariable UUID id,@RequestParam(defaultValue="50") int pageSize,@RequestParam(required=false) String cursor,@RequestParam(required=false) OffsetDateTime asOf,HttpServletRequest r){return service.history(id,pageSize,cursor,asOf,context(r));}
  @GetMapping("/objects") GovernedServingService.SearchPage search(@RequestParam String type,@RequestParam(defaultValue="50") int pageSize,@RequestParam(required=false) String cursor,HttpServletRequest r){return service.search(type,pageSize,cursor,context(r));}
  // The mediated MCP request is JSON; keep the same owner-side admission and row filtering as GET.
  @PostMapping("/objects/search") Object searchPost(@RequestBody(required=false) JsonNode body,HttpServletRequest r){
    ObjectSearchReceiptFilter.requireVerifiedReceipt(r,ObjectSearchReceiptFilter.PATH);
    if(deferred && body!=null && body.has("canonicalType")){
      if(r.getQueryString()!=null || !csvSelector(body) || !ObjectSearchReceiptFilter.matchesCsvBody(r,body))
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
      var auth=context(r);
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(auth.release(service.csvReceipt(body,auth)));
    }
    if(body==null||!body.isObject()||!body.has("type")||!body.get("type").isTextual()||body.get("type").asText().isBlank()||body.get("type").asText().length()>128||body.get("type").asText().contains("*")||body.get("type").asText().contains("%")
      ||body.has("pageSize")&&(!body.get("pageSize").isIntegralNumber()||!body.get("pageSize").canConvertToInt()||body.get("pageSize").asInt()<1||body.get("pageSize").asInt()>100)
      ||body.has("cursor")&&(!body.get("cursor").isTextual()||body.get("cursor").asText().isBlank()||body.get("cursor").asText().length()>128)
      ||body.has("publicationRef")&&!reference(body.get("publicationRef"))
      ||body.has("practiceRef")&&(!body.has("publicationRef")||!reference(body.get("practiceRef"))))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
    for(var names=body.fieldNames();names.hasNext();)if(!Set.of("type","pageSize","cursor","publicationRef","practiceRef").contains(names.next()))throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
    String publicationRef=body.has("publicationRef")?body.get("publicationRef").asText():null;
    if(publicationRef!=null&&!PUBLICATION_REF.matcher(publicationRef).matches())
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"ONB_API_PLAINTEXT_FORBIDDEN");
    String type=body.get("type").asText();
    int pageSize=body.has("pageSize")?body.get("pageSize").asInt():50;
    String cursor=body.has("cursor")?body.get("cursor").asText():null;
    var auth=context(r);
    // practiceRef is conversation context. The owner scopes serving by the exact publication.
    if(deferred)return service.chatSearch(type,pageSize,cursor,publicationRef,auth);
    return publicationRef!=null
        ?service.search(type,pageSize,cursor,publicationRef,auth)
        :service.search(type,pageSize,cursor,auth);
  }
  static boolean csvSelector(JsonNode body){
    if(!body.isObject() || body.size()!=5 || !body.path("limit").isIntegralNumber()
        || !body.path("limit").canConvertToInt() || body.path("limit").intValue()!=1)return false;
    return csvIdentity(body);
  }

  static boolean csvIdentity(JsonNode body){
    for(String key:List.of("sourceId","canonicalType","publicationRef","practiceRef"))
      if(!reference(body.path(key)))return false;
    return PUBLICATION_REF.matcher(body.get("publicationRef").textValue()).matches()
        && body.get("practiceRef").textValue().matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}");
  }

  private static boolean reference(JsonNode value){
    return value.isTextual()&&value.asText().matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}");
  }

  // Keep the mapping itself absent when disabled, including MVC method negotiation.
  @RestController
  @ConditionalOnProperty(name="ouf.udp.published-data.enabled",havingValue="true")
  static class Published implements CsvOwnerFailures.DatabaseHandler {
    static final String PATH="/api/udp/v1/objects/published";
    private final GovernedServingService service;
    @org.springframework.beans.factory.annotation.Value("${ouf.udp.links-choice:false}") boolean linksChoice;
    @org.springframework.beans.factory.annotation.Autowired(required=false) ConceptLabels concepts;
    Published(GovernedServingService service){this.service=service;}

    @PostMapping(PATH)
    ResponseEntity<?> published(HttpServletRequest request) throws java.io.IOException {
      JsonNode body;
      try{
        if(request.getQueryString()!=null || request.getContentType()==null
            || !"application/json".equalsIgnoreCase(request.getContentType().split(";",2)[0].trim()))return invalid();
        byte[] bytes=request.getInputStream().readNBytes(4097);
        if(bytes.length>4096)return invalid();
        body=LotContract.decode(bytes);
        boolean v2=linksChoice && CsvLinks.CONTRACT.equals(body.path("contract").textValue());
        if(!body.isObject() || !csvIdentity(body)
            || body.size()!=4+(v2?1:0)+(body.has("pageSize")?1:0)+(body.has("cursor")?1:0))return invalid();
        var size=body.path("pageSize");
        if(body.has("pageSize") && (!size.isIntegralNumber() || !size.canConvertToInt()
            || size.intValue()<1 || size.intValue()>100))return invalid();
        if(body.has("cursor") && (!body.get("cursor").isTextual()
            || !body.get("cursor").textValue().matches(v2?"(?:[A-Za-z0-9_-]{107}|[A-Za-z0-9_-]{172})":"[A-Za-z0-9_-]{107}")))return invalid();
      }catch(IllegalArgumentException malformed){return invalid();}
      try{
        var auth=context(request);
        if(!"HUMAN".equals(auth.principalType()))return forbidden();
        auth.requireRead("urban.object.search",new it.comune.trieste.ouf.authorization.ResourceContext(
            "capability",null,auth.tenantId(),null,Map.of()));
        if(!body.has("contract")){
          var page=service.published(body,auth);
          auth.fresh();
          return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(page);
        }
        var page=service.publishedV2(body,auth);
        if(concepts!=null)concepts.publishedNames(page,auth.tenantId(),body.get("sourceId").textValue());
        auth.fresh();
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(page);
      }catch(SecurityException denied){return forbidden();}
      catch(ResponseStatusException error){
        return switch(error.getStatusCode().value()){
          case 400 -> invalid();
          case 403 -> forbidden();
          case 404 -> problem(404,"CSV_GENERATION_NOT_VISIBLE");
          case 409 -> problem(409,"PUBLISHED_DATA_CHANGED");
          case 422 -> problem(422,LotServing.ROW_TOO_LARGE);
          default -> throw error;
        };
      }
    }

    private static ResponseEntity<?> invalid(){return problem(400,"UDP_INVALID_SEARCH_REQUEST");}
    private static ResponseEntity<?> forbidden(){return ResponseEntity.status(403).cacheControl(CacheControl.noStore()).build();}
    private static ResponseEntity<?> problem(int status,String code){
      return ResponseEntity.status(status).cacheControl(CacheControl.noStore()).body(Map.of("code",code));
    }
  }
  @GetMapping("/objects/{id}/relationships") GovernedServingService.Page<Map<String,Object>> relationships(@PathVariable UUID id,@RequestParam(defaultValue="50") int pageSize,@RequestParam(required=false) String cursor,@RequestParam(defaultValue="OUTBOUND") String direction,HttpServletRequest r){return service.relationships(id,pageSize,cursor,direction,context(r));}
  @GetMapping("/objects/{id}/lineage")
  ResponseEntity<?> lineage(@PathVariable UUID id,HttpServletRequest r){
    return lineageResponse(service.lineageResult(id,null,context(r),r.getHeader("X-OUF-Continuation")));
  }
  @GetMapping("/objects/{id}/properties/{property}/lineage")
  ResponseEntity<?> propertyLineage(@PathVariable UUID id,@PathVariable String property,HttpServletRequest r){
    return lineageResponse(service.lineageResult(id,property,context(r),r.getHeader("X-OUF-Continuation")));
  }
  private ResponseEntity<?> lineageResponse(GovernedServingService.Lineage result){
    var response=ResponseEntity.ok().header("X-OUF-Truncated",Boolean.toString(result.truncated()));
    if(result.continuation()!=null)response.header("X-OUF-Partial","true").header("X-OUF-Continuation",result.continuation());
    return response.body(result.items());
  }
  static ServingAuthorizationContext context(HttpServletRequest r){
    for(String h:FORBIDDEN)if(r.getHeader(h)!=null)throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_UNTRUSTED_AUTHORIZATION_HEADER");
    var admitted=ObjectSearchReceiptFilter.admitted(r);
    try{var owner=it.comune.trieste.ouf.authorization.OwnerAuthorization.bind(r);
      String correlation=r.getAttribute("ouf.correlationId") instanceof String value&&!value.isBlank()?value:UUID.randomUUID().toString();
      var decision=it.comune.trieste.ouf.authorization.ServletAuthorization.resolve(r).snapshot();
      var engine=(it.comune.trieste.ouf.authorization.LocalAuthorization)r.getServletContext()
          .getAttribute(it.comune.trieste.ouf.authorization.ServletAuthorization.RUNTIME);
      var proof=new ReadPolicy(engine,owner.principal(),decision);
      if(admitted!=null)proof.admission(admitted);
      return new ServingAuthorizationContext(owner.principal().actorType().name(),owner.principal().subjectId(),owner.principal().tenantId(),owner.candidates(),Set.of("OPEN","ANONYMOUS","PERSONAL","SENSITIVE","RESTRICTED"),owner.decisionRef(),correlation,owner,proof);
    }catch(SecurityException e){
      if("NO_POLICY_BUNDLE".equals(e.getMessage()) || "STALE_POLICY_BUNDLE".equals(e.getMessage()))
        throw LotServing.policyUnavailable(e.getMessage());
      throw new ResponseStatusException(HttpStatus.FORBIDDEN,e.getMessage());
    }catch(RuntimeException verification){
      if(admitted!=null)throw ReadPolicy.unavailable();
      throw verification;
    }
  }
}
