package it.comune.trieste.ouf.udp;

import jakarta.servlet.http.HttpServletRequest;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.regex.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController @RequestMapping("/api/udp/v1")
public class ServingApi {
  private static final Pattern PUBLICATION_REF=Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.:-]*:[A-Za-z0-9][A-Za-z0-9_.-]*:sha256:[0-9a-f]{64}");
  private static final List<String> FORBIDDEN=List.of("X-Principal-Type","X-Principal-Subject","X-Tenant-Id","X-Capabilities","X-Allowed-Data-Labels","X-Authorization-Decision-Ref");
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.enabled:false}") private boolean deferred;
  private final GovernedServingService service;public ServingApi(GovernedServingService service){this.service=service;}
  @GetMapping("/objects/{id}") Map<String,Object> current(@PathVariable UUID id,HttpServletRequest r){return service.current(id,context(r));}
  @GetMapping("/objects/{id}/history") GovernedServingService.Page<Map<String,Object>> history(@PathVariable UUID id,@RequestParam(defaultValue="50") int pageSize,@RequestParam(required=false) String cursor,@RequestParam(required=false) OffsetDateTime asOf,HttpServletRequest r){return service.history(id,pageSize,cursor,asOf,context(r));}
  @GetMapping("/objects") GovernedServingService.SearchPage search(@RequestParam String type,@RequestParam(defaultValue="50") int pageSize,@RequestParam(required=false) String cursor,HttpServletRequest r){return service.search(type,pageSize,cursor,context(r));}
  // The mediated MCP request is JSON; keep the same owner-side admission and row filtering as GET.
  @PostMapping("/objects/search") Object searchPost(@RequestBody(required=false) JsonNode body,HttpServletRequest r){
    ObjectSearchReceiptFilter.requireVerifiedReceipt(r,ObjectSearchReceiptFilter.PATH);
    if(deferred && body!=null && body.has("canonicalType")){
      if(r.getQueryString()!=null || !csvSelector(body) || !ObjectSearchReceiptFilter.matchesCsvBody(r,body))
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
      return org.springframework.http.ResponseEntity.ok().cacheControl(org.springframework.http.CacheControl.noStore())
          .body(service.csvReceipt(body,context(r)));
    }
    if(body==null||!body.isObject()||!body.has("type")||!body.get("type").isTextual()||body.get("type").asText().isBlank()||body.get("type").asText().length()>128||body.get("type").asText().contains("*")||body.get("type").asText().contains("%")
      ||body.has("pageSize")&&(!body.get("pageSize").canConvertToInt()||body.get("pageSize").asInt()<1||body.get("pageSize").asInt()>100)
      ||body.has("cursor")&&(!body.get("cursor").isTextual()||body.get("cursor").asText().isBlank()||body.get("cursor").asText().length()>128)
      ||body.has("publicationRef")&&!reference(body.get("publicationRef"))
      ||body.has("practiceRef")&&(!body.has("publicationRef")||!reference(body.get("practiceRef"))))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
    for(var names=body.fieldNames();names.hasNext();)if(!Set.of("type","pageSize","cursor","publicationRef","practiceRef").contains(names.next()))throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
    String publicationRef=body.has("publicationRef")?body.get("publicationRef").asText():null;
    if(publicationRef!=null&&!PUBLICATION_REF.matcher(publicationRef).matches())
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"ONB_API_PLAINTEXT_FORBIDDEN");
    if(body.has("cursor"))try{UUID.fromString(new String(Base64.getUrlDecoder().decode(body.get("cursor").asText()),java.nio.charset.StandardCharsets.UTF_8));}
    catch(IllegalArgumentException invalid){throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_CURSOR_INVALID");}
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
  private static boolean csvSelector(JsonNode body){
    if(!body.isObject() || body.size()!=5 || !body.path("limit").isIntegralNumber()
        || !body.path("limit").canConvertToInt() || body.path("limit").intValue()!=1)return false;
    for(String key:List.of("sourceId","canonicalType","publicationRef","practiceRef"))
      if(!reference(body.path(key)))return false;
    return PUBLICATION_REF.matcher(body.get("publicationRef").textValue()).matches()
        && body.get("practiceRef").textValue().matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}");
  }

  private static boolean reference(JsonNode value){
    return value.isTextual()&&value.asText().matches("[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}");
  }
  @GetMapping("/objects/{id}/relationships") GovernedServingService.Page<Map<String,Object>> relationships(@PathVariable UUID id,@RequestParam(defaultValue="50") int pageSize,@RequestParam(required=false) String cursor,@RequestParam(defaultValue="OUTBOUND") String direction,HttpServletRequest r){return service.relationships(id,pageSize,cursor,direction,context(r));}
  @GetMapping("/objects/{id}/lineage") List<Map<String,Object>> lineage(@PathVariable UUID id,HttpServletRequest r){return service.lineage(id,null,context(r));}
  @GetMapping("/objects/{id}/properties/{property}/lineage") List<Map<String,Object>> propertyLineage(@PathVariable UUID id,@PathVariable String property,HttpServletRequest r){return service.lineage(id,property,context(r));}
  static ServingAuthorizationContext context(HttpServletRequest r){
    for(String h:FORBIDDEN)if(r.getHeader(h)!=null)throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_UNTRUSTED_AUTHORIZATION_HEADER");
    try{var owner=it.comune.trieste.ouf.authorization.OwnerAuthorization.bind(r);
      String correlation=r.getAttribute("ouf.correlationId") instanceof String value&&!value.isBlank()?value:UUID.randomUUID().toString();
      return new ServingAuthorizationContext(owner.principal().actorType().name(),owner.principal().subjectId(),owner.principal().tenantId(),owner.candidates(),Set.of("OPEN","ANONYMOUS","PERSONAL","SENSITIVE","RESTRICTED"),owner.decisionRef(),correlation,owner);
    }catch(SecurityException e){throw new ResponseStatusException(HttpStatus.FORBIDDEN,e.getMessage());}
  }
}
