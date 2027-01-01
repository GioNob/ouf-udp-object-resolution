package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.http.*;
import org.springframework.web.server.ResponseStatusException;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/udp/v1/objects")
public class RelatedSearchApi implements CsvOwnerFailures.DatabaseHandler {
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.links-choice:false}") boolean linksChoice;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.references.onboarding-enabled:false}") boolean references;
  private final ObjectMapper json;
  private final RelatedSearchService service;

  public RelatedSearchApi(RelatedSearchService service,ObjectMapper json) { this.service=service; this.json=json; }

  @PostMapping("/related-search")
  Object relatedSearch(@RequestBody JsonNode body,HttpServletRequest request) {
    if(linksChoice && body.has("canonicalType")){
      ObjectSearchReceiptFilter.requireVerifiedReceipt(request,ObjectSearchReceiptFilter.RELATED_PATH);
      boolean selector=body.size()==4 ? ServingApi.csvIdentity(body) : ServingApi.csvSelector(body);
      if(request.getQueryString()!=null || !selector
          || !ObjectSearchReceiptFilter.matchesCsvBody(request,body))
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(service.csvCount(body,ServingApi.context(request)));
    }
    if(!(body instanceof ObjectNode input))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_RELATED_SEARCH_INPUT_INVALID");
    // Keep the signed body intact. Session context is not part of the graph query.
    ObjectNode query=input.deepCopy();
    query.remove("applicationSessionRef");
    alias(query,"anchorTypeCode","anchorType");
    alias(query,"targetTypeCodes","targetTypes");
    alias(query,"limit","maxResults");
    try{
      var inputPlan=json.treeToValue(query,RelatedSearchService.Request.class);
      var auth=ServingApi.context(request);
      String cursor=request.getHeader("X-OUF-Continuation");
      return cursor==null?service.search(inputPlan,auth):service.search(inputPlan,auth,cursor);
    }
    catch(PageCursor.Invalid stale){
      // The links changed under the reader: the Gateway and MCP know this code and restart from the first page.
      if(!references)throw stale;
      return ReferenceApi.rejected(409,"REFERENCE_CURSOR_STALE");
    }
    catch(com.fasterxml.jackson.core.JsonProcessingException malformed){
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_RELATED_SEARCH_INPUT_INVALID");
    }
  }

  private static void alias(ObjectNode query,String name,String field){
    JsonNode value=query.remove(name);
    if(value==null)return;
    if(query.has(field) && !value.equals(query.get(field)))
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_RELATED_SEARCH_INPUT_INVALID");
    query.set(field,value);
  }
}
