package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.*;
import org.springframework.web.server.ResponseStatusException;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/udp/v1/objects")
public class RelatedSearchApi implements CsvOwnerFailures.DatabaseHandler {
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.links-choice:false}") boolean linksChoice;
  private final ObjectMapper json;
  private final RelatedSearchService service;

  public RelatedSearchApi(RelatedSearchService service,ObjectMapper json) { this.service=service; this.json=json; }

  @PostMapping("/related-search")
  Object relatedSearch(@RequestBody JsonNode body,HttpServletRequest request) {
    if(linksChoice && body.has("canonicalType")){
      ObjectSearchReceiptFilter.requireVerifiedReceipt(request,ObjectSearchReceiptFilter.RELATED_PATH);
      if(request.getQueryString()!=null || !ServingApi.csvSelector(body)
          || !ObjectSearchReceiptFilter.matchesCsvBody(request,body))
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_INVALID_SEARCH_REQUEST");
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(service.csvCount(body,ServingApi.context(request)));
    }
    try{return service.search(json.treeToValue(body,RelatedSearchService.Request.class),ServingApi.context(request));}
    catch(com.fasterxml.jackson.core.JsonProcessingException malformed){
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_RELATED_SEARCH_INPUT_INVALID");
    }
  }
}
