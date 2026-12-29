package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.util.*;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** ouf.codelist-doubts.v1. Absent, not refused, while the switch is off. */
@RestController
@ConditionalOnProperty(name={"ouf.udp.codelist-doubts.enabled","ouf.udp.codelist-v3-enabled",
    "ouf.udp.deferred-visibility.enabled"},havingValue="true")
final class CodelistDoubtsApi {
  private static final String PERSON="/api/udp/v1/governance/codelist/doubts";
  private final CodelistDoubts doubts;
  CodelistDoubtsApi(CodelistDoubts doubts){this.doubts=doubts;}

  @PostMapping(PERSON+"/read") ResponseEntity<?> read(HttpServletRequest request){
    return answer(()->{
      var q=body(request,Set.of("contract"),Set.of("listId","page"));
      malformed(q.has("listId")==q.has("page"));
      var auth=ServingApi.context(request);
      return auth.release(doubts.read(auth,q.has("listId")?uuid(q.get("listId")):null,
          q.has("page")?page(q.get("page")):null));
    });
  }

  @PostMapping(PERSON+"/approve") ResponseEntity<?> approve(HttpServletRequest request){
    return answer(()->{
      var q=body(request,Set.of("contract","listId","page","commandKey","choices"),Set.of());
      malformed(q.get("choices").isArray() && q.get("choices").size()<=CodelistDoubts.PAGE);
      var choices=new ArrayList<CodelistDoubts.Choice>();
      for(var choice:q.get("choices")){
        fields(choice,Set.of("doubtId","iri"),Set.of());
        var iri=choice.get("iri");
        malformed(iri.isNull() || iri.isTextual() && !iri.textValue().isEmpty() && iri.textValue().length()<=2048);
        choices.add(new CodelistDoubts.Choice(uuid(choice.get("doubtId")),iri.textValue()));
      }
      return doubts.approve(ServingApi.context(request),uuid(q.get("listId")),page(q.get("page")),
          uuid(q.get("commandKey")),choices,LotContract.hash(q));
    });
  }

  /** For the chat, only through the receipt of the Gateway: numbers and column titles. */
  @PostMapping(ObjectSearchReceiptFilter.DOUBTS_PATH) ResponseEntity<?> summary(HttpServletRequest request){
    return answer(()->{
      ObjectSearchReceiptFilter.requireVerifiedReceipt(request,ObjectSearchReceiptFilter.DOUBTS_PATH);
      var q=json(request);
      fields(q,Set.of("view"),Set.of());
      malformed(Set.of("NOTICE","SUMMARY").contains(q.get("view").asText()));
      var auth=ServingApi.context(request);
      return doubts.count(auth,q.get("view").asText().equals("NOTICE"));
    });
  }

  private interface Action {JsonNode run()throws java.io.IOException;}
  private static ResponseEntity<?> answer(Action action){
    var failure=HttpStatus.SERVICE_UNAVAILABLE;
    String code="UDP_DOUBTS_UNAVAILABLE";
    try{return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(action.run());}
    catch(ReadPolicy.Denied denied){failure=HttpStatus.FORBIDDEN;code=ReadPolicy.Denied.CODE;}
    catch(SecurityException denied){failure=HttpStatus.FORBIDDEN;code="UDP_AUTHORIZATION_DENIED";}
    catch(ResponseStatusException known){
      if(known.getStatusCode().is4xxClientError()){
        failure=HttpStatus.valueOf(known.getStatusCode().value());
        code=failure==HttpStatus.FORBIDDEN?"UDP_AUTHORIZATION_DENIED":String.valueOf(known.getReason());
      }
    }catch(RuntimeException | java.io.IOException unavailable){
      // The class is enough to diagnose. A message could quote a value.
      org.slf4j.LoggerFactory.getLogger(CodelistDoubtsApi.class)
          .warn("UDP_DOUBTS_UNAVAILABLE {}",unavailable.getClass().getSimpleName());
    }
    var response=ResponseEntity.status(failure).cacheControl(CacheControl.noStore());
    if(failure==HttpStatus.SERVICE_UNAVAILABLE)response.header(HttpHeaders.RETRY_AFTER,"5");
    return response.body(Map.of("code",code));
  }

  private static void malformed(boolean valid){
    if(!valid)throw CodelistDoubts.problem(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_DOUBT_REQUEST_INVALID");
  }
  private static void fields(JsonNode q,Set<String> required,Set<String> optional){
    malformed(q.isObject());
    q.fieldNames().forEachRemaining(k->malformed(required.contains(k) || optional.contains(k)));
    for(var k:required)malformed(q.has(k));
  }
  private static JsonNode json(HttpServletRequest request)throws java.io.IOException{
    malformed(request.getQueryString()==null);
    var bytes=request.getInputStream().readNBytes(131073);
    malformed(bytes.length<=131072);
    JsonNode q=null;
    try{q=LotContract.decode(bytes);}
    catch(RuntimeException invalid){malformed(false);}
    return q;
  }
  private static JsonNode body(HttpServletRequest request,Set<String> required,Set<String> optional)throws java.io.IOException{
    var q=json(request);
    fields(q,required,optional);
    malformed(CodelistDoubts.CONTRACT.equals(q.get("contract").textValue()));
    return q;
  }
  private static UUID uuid(JsonNode value){
    malformed(value.isTextual() && value.textValue().matches("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"));
    return UUID.fromString(value.textValue());
  }
  private static long page(JsonNode value){
    malformed(value.isIntegralNumber() && value.canConvertToLong() && value.longValue()>=1 && value.longValue()<=1000000);
    return value.longValue();
  }
}
