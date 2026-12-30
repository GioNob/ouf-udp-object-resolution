package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotCompatibility.exact;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Locale;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotHeadApi implements CsvOwnerFailures.DatabaseHandler {
  static final String PATH="/api/internal/v1/udp/lot-head/{reader:INGESTION|ONBOARDING|AUTHORIZATION}";
  static final String QUARANTINE="/api/internal/v1/udp/lot-quarantine/ONBOARDING";
  private final RuntimeIntakeAuthorization auth;
  private final LotHead head;

  LotHeadApi(RuntimeIntakeAuthorization auth,LotHead head){
    this.auth=auth;
    this.head=head;
  }

  @PostMapping(path=PATH,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> read(@PathVariable("reader") String reader,HttpServletRequest request){
    return read(reader,request,"head",head::readHead);
  }

  @PostMapping(path=QUARANTINE,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> quarantine(HttpServletRequest request){
    return read("ONBOARDING",request,"quarantine",head::quarantine);
  }

  private ResponseEntity<?> read(String reader,HttpServletRequest request,String operation,
                                 java.util.function.Function<JsonNode,JsonNode> lookup){
    return response(()->{
      // The route fixes the role. CSV checks the producer again after the database read.
      String capability="ouf.udp.lot."+reader.toLowerCase(Locale.ROOT)+"."+operation+".read";
      auth.admitPeriodic(request,reader,capability);
      var query=body(request);
      exact(query,"scope","partitionKey");
      var scope=query.get("scope");
      exact(scope,"tenant","sourceId","typeCode","bundleRef","bundleVersion");
      for(String field:java.util.List.of("tenant","sourceId","typeCode","bundleRef","bundleVersion"))str(scope,field);
      str(query,"partitionKey");
      String tenant=auth.require(request,capability,str(scope,"sourceId"),null);
      if(!tenant.equals(str(scope,"tenant")))throw LotHead.denied();
      boolean owner=auth.ownerBound(request);
      if(owner)head.requireOwner(scope);
      JsonNode result;
      try{result=lookup.apply(query);}
      catch(LotHead.InstallHeld held){
        if(owner)auth.require(request,capability,str(scope,"sourceId"),null);
        throw held;
      }
      if(owner)auth.require(request,capability,str(scope,"sourceId"),null);
      return result;
    });
  }

  static JsonNode body(HttpServletRequest request){
    var bytes=LotControl.boundedBody(request,4096);
    check(request.getQueryString()==null && request.getHeader("Idempotency-Key")==null);
    check(bytes.length>0);
    check(bytes.length<3 || bytes[0]!=(byte)0xef || bytes[1]!=(byte)0xbb || bytes[2]!=(byte)0xbf);
    return decode(bytes);
  }

  static ResponseEntity<?> response(java.util.function.Supplier<JsonNode> operation){
    try{
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(operation.get());
    }catch(CodelistV2.Unsupported unsupported){
      return ResponseEntity.unprocessableEntity().cacheControl(CacheControl.noStore())
          .body(java.util.Map.of("code",CodelistV2.UNSUPPORTED));
    }catch(PublicationAccessFailure unavailable){
      return new CsvOwnerFailures().failure(unavailable);
    }catch(IllegalArgumentException malformed){
      return ResponseEntity.badRequest().cacheControl(CacheControl.noStore()).build();
    }catch(LotHead.InstallHeld held){
      var problem=held.getReason()==null?java.util.Map.of("code",LotRetry.INSTALL_HELD)
          :java.util.Map.of("code",LotRetry.INSTALL_HELD,"reason",held.getReason());
      return ResponseEntity.status(HttpStatus.CONFLICT).contentType(MediaType.APPLICATION_PROBLEM_JSON)
          .cacheControl(CacheControl.noStore()).body(problem);
    }catch(ResponseStatusException denied){
      var response=ResponseEntity.status(denied.getStatusCode()).headers(denied.getHeaders()).cacheControl(CacheControl.noStore());
      if(denied.getStatusCode().value()==503)response.header(HttpHeaders.RETRY_AFTER,denied instanceof LotHead.Installing?"1":"5");
      return response.build();
    }catch(org.springframework.dao.DataAccessException | org.springframework.transaction.TransactionException failure){
      return CsvOwnerFailures.database(failure);
    }
  }
}
