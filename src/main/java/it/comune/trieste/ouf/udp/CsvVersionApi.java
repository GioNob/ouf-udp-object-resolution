package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CsvComparison.*;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.time.*;
import java.util.*;
import java.util.concurrent.Semaphore;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.http.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name={"ouf.udp.deferred-visibility.enabled","ouf.udp.csv-version.enabled"},havingValue="true")
final class CsvVersionApi {
  static final String PATH="/api/internal/v1/udp/csv-version/{op:start|group|resume|finish|lookup|differences|lists}";
  private final RuntimeIntakeAuthorization auth;
  private final CsvComparison service;
  private final JdbcClient db;
  private final Semaphore slots=new Semaphore(4);
  @org.springframework.beans.factory.annotation.Autowired org.springframework.core.env.Environment env;
  @org.springframework.beans.factory.annotation.Autowired LotServing lots;
  @org.springframework.beans.factory.annotation.Autowired ServingSnapshot snapshots;

  CsvVersionApi(RuntimeIntakeAuthorization auth,CsvComparison service,JdbcClient db){
    this.auth=auth;
    this.service=service;
    this.db=db;
  }

  @PostMapping(path=PATH,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> receive(@PathVariable("op") String op,HttpServletRequest request){
    try{
      boolean ingestion=op.equals("lists");
      String capability=ingestion?"udp.candidate.write":LotCompatibility.CHECK;
      if(ingestion)auth.admitIngestion(request,capability);
      else auth.admitMapping(request);
      require(request.getQueryString()==null,"ROW_ARGUMENTS");
      if(!slots.tryAcquire())return waiting(5);
      try{
        var bytes=LotControl.boundedBody(request,op.equals("start")?2*MIB:MIB,op.equals("differences"));
        var body=decode(bytes);
        var answer=op.equals("differences")?differences(request,bytes,body):
            service.call(op,body,(operation,start,page)->authorize(request,capability,operation,start,page));
        int status=answer.has("code")?status(str(answer,"code")):200;
        return ResponseEntity.status(status).cacheControl(CacheControl.noStore()).body(answer);
      }finally{slots.release();}
    }catch(Wait pause){return waiting(pause.seconds);}
    catch(PublicationAccessFailure failure){
      if(!failure.retryable())return rejected("CSV_AUTHORITY");
      var due=failure.retryNotBefore();
      return waiting(due==null?5:Math.max(5,Duration.between(Instant.now(),due).getSeconds()+1));
    }catch(ResponseStatusException failure){
      int http=failure.getStatusCode().value();
      if(http==408 || http==425 || http==429 || http>=500){
        return ResponseEntity.status(http==429?429:503).cacheControl(CacheControl.noStore())
            .header(HttpHeaders.RETRY_AFTER,Objects.requireNonNullElse(failure.getHeaders().getFirst(HttpHeaders.RETRY_AFTER),"5"))
            .body(Map.of("status","WAITING","code",http==429?"RATE_LIMITED":"CSV_SERVICE_WAIT"));
      }
      return switch(failure.getStatusCode().value()){
        case 413 -> rejected("UDP_LOT_TOO_LARGE");
        case 400,422 -> badArguments(op);
        default -> rejected("CSV_AUTHORITY");
      };
    }catch(Refusal | Revoked failure){
      return "ROW_ARGUMENTS".equals(failure.getMessage())?badArguments(op):rejected(failure.getMessage());
    }
    catch(SecurityException denied){return rejected("CSV_AUTHORITY");}
    catch(IllegalArgumentException bad){return badArguments(op);}
    catch(DataAccessException | TransactionException failure){
      return LotDatabaseFailure.transientDatabase(failure)?waiting(5):CsvOwnerFailures.database(failure);
    }
  }

  private static ResponseEntity<?> badArguments(String op){
    return op.equals("differences")?ResponseEntity.badRequest().cacheControl(CacheControl.noStore())
        .body(rejected("ROW_ARGUMENTS").getBody()):rejected("ROW_ARGUMENTS");
  }

  private JsonNode differences(HttpServletRequest request,byte[] bytes,JsonNode body){
    service.shape("differences",body);
    var proof=CsvDifferences.verify(request,bytes,body,env,Clock.systemUTC());
    require(auth.ownerBound(request),"CSV_AUTHORITY");
    var viewer=proof.viewer(request);
    var result=ServingSnapshot.read(snapshots,viewer,false,()->service.call("differences",body,(op,start,page)->{
      proof.check(start,page,viewer,lots);
      return authorize(request,LotCompatibility.CHECK,op,start,page);
    }));
    proof.fresh();
    return result;
  }

  private JsonNode authorize(HttpServletRequest request,String capability,String op,JsonNode start,JsonNode page){
    String tenant=str(start,"tenant"),source=str(start,"sourceId"),practice=str(start,"practiceRef");
    require(tenant.equals(auth.require(request,capability,source,practice)),"CSV_AUTHORITY");
    return local(db,op,start,page,request);
  }

  static JsonNode local(JdbcClient db,String op,JsonNode start,JsonNode page,HttpServletRequest request){
    String tenant=str(start,"tenant"),source=str(start,"sourceId"),practice=str(start,"practiceRef");
    ApiQuarantineService.lockSource(db,tenant,source);
    var visibility=new Visibility(db);
    String partition=hash(List.of(tenant,source,str(start,"typeCode"),str(start,"partitionKey")));
    if(visibility.withdrawn(partition) || db.sql("""
        select exists(select from ouf_udp.lot_control where tenant_id=:t and source_id=:s and kind='withdrawal')
        """).param("t",tenant).param("s",source).query(Boolean.class).single())throw new Revoked("CSV_WITHDRAWN");
    if(db.sql("""
        select exists(select from ouf_udp.lot_profile where tenant_id=:t and source_id=:s and revoked and bundle_ref=:r)
          or exists(select from ouf_udp.lot_v62 where tenant_id=:t and source_id=:s and applies
            and (bundle_ref=:r or version_id=:practice) and wire_body::jsonb->>'allowed'='false')
        """).param("t",tenant).param("s",source).param("r",start.at("/destination/basePublicationRef").asText(""))
        .param("practice",UUID.fromString(practice))
        .query(Boolean.class).single())throw new Revoked("CSV_AUTHORITY");
    if(!op.equals("finish") || page!=null || !start.has("baseGenerationRef"))return JSON.getNodeFactory().nullNode();
    var data=visibility.dataSet(tenant,source,start.at("/destination/basePublicationRef").asText());
    if(data==null){
      // Files without column classification have an implicit empty set of explicit openings.
      if(!db.sql("""
          select exists(select from ouf_udp.lot_current g join ouf_udp.lot_candidate c on c.id=g.candidate_id
            where g.partition_id=:p and c.bundle_ref=:r and g.tenant_id=:t and g.source_id=:s)
          """).param("p",partition).param("r",start.at("/destination/basePublicationRef").asText())
          .param("t",tenant).param("s",source).query(Boolean.class).single())throw new Wait(5);
      return JSON.createObjectNode().put("number",0).put("stateHash",Visibility.Open.NOTHING.hash(false));
    }
    require(partition.equals(data.partition()),"CSV_DRIFT");
    var state=visibility.state(data);
    return JSON.createObjectNode().put("number",state.number()).put("stateHash",state.hash());
  }

  private static int status(String code){
    return switch(code){
      case "CSV_AUTHORITY" -> 403;
      case "CSV_EXPIRED","CSV_WITHDRAWN" -> 410;
      case "CSV_REF","CSV_DRIFT","CSV_GROUP_CONFLICT","CSV_INCOMPLETE","CSV_BASE_CHANGED" -> 409;
      case "UDP_LOT_TOO_LARGE" -> 413;
      default -> 422;
    };
  }
  static ResponseEntity<?> rejected(String code){
    var body=JSON.createObjectNode().put("status","REJECTED").put("code",code);
    if(code.equals("CSV_RENAME"))body.put("instruction","Conferma quale colonna ha cambiato nome");
    if(code.equals("CSV_KEY_CHANGE"))body.put("instruction",
        "Ripristina la chiave e i ruoli precedenti. Se hai un altro elenco, crealo come elenco distinto");
    return ResponseEntity.status(status(code)).cacheControl(CacheControl.noStore()).body(body);
  }
  static ResponseEntity<?> waiting(long seconds){
    return ResponseEntity.status(503).cacheControl(CacheControl.noStore()).header(HttpHeaders.RETRY_AFTER,Long.toString(seconds))
        .body(Map.of("status","WAITING","code","CSV_SERVICE_WAIT"));
  }
}
