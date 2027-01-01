package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistExchange.*;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** Callbacks from Ingestion. The caller's fence is echoed, never used as a UDP lease. */
@RestController
@ConditionalOnProperty(name={"ouf.udp.codelist-v1-enabled","ouf.udp.codelist-recovery-enabled",
    "ouf.udp.execution.enabled","ouf.udp.deferred-visibility.enabled"},havingValue="true")
final class CodelistReadApi {
  private final RuntimeIntakeAuthorization auth;
  private final JdbcClient db;
  private final TransactionTemplate tx;

  CodelistReadApi(RuntimeIntakeAuthorization auth,JdbcClient db,TransactionTemplate tx){
    this.auth=auth;
    this.db=db;
    this.tx=tx;
  }

  @PostMapping("/api/internal/v1/udp/codelist/read")
  ResponseEntity<?> original(HttpServletRequest request)throws IOException{return handle(READ,request);}

  @PostMapping("/api/internal/v1/udp/codelist/probe")
  ResponseEntity<?> probe(HttpServletRequest request)throws IOException{return handle(PROBE_READ,request);}

  private ResponseEntity<?> handle(CodelistExchange route,HttpServletRequest request)throws IOException{
    try{
      auth.admitCodelist(request,route);
      check(request.getQueryString()==null && request.getHeader("Idempotency-Key")==null);
      if(!"application/json".equalsIgnoreCase(request.getContentType()) || request.getHeader("Content-Encoding")!=null)
        return error(415);
      byte[] raw=request.getInputStream().readNBytes(route.limit(false)+1);
      if(raw.length>route.limit(false))return error(413);
      var body=decode(raw);
      route.request(body);
      var q=body.get("request");
      Runnable authorize=()->{
        auth.admitCodelist(request,route);
        if(!str(q,"tenant").equals(auth.require(request,route.scope(),str(q,"sourceId"),null)))
          throw new ResponseStatusException(HttpStatus.FORBIDDEN);
      };
      authorize.run();
      var answer=tx.execute(status->{
        ApiQuarantineService.lockSource(db,str(q,"tenant"),str(q,"sourceId"));
        authorize.run();
        var result=lookup(route,body);
        route.response(body,result);
        check(result.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length<=route.limit(true));
        RuntimeIntakeAuthorization.beforeCommit(authorize);
        return result;
      });
      return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).cacheControl(CacheControl.noStore()).body(answer);
    }catch(PublicationAccessFailure unavailable){return new CsvOwnerFailures().failure(unavailable);}
    catch(ResponseStatusException denied){return error(denied.getStatusCode().value());}
    catch(IllegalArgumentException | java.time.DateTimeException | FrozenContractValidator.ContractViolation invalid){return error(422);}
    catch(org.springframework.dao.DataAccessException unavailable){return error(503);}
  }

  private static ResponseEntity<?> error(int status){
    return ResponseEntity.status(status).cacheControl(CacheControl.noStore()).build();
  }

  JsonNode lookup(CodelistExchange route,JsonNode body){
    var q=body.get("request");
    // Match the exact durable command before inspecting custody. No cell or progress
    // column is selected on the probe or terminal path.
    var row=db.sql("""
        select r.id,r.fence,case
          when o.status in ('REVOKED','DELETED','SUPERSEDED') then o.status
          when o.status<>'OPEN' or o.version<>r.expected_version then 'SUPERSEDED'
          when origin.revoked or dest.revoked then 'REVOKED'
          when r.state='STALE_TARGET' or exists(select from ouf_udp.codelist_target x
            where x.occurrence_id=o.id and x.target_ref<>r.target_ref offset 0) then 'STALE_TARGET'
          when r.state in ('RUNNING','READY','PROBE','PROBING') and jsonb_exists(r.progress,'context') and exists(
            select from ouf_udp.codelist_target t where t.occurrence_id=o.id and t.version=r.expected_version
              and t.target_ref=r.target_ref and t.original_ref=b.request->>'originalRef'
              and t.source_revision=b.request->>'expectedSourceRevision'
              and t.target_bundle->>'generation'=b.request#>>'{target,generation}'
              and t.target_leaf#>>'{codelist,ruleHash}'=b.request#>>'{target,ruleHash}'
              and t.target_leaf#>>'{codelist,approval,receiptRef}'=b.request#>>'{target,approvalRef}' offset 0)
            then 'CURRENT' end as status
        from ouf_udp.codelist_recovery_operation r
        join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id
        join ouf_udp.codelist_pending_occurrence o on o.id=r.occurrence_id
        join ouf_udp.codelist_property_state s on s.id=o.property_id
        join ouf_udp.lot_profile origin on origin.bundle_ref=s.bundle_ref
        join ouf_udp.lot_profile dest on dest.bundle_ref=r.target_ref
        where r.id=:id and b.request=cast(:q as jsonb) and r.effect_key=:key
          and s.tenant_id=:tenant and s.source_id=:source
          and r.target_ref=b.request#>>'{target,bundleRef}' and s.bundle_ref=b.request#>>'{origin,bundleRef}'
        for share of r,o
        """).param("id",UUID.fromString(str(q,"operationId"))).param("q",q.toString())
        .param("key",str(q,"idempotencyKey")).param("tenant",str(q,"tenant")).param("source",str(q,"sourceId"))
        .query().listOfRows().stream().findFirst().orElseThrow(()->new ResponseStatusException(HttpStatus.CONFLICT));
    String state=(String)row.get("status");
    if(state==null)
      throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    if(route==PROBE_READ || !"CURRENT".equals(state))return answer(route,body,state,null,null,null);
    var live=db.sql("""
        select t.target_bundle::text as bundle,t.target_leaf::text as leaf,
          (r.progress->'context')::text as input
        from ouf_udp.codelist_recovery_operation r
        cross join lateral (select * from ouf_udp.codelist_target x where x.occurrence_id=r.occurrence_id offset 0) t
        where r.id=:id and r.fence=:f and t.version=r.expected_version and t.target_ref=r.target_ref
          and t.original_ref=:ref and t.source_revision=:revision
        """).param("id",row.get("id")).param("f",row.get("fence")).param("ref",str(q,"originalRef"))
        .param("revision",str(q,"expectedSourceRevision")).query().listOfRows().stream().findFirst()
        .orElseThrow(()->new ResponseStatusException(HttpStatus.CONFLICT));
    return answer(route,body,state,read((String)live.get("bundle")),read((String)live.get("leaf")),read((String)live.get("input")));
  }

  static JsonNode answer(CodelistExchange route,JsonNode body,String state,JsonNode bundle,JsonNode leaf,JsonNode input){
    var q=body.get("request");
    var answer=JSON.createObjectNode().put("authorized",true).put("requestHash",hash(q)).put("status",state);
    answer.set("generation",q.at("/target/generation"));
    answer.set("fence",body.get("fence"));
    if(route==PROBE_READ){
      for(String key:List.of("dependency","operation","pin"))answer.set(key,body.get(key));
      if("CURRENT".equals(state))return answer.put("healthy",true);
      check(TERMINAL_STATES.contains(state));
      return answer.put("contract",TERMINAL_PROBE).put("healthy",false);
    }
    if(!"CURRENT".equals(state))return answer;
    CodelistRecoveryApi.bind(q,bundle,leaf);
    for(String key:List.of("origin","target","originalRef"))answer.set(key,q.get(key));
    answer.set("published",leaf.get("codelist"));
    answer.set("descriptor",index(bundle.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef")));
    answer.set("original",input.required("original"));
    answer.set("observedAt",input.required("observedAt"));
    var context=answer.putObject("context");
    var rule=leaf.at("/codelist/rule");
    var description=rule.at("/match/descriptionField");
    var date=rule.at("/validity/field");
    if(description.isTextual())context.set("description",input.get(description.asText()));
    if(date.isTextual())context.set("date",input.get(date.asText()));
    return answer;
  }
}
