package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;

/** Read-only Ingestion exchange. Replays always carry the same operation and original reference. */
final class CodelistRecoveryApi {
  static String key(JsonNode request){
    return hash(List.of(str(request,"occurrenceId"),str(request,"expectedSourceRevision"),
        str(request.get("target"),"ruleHash")));
  }
  static ObjectNode request(Map<String,Object> row,Instant now){
    var leaf=read((String)row.get("leaf_json"));
    var published=leaf.get("codelist");
    var rule=published.get("rule");
    var proof=read((String)row.get("proof_json"));
    var request=JSON.createObjectNode().put("contract","ouf.codelist.recovery.v1")
        .put("eventType","RECHECK_REQUESTED").put("operationId",UUID.randomUUID().toString())
        .put("eventId",UUID.randomUUID().toString()).put("createdAt",now.toString())
        .put("tenant",(String)row.get("tenant_id")).put("sourceId",(String)row.get("source_id"))
        .put("occurrenceId",row.get("occurrence_id").toString()).put("pendingId",row.get("pending_id").toString())
        .put("expectedSourceRevision",(String)row.get("source_revision"))
        .put("expectedOccurrenceVersion",((Number)row.get("version")).longValue())
        .put("field",str(rule,"field")).put("propertyIri",str(rule,"propertyIri"))
        .put("originalRef",(String)row.get("original_ref")).put("trigger","RULE_UPDATED");
    request.set("referenceDate",proof.get("referenceDate"));
    request.putObject("origin").put("bundleRef",(String)row.get("bundle_ref"))
        .put("ruleId",str(proof,"ruleId")).put("ruleVersion",proof.path("ruleVersion").asLong());
    request.putObject("target").put("bundleRef",(String)row.get("target_ref"))
        .put("generation",(String)row.get("generation")).put("ruleId",str(rule,"ruleId"))
        .put("ruleVersion",rule.path("ruleVersion").asLong()).put("ruleHash",str(published,"ruleHash"))
        .put("indexHash",str(rule.get("vocabulary"),"indexHash")).put("approvalRef",str(published.get("approval"),"receiptRef"));
    request.put("idempotencyKey",key(request));
    CodelistValueVerifier.validate("recovery",request);
    return request;
  }

  static void reconcile(JsonNode request,JsonNode response){
    CodelistValueVerifier.validate("recovery",request);
    CodelistValueVerifier.validate("recovery",response);
    check("RECHECK_COMPLETED".equals(str(response,"eventType")));
    CodelistValueVerifier.same(request,response,"operationId","idempotencyKey","tenant","sourceId","occurrenceId",
        "expectedSourceRevision","expectedOccurrenceVersion");
    check(key(request).equals(str(response,"idempotencyKey")) &&
        request.at("/target/bundleRef").equals(response.get("targetBundleRef")));
    if(response.has("value")){
      var proof=response.get("value");
      CodelistValueVerifier.same(request,proof,"field","propertyIri");
      CodelistValueVerifier.same(request.get("target"),proof,"ruleId","ruleVersion","ruleHash");
    }
  }
}
