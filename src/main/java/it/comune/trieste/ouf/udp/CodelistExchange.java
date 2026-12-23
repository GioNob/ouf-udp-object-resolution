package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.same;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpHeaders;
import java.time.Instant;
import java.util.*;

/** Only routes owned or consumed by UDP. Resolve fragments in the frozen document. */
enum CodelistExchange {
  CHECK_U, READ, PROBE_READ, RECHECK, PROBE_RECHECK, MANIFEST_U, PAGE_U,
  ARTIFACT_U_receipt, ARTIFACT_U_evidence, ARTIFACT_U_localMap;

  private static final JsonNode SCHEMA=resource("exchange.schema.json");
  private static final JsonNode ROUTES=resource("routes.json").get("routes");
  private static final FrozenContractValidator VALIDATOR=new FrozenContractValidator(JSON);

  private static JsonNode resource(String file){
    try(var stream=CodelistExchange.class.getResourceAsStream("/contracts/ouf.codelist-exchange.v1/"+file)){
      return JSON.readTree(Objects.requireNonNull(stream));
    }catch(java.io.IOException e){throw invalid();}
  }

  static void validate(String schema,JsonNode body){VALIDATOR.validateFragment(SCHEMA,schema,body);}
  static void validateV2(String schema,JsonNode body){
    VALIDATOR.validateFragment(CodelistV2Profiles.profile("exchange",SCHEMA),schema,body);
  }
  private boolean v2(JsonNode request){
    return request!=null && (this==CHECK_U?CodelistV2.bundle(request.path("mapping")):CodelistV2.extension(request));
  }

  private JsonNode route(){return ROUTES.get(name());}
  String path(){return str(route(),"path");}
  String scope(){return str(route(),"scope");}
  int limit(boolean response){return route().get(response?"responseBytes":"requestBytes").intValue();}

  byte[] request(JsonNode body){
    byte[] bytes=body.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    check(bytes.length<=limit(false));
    if(v2(body)){
      check(this==CHECK_U || this==MANIFEST_U || this==PAGE_U || this==ARTIFACT_U_evidence || this==ARTIFACT_U_receipt);
      if(this==CHECK_U){
        CodelistV2Profiles.expect(body.path("publication"),"CHECK",true,true);
        CodelistV2Profiles.expect(body.path("evidence"),"CHECK",true,true);
      }
      validateV2(str(route(),"request"),body);
    }else if(this!=RECHECK)validate(str(route(),"request"),body);
    switch(this){
      case RECHECK -> CodelistRecoveryApi.validate(body);
      case PROBE_RECHECK,PROBE_READ,READ -> CodelistRecoveryApi.validate(body.get("request"));
      case CHECK_U -> {
        var b=body.get("mapping");
        var p=body.get("publication");
        check(CodelistValueVerifier.present(b));
        same(b,body.get("evidence"),"scope","generation","bundleHash","configurationHash","configRevision");
        check(unsigned(p,"checksum").equals(str(p,"checksum")) &&
            unsigned(b,"bundleHash").equals(str(b,"bundleHash")) &&
            str(b.get("scope"),"bundleRef").equals(str(p,"bundleId")+":"+p.get("bundleVersion").asText()+":"+str(p,"checksum")));
      }
      default -> {}
    }
    return bytes;
  }

  JsonNode receive(JsonNode request,int status,HttpHeaders headers,byte[] bytes,Instant now){
    if(status==202){
      check(route().path("pending").asBoolean() && bytes.length==0 &&
          headers.allValues("Cache-Control").equals(List.of("no-store")));
    }
    var delays=headers.allValues("Retry-After");
    if(status!=200){
      String delay=delays.size()==1?delays.getFirst():null;
      var failure=PublicationAccessFailure.codelist(status,delay,now);
      if(v2(request) && failure.retryable() && delay!=null && delay.contains(",")){
        try{failure.serverFloor=PublicationAccessFailure.retryAfter(delay,now);}
        catch(PublicationAccessFailure malformed){/* retain the ordinary backoff */}
      }
      throw failure;
    }
    check(bytes.length<=limit(true) && headers.allValues("Content-Type").equals(List.of("application/json"))
        && headers.allValues("Cache-Control").equals(List.of("no-store")) && delays.isEmpty());
    var result=decode(bytes);
    response(request,result);
    return result;
  }

  void response(JsonNode body,JsonNode answer){
    if(v2(body)){
      if(this==CHECK_U){
        validateV2("checkUDP",answer);
        same(body.get("mapping"),answer,"bundleHash","configRevision","configurationHash");
      }else{
        CodelistV2Profiles.expect(answer,"VERIFY",true,true);
        var content=answer.path("content");
        if(this==MANIFEST_U || this==PAGE_U){
          LotCompatibility.exact(answer,"extensions","content");
          if(this==MANIFEST_U){
            CodelistV2Index.manifest(content);
            same(body,content,"indexHash","indexRef");
          }else{
            CodelistV2.schema("page",content);
            same(body,content,"indexRef");
            check(body.get("ordinal").equals(content.get("number")));
          }
        }else{
          LotCompatibility.exact(answer,"extensions","kind","digest","content");
          same(body,answer,"kind","digest");
          var kind=str(body,"kind");
          check(("ARTIFACT_U_"+kind).equals(name()) && !"localMap".equals(kind));
          CodelistV2.schema(kind,content);
          check(hash(content).equals(str(body,"digest")));
          same(body,"receipt".equals(kind)?content:content.get("context"),"tenant","sourceId","generation");
        }
      }
      return;
    }
    if(this!=RECHECK)validate(str(route(),"response"),answer);
    switch(this){
      case CHECK_U -> same(body.get("mapping"),answer,"bundleHash","configRevision","configurationHash");
      case RECHECK -> CodelistRecoveryApi.reconcile(body,answer);
      case READ,PROBE_READ,PROBE_RECHECK -> {
        var q=body.get("request");
        same(q.get("target"),answer,"generation");
        check(hash(q).equals(str(answer,"requestHash")) && body.get("fence").asLong()==answer.get("fence").asLong());
        if(this!=READ)same(body,answer,"dependency","operation","pin");
        else if("CURRENT".equals(str(answer,"status"))){
          same(q,answer,"origin","target","originalRef");
          check(hash(answer.at("/published/rule")).equals(q.at("/target/ruleHash").asText()));
        }
      }
      case MANIFEST_U -> {
        same(body,answer,"indexHash","indexRef");
        int count=0,ordinal=0;
        for(var page:answer.get("pages")){
          check(page.path("ordinal").asInt()==ordinal++);
          count+=page.path("count").asInt();
        }
        check(count==answer.path("conceptCount").asLong());
      }
      case PAGE_U -> {} // The manifest supplies the page digest.
      default -> {
        same(body,answer,"kind","digest");
        check(hash(answer.get("content")).equals(str(body,"digest")));
        if(this!=ARTIFACT_U_localMap)same(body,answer.get("content"),"tenant","sourceId","generation");
      }
    }
  }

  static ObjectNode probe(JsonNode request,long fence){
    var body=JSON.createObjectNode().put("action","PROBE").put("operation","RECHECK")
        .put("dependency","INGESTION").put("fence",fence);
    body.set("request",request);
    body.putObject("pin");
    return body;
  }
}
