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

  private static final JsonNode SCHEMA=manyRows(resource("exchange.schema.json"));
  private static final JsonNode ROUTES=resource("routes.json").get("routes");
  private static final FrozenContractValidator VALIDATOR=new FrozenContractValidator(JSON);
  static final String TERMINAL_PROBE="ouf.codelist.probe-read-terminal.v1";
  static final Set<String> TERMINAL_STATES=Set.of("REVOKED","DELETED","SUPERSEDED","STALE_TARGET");
  private static final SchemaRules CLOSED_READ=closedRead();

  // Local alternative for PROBE_READ only. Keep the frozen readyREAD and the other probes unchanged.
  private static SchemaRules closedRead(){
    ObjectNode closed=SCHEMA.at("/$defs/readyREAD").deepCopy();
    closed.withArray("required").add("contract");
    var properties=(ObjectNode)closed.get("properties");
    properties.putObject("contract").put("const",TERMINAL_PROBE);
    properties.putObject("healthy").put("const",false);
    properties.putObject("status").set("enum",JSON.valueToTree(TERMINAL_STATES));
    ((ObjectNode)properties.get("fence")).put("minimum",1);
    var document=JSON.createObjectNode();
    var definitions=document.putObject("$defs");
    definitions.setAll((ObjectNode)SCHEMA.get("$defs"));
    definitions.set("closedRead",closed);
    return VALIDATOR.fragment(document,"closedRead");
  }

  private static JsonNode resource(String file){
    try(var stream=CodelistExchange.class.getResourceAsStream("/contracts/ouf.codelist-exchange.v1/"+file)){
      return JSON.readTree(Objects.requireNonNull(stream));
    }catch(java.io.IOException e){throw invalid();}
  }

  /**
   * The frozen document describes files of 10000 rows. Larger ones differ only in the two lists of rows and in the
   * limit declared by Onboarding, up to the physical bound. The limit of the installation is checked by the caller.
   */
  private static JsonNode manyRows(JsonNode document){
    var defs=document.required("$defs");
    for(String list:List.of("rowHashes","rowGroups"))
      ((ObjectNode)defs.at("/asset/properties/"+list)).put("maxItems",LotOccurrence.MAX_ROWS);
    var declared=(ObjectNode)defs.at("/nativeCsv/properties/extractionProfile/properties/runtime/properties/execution/properties/maxRows");
    int usual=declared.remove("const").intValue();
    declared.put("type","integer").put("minimum",usual).put("maximum",LotOccurrence.MAX_ROWS);
    return document;
  }

  static void validate(String schema,JsonNode body){VALIDATOR.validateFragment(SCHEMA,schema,body);}
  static void validateV2(String schema,JsonNode body){
    VALIDATOR.validateFragment(CodelistV2Profiles.profile("exchange",SCHEMA,third(body)),schema,body);
  }
  private static boolean third(JsonNode body){
    return CodelistV2.third(body) || CodelistV2.V3.equals(CodelistV2.profile(body.path("mapping")));
  }
  private boolean v2(JsonNode request){
    return request!=null && (this==CHECK_U?CodelistV2.bundle(request.path("mapping")):CodelistV2.extension(request));
  }

  private JsonNode route(){return ROUTES.get(name());}
  String path(){return str(route(),"path");}
  String scope(){return str(route(),"scope");}
  int limit(boolean response){return route().get(response?"responseBytes":"requestBytes").intValue();}
  int limit(boolean response,JsonNode request){return v2(request)?2*1024*1024:limit(response);}

  byte[] request(JsonNode body){
    byte[] bytes=body.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
    boolean v2=v2(body);
    // A candidate carries a hash and a group for every row of its file.
    boolean version=this==CHECK_U && body.path("asset").has("version");
    if(version)CsvComparison.asset(body.get("asset"));
    int limit=version?LotOccurrence.bodyLimit(body.at("/asset/rows").intValue())
        :v2 && this==CHECK_U?LotOccurrence.bodyLimit(body.at("/asset/rowHashes").size()):limit(false,body);
    if(v2 && bytes.length>limit)throw new CodelistV2.Limit();
    check(bytes.length<=limit);
    boolean choice=this==CHECK_U && body.path("mapping").has(CsvColumnAccess.CHOICE);
    if(v2){
      check(this==CHECK_U || this==MANIFEST_U || this==PAGE_U || this==ARTIFACT_U_evidence || this==ARTIFACT_U_receipt);
      if(this==CHECK_U){
        CodelistV2Profiles.expect(body.path("publication"),"CHECK",true,true);
        CodelistV2Profiles.expect(body.path("evidence"),"CHECK",true,true);
      }
    }
    if(choice || version){
      var schema=(ObjectNode)(v2?CodelistV2Profiles.profile("exchange",SCHEMA,third(body)):SCHEMA).deepCopy();
      var defs=(ObjectNode)schema.get("$defs");
      // Resolve the closed asset against its own document. All other definitions stay pinned.
      if(version)defs.putObject("asset").put("type","object");
      if(choice){
        defs.set("bundle",CsvColumnAccess.choiceSchema(defs.get("bundle")));
        var proof=(ObjectNode)defs.at("/proof/properties");
        proof.set("thsApproval",CsvColumnAccess.choiceSchema(proof.get("thsApproval")));
      }
      VALIDATOR.validateFragment(schema,str(route(),"request"),body);
    }else if(v2){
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
    if(status==202 && !v2(request)){
      check(route().path("pending").asBoolean() && bytes.length==0 &&
          headers.allValues("Cache-Control").equals(List.of("no-store")));
    }
    var delays=headers.allValues("Retry-After");
    if(status!=200 || v2(request) && !delays.isEmpty()){
      String delay=delays.size()==1?delays.getFirst():null;
      throw v2(request)?PublicationAccessFailure.codelistV2(status,delay,now)
          :PublicationAccessFailure.codelist(status,delay,now);
    }
    if(v2(request) && bytes.length>limit(true,request))throw new CodelistV2.Limit();
    check(bytes.length<=limit(true,request) && headers.allValues("Content-Type").equals(List.of("application/json"))
        && headers.allValues("Cache-Control").equals(List.of("no-store")) && delays.isEmpty());
    var result=decode(bytes);
    response(request,result);
    return result;
  }

  void response(JsonNode body,JsonNode answer){
    if(v2(body)){
      if(this==CHECK_U){
        check(third(body)==third(answer));
        validateV2("checkUDP",answer);
        same(body.get("mapping"),answer,"bundleHash","configRevision","configurationHash");
      }else{
        if(this==MANIFEST_U || this==PAGE_U){
          check(third(body)==third(answer));
          if(this==MANIFEST_U){
            CodelistV2Index.manifest(answer);
            CodelistV2Index.integrity(body.get("indexHash").equals(answer.get("indexHash")),"CODELIST_INDEX_HASH");
            same(body,answer,"indexRef");
          }else{
            CodelistV2.schema("page",answer);
            same(body,answer,"indexRef");
            check(body.get("ordinal").equals(answer.get("number")));
          }
        }else{
          LotCompatibility.exact(answer,"kind","digest","content");
          same(body,answer,"kind");
          var content=answer.get("content");
          var kind=str(body,"kind");
          check(("ARTIFACT_U_"+kind).equals(name()) && !"localMap".equals(kind));
          if("evidence".equals(kind))CodelistV2.evidenceLimit(content);
          if("receipt".equals(kind))check(third(body)==third(content));
          CodelistV2.schema(kind,content);
          check(str(answer,"digest").matches("sha256:[a-f0-9]{64}"));
          CodelistV2Index.integrity(body.get("digest").equals(answer.get("digest"))
              && hash(content).equals(str(body,"digest")),"CODELIST_ARTIFACT_HASH");
          same(body,"receipt".equals(kind)?content:content.get("context"),"tenant","sourceId","generation");
        }
      }
      return;
    }
    if(this==PROBE_READ && answer.has("contract"))CLOSED_READ.validate(answer);
    else if(this!=RECHECK)validate(str(route(),"response"),answer);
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
