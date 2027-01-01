package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistV2.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;

/** UDP transport projections. Keep the owner's closed published and value documents intact. */
final class CodelistV2Profiles {
  private static final FrozenContractValidator VALIDATOR=new FrozenContractValidator(JSON);
  private static final Map<String,JsonNode> DOCUMENTS=new java.util.concurrent.ConcurrentHashMap<>();
  // One for each document: every element of a lot is validated.
  private static final Map<String,SchemaRules> RULES=new java.util.concurrent.ConcurrentHashMap<>();

  private static void refs(JsonNode node){
    if(node.has("$ref"))((ObjectNode)node).put("$ref",str(node,"$ref").replace("#/$defs/","#/$defs/v2/$defs/"));
    node.forEach(CodelistV2Profiles::refs);
  }

  private static void descriptor(JsonNode doc,boolean mapping,JsonNode schema){
    ArrayNode variants=(ArrayNode)doc.at("/$defs/codelist/oneOf");
    var extra=mapping?"approval":"evidenceRef";
    ObjectNode published=schema.at("/$defs/published").deepCopy();
    refs(published);
    ((ArrayNode)published.get("required")).add(extra);
    ((ObjectNode)published.get("properties")).set(extra,variants.get(1).at("/properties/"+extra));
    variants.set(1,published);
  }

  static JsonNode profile(String kind,JsonNode original){
    return profile(kind,original,false);
  }

  static JsonNode profile(String kind,JsonNode original,boolean third){
    return DOCUMENTS.computeIfAbsent(kind+third,ignored->{
      var k=kind;
      var schema=third?Third.SCHEMA:SCHEMA;
      ObjectNode doc=original.deepCopy();
      JsonNode defs=doc.get("$defs");
      if("exchange".equals(k)){
        descriptor(defs.get("bundle"),true,schema);
        descriptor(defs.get("model"),false,schema);
        for(var name:List.of("nativeCsv","nativeApi","proof","checkUDP","checkINGESTION_RUNTIME",
            "manifestRequest","pageRequest","artifact"))
          ((ObjectNode)defs.get(name).at("/properties/extensions")).putArray("const").add(third?V3:V2);
        ((ObjectNode)defs.at("/pageRequest/properties/ordinal")).put("maximum",65535);
      }else if("handoff".equals(k)){
        var proofs=(ObjectNode)defs.at("/lotHandoff/properties/payload/properties/codeResolutions/patternProperties");
        String pattern=proofs.fieldNames().next();
        var options=proofs.putObject(pattern).putArray("oneOf");
        options.addObject().put("$ref","#/$defs/v2/$defs/value");
        options.addObject().put("type","array").put("minItems",1).put("maxItems",1)
            .putObject("items").put("$ref","#/$defs/v2/$defs/value");
      }else descriptor(doc,"bundle".equals(k),schema);
      ObjectNode v2=schema.deepCopy();
      refs(v2);
      ((ObjectNode)defs).set("v2",v2);
      return doc;
    });
  }

  static void validate(String kind,String original,JsonNode body){
    validate(kind,original,body,false);
  }
  static void validate(String kind,String original,JsonNode body,boolean third){
    String key=kind+third;
    var rules=RULES.get(key);
    if(rules==null){
      var doc=profile(kind,CodelistValueVerifier.schema(original),third);
      rules="handoff".equals(kind)?VALIDATOR.fragment(doc,"lotHandoff"):VALIDATOR.document(doc);
      RULES.put(key,rules);
    }
    rules.validate(body);
  }

  static void expect(JsonNode document,String stage,boolean v2,boolean supported){
    var message=JSON.createObjectNode().put("stage",stage);
    message.set("extensions",document.get("extensions"));
    negotiate(message,stage,v2?(third(document)?V3:V2):V1,supported);
  }

  static boolean thirdHandoff(JsonNode payload){
    for(var item:payload.path("codeResolutions"))if(third(CodelistPendingService.single(item)))return true;
    return false;
  }
  static boolean handoff(JsonNode payload){
    for(var item:payload.path("codeResolutions"))if(value(CodelistPendingService.single(item)))return true;
    return false;
  }
}
