package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

import java.text.Normalizer;

/** Closed documents for the private reference routes. Transport decoding is shared with lots. */
final class ReferenceWire {
  static final long MAX=9007199254740991L;
  static final String UUID_RE="[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}";
  static final String PROFILE="[a-z][a-z0-9_-]{0,31}";
  static final String AUTH="AUTHORITY", INVALID="DEFINITION_INVALID", BAD_PROFILE="PROFILE_INVALID";
  static final class Error extends RuntimeException {
    final int status;
    Error(int status,String code){super("REFERENCE_"+code);this.status=status;}
  }
  static void need(boolean condition,int status,String code){
    if(!condition)throw new Error(status,code);
  }
  static void form(boolean ok){need(ok,400,"ARGUMENTS");}
  static void fields(JsonNode n,String names){
    String[] keys=names.split(" ");
    form(n.isObject() && n.size()==keys.length);
    for(String k:keys)form(n.has(k));
  }
  static String text(JsonNode n){
    form(n.isTextual() && !n.textValue().isBlank() && n.textValue().chars().noneMatch(Character::isISOControl));
    return n.textValue();
  }
  static String id(JsonNode n,String key){
    String s=text(n.path(key));
    form(s.matches(UUID_RE) && !s.equals(new UUID(0,0).toString()));
    return s;
  }
  static String digest(JsonNode n,String key){
    String s=text(n.path(key));
    form(s.matches("sha256:[0-9a-f]{64}"));
    return s;
  }
  static long integer(JsonNode n,long min,long max){
    form(n.isIntegralNumber() && n.canConvertToLong() && n.longValue()>=min && n.longValue()<=max);
    return n.longValue();
  }
  static String iri(JsonNode n){
    String s=text(n);
    form(s.codePointCount(0,s.length())<=256 && java.net.URI.create(s).isAbsolute());
    return s;
  }
  static String normalized(JsonNode n){
    form(n.isTextual());
    var s=n.textValue();
    form(!s.isEmpty() && s.codePointCount(0,s.length())<=64 && Normalizer.isNormalized(s,Normalizer.Form.NFC)
        && !s.contains("\u0000"));
    return s;
  }
  static void array(JsonNode a,int min,int max){form(a.isArray() && a.size()>=min && a.size()<=max);}
  static void source(JsonNode n){
    String tenant=text(n.path("tenant"));
    form(tenant.codePointCount(0,tenant.length())<=256);
    sourceId(n.path("sourceId"));
  }
  static void keys(JsonNode q){
    fields(q,"contract binding recordType targetType targetSourceId relationIri cursor");
    form("ReferenceKeysV1".equals(q.path("contract").textValue()));
    var b=q.get("binding");
    fields(b,"tenant sourceId practiceRef revision configurationHash ruleId");
    source(b);id(b,"practiceRef");id(b,"ruleId");digest(b,"configurationHash");
    integer(b.get("revision"),1,Integer.MAX_VALUE);
    iri(q.get("recordType"));
    for(String name:List.of("targetType","relationIri"))if(q.hasNonNull(name))iri(q.get(name));
    if(q.hasNonNull("targetSourceId"))sourceId(q.get("targetSourceId"));
    if(q.hasNonNull("cursor"))form(text(q.get("cursor")).length()<=512);
  }
  static void sourceId(JsonNode n){
    String value=text(n);
    form(value.matches("csv-"+UUID_RE) && !value.equals("csv-"+new UUID(0,0)));
  }
  static void event(JsonNode e){
    fields(e,"eventId action binding previewHash decisionRef");
    id(e,"eventId");id(e,"decisionRef");digest(e,"previewHash");
    form(Set.of("INSTALL","REVOKE").contains(text(e.get("action"))));
    binding(e.get("binding"));
  }
  static void lookup(JsonNode q){
    fields(q,"tenant sourceId eventId bodyHash");
    source(q);id(q,"eventId");digest(q,"bodyHash");
  }
  static void binding(JsonNode b){
    fields(b,"contract tenant sourceId practiceRef revision configurationHash ruleId expectedVersion spec");
    form("ReferenceBindingV1".equals(b.get("contract").textValue()));
    source(b);id(b,"practiceRef");id(b,"ruleId");digest(b,"configurationHash");
    integer(b.get("revision"),1,Integer.MAX_VALUE);integer(b.get("expectedVersion"),0,MAX-1);
    var s=b.get("spec");
    fields(s,"definitionId definitionVersion definitionHash direction target profileId components separator placeholders visibility precisionConfirmed");
    id(s,"definitionId");integer(s.get("definitionVersion"),1,MAX);digest(s,"definitionHash");
    form(Set.of("OUTBOUND","INBOUND").contains(text(s.get("direction"))));
    var target=s.get("target");
    fields(target,"sourceId type");
    if(!target.get("sourceId").isNull())sourceId(target.get("sourceId"));
    iri(target.get("type"));
    form(text(s.get("profileId")).matches(PROFILE));
    array(s.get("components"),1,16);
    var ordinals=new HashSet<Long>();
    for(var c:s.get("components")){
      fields(c,"ordinal from to");
      form(ordinals.add(integer(c.get("ordinal"),0,511)));
      iri(c.get("from"));iri(c.get("to"));
    }
    var sep=s.get("separator");
    if(!sep.isNull()){
      form(sep.isTextual() && !sep.textValue().isEmpty() && sep.textValue().length()<=8
          && sep.textValue().chars().noneMatch(Character::isISOControl));
      need(s.get("components").size()==1,422,BAD_PROFILE);
    }
    array(s.get("placeholders"),0,32);
    var seen=new HashSet<String>();
    for(var p:s.get("placeholders"))form(seen.add(normalized(p)));
    form(Set.of("RESTRICTED","FOLLOW_COLUMNS").contains(text(s.get("visibility"))) && s.get("precisionConfirmed").isBoolean());
  }

  static JsonNode profile(JsonNode s,JsonNode d){
    fields(d,"contract definitionId version revisionId origin iri inverseIri domain range maxOut maxIn profiles");
    id(d,"definitionId");id(d,"revisionId");integer(d.get("version"),1,MAX);
    need("ReferenceDefinitionV1".equals(d.get("contract").textValue()) && hash(d).equals(str(s,"definitionHash"))
        && d.get("definitionId").equals(s.get("definitionId"))
        && d.get("version").longValue()==s.get("definitionVersion").longValue()
        && Set.of("ouf","ontopia").contains(text(d.get("origin"))),422,INVALID);
    for(var k:List.of("iri","inverseIri","domain","range"))iri(d.get(k));
    for(var k:List.of("maxOut","maxIn"))if(d.hasNonNull(k))integer(d.get(k),0,Integer.MAX_VALUE);
    need(d.get("INBOUND".equals(str(s,"direction"))?"domain":"range").equals(s.at("/target/type")),422,INVALID);
    array(d.get("profiles"),1,32);
    var ids=new HashSet<String>();
    JsonNode selected=null;
    for(var p:d.get("profiles")){
      fields(p,"id modes context aliases precise");
      String name=text(p.get("id"));
      form(name.matches(PROFILE) && ids.add(name) && p.get("precise").isBoolean());
      var modes=p.get("modes");
      array(modes,1,16);
      for(var m:modes)LotReferences.Mode.parse(text(m));
      array(p.get("context"),0,modes.size());
      long last=-1;
      for(var c:p.get("context"))last=integer(c,last+1,modes.size()-1);
      array(p.get("aliases"),0,256);
      for(var a:p.get("aliases")){
        fields(a,"component from to");
        integer(a.get("component"),0,modes.size()-1);
        normalized(a.get("from"));normalized(a.get("to"));
      }
      aliases(p);
      if(name.equals(str(s,"profileId")))selected=p;
    }
    need(selected!=null && selected.get("modes").size()==s.get("components").size(),422,BAD_PROFILE);
    need(!selected.get("precise").booleanValue() || s.get("precisionConfirmed").booleanValue(),422,"PRECISION_REQUIRED");
    return selected;
  }

  static List<Map<String,String>> aliases(JsonNode profile){
    var result=new ArrayList<Map<String,String>>();
    for(var m:profile.get("modes"))result.add(new HashMap<>());
    for(var a:profile.get("aliases")){
      int i=a.get("component").intValue();
      var mode=LotReferences.Mode.parse(profile.get("modes").get(i).asText());
      String from=mode.apply(str(a,"from")),to=mode.apply(str(a,"to"));
      need(!from.isEmpty() && !to.isEmpty() && (mode!=LotReferences.Mode.nome || !from.contains(" ")),422,BAD_PROFILE);
      String prior=result.get(i).put(from,to);
      need(prior==null || prior.equals(to),422,BAD_PROFILE);
    }
    for(var map:result)for(var start:map.keySet()){
      var seen=new HashSet<String>();
      for(String key=start;key!=null;key=map.get(key))need(seen.add(key),422,BAD_PROFILE);
    }
    return result.stream().map(Map::copyOf).toList();
  }

  static void page(JsonNode q){
    fields(q,q.has("listId")?"contract listId page":"contract");
    form("ReferenceDoubtsV1".equals(q.get("contract").textValue()));
    if(q.has("listId")){id(q,"listId");integer(q.get("page"),1,1000000);}
  }
  static void command(JsonNode q){
    fields(q,"contract commandKey listId page groupId expectedVersion groupHash choice optionId reason");
    form("ReferenceDecisionV1".equals(q.get("contract").textValue()));
    for(String key:List.of("commandKey","listId","groupId"))id(q,key);
    integer(q.get("page"),1,1000000);integer(q.get("expectedVersion"),1,MAX);digest(q,"groupHash");
    var reason=text(q.get("reason"));
    boolean option=q.hasNonNull("optionId");
    if(option)id(q,"optionId");
    need(switch(text(q.get("choice"))){
      case "SELECT" -> option && Set.of("CONFIRMED_TARGET","CONFIRMED_CONTEXT").contains(reason);
      case "REJECT" -> !option && Set.of("NO_VALID_TARGET","NOT_A_REFERENCE").contains(reason);
      case "REVIEW_RULE" -> !option && Set.of("WRONG_PROFILE","WRONG_TARGET_TYPE","WRONG_CARDINALITY").contains(reason);
      default -> false;
    },422,"CHOICE_INVALID");
  }
}
