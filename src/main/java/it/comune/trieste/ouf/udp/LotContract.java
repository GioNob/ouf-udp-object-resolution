package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotContract {
  static final ObjectMapper JSON=new ObjectMapper()
      .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
  private final FrozenContractValidator validator;
  private final JsonNode bundle, localBundle, localModel;
  private final SchemaRules outcome, handoff, item, codedHandoff, held;
  static final String HELD_ROWS="heldRows";
  @org.springframework.beans.factory.annotation.Autowired(required=false) CodelistIndexCache codes;

  @org.springframework.beans.factory.annotation.Autowired(required=false) CodelistPendingRepository pending;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.links-choice:false}")
  boolean linksChoice;

  void checkChoice(JsonNode b){
    if(CsvColumnAccess.choice(b) && !linksChoice)throw CsvColumnAccess.confirmation();
  }

  void publication(JsonNode b){
    checkChoice(b);
    if(!CodelistValueVerifier.present(b))return;
    check(codes!=null && pending!=null);
    if(!codes.active(b))throw new CodelistV2.Disabled();
    pending.protect(b.get("scope"));
  }
  Map<String,CodelistValueVerifier> readers(JsonNode b){
    return codes==null?Map.of():codes.readers(b);
  }

  LotContract(FrozenContractValidator validator) throws IOException {
    this(validator,false);
  }

  @org.springframework.beans.factory.annotation.Autowired
  LotContract(FrozenContractValidator validator,
      @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.csv-local-key-enabled:false}") boolean enabled)
      throws IOException {
    this.validator=validator;
    localBundle=enabled?schema("mapping-bundle.v1.csv-key-128.schema.json"):null;
    localModel=enabled?schema("row-model.v2.csv-key-128.schema.json"):null;
    var doc=schema("lot-outcome.v1.schema.json");
    outcome=validator.local(expand(doc,doc));
    held=validator.document(schema("held-rows.v1.schema.json"));
    var delivery=expand(doc,doc.at("/$defs/lotHandoff"));
    handoff=validator.local(delivery);
    item=validator.local(delivery.at("/properties/item"));
    var coded=JSON.createObjectNode().put("$ref","#/$defs/lotHandoff");
    coded.set("$defs",CodelistValueVerifier.schema("lot-outcome.v1.codelist-v1").get("$defs"));
    codedHandoff=validator.document(coded);
    var mapping=schema("mapping-bundle.v1.schema.json");
    bundle=expand(mapping,mapping);
  }

  private static JsonNode schema(String name) throws IOException {
    try(var in=LotContract.class.getResourceAsStream("/contracts/deferred/ouf."+name)){
      return JSON.readTree(Objects.requireNonNull(in));
    }
  }

  // The two pinned schemas are acyclic. Resolve only their own JSON pointers, once.
  private static JsonNode expand(JsonNode doc,JsonNode node){
    if(node.has("$ref")){
      String ref=node.get("$ref").asText();
      if(!ref.startsWith("#/$defs/") || doc.at(ref.substring(1)).isMissingNode())throw invalid();
      return expand(doc,doc.at(ref.substring(1)));
    }
    if(node.isArray()){
      var array=JSON.createArrayNode();
      node.forEach(child->array.add(expand(doc,child)));
      return array;
    }
    if(!node.isObject())return node;
    var result=JSON.createObjectNode();
    node.fields().forEachRemaining(e->{
      if(!e.getKey().equals("$defs"))result.set(e.getKey(),expand(doc,e.getValue()));
    });
    return result;
  }

  static IllegalArgumentException invalid(){return new IllegalArgumentException("UDP_LOT_INVALID");}
  static void check(boolean ok){if(!ok)throw invalid();}
  static JsonNode decode(byte[] body){
    try{
      var text=new String(body,StandardCharsets.UTF_8);
      // Malformed bytes always become U+FFFD: only a text that contains it needs the strict decoder.
      if(text.indexOf('\uFFFD')>=0)text=StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(body)).toString();
      var node=JSON.readTree(text);
      // Decoding never leaves half a character: only an escape can.
      safe(node,0,text.contains("\\u"));
      return node;
    } catch(IOException | IllegalArgumentException malformed){throw invalid();}
  }
  static JsonNode read(String body){return decode(body.getBytes(StandardCharsets.UTF_8));}
  private static void safe(JsonNode n,int depth){safe(n,depth,true);}
  private static void safe(JsonNode n,int depth,boolean escaped){
    check(depth<=96 && !n.isMissingNode());
    if(n.isNumber())check(n.isIntegralNumber() && n.canConvertToLong()
        && n.longValue()>=-9007199254740991L && n.longValue()<=9007199254740991L);
    if(escaped && n.isTextual())unicode(n.textValue());
    if(escaped)n.fieldNames().forEachRemaining(LotContract::unicode);
    if(n.isContainerNode())for(var child:n)safe(child,depth+1,escaped);
  }
  static void unicode(String s){
    for(int i=0;i<s.length();i++)if(Character.isSurrogate(s.charAt(i))){
      check(Character.isHighSurrogate(s.charAt(i)) && i+1<s.length() && Character.isLowSurrogate(s.charAt(i+1)));
      i++;
    }
  }
  static String hash(Object value){
    var direct=new StringBuilder(512);
    if(written(value,0,direct))return HistoricalContractCatalog.hash(direct.toString());
    // Something unusual: the general way converts it, or says what is wrong.
    JsonNode n=value instanceof JsonNode node?node:JSON.valueToTree(value);
    safe(n,0);
    return HistoricalContractCatalog.hash(canonicalText(n));
  }
  /**
   * The canonical text of a tree, or of lists, maps and simple values around it, checked as {@link #safe} does while it is
   * written: no copy in between. False when a value is not one of the usual ones, and then what was written has no meaning.
   */
  private static boolean written(Object value,int depth,StringBuilder out){
    if(depth>96)return false;
    switch(value){
      case null -> out.append("null");
      case JsonNode node -> {return written(node,depth,out);}
      case String text -> {return written(text,out);}
      case Integer number -> out.append(number.intValue());
      case Long number -> {return written(number.longValue(),out);}
      case Boolean flag -> out.append(flag.booleanValue());
      case List<?> items -> {
        out.append('[');
        boolean first=true;
        for(var item:items){
          if(!first)out.append(',');
          first=false;
          if(!written(item,depth+1,out))return false;
        }
        out.append(']');
      }
      case Map<?,?> members -> {
        var names=new String[members.size()];
        int count=0;
        for(var name:members.keySet()){
          if(!(name instanceof String text))return false;
          names[count++]=text;
        }
        Arrays.sort(names);
        out.append('{');
        for(int i=0;i<count;i++){
          if(i>0)out.append(',');
          if(!written(names[i],out))return false;
          out.append(':');
          if(!written(members.get(names[i]),depth+1,out))return false;
        }
        out.append('}');
      }
      default -> {return false;}
    }
    return true;
  }
  private static boolean written(JsonNode node,int depth,StringBuilder out){
    if(depth>96)return false;
    switch(node.getNodeType()){
      case OBJECT -> {
        var names=new String[node.size()];
        int count=0;
        for(var all=node.fieldNames();all.hasNext();)names[count++]=all.next();
        Arrays.sort(names);
        out.append('{');
        for(int i=0;i<count;i++){
          if(i>0)out.append(',');
          if(!written(names[i],out))return false;
          out.append(':');
          if(!written(node.get(names[i]),depth+1,out))return false;
        }
        out.append('}');
      }
      case ARRAY -> {
        out.append('[');
        for(int i=0;i<node.size();i++){
          if(i>0)out.append(',');
          if(!written(node.get(i),depth+1,out))return false;
        }
        out.append(']');
      }
      case STRING -> {return written(node.textValue(),out);}
      case NUMBER -> {return node.isIntegralNumber() && node.canConvertToLong() && written(node.longValue(),out);}
      case BOOLEAN -> out.append(node.booleanValue());
      case NULL -> out.append("null");
      default -> {return false;}
    }
    return true;
  }
  private static boolean written(long number,StringBuilder out){
    if(number<-9007199254740991L || number>9007199254740991L)return false;
    out.append(number);
    return true;
  }
  private static boolean written(String text,StringBuilder out){
    for(int i=0;i<text.length();i++)if(Character.isSurrogate(text.charAt(i))){
      if(!Character.isHighSurrogate(text.charAt(i)) || i+1==text.length() || !Character.isLowSurrogate(text.charAt(i+1)))return false;
      i++;
    }
    ApiObservation.appendString(text,out);
    return true;
  }
  /** Only for a node that came from {@link #decode}, which has already checked every number and text of it. */
  static String canonicalText(JsonNode decoded){
    var out=new StringBuilder(512);
    ApiObservation.appendCanonical(decoded,out);
    return out.toString();
  }
  static String unsigned(JsonNode node,String key){
    ObjectNode copy=node.deepCopy();
    copy.remove(key);
    return hash(copy);
  }
  static String str(JsonNode n,String k){
    check(n!=null);
    String value=n.path(k).textValue();
    check(value!=null && !value.isBlank());
    return value;
  }
  static Map<String,JsonNode> index(JsonNode items,String key){
    var map=new LinkedHashMap<String,JsonNode>();
    for(var item:items)check(map.put(str(item,key),item)==null);
    return map;
  }

  void handoffShape(JsonNode body){
    if(body.path("payload").has("codeResolutions")){
      if(CodelistV2Profiles.handoff(body.path("payload"))){
        boolean third=CodelistV2Profiles.thirdHandoff(body.path("payload"));
        CodelistV2.require(codes!=null,CodelistV2.UNSUPPORTED);
        if(!(third?codes.supportsV3():codes.supportsV2()))throw new CodelistV2.Disabled();
        CodelistV2Profiles.validate("handoff","lot-outcome.v1.codelist-v1",body,third);
        return;
      }
      codedHandoff.validate(body);
    }else handoff.validate(body);
  }

  void storedItem(JsonNode item){
    this.item.validate(item);
  }

  // What an interface says of its held rows has a contract of its own: the frozen one never knew it.
  private JsonNode withoutHeld(JsonNode body){
    if(!body.has(HELD_ROWS))return body;
    held.validate(body.get(HELD_ROWS));
    ObjectNode frozen=JSON.createObjectNode();
    frozen.setAll((ObjectNode)body);
    frozen.remove(HELD_ROWS);
    return frozen;
  }

  private JsonNode outcomeShape(JsonNode body){
    if(codes==null)return body;
    if(!codes.supportsV3()){
      for(var metric:body.path("measures"))
        if("ouf.codelist.summary.v3".equals(metric.at("/summary/contract").textValue()))throw new CodelistV2.Disabled();
      return body;
    }
    ObjectNode base=body.deepCopy();
    for(var metric:base.path("measures")){
      if(!metric.isObject())throw invalid();
      var summary=((ObjectNode)metric).remove("summary");
      if(summary==null)continue;
      check(summary.size()==7 && "ouf.codelist.summary.v3".equals(str(summary,"contract"))
          && Set.of("VERIFIED","VERIFIED_PARTIAL").contains(str(summary,"status")));
      for(String key:List.of("route","meaning","explanation"))str(summary,key);
      for(String key:List.of("distinct","rows"))
        validator.validateFragment(CodelistV2.Third.SCHEMA,"counts",summary.required(key));
    }
    for(var a:base.path("anomalies"))if("DOUBT".equals(a.path("code").textValue()))
      ((ObjectNode)a).put("code","UNRESOLVED_CODE");
    return base;
  }

  static void verifySummary(JsonNode metric,long doubts){
    var summary=metric.path("summary");
    var coverage=metric.path("coverage");
    check(metric.path("distribution").isArray() && metric.path("distribution").isEmpty());
    for(String key:List.of("distinct","rows")){
      var counts=summary.path(key);
      long positive=counts.path("positive").asLong(-1),negative=counts.path("negative").asLong(-1);
      long doubt=counts.path("doubt").asLong(-1),missing=counts.path("missing").asLong(-1);
      boolean rows="rows".equals(key);
      String suffix=rows?"Rows":"";
      check(positive>=0 && negative>=0 && doubt>=0 && missing>=0
          && positive+negative+doubt+missing==counts.path("total").asLong(-1)
          && positive+negative+doubt==metric.path(rows?"observations":"distinct").asLong(-1)
          && positive==coverage.path("matched"+suffix).asLong(-1)
          && negative+doubt==coverage.path("unmatched"+suffix).asLong(-1)
          && coverage.path("ambiguous"+suffix).asLong(-1)==0);
      if(rows)check(missing==metric.path("missing").asLong(-1) && doubt==doubts
          && (negative+doubt==0?"VERIFIED":"VERIFIED_PARTIAL").equals(str(summary,"status")));
      else for(String kind:List.of("positive","negative","doubt","missing"))
        check(counts.get(kind).longValue()<=summary.path("rows").path(kind).asLong(-1));
    }
  }

  void envelope(JsonNode body,boolean delivery){
    if(!delivery){
      var frozen=withoutHeld(body);
      if(body.has("pendingSummary"))
        validator.validateDocument(CodelistValueVerifier.schema("lot-outcome.v1.codelist-v1"),outcomeShape(frozen));
      else outcome.validate(frozen);
      check(unsigned(body,"outcomeHash").equals(str(body,"outcomeHash")));
      return;
    }
    delivery(body);
    check(hash(body.get("payload")).equals(str(body.get("item"),"payloadHash")));
  }

  /** Every check of a single delivery except the payload hash, which a group verifies while rebuilding it. */
  void delivery(JsonNode body){
    handoffShape(body);
    var item=body.get("item");
    var p=body.get("payload");
    validatePayload(validator,p);
    var lot=body.get("lot");
    var scope=lot.get("scope");
    var identity=p.get("sourceIdentity");
    check(lot.get("ingestionRunId").equals(p.get("ingestionRunId"))
        && scope.get("sourceId").equals(identity.get("sourceId"))
        && scope.get("bundleRef").equals(p.path("contractRefs").path("bundleRef"))
        && (!p.has("tenantId") || scope.get("tenant").equals(p.get("tenantId"))));
    for(String k:List.of("handoffId","lineageId"))check(item.get(k).equals(p.get(k)));
    for(String k:List.of("typeCode","sourceObjectId"))check(item.get(k).equals(identity.get(k)));
    String raw=str(p,"rawObjectRef");
    check(raw.startsWith("lake://") && UUID.fromString(raw.substring(7)).toString().equalsIgnoreCase(raw.substring(7)));
    check(UUID.fromString(str(p,"lineageId")).toString().equalsIgnoreCase(str(p,"lineageId")));
    if(p.has("apiObservation"))check(str(p,"handoffId").matches("api:[0-9a-f]{64}"));
    else check(UUID.fromString(str(p,"handoffId")).toString().equalsIgnoreCase(str(p,"handoffId")));
    LotOccurrence.parse(p);
  }

  // Validate the approval before projection, including leaves and alternatives absent from the mapping.
  void verifyCsvModel(JsonNode model){
    if(localModel==null)return;
    try{validator.validateDocument(localModel,model);}
    catch(FrozenContractValidator.ContractViolation invalid){throw new IllegalArgumentException(CsvLocalKey.INVALID);}
  }

  void verifyStoredMapping(JsonNode b){verifyStoredMapping(b,null);}

  void verifyStoredMapping(JsonNode b,CodelistProgress progress){
    var pins=JSON.createObjectNode();
    pins.set("scope",b.path("scope"));
    pins.set("bundleHash",b.path("bundleHash"));
    pins.set("revision",b.at("/model/revision"));
    binding(b,pins,progress);
  }

  void binding(JsonNode b,JsonNode lot){binding(b,lot,null);}

  private static JsonNode mappingSchema(JsonNode schema,JsonNode b){
    return b.has(CsvColumnAccess.CHOICE)?CsvColumnAccess.choiceSchema(schema):schema;
  }

  private void binding(JsonNode b,JsonNode lot,CodelistProgress progress){
    checkChoice(b);
    boolean controlled=CodelistValueVerifier.present(b);
    if(controlled){
      check(codes!=null && (!CsvLocalKey.present(b) || localBundle!=null));
      codes.version(b);
      var schema=CodelistValueVerifier.schema("mapping-bundle.v1.codelist-v1");
      if(CodelistV2.bundle(b))schema=CodelistV2Profiles.profile("bundle",schema,CodelistV2.V3.equals(CodelistV2.profile(b)));
      validator.validateDocument(mappingSchema(schema,b),b);
    }
    boolean local=localBundle!=null && CsvLocalKey.present(b);
    if(local){
      try{if(!controlled)validator.validateDocument(mappingSchema(localBundle,b),b);}
      catch(FrozenContractValidator.ContractViolation invalid){throw new IllegalArgumentException(CsvLocalKey.INVALID);}
      CsvLocalKey.require("ouf.row-model.v2".equals(b.at("/model/contract").textValue())
          && "CSV".equals(b.at("/source/mode").textValue())
          && "table:0".equals(b.at("/source/unitProfileRef/unitRef").textValue()),CsvLocalKey.INVALID);
      CsvLocalKey.usage(b,b.get("include"));
    }else if(!controlled)validator.validateLocal(mappingSchema(bundle,b),b);
    check(unsigned(b,"bundleHash").equals(str(b,"bundleHash")) && b.get("bundleHash").equals(lot.get("bundleHash"))
        && b.get("scope").equals(lot.get("scope")) && b.at("/model/revision").equals(lot.get("revision"))
        && b.at("/model/approval/basisHash").equals(b.at("/model/binding/basisHash")));
    check("FULL_SNAPSHOT".equals(str(b,"changeRepresentationProfile")));
    boolean schema="SCHEMA".equals(b.at("/source/mode").asText());
    check((schema?"ATTESA_LOTTO":"PASS").equals(b.at("/model/status").asText()));
    var fields=index(b.get("include"),"field");
    var maps=index(b.get("valueMaps"),"valueMapRef");
    for(var m:maps.values()){
      var definition=m.get("definition");
      check(hash(definition).substring(7).equals(str(m,"definitionSha256"))
          && definition.get("targetVocabulary").equals(m.get("targetVocabulary")));
      if("INDEX_REF".equals(definition.path("kind").asText())){
        boolean usedIndex=false;
        for(var leaf:fields.values())if(m.get("valueMapRef").equals(leaf.get("valueMapRef"))){
          check(CodelistValueVerifier.controlled(leaf));
          usedIndex=true;
        }
        check(usedIndex);
        continue;
      }
      String previous="";
      for(var entry:definition.get("entries")){
        String code=str(entry,"code");
        check(code.equals(ValueWhitespace.trim(code)) && previous.compareTo(code)<0);
        previous=code;
      }
    }
    var used=new HashSet<>(Set.of("record"));
    boolean columns=CsvColumnAccess.enabled(b);
    for(var leaf:fields.values()){
      check((columns || Set.of("OPEN","ANONYMOUS").contains(str(leaf,"dataAccessLabel")))
          && "INCLUDE".equals(str(leaf,"action")) && leaf.path("alternatives").isEmpty());
      str(leaf,"accessReason");
      for(var dep:leaf.path("dependsOn"))check(fields.containsKey(dep.asText()));
      used.add(str(leaf.get("target"),"node"));
      if("VALUE_MAP_V2".equals(str(leaf,"reader"))){
        var m=maps.get(str(leaf,"valueMapRef"));
        if(CodelistValueVerifier.controlled(leaf)){
          if(progress==null)codes.load(b,leaf,m);
          else progress.mapping(b,leaf,()->codes.load(b,leaf,m));
          continue;
        }
        var c=leaf.path("codelist");
        check(c.path("propertyIri").equals(leaf.at("/target/propertyIri"))
            && c.path("unmatched").asLong(-1)==0 && c.path("ambiguous").asLong(-1)==0
            && "KEEP_RAW".equals(c.path("unmatchedPolicy").asText()));
        if("PAIR".equals(c.path("criterion").asText())){
          String description=str(c,"descriptionField");
          boolean found=false;
          for(var dep:leaf.path("dependsOn"))found|=description.equals(dep.asText());
          check(found && "IDENTITY".equals(str(fields.get(description),"reader")));
        }
        check(m!=null && leaf.has("codelist") && str(m,"targetVocabulary").equals(
            str(leaf.get("codelist"),"codelistRef")+"@"+str(b.at("/model/catalog"),"publicationSetId")));
      }
    }
    index(b.get("groups"),"id");
    for(var g:b.get("groups")){
      for(var k:g.path("key")){
        var leaf=fields.get(k.asText());
        check(leaf!=null);
        if(!schema)check("record".equals(leaf.at("/target/node").asText())
            && ("IDENTITY".equals(leaf.at("/target/role").asText()) || local && CsvLocalKey.technical(leaf)));
      }
      for(var condition:g.path("when"))check(fields.containsKey(str(condition,"field")));
    }
    var nodes=index(b.get("nodes"),"id");
    for(var node:nodes.values())used.add(str(node,"parent"));
    for(String id:nodes.keySet()){
      var path=new HashSet<String>();
      for(String n=id;nodes.containsKey(n);n=str(nodes.get(n),"parent"))check(path.add(n));
      check(used.contains(id) && !b.get("roots").has(id));
    }
    var expected=new HashMap<String,List<String>>();
    for(var node:nodes.values()){
      int step=0;
      for(var hop:node.get("path")){
        for(var k:hop.get("key"))check(fields.containsKey(k.asText()));
        step++;
        expected.put(str(node,"id")+":"+step,List.of(str(hop,"classIri"),
            hop.get("key").isEmpty()?"OCCURRENCE":"CANONICAL_KEY"));
      }
    }
    for(String root:used)if(!nodes.containsKey(root))
      expected.put(root+":0",List.of(str(b.get("roots"),root),"SOURCE"));
    for(var p:index(b.get("projections"),"typeCode").values()){
      String strategy=str(p,"resolutionStrategy");
      String key=str(p,"node")+":"+p.get("step");
      check(List.of(str(p,"classIri"),strategy).equals(expected.remove(key))
          && ("CANONICAL_KEY".equals(strategy)?"QUARANTINE_RELATION":"NONE").equals(str(p,"onNoMatch")));
      if("record:0".equals(key))check(p.get("typeCode").equals(lot.at("/scope/typeCode")));
    }
    check(expected.isEmpty());
    LotCompatibility.plan(b,linksChoice);
    var required=new HashSet<>(Set.of("KEY_COMPLETENESS_UNIQUENESS","VALUE_COVERAGE","INSTANCE_CARDINALITY","GRAPH_RECONCILIATION"));
    var obligations=new HashSet<String>();
    for(var rule:b.get("obligations")){
      check(Set.of("UDP","INGESTION").contains(str(rule,"owner")));
      String code=str(rule,"code");
      check(obligations.add(hash(rule)));
      if("UDP".equals(str(rule,"owner")))check(Set.of("GRAPH_RECONCILIATION","KEEP_OCCURRENCES").contains(code));
      if(required.contains(code)){
        boolean graph="GRAPH_RECONCILIATION".equals(code);
        check((graph?"UDP":"INGESTION").equals(str(rule,"owner")) && (graph?"GRAPH":"LOT").equals(str(rule,"phase")));
        required.remove(code);
      }
    }
    check(schema?required.isEmpty():b.get("obligations").isEmpty());
  }

  static JsonNode legacyShape(JsonNode p){
    if(!p.has("codeResolutions"))return p;
    // Only read: the members can be the same ones.
    ObjectNode copy=JSON.createObjectNode();
    copy.setAll((ObjectNode)p);
    copy.remove("codeResolutions");
    return copy;
  }
  static void validatePayload(FrozenContractValidator validator,JsonNode p){
    validator.validate("/contracts/rc3/ingestion/handoff-payload-v1.json",legacyShape(p));
    if(!p.has("codeResolutions"))return;
    var proofs=p.path("codeResolutions");
    check(proofs.isObject() && !proofs.isEmpty() && p.path("canonicalPayload").isObject()
        && "UPSERT".equals(str(p,"operation")));
    for(var entry:proofs.properties()){
      var value=CodelistPendingService.single(entry.getValue());
      if(CodelistV2.value(value)){
        CodelistV2.schema("value",value);
        check(entry.getKey().equals(str(value.get("target"),"propertyIri")));
        continue;
      }
      CodelistValueVerifier.validate("value",value);
      check(entry.getKey().equals(str(value,"propertyIri")));
    }
    check(contentHash(p).equals(str(p,"contentHash"))
        && p.get("contentHash").equals(p.path("changeRepresentation").path("canonicalContentHash")));
  }
  static String contentHash(JsonNode p){
    return hash(p.has("codeResolutions")?Map.of("canonicalPayload",p.get("canonicalPayload"),
        "codeResolutions",p.get("codeResolutions")):p.get("canonicalPayload"));
  }

  static Set<String> expectedLabels(JsonNode b,JsonNode access){
    var expected=new HashSet<String>();
    for(var leaf:b.get("include"))expected.add(str(leaf,"dataAccessLabel"));
    if(access!=null)for(var relation:access.get("relations"))expected.add(str(relation,"label"));
    return expected;
  }

  static void payload(JsonNode b,JsonNode p){
    var access=CsvColumnAccess.enabled(b) && !b.path("nodes").isEmpty()?CsvColumnAccess.classification(b):null;
    payload(b,p,expectedLabels(b,access));
  }

  static void payload(JsonNode b,JsonNode p,Set<String> expected){payload(new LotPins(b),p,expected,false);}

  /** @param content true only after {@link #validatePayload}, which verifies the content hash of a payload with coded values */
  static void payload(LotPins pins,JsonNode p,Set<String> expected,boolean content){
    var b=pins.bundle;
    boolean coded=p.has("codeResolutions");
    check(!coded || pins.controlled);
    if(pins.local){
      // §4.8 narrows the generic handoff. Occurrence and canonical properties are closed by parse and the graph.
      LotCompatibility.exact(legacyShape(p),"handoffId","lineageId","ingestionRunId","ingestionId","operation","rawObjectRef",
          "acquiredAt","publicationRef","lotOccurrence","sourceIdentity","contractRefs","dataAccessLabels",
          "changeRepresentation","canonicalPayload","contentHash");
      LotCompatibility.exact(p.get("sourceIdentity"),"sourceId","typeCode","sourceObjectId");
      LotCompatibility.exact(p.get("contractRefs"),"adapterProfileRef","authorityPolicyRef","bundleRef",
          "mappingRefs","semanticPublicationSetRef","sourceSchemaRef");
      LotCompatibility.exact(p.get("changeRepresentation"),"mode","canonicalContentHash");
      for(var label:p.get("dataAccessLabels"))LotCompatibility.exact(label,"labelId");
      // Keep only the producer's UTC instant and the canonical lake locator, including on replay.
      String acquired=str(p,"acquiredAt"),raw=str(p,"rawObjectRef");
      try{check(java.time.Instant.parse(acquired).toString().equals(acquired));}
      catch(java.time.format.DateTimeParseException invalidTime){throw invalid();}
      check(raw.startsWith("lake://") && ("lake://"+UUID.fromString(raw.substring(7))).equals(raw));
    }
    var at=LotOccurrence.parse(p);
    var projection=pins.projections().get(str(p.get("sourceIdentity"),"typeCode"));
    check(projection!=null && at.node().equals(str(projection,"node")) && at.step()==projection.path("step").asInt());
    check(pins.groups().containsKey(at.group()));
    check(pins.schema==p.has("apiObservation"));
    if(pins.csv)LotOccurrence.csvIdentity(p,str(p.get("sourceIdentity"),"sourceObjectId"),content && coded);
    var refs=p.get("contractRefs");
    check(b.path("source").path("sourceSchemaRef").equals(refs.get("sourceSchemaRef"))
        && b.path("model").path("catalog").path("publicationSetId").equals(refs.get("semanticPublicationSetRef"))
        && b.get("authorityPolicyRef").equals(refs.get("authorityPolicyRef"))
        && b.get("changeRepresentationProfile").equals(p.path("changeRepresentation").path("mode")));
    var labels=new HashSet<String>();
    for(var label:p.path("dataAccessLabels"))check(labels.add(str(label,"labelId")));
    if(pins.columns)check(expected.equals(labels));
    else check(labels.containsAll(expected) && Set.of("OPEN","ANONYMOUS").containsAll(labels));
  }

  // Rows whose object is in the lot with another row: nothing is missing.
  private static final Set<String> REPLACED=Set.of("QUARANTINE_DUPLICATE_OBJECT","QUARANTINE_OLDER_OBJECT");
  private static final int HELD_IDS=10_000;

  /** The held rows must be those counted among the excluded ones, and the lists must leave no doubt on an object. */
  private static void held(JsonNode x){
    var held=x.path(HELD_ROWS);
    long rows=held.path("rows").asLong(-1),without=held.path("withoutId").asLong(-1),excluded=0;
    for(var e:x.get("excluded"))if(str(e,"reason").startsWith("QUARANTINE_") && !REPLACED.contains(str(e,"reason")))
      excluded+=e.get("count").longValue();
    check(rows==excluded && without>=0 && without<=rows && held.path("complete").isBoolean());
    var ids=ordered(held.path("ids"));
    var gone=ordered(held.path("excludedIds"));
    check(ids.size()<=rows-without && ids.size()+gone.size()<=HELD_IDS && Collections.disjoint(ids,gone)
        && (gone.isEmpty() || without>0 || !held.get("complete").booleanValue()));
  }
  private static Set<String> ordered(JsonNode ids){
    check(ids.isArray());
    var found=new HashSet<String>();
    String last="";
    for(var id:ids){
      check(id.isTextual() && last.compareTo(id.textValue())<0);
      last=id.textValue();
      found.add(last);
    }
    return found;
  }

  static void report(JsonNode b,JsonNode x){
    boolean complete="COMPLETE".equals(str(x,"status"));
    boolean csv="CSV".equals(b.at("/source/mode").asText());
    check(csv!=x.has(HELD_ROWS));
    if(!csv)held(x);
    check(x.has("pendingSummary")==CodelistValueVerifier.present(b));
    if(csv && complete){
      // Only approved EXCLUDE groups and fixed row codes can account for absent roots.
      check(b.path("obligations").isEmpty() && x.path("results").isEmpty());
      var reasons=new HashSet<String>();
      for(var group:b.get("groups"))if("EXCLUDE".equals(str(group,"action")))reasons.add(str(group,"reason"));
      for(var entry:x.get("excluded")){
        String reason=str(entry,"reason");
        check(reasons.contains(reason) || LotOccurrence.code(reason));
      }
      check(x.get("handoffCount").asLong()>=x.get("represented").asLong());
    }
    if(complete)check(x.path("duplicateRows").asLong()==0 && x.path("blocks").isEmpty());
    else check(!x.path("blocks").isEmpty());
    long remaining=x.path("rows").longValue()-x.path("represented").longValue();
    for(var e:index(x.get("excluded"),"reason").values()){
      remaining-=e.get("count").longValue();
      check(remaining>=0);
    }
    check(remaining==0 && x.get("duplicateRows").longValue()<=x.get("rows").longValue());
    var obligations=new HashSet<String>();
    for(var r:b.get("obligations"))if("INGESTION".equals(str(r,"owner")))obligations.add(hash(r));
    boolean fail=false,blocked=false;
    for(var r:x.get("results")){
      check(obligations.remove(str(r,"ruleHash")));
      check(!complete || "PASS".equals(str(r,"status")));
      fail|="FAIL".equals(str(r,"status"));
    }
    for(var block:x.get("blocks"))blocked|="OBLIGATION_FAILED".equals(str(block,"code"));
    check(fail==blocked && (!complete || obligations.isEmpty()));
    var fields=index(b.get("include"),"field");
    var measures=index(x.get("measures"),"field");
    check(fields.keySet().containsAll(measures.keySet()) && (!complete || measures.size()==fields.size()));
    var anomalies=new HashMap<List<String>,Long>();
    for(var a:x.get("anomalies")){
      String f=str(a,"field");
      if(csv && complete)check(a.get("count").asLong()<=x.get("represented").asLong());
      check(fields.containsKey(f) && anomalies.put(List.of(f,str(a,"code")),a.get("count").longValue())==null);
    }
    var reviews=new HashSet<String>();
    for(var r:x.get("reviews")){
      check(fields.containsKey(str(r,"field")));
      if(csv && complete && "UNRESOLVED_CODE".equals(str(r,"reason")))
        check(anomalies.containsKey(List.of(str(r,"field"),"UNRESOLVED_CODE")));
      reviews.add(str(r,"field"));
    }
    for(var f:fields.keySet()){
      long unresolved=anomalies.getOrDefault(List.of(f,"UNRESOLVED_CODE"),0L);
      if(CodelistValueVerifier.controlled(fields.get(f)))check(!reviews.contains(f));
      else check(unresolved==0 || reviews.contains(f));
      var m=measures.get(f);
      if(m==null)continue;
      boolean third=CodelistV2.v3Leaf(fields.get(f));
      check(third==m.has("summary"));
      if(third){
        check(unresolved==0);
        verifySummary(m,anomalies.getOrDefault(List.of(f,"DOUBT"),0L));
      }else check(!anomalies.containsKey(List.of(f,"DOUBT")));
      var c=m.get("coverage");
      long observations=m.get("observations").longValue(),distinct=m.get("distinct").longValue();
      if(csv && complete)check(observations+m.get("missing").asLong()==x.get("represented").asLong());
      String last="";
      long left=observations;
      for(var bucket:m.get("distribution")){
        String digest=str(bucket,"bucketHash");
        left-=bucket.get("count").longValue();
        check(left>=0 && last.compareTo(digest)<0);
        last=digest;
      }
      long unmatched=c.get("unmatched").longValue(),rows=c.get("unmatchedRows").longValue();
      // In a free column of a file the list grows with the file. Omitted, LotGraph compares the counts with the rows.
      boolean redacted=(CodelistValueVerifier.controlled(fields.get(f)) || csv && !fields.get(f).has("codelist"))
          && m.get("distribution").isEmpty();
      check((redacted?distinct<=observations && (distinct==0)==(observations==0):left==0 && distinct==m.get("distribution").size())
          && c.get("matched").longValue()+unmatched==distinct
          && c.get("matchedRows").longValue()+rows==observations && c.get("ambiguous").longValue()<=unmatched
          && c.get("ambiguousRows").longValue()<=rows && unmatched<=rows
          && c.get("matched").longValue()<=c.get("matchedRows").longValue());
      if("VALUE_MAP_V2".equals(str(fields.get(f),"reader")))
        check(unresolved==rows || unresolved==0 && CodelistValueVerifier.controlled(fields.get(f)));
    }
  }
}
