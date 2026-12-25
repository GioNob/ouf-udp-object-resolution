package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistV2Index.*;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.same;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.net.URI;
import java.time.LocalDate;
import ouf.codelist.bounds.CellBounds;
import java.util.*;
import java.util.function.Function;
import ouf.codelist.v3.Projection.*;

/** Independent interpreter. Inputs and evidence never leave the provenance boundary. */
final class CodelistV2 {
  static final String V1="ouf.codelist.v1",V2="ouf.codelist.v2",V3="ouf.codelist.v3";
  static final String UNSUPPORTED="CODELIST_VERSION_UNSUPPORTED";
  private static final FrozenContractValidator VALIDATOR=new FrozenContractValidator(JSON);
  static final JsonNode SCHEMA=loadSchema(V2);
  private static final Rules RULES=new Rules(SCHEMA);
  static final class Third {
    static final JsonNode SCHEMA=loadSchema(V3);
    private static final Rules RULES=new Rules(SCHEMA);
  }
  static boolean third(JsonNode doc){
    return doc.path("contract").asText().endsWith(".v3") || V3.equals(doc.at("/extensions/0").textValue());
  }
  static boolean v3Leaf(JsonNode leaf){return "ouf.codelist.rule.v3".equals(leaf.at("/codelist/contract").textValue());}
  static String profile(JsonNode bundle){
    String selected=null;
    for(var leaf:bundle.path("include"))if(CodelistValueVerifier.controlled(leaf)){
      String current=v3Leaf(leaf)?V3:leaf(leaf)?V2:V1;
      require(selected==null || selected.equals(current),UNSUPPORTED);
      selected=current;
    }
    return selected==null?V1:selected;
  }
  private static JsonNode loadSchema(String profile){
    try(var stream=CodelistV2.class.getResourceAsStream("/contracts/"+profile+"/"+profile+".schema.json")){
      return JSON.readTree(Objects.requireNonNull(stream));
    }catch(java.io.IOException e){throw invalid();}
  }
  static final class Unsupported extends IllegalArgumentException {
    Unsupported(){super(UNSUPPORTED);}
  }
  /**
   * The installation does not read this version now. For what is already approved that is not a defect of the data: it
   * waits, and goes on by itself when the version is switched on again. An unknown or mixed version stays Unsupported.
   */
  static final class Disabled extends org.springframework.web.server.ResponseStatusException {
    Disabled(){super(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE,"UDP_CODELIST_VERSION_DISABLED");}
  }
  /** Before the approval the reason is an answer. The approved work waits instead, see CodelistMemory. */
  static final class MemoryLimit extends IllegalArgumentException {
    MemoryLimit(){super(CodelistMemory.TOO_LARGE);}
  }
  static void require(boolean valid,String reason){
    if(!valid && UNSUPPORTED.equals(reason))throw new Unsupported();
    if(!valid)throw new IllegalArgumentException(reason);
  }
  /** The rules of each kind, read once: every element of a lot carries values to check. */
  private record Rules(JsonNode schema,Map<String,SchemaRules> kinds){
    Rules(JsonNode schema){this(schema,new java.util.concurrent.ConcurrentHashMap<>());}
    SchemaRules of(String kind){
      var known=kinds.get(kind);
      return known!=null?known:kinds.computeIfAbsent(kind,k->VALIDATOR.fragment(schema,k));
    }
  }
  static void schema(String kind,JsonNode value){
    try{(third(value)?Third.RULES:RULES).of(kind).validate(value);}
    catch(FrozenContractValidator.ContractViolation bad){throw new IllegalArgumentException("SCHEMA");}
  }
  static void negotiate(JsonNode message,String stage,String pinned,boolean supportsV2){
    try{schema("negotiation",message);}
    catch(IllegalArgumentException bad){throw new Unsupported();}
    require(Objects.equals(stage,message.path("stage").textValue()) && Objects.equals(pinned,message.at("/extensions/0").textValue())
        && (supportsV2 || V1.equals(pinned)),UNSUPPORTED);
  }
  static boolean leaf(JsonNode leaf){return v3Leaf(leaf) || "ouf.codelist.rule.v2".equals(leaf.at("/codelist/contract").textValue());}
  static boolean bundle(JsonNode bundle){
    return !V1.equals(profile(bundle));
  }
  static boolean extension(JsonNode message){return third(message) || V2.equals(message.at("/extensions/0").textValue());}
  static boolean value(JsonNode proof){return "ouf.codelist.value.v3".equals(proof.path("contract").textValue()) || "ouf.codelist.value.v2".equals(proof.path("contract").textValue());}

  static boolean fieldMissing(JsonNode proof){
    return value(proof) && "FIELD_MISSING".equals(proof.path("reason").textValue());
  }

  private final JsonNode rule,validity;
  private final ObjectNode header=JSON.createObjectNode().put("contract","ouf.codelist.value.v2");
  private final Map<String,List<Route>> fields=new LinkedHashMap<>();
  private final Set<String> optional=new HashSet<>();
  private final Set<String> inputs=new HashSet<>();
  /** The compiled vocabulary, lent for one call. Whoever is called must not keep it. */
  interface Vocabulary {
    <R> R index(Function<CodelistV2Index,R> call);
    <R> R search(String key,JsonNode request,Function<CodelistV3.Search,R> call);
  }
  private final Vocabulary vocabulary;
  final CodelistV3 engine;

  private record Route(int number,String criterion,IdentifierType type,List<String> languages,List<String> kinds,
      Set<String> placeholders){
    boolean accepts(Object term){
      if(term instanceof Identifier found)return found.type().equals(type);
      return !(term instanceof Label found) || languages.contains(found.language()) && kinds.contains(found.kind());
    }
    int rank(){return switch(criterion){case "NOTATION"->0;case "IDENTIFIER"->1;default->2;};}
  }

  private final JsonNode published;
  CodelistV2(JsonNode published,Vocabulary vocabulary){
    schema("published",published);
    this.published=published.deepCopy();
    this.vocabulary=vocabulary;
    rule=this.published.get("rule");
    require(hash(rule).equals(str(published,"ruleHash")),"CODELIST_RULE_HASH");
    vocabulary.index(index->{
      check(third(published)==third(index.manifest));
      same(rule,index.manifest,"publicationSetId","indexHash","snapshotHash","revisionId","edition","generation","indexRef");
      same(rule.get("target"),index.manifest,"schemeIri");
      return null;
    });
    check(str(rule,"valueMapRef").endsWith("@"+str(rule,"publicationSetId")));
    header.set("ruleHash",published.get("ruleHash"));
    for(var k:List.of("ruleId","ruleVersion","indexHash","revisionId","target","dependsOn"))header.set(k,rule.get(k));
    int n=0;
    for(var route:rule.get("routes")){
      var criterion=str(route,"criterion");
      Set<String> placeholders=new HashSet<>();
      for(var p:route.get("placeholders"))placeholders.add(normalize(criterion,p.textValue()));
      fields.computeIfAbsent(str(route,"field"),k->new ArrayList<>()).add(new Route(n++,criterion,
          CodelistV3.type(route.path("identifierType")),CodelistV3.list(route.at("/labelPolicy/languages")),
          CodelistV3.list(route.at("/labelPolicy/kinds")),placeholders));
    }
    String main=str(rule,"field");
    check(fields.containsKey(main));
    inputs.addAll(fields.keySet());
    for(var f:rule.at("/combination/ignoreEmpty")){
      check(fields.containsKey(f.textValue()) && !main.equals(f.textValue()));
      optional.add(f.textValue());
    }
    validity=rule.get("validity");
    check(interval(validity)>0);
    if(validity.has("field"))check(inputs.add(str(validity,"field")));
    for(var k:List.of("date","observedDate"))if(validity.has(k))check(date(str(validity,k)));
    var deps=new HashSet<String>();
    deps.add(main);
    for(var dep:rule.get("dependsOn"))check(deps.add(dep.textValue()));
    check(deps.equals(inputs));
    engine=third(published)?new CodelistV3(rule,vocabulary,optional,clock()):null;
    if(engine!=null)header.put("contract","ouf.codelist.value.v3");
    if(rule.has("identityPolicy")){
      var authority=str(rule.get("identityPolicy"),"authority");
      check(authority.equals(origin(authority)));
    }
  }

  // The interval of a fixed date. With the date in a column every source reads its own days.
  private String clock(){
    if(validity.has("field"))return published.at("/verification/receiptHash").textValue();
    var day=LocalDate.parse(validity.path("date").asText(validity.path("observedDate").textValue()));
    return vocabulary.index(index->Objects.toString(index.interval(day),null));
  }

  /** The v3 proof cannot carry an original beyond the contract. The lake record is then the only source. */
  static boolean oversize(JsonNode input){
    for(var cell:input)if(CellBounds.oversize(cell.path("original").textValue()))return true;
    return false;
  }

  private Map<String,JsonNode> tuple(JsonNode input){
    if(engine!=null && oversize(input)){
      var shape=input.deepCopy();
      for(var cell:shape)if(CellBounds.oversize(cell.path("original").textValue()))((ObjectNode)cell).putNull("original");
      schema("input",shape);
    }else schema("input",input);
    var result=originals(input);
    check(inputs.containsAll(result.keySet()));
    for(var name:inputs)result.putIfAbsent(name,JSON.nullNode());
    return result;
  }

  static Map<String,JsonNode> originals(JsonNode input){
    var result=new TreeMap<String,JsonNode>();
    for(var cell:input){
      String name=str(cell,"field");
      check(result.put(name,cell.required("original"))==null);
    }
    return result;
  }

  private static ObjectNode unresolved(ObjectNode out,String reason,String field){
    if(field!=null)out.put("failedField",field);
    return out.put("status","UNRESOLVED").put("reason",reason);
  }
  private enum Failure {OUT_OF_PERIOD,INVALID_INTERVAL,PLACEHOLDER,NOT_FOUND,FIELD_MISSING}

  ObjectNode resolve(JsonNode input){
    var values=tuple(input);
    var out=header.deepCopy();
    out.set("originals",input.deepCopy());
    var used=out.putArray("routesUsed");
    String dateField=validity.path("field").textValue();
    String day=dateField==null?validity.path("date").asText(validity.path("observedDate").textValue())
        :values.getOrDefault(dateField,JSON.nullNode()).textValue();
    out.putNull("referenceDate");
    if(engine!=null){
      engine.resolve(out,values,day);
      if(out.has("iri") && rule.has("identityPolicy"))
        identity(out,rule.get("identityPolicy"),vocabulary.index(index->index.concept(str(out,"iri")).identities()));
      return out;
    }
    if(day==null || day.isEmpty())return unresolved(out,"REFERENCE_DATE_MISSING",dateField);
    if(!date(day))return unresolved(out,"REFERENCE_DATE_INVALID",dateField);
    out.put("referenceDate",day);
    if(!covers(validity,day))return unresolved(out,"RULE_OUT_OF_PERIOD",null);
    return vocabulary.index(index->match(out,used,values,LocalDate.parse(day),index));
  }

  private ObjectNode match(ObjectNode out,ArrayNode used,Map<String,JsonNode> values,LocalDate day,CodelistV2Index index){
    var evidence=new LinkedHashMap<String,Map<String,Route>>();
    Set<String> intersection=null;
    for(var field:fields.entrySet()){
      String name=field.getKey();
      String original=values.getOrDefault(name,JSON.nullNode()).asText("");
      var matches=new HashMap<String,Route>();
      var failures=EnumSet.of(Failure.FIELD_MISSING);
      for(var route:field.getValue()){
        var key=normalize(route.criterion,original);
        if(key.isEmpty())continue;
        if(route.placeholders.contains(key)){failures.add(Failure.PLACEHOLDER);continue;}
        failures.add(Failure.NOT_FOUND);
        for(var hit:index.hits(route.criterion,key)){
          var c=hit.concept();
          if(!route.accepts(hit.term()) || !c.eligible(rule.get("target")))continue;
          if(c.invalid(validity.get("requireInterval").booleanValue()))failures.add(Failure.INVALID_INTERVAL);
          else if(!c.covers(day))failures.add(Failure.OUT_OF_PERIOD);
          else matches.merge(c.iri(),route,(a,b)->a.rank()<=b.rank()?a:b);
        }
      }
      if(matches.isEmpty()){
        var reason=failures.iterator().next();
        if(reason==Failure.FIELD_MISSING && optional.contains(name))continue;
        return unresolved(out,reason.name(),name);
      }
      evidence.put(name,matches);
      if(intersection==null)intersection=new HashSet<>(matches.keySet());
      else intersection.retainAll(matches.keySet());
    }
    if(intersection==null || intersection.isEmpty())return unresolved(out,"CONFLICTING_EVIDENCE",null);
    if(intersection.size()>1)return unresolved(out,"AMBIGUOUS",null);
    String iri=intersection.iterator().next();
    evidence.forEach((field,matches)->{
      var route=matches.get(iri);
      used.addObject().put("field",field).put("route",route.number).put("criterion",route.criterion);
    });
    if(rule.has("identityPolicy"))identity(out,rule.get("identityPolicy"),index.concept(iri).identities());
    return out.put("status","RESOLVED").put("iri",iri);
  }

  private static String origin(String iri){
    try{
      var u=URI.create(iri);
      return u.getHost()==null || u.getRawUserInfo()!=null?null:u.getScheme()+"://"+u.getRawAuthority();
    }catch(IllegalArgumentException invalid){return null;}
  }
  private static void identity(ObjectNode out,JsonNode policy,List<Identity> identities){
    var choices=new HashSet<String>();
    for(var item:identities)
      if(str(policy,"predicate").equals(item.predicate()) && str(policy,"source").equals(item.source()))
        choices.add(item.iri());
    if(choices.size()!=1)return;
    String iri=choices.iterator().next();
    if(str(policy,"authority").equals(origin(iri)))
      out.put("stableIri",iri).put("stablePredicate",str(policy,"predicate")).put("stableSource",str(policy,"source"));
  }

  void verify(JsonNode input,JsonNode proof,JsonNode canonical){
    schema("value",proof);
    var actual=resolve(input);
    if(actual.has("iri"))check(actual.equals(proof) && proof.get("iri").equals(canonical));
    else{
      check(canonical==null && actual.equals(proof));
    }
  }

  <R> R index(Function<CodelistV2Index,R> call){return vocabulary.index(call);}

  static final class Limit extends IllegalArgumentException {
    Limit(){super("LIMIT");}
  }
  static void evidenceLimit(JsonNode evidence){
    if(evidence.path("observations").size()>100000)throw new Limit();
  }

  private String reference(JsonNode input){
    for(var cell:input)if(validity.get("field").equals(cell.get("field")))return cell.path("original").asText("");
    return "";
  }

  void verifyEvidence(JsonNode receipt,JsonNode evidence){
    evidenceLimit(evidence);
    schema("receipt",receipt);
    schema("evidence",evidence);
    require(hash(receipt).equals(published.at("/verification/receiptHash").textValue()),"CODELIST_RECEIPT_HASH");
    require(hash(evidence).equals(str(receipt,"evidenceHash")),"CODELIST_EVIDENCE");
    check(third(receipt)==(engine!=null));
    same(receipt,published.get("verification"),"assessmentRef");
    same(receipt,rule,"field","indexHash","generation");
    same(receipt,published,"ruleHash");
    var context=evidence.get("context");
    context.fieldNames().forEachRemaining(k->same(context,receipt,k));
    check(date(str(context,"observedDate")));
    if(validity.has("observedDate"))same(validity,context,"observedDate","sourceCurrent");
    var seen=new HashSet<Map<String,JsonNode>>();
    var distinct=new Counts();
    var rows=new Counts();
    var observations=new ArrayList<JsonNode>();
    evidence.get("observations").forEach(observations::add);
    // The engine keeps one index per interval. Adjacent dates share it, whatever the order of the source.
    if(engine!=null && validity.has("field"))observations.sort(Comparator.comparing(o->reference(o.get("input"))));
    for(var observation:observations){
      var input=observation.get("input");
      // Omitted and null slots are equivalent, including discarded proposal fields.
      var full=originals(input);
      full.values().removeIf(JsonNode::isNull);
      check(seen.add(full));
      var selected=JSON.createArrayNode();
      for(var cell:input)if(inputs.contains(str(cell,"field")))selected.add(cell);
      var result=resolve(selected);
      distinct.add(result,1);
      rows.add(result,observation.get("frequency").longValue());
    }
    rows.verify(receipt.get("rows"),engine!=null);
    distinct.verify(receipt.get("distinct"),engine!=null);
    String status=rows.matched==0?"INCOMPATIBLE":rows.unmatched==0?"VERIFIED":"VERIFIED_PARTIAL";
    check(status.equals(str(receipt,"status")) && rows.matched>0);
  }
  private static final class Counts {
    long total,matched,unmatched,missing,ambiguous,conflicting,outside,doubt;
    void add(JsonNode outcome,long n){
      total=Math.addExact(total,n);
      if(outcome.has("iri"))matched+=n;
      else if("FIELD_MISSING".equals(str(outcome,"reason")))missing+=n;
      else{
        unmatched+=n;
        if("DOUBT".equals(outcome.path("class").textValue()))doubt+=n;
        switch(str(outcome,"reason")){
          case "AMBIGUOUS"->ambiguous+=n;
          case "CONFLICTING_EVIDENCE"->conflicting+=n;
          case "RULE_OUT_OF_PERIOD","OUT_OF_PERIOD"->outside+=n;
        }
      }
    }
    void verify(JsonNode expected,boolean third){
      if(third){
        check(expected.get("total").longValue()==total && expected.get("positive").longValue()==matched
            && expected.get("negative").longValue()==unmatched-doubt && expected.get("doubt").longValue()==doubt
            && expected.get("missing").longValue()==missing);
        return;
      }
      check(expected.get("total").longValue()==total && expected.get("matched").longValue()==matched
          && expected.get("unmatched").longValue()==unmatched && expected.get("missing").longValue()==missing
          && expected.get("ambiguous").longValue()==ambiguous && expected.get("conflicting").longValue()==conflicting
          && expected.get("outOfPeriod").longValue()==outside);
    }
  }
}
