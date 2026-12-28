package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;

/** One compiled resolver per immutable rule. Never derive membership from the handoff. */
final class CodelistValueVerifier {
  private record Entry(String notation, JsonNode concept){}
  private final Map<String,List<Entry>> entries=new HashMap<>();
  private final Map<String,JsonNode> concepts;
  private final JsonNode rule, match, normalization;
  private final String digest;
  private final boolean exchange;
  private final CodelistV2 v2;

  CodelistValueVerifier(CodelistV2 reader){
    this.v2=reader;
    concepts=Map.of();
    rule=match=normalization=null;
    digest=null;
    exchange=false;
  }
  private static final FrozenContractValidator VALIDATOR=new FrozenContractValidator(JSON);
  private static final Map<String,JsonNode> SCHEMAS=new java.util.concurrent.ConcurrentHashMap<>();
  private static final Map<String,SchemaRules> RULES=new java.util.concurrent.ConcurrentHashMap<>();

  static JsonNode schema(String name){
    return SCHEMAS.computeIfAbsent(name,key->{
      try(var stream=CodelistValueVerifier.class.getResourceAsStream("/contracts/ouf.codelist.v1/ouf."+key+".schema.json")){
        return JSON.readTree(Objects.requireNonNull(stream));
      }catch(java.io.IOException e){throw invalid();}
    });
  }
  static void validate(String kind,JsonNode value){
    var known=RULES.get(kind);
    (known!=null?known:RULES.computeIfAbsent(kind,k->VALIDATOR.document(schema("codelist."+k+".v1")))).validate(value);
  }
  static boolean controlled(JsonNode leaf){return leaf.path("codelist").has("rule");}
  static boolean present(JsonNode mapping){
    for(var leaf:mapping.path("include"))if(controlled(leaf))return true;
    return false;
  }
  static void same(JsonNode a,JsonNode b,String... keys){
    for(String k:keys)check(a.has(k) && a.get(k).equals(b.path(k)));
  }

  CodelistValueVerifier(JsonNode published,JsonNode descriptor,JsonNode data,JsonNode local){
    this(published,descriptor,data,local,true);
  }
  CodelistValueVerifier(JsonNode published,JsonNode descriptor,JsonNode data,JsonNode local,boolean exchange){
    this.v2=null;
    this.exchange=exchange;
    validate("rule",published);
    validate("index",data);
    rule=published.get("rule");
    match=rule.get("match");
    normalization=rule.get("normalization");
    digest=hash(rule);
    var vocabulary=rule.get("vocabulary");
    var definition=descriptor.path("definition");
    same(rule,descriptor,"valueMapRef");
    same(data,rule,"publicationSetId");
    same(vocabulary,data,"schemeIri","revisionId","edition","indexRef");
    same(vocabulary,definition,"indexRef","indexHash");
    same(descriptor,definition,"targetVocabulary");
    check(digest.equals(str(published,"ruleHash")) && definition.size()==4 && "INDEX_REF".equals(str(definition,"kind"))
        && hash(definition).substring(7).equals(str(descriptor,"definitionSha256"))
        && str(descriptor,"targetVocabulary").equals(str(data,"schemeIri")+"@"+str(data,"publicationSetId"))
        && hash(data).equals(str(vocabulary,"indexHash"))
        && data.path("conceptCount").asLong()==data.path("concepts").size());
    interval(rule.get("validity"));
    if(rule.at("/validity/date").isTextual())LocalDate.parse(rule.at("/validity/date").asText());
    concepts=index(data.get("concepts"),"iri");
    for(var concept:concepts.values())interval(concept.get("validity"));
    if("LOCAL_MAP".equals(str(match,"criterion"))){
      check(local!=null && hash(local).equals(str(match,"localMapHash")));
      same(data,local,"schemeIri","edition","revisionId");
      str(local,"authority");
      for(var e:local.get("entries"))add(str(e,"code"),concepts.get(str(e,"concept")));
    }else for(var concept:concepts.values())for(var code:concept.get("notations"))add(code.asText(),concept);
  }

  /** The entries of the vocabulary, lent for one call. */
  <R> R entries(java.util.function.Function<CodelistV2Index,R> call){
    check(v2!=null);
    return v2.index(call);
  }

  JsonNode concept(String iri){return concepts.get(iri);}

  Map<String,String> preferred(String iri){
    if(v2!=null)return v2.index(index->index.preferred(iri));
    var concept=concepts.get(iri);
    if(concept==null)return null;
    return preferred(concept,match.path("language").asText(""));
  }

  static Map<String,String> preferred(JsonNode concept,String language){
    JsonNode best=null;
    int rank=0;
    for(var label:concept.path("labels")){
      if(!"PREF".equals(label.path("kind").asText()))continue;
      String tag=str(label,"language");
      int priority="it".equalsIgnoreCase(tag)?4:tag.regionMatches(true,0,"it-",0,3)?3:
          language.equalsIgnoreCase(tag)?2:language.isEmpty()?1:0;
      if(priority>rank){best=label;rank=priority;}
    }
    return best==null?null:Map.of("text",str(best,"text"),"language",str(best,"language"));
  }

  private void add(String notation,JsonNode concept){
    check(concept!=null);
    if(!contains(concept.get("branches"),rule.get("branchIri")))return;
    String key=normalize(notation);
    if(key!=null)entries.computeIfAbsent(key,k->new ArrayList<>()).add(new Entry(notation,concept));
  }
  private static boolean contains(JsonNode items,JsonNode value){
    for(var item:items)if(item.equals(value))return true;
    return false;
  }
  private static void interval(JsonNode v){
    var from=LocalDate.parse(v.path("from").asText("0000-01-01"));
    var until=LocalDate.parse(v.path("until").asText("9999-12-31"));
    if(v.hasNonNull("until") && v.hasNonNull("from"))check(from.isBefore(until));
  }
  private static int period(JsonNode v,String date){
    if(v.hasNonNull("from") && date.compareTo(str(v,"from"))<0)return -1;
    return v.hasNonNull("until") && date.compareTo(str(v,"until"))>=0?1:0;
  }
  private String text(String input){
    String spaces=normalization.path("spaces").asText();
    if(spaces.endsWith("_ASCII")){
      int start=0,end=input.length();
      while(start<end && space(input.charAt(start)))start++;
      while(end>start && space(input.charAt(end-1)))end--;
      input=input.substring(start,end);
      if(spaces.equals("COLLAPSE_ASCII"))input=input.replaceAll("[\\x09-\\x0D ]+"," ");
    }
    var s=new StringBuilder(input);
    String mode=normalization.path("case").asText();
    for(int i=0;i<s.length();i++){
      char c=s.charAt(i);
      if(mode.equals("UPPER_ASCII") && c>='a' && c<='z')s.setCharAt(i,(char)(c-32));
      if(mode.equals("LOWER_ASCII") && c>='A' && c<='Z')s.setCharAt(i,(char)(c+32));
    }
    return s.toString();
  }
  private static boolean space(char c){return c==32 || c>=9 && c<=13;}
  private String normalize(String input){
    String s=text(input),zeros=normalization.path("leadingZeros").asText("PRESERVE");
    if(zeros.equals("PRESERVE"))return s;
    if(!s.matches("[0-9]+"))return null;
    if(zeros.equals("STRIP"))return s.replaceFirst("^0+(?=[0-9])","");
    // A common padding width above both lengths is equivalent to removing leading zeros.
    long width=normalization.path("width").asLong();
    return s.length()<=width?"p"+s.replaceFirst("^0+(?=[0-9])",""):"l"+s;
  }

  record Result(String date,String iri,String reason){}
  Result resolve(JsonNode input){
    var v=rule.get("validity");
    String date;
    try{
      var source=switch(str(v,"clock")){
        case "FIELD_DATE" -> input.path(str(v,"field"));
        case "FIXED_DATE" -> v.get("date");
        default -> input.path("observedAt");
      };
      if(source.isMissingNode() || source.isNull())return new Result(null,null,"REFERENCE_DATE_MISSING");
      date="OBSERVED_AT".equals(str(v,"clock"))
          ?Instant.parse(source.asText()).atOffset(ZoneOffset.UTC).toLocalDate().toString()
          :LocalDate.parse(source.asText()).toString();
    }catch(DateTimeException e){return new Result(null,null,"REFERENCE_DATE_INVALID");}
    if(period(v,date)!=0)return new Result(date,null,"RULE_OUT_OF_PERIOD");
    String key=normalize(input.path("original").asText());
    if(key==null)return new Result(date,null,"INVALID_CODE_FORMAT");
    var candidates=new ArrayList<>(entries.getOrDefault(key,List.of()));
    if(candidates.isEmpty())return new Result(date,null,match.has("localMapRef")?"LOCAL_MAPPING_MISSING":"CODE_NOT_FOUND");
    if(match.has("level"))candidates.removeIf(e->!contains(e.concept.get("levels"),match.get("level")));
    if(candidates.isEmpty())return new Result(date,null,"LEVEL_MISMATCH");
    boolean future=candidates.removeIf(e->period(e.concept.get("validity"),date)<0);
    candidates.removeIf(e->period(e.concept.get("validity"),date)>0);
    if(candidates.isEmpty())return new Result(date,null,future?"CONCEPT_NOT_YET_VALID":"CONCEPT_EXPIRED");
    if(match.has("descriptionField")){
      var description=input.path(str(match,"descriptionField"));
      if(!description.isTextual() || description.asText().isEmpty())return new Result(date,null,"DESCRIPTION_MISSING");
      candidates.removeIf(e->!label(e.concept,text(description.asText())));
      if(candidates.isEmpty())return new Result(date,null,"DESCRIPTION_MISMATCH");
    }
    if(candidates.stream().map(Entry::notation).distinct().count()>1)return new Result(date,null,"NORMALIZATION_COLLISION");
    if(candidates.stream().map(Entry::concept).distinct().count()>1)return new Result(date,null,"AMBIGUOUS_CODE");
    return new Result(date,str(candidates.getFirst().concept,"iri"),null);
  }
  private boolean label(JsonNode concept,String description){
    for(var label:concept.get("labels"))
      if(label.get("language").equals(match.get("language")) && text(str(label,"text")).equals(description))return true;
    return false;
  }

  record Coverage(long rows,long missing,long originals){
    void verifyCsv(JsonNode observed,String field){
      var column=observed.path("columns").path(field);
      count(observed.path("rowCount"),rows);
      count(column.path("nullCount"),missing);
      count(column.path("distinctCount"),originals);
    }
    private static void count(JsonNode declared,long actual){
      check(declared.isIntegralNumber() && declared.canConvertToLong() && declared.longValue()==actual);
    }
  }

  // Re-evaluate the evidence, including frequencies and conflicting observations of one code.
  Coverage coverage(JsonNode receipt,JsonNode evidence){
    var resolutions=new HashMap<JsonNode,Set<String>>();
    var ambiguous=new HashSet<JsonNode>();
    var tuples=new HashSet<JsonNode>();
    long rows=0,matched=0,missing=0,ambiguousRows=0;
    for(var observation:evidence.get("observations")){
      com.fasterxml.jackson.databind.node.ObjectNode tuple=observation.deepCopy();
      long frequency=tuple.remove("frequency").longValue();
      check(tuples.add(tuple));
      rows=Math.addExact(rows,frequency);
      var code=tuple.get("original");
      if(LotValues.missing(code)){missing+=frequency;continue;}
      var input=JSON.createObjectNode();
      input.set("original",code);
      if(match.has("descriptionField"))input.set(str(match,"descriptionField"),tuple.get("description"));
      var date=tuple.get("referenceDate");
      var validity=rule.get("validity");
      if(validity.has("field"))input.set(str(validity,"field"),date);
      if(date!=null && date.isTextual())input.put("observedAt",date.asText()+"T00:00:00Z");
      var actual=resolve(input);
      resolutions.computeIfAbsent(code,k->new HashSet<>()).add(actual.iri());
      if(actual.iri()!=null)matched+=frequency;
      else if("AMBIGUOUS_CODE".equals(actual.reason()) || "NORMALIZATION_COLLISION".equals(actual.reason())){
        ambiguousRows+=frequency;
        ambiguous.add(code);
      }
    }
    long distinct=resolutions.values().stream().filter(set->set.size()==1 && !set.contains(null)).count();
    check(rows==receipt.at("/rows/total").longValue() && matched==receipt.at("/rows/matched").longValue()
        && missing==receipt.at("/rows/missing").longValue() && ambiguousRows==receipt.at("/rows/ambiguous").longValue()
        && resolutions.size()==receipt.at("/distinct/total").longValue() && distinct==receipt.at("/distinct/matched").longValue()
        && ambiguous.size()==receipt.at("/distinct/ambiguous").longValue());
    // CSV counts original values, even when multiple spellings resolve to the same notation.
    return new Coverage(rows,missing,resolutions.size());
  }

  JsonNode resolveV2(JsonNode input){
    check(v2!=null);
    return v2.resolve(input);
  }

  void verify(JsonNode input,JsonNode proof,JsonNode canonical){
    if(v2!=null){v2.verify(input,proof,canonical);return;}
    validate("value",proof);
    same(rule,proof,"field","propertyIri");
    same(input,proof,"original");
    if("unresolved".equals(str(proof,"status"))){
      check(canonical==null);
      // Older versions remain pending for reconciliation under the current rule.
      if(exchange && rule.get("ruleVersion").equals(proof.get("ruleVersion")) && rule.get("ruleId").equals(proof.get("ruleId"))){
        check(digest.equals(str(proof,"ruleHash")));
        var actual=resolve(input);
        check(actual.iri()==null && Objects.equals(actual.reason(),proof.path("reason").textValue())
            && Objects.equals(actual.date(),proof.path("referenceDate").textValue()));
      }
      return;
    }
    same(rule,proof,"ruleId","ruleVersion");
    var result=resolve(input);
    check(digest.equals(str(proof,"ruleHash")) && proof.get("iri").equals(canonical)
        && str(proof,"iri").equals(result.iri) && str(proof,"referenceDate").equals(result.date));
  }
}
