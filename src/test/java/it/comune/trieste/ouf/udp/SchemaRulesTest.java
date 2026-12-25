package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.JSON;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.io.IOException;
import java.nio.file.*;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.*;

/** The rules give the same answer, and the same place of the violation, as those that examine every value in order. */
class SchemaRulesTest {
  private static final Path SCHEMAS=Path.of("contracts");
  private static final Path HERE=Path.of("");
  private static final List<String> TEXTS=List.of("","a","name","Name_1","other","x:y","https://example.org/a#b","urn:example:one","sha256:"+"0a".repeat(32),
      "sha256:"+"0a".repeat(32)+"\n","0a".repeat(32),"10000000-0000-4000-8000-00000000000a","lake://10000000-0000-4000-8000-00000000000a",
      "2026-02-28","2026-02-30","2026-01-31T10:20:30Z","2026-02-30T10:20:30Z","2026-01-10T10:20:30.123456789Z","2026-01-10T10:20:30.Z",
      "2026-01-10T10:20:30+01:00","2026-13-10T10:20:30Z","2026-01-10T24:20:30Z","\u00e0","\ud83d\ude00","a b","A","AB_9","table:1","/a/b","P1D","0","12","\n");
  private final Random random=new Random(481);
  private final Map<String,JsonNode> files=new HashMap<>();

  private JsonNode file(String resource) throws IOException {
    var known=files.get(resource);
    if(known!=null)return known;
    var path=Path.of(resource.substring(1));
    if(!Files.exists(path))throw new IOException("missing");
    var read=JSON.readTree(path.toFile());
    files.put(resource,read);
    return read;
  }

  private static String answer(Runnable work){
    try{
      work.run();
      return "valid";
    }catch(FrozenContractValidator.ContractViolation wrong){return wrong.safeCode()+" "+wrong.paths();
    }catch(RuntimeException failure){return failure.getClass().getSimpleName();}
  }

  /** The two ways of reading one schema. */
  private record Pair(SchemaRules now,OrderedSchemaRules before){
    String same(JsonNode value,Object about){
      String expected=answer(()->before.validate(value));
      assertThat(answer(()->now.validate(value))).as("%s %s",about,value).isEqualTo(expected);
      return expected;
    }
  }
  private Pair pair(JsonNode schema,JsonNode document,boolean fragment,Path base){
    return new Pair(new SchemaRules(schema,document,fragment,base,this::file),new OrderedSchemaRules(schema,document,fragment,base,this::file));
  }

  // --- Every keyword, in every way of reading ---

  private int following;
  private String name(){return "abcd".substring(random.nextInt(4)).substring(0,1);}
  private JsonNode value(int depth){
    return switch(random.nextInt(depth>2?6:9)){
      case 0 -> NullNode.getInstance();
      case 1 -> BooleanNode.valueOf(random.nextBoolean());
      case 2 -> IntNode.valueOf(random.nextInt(5));
      case 3 -> random.nextBoolean()?LongNode.valueOf(3):DoubleNode.valueOf(random.nextInt(8)/2.0);
      case 4,5 -> TextNode.valueOf(TEXTS.get(random.nextInt(TEXTS.size())));
      case 6 -> {
        var array=JSON.createArrayNode();
        for(int n=random.nextInt(4);n>0;n--)array.add(value(depth+1));
        yield array;
      }
      default -> {
        var object=JSON.createObjectNode();
        for(int n=random.nextInt(5);n>0;n--)object.set(name(),value(depth+1));
        yield object;
      }
    };
  }
  private ArrayNode schemas(int depth){
    var array=JSON.createArrayNode();
    for(int n=1+random.nextInt(3);n>0;n--)array.add(schema(depth+1));
    return array;
  }
  private JsonNode schema(int depth){
    var schema=JSON.createObjectNode();
    for(int n=random.nextInt(depth>2?3:5);n>=0;n--)switch(random.nextInt(depth>2?15:29)){
      case 0,1,2 -> schema.put("type",List.of("object","array","string","number","integer","boolean","null","other").get(random.nextInt(8)));
      case 3 -> schema.putArray("type").add("object").add(random.nextBoolean()?"null":"string");
      case 4 -> schema.set("const",value(2));
      case 5 -> schema.putArray("enum").add(value(2)).add(value(2)).add("a");
      case 6 -> schema.put("minLength",random.nextInt(3));
      case 7 -> schema.put("maxLength",random.nextInt(4));
      case 8 -> schema.put("pattern",List.of("^[a-z]+$","^sha256:[0-9a-f]{64}$","\\S","^[A-Z]","^.$").get(random.nextInt(5)));
      case 9 -> schema.put("minimum",random.nextInt(4));
      case 10 -> schema.put("maximum",random.nextInt(4)+(random.nextBoolean()?.5:0));
      case 11 -> schema.put("format",List.of("date","date-time","other").get(random.nextInt(3)));
      case 12 -> schema.put(random.nextBoolean()?"minItems":"maxItems",random.nextInt(3));
      case 13 -> schema.put("uniqueItems",random.nextBoolean());
      case 14 -> schema.put(random.nextBoolean()?"minProperties":"maxProperties",random.nextInt(4));
      case 15,16,17 -> {
        var properties=schema.putObject("properties");
        for(int i=random.nextInt(4);i>0;i--)properties.set(name(),schema(depth+1));
      }
      case 18,19 -> {
        var required=schema.putArray("required");
        for(int i=random.nextInt(4);i>0;i--)required.add(name());
      }
      case 20 -> schema.put("additionalProperties",random.nextInt(4)==0);
      case 21 -> schema.set("additionalProperties",schema(depth+1));
      case 22 -> schema.set("items",schema(depth+1));
      case 23 -> schema.set("oneOf",schemas(depth));
      case 24 -> schema.set(random.nextBoolean()?"allOf":"anyOf",schemas(depth));
      case 25 -> {
        schema.set("if",schema(depth+1));
        if(random.nextBoolean())schema.set("then",schema(depth+1));
        if(random.nextBoolean())schema.set("else",schema(depth+1));
      }
      case 26 -> schema.set(random.nextBoolean()?"not":"contains",schema(depth+1));
      case 27 -> {
        if(random.nextBoolean())schema.putObject("dependentRequired").putArray(name()).add(name());
        else schema.putObject("patternProperties").set(random.nextBoolean()?"^[ab]$":"c",schema(depth+1));
      }
      default -> {
        if(random.nextBoolean())schema.set("propertyNames",schema(3));
        // Only to the following ones: a schema that is only itself never ends.
        else schema.put("$ref",following>3 || random.nextInt(5)==0?"#/$defs/missing":"#/$defs/"+"abcd".charAt(following+random.nextInt(4-following)));
      }
    }
    return schema;
  }

  @Test void everyKeywordHasTheSameAnswer(){
    var seen=new TreeMap<String,Integer>();
    for(int n=0;n<12_000;n++){
      var document=JSON.createObjectNode();
      var definitions=document.putObject("$defs");
      for(String name:List.of("a","b","c","d")){
        following++;
        definitions.set(name,schema(1));
      }
      following=0;
      var root=(ObjectNode)schema(0);
      root.set("$defs",definitions);
      var local=root.deepCopy();
      // Without a document a reference is the name of a file.
      if(n%2==0)local.remove("$ref");
      var pairs=List.of(pair(root,root,false,HERE),pair(definitions.get("a"),root,true,HERE),pair(local,null,false,HERE),
          pair(local,null,false,Path.of("contracts/rc3/ingestion")));
      for(int i=0;i<12;i++){
        var value=value(0);
        for(var pair:pairs)seen.merge(pair.same(value,root).replaceAll("\\[.*",""),1,Integer::sum);
      }
    }
    assertThat(seen.get("valid")).isGreaterThan(20_000);
    assertThat(seen.get("UDP_CONTRACT_INVALID ")).isGreaterThan(20_000);
    assertThat(seen.keySet()).contains("UDP_CONTRACT_REF_UNAVAILABLE ");
  }

  // --- The packaged contracts ---

  /** Something that the schema could accept. */
  private JsonNode example(JsonNode schema,JsonNode document,String resource,int depth) throws IOException {
    if(schema.has("$ref")){
      String ref=schema.get("$ref").asText();
      if(ref.startsWith("#"))return example(document.at(ref.substring(1)),document,resource,depth+1);
      String other="/"+Path.of(resource.substring(1)).getParent().resolve(ref).normalize().toString().replace('\\','/');
      try{
        var read=file(other);
        return example(read,read,other,depth+1);
      }catch(IOException absent){return NullNode.getInstance();}
    }
    if(schema.has("const"))return schema.get("const").deepCopy();
    if(schema.has("enum"))return schema.get("enum").get(random.nextInt(schema.get("enum").size())).deepCopy();
    JsonNode chosen=null;
    for(String options:List.of("oneOf","anyOf"))if(schema.has(options) && depth<12)
      chosen=example(schema.get(options).get(random.nextInt(schema.get(options).size())),document,resource,depth+1);
    String type=schema.path("type").isArray()?schema.at("/type/"+random.nextInt(schema.get("type").size())).asText()
        :schema.path("type").asText(schema.has("properties")?"object":schema.has("pattern")?"string":"");
    switch(type){
      case "object" -> {
        var object=chosen instanceof ObjectNode other?other:JSON.createObjectNode();
        var required=new HashSet<String>();
        schema.path("required").forEach(r->required.add(r.asText()));
        for(var property:schema.path("properties").properties())
          if(required.contains(property.getKey()) || depth<6 && random.nextInt(3)==0)
            object.set(property.getKey(),example(property.getValue(),document,resource,depth+1));
        for(String name:required)if(!object.has(name))object.put(name,"a");
        for(int n=schema.path("minProperties").asInt()-object.size();n>0;n--)
          object.set("n"+n,schema.path("additionalProperties").isObject()
              ?example(schema.get("additionalProperties"),document,resource,depth+1):TextNode.valueOf("a"));
        return object;
      }
      case "array" -> {
        var array=JSON.createArrayNode();
        int size=Math.min(8,schema.path("minItems").asInt()+(depth<6?random.nextInt(2):0));
        for(int n=0;n<size && schema.has("items");n++)array.add(example(schema.get("items"),document,resource,depth+1));
        return array;
      }
      case "string" -> {
        var texts=new ArrayList<>(TEXTS);
        Collections.shuffle(texts,random);
        for(String text:texts)
          if((!schema.has("pattern") || Pattern.compile(schema.get("pattern").asText()).matcher(text).find())
              && text.length()>=schema.path("minLength").asInt() && !text.isEmpty()
              && (!schema.path("format").asText().startsWith("date") || text.startsWith("2026-01")))return TextNode.valueOf(text);
        return TextNode.valueOf("a");
      }
      case "integer","number" -> {return LongNode.valueOf(schema.path("minimum").asLong()+random.nextInt(2));}
      case "boolean" -> {return BooleanNode.valueOf(random.nextBoolean());}
      case "null" -> {return NullNode.getInstance();}
      default -> {return chosen!=null?chosen:TextNode.valueOf("a");}
    }
  }
  /** One place becomes something else. */
  private void change(JsonNode tree){
    var places=new ArrayList<Map.Entry<JsonNode,String>>();
    places(tree,places);
    if(places.isEmpty())return;
    var place=places.get(random.nextInt(places.size()));
    if(place.getKey() instanceof ArrayNode array){
      if(random.nextInt(3)==0)array.remove(Integer.parseInt(place.getValue()));
      else if(random.nextInt(3)==0)array.add(array.get(0).deepCopy());
      else array.set(Integer.parseInt(place.getValue()),value(2));
    }else{
      var object=(ObjectNode)place.getKey();
      switch(random.nextInt(4)){
        case 0 -> object.remove(place.getValue());
        case 1 -> object.put("added"+random.nextInt(3),"x");
        default -> object.set(place.getValue(),value(2));
      }
    }
  }
  private static void places(JsonNode node,List<Map.Entry<JsonNode,String>> out){
    if(node.isArray())for(int i=0;i<node.size();i++){
      out.add(Map.entry(node,Integer.toString(i)));
      places(node.get(i),out);
    }
    for(var member:node.properties()){
      out.add(Map.entry(node,member.getKey()));
      places(member.getValue(),out);
    }
  }

  @Test void everyPackagedContractHasTheSameAnswer() throws Exception {
    List<Path> all;
    try(Stream<Path> found=Files.walk(SCHEMAS)){all=found.filter(p->p.toString().endsWith(".json")).sorted().toList();}
    int valid=0,invalid=0,read=0;
    for(var path:all){
      String resource="/"+path.toString().replace('\\','/');
      var schema=file(resource);
      if(!schema.isObject() || !(schema.has("$defs") || schema.has("properties") || schema.has("$ref") || schema.has("oneOf")))continue;
      read++;
      var pairs=new ArrayList<Map.Entry<Pair,JsonNode>>();
      pairs.add(Map.entry(pair(schema,null,false,Path.of(resource.substring(1)).getParent()),schema));
      pairs.add(Map.entry(pair(schema,schema,false,HERE),schema));
      for(var definition:schema.path("$defs").properties())
        pairs.add(Map.entry(pair(definition.getValue(),schema,true,HERE),definition.getValue()));
      for(var pair:pairs)for(int n=0;n<30;n++){
        var value=example(pair.getValue(),schema,resource,0);
        for(int changes=0;changes<4;changes++){
          if(pair.getKey().same(value,resource).equals("valid"))valid++;else invalid++;
          change(value);
        }
      }
    }
    assertThat(read).isGreaterThan(20);
    assertThat(valid).isGreaterThan(2_000);
    assertThat(invalid).isGreaterThan(2_000);
  }

  // --- The texts accepted at first sight ---

  @Test void aTextAcceptedAtFirstSightMatchesThePattern() throws Exception {
    var patterns=new TreeSet<>(List.of("^a?b*c+$","^[a-c]{2,3}c$","^(?:[ab]-){3}x$","^[]a]$","^[a-]+$","^[^a-]+$","^a{2}?$","^a++$","^a|b$","^\\Sx$",
        "^a\\.b$","^a.b$","^(ab)+$","^a$\\n$","^[a-z&&[^b]]$","^[\\s]+$","^\\$","^a\\$","^$","^[a-c]*c$","^(?:a|b){2}$","^(?:a?){2}$","^x{2,}$","^[^\u0000-\u001f]+$"));
    try(Stream<Path> found=Files.walk(SCHEMAS)){
      for(var path:found.filter(p->p.toString().endsWith(".json")).toList())
        JSON.readTree(path.toFile()).findValues("pattern").stream().filter(JsonNode::isTextual).forEach(p->patterns.add(p.textValue()));
    }
    int plain=0;
    for(String text:patterns){
      Pattern pattern;
      try{pattern=Pattern.compile(text);}
      catch(java.util.regex.PatternSyntaxException ours){continue;}
      var quick=PlainPattern.of(text);
      if(quick==null)continue;
      plain++;
      var candidates=new ArrayList<>(TEXTS);
      candidates.addAll(List.of("a-b-a-x","aab","abc","bcc","aa","a.b","a\n","]","a]","-","x","xx","\t \n","ab\u00e0","\u007f","\u0000"));
      for(int n=0;n<400;n++){
        var some=new StringBuilder(candidates.get(random.nextInt(candidates.size())));
        for(int i=random.nextInt(3);i>0 && !some.isEmpty();i--)
          some.setCharAt(random.nextInt(some.length()),"abcxAZ09-_:./@ \n\\]^`{|}~\u0000\u007f\u0080".charAt(random.nextInt(26)));
        if(random.nextInt(4)==0)some.append("abc0\n-".charAt(random.nextInt(6)));
        candidates.add(some.toString());
      }
      for(String candidate:candidates)if(quick.surely(candidate))assertThat(pattern.matcher(candidate).find()).as("%s %s",text,candidate).isTrue();
    }
    assertThat(plain).isGreaterThan(15);
    // The most common ones never need the expression.
    assertThat(PlainPattern.of("^sha256:[0-9a-f]{64}$").surely("sha256:"+"0a".repeat(32))).isTrue();
    assertThat(PlainPattern.of("^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$").surely("10000000-0000-4000-8000-00000000000a")).isTrue();
    assertThat(PlainPattern.of("^[A-Za-z][A-Za-z0-9+.-]*:[^\\s<>\"{}|\\\\^`]+$").surely("https://example.org/a#b")).isTrue();
    for(String other:List.of("^a|b$","^a.b$","^(ab)+$","^[a-z&&[^b]]$","^a++$","^a\\$","^\\Sx$","\\S","^table:"))assertThat(PlainPattern.of(other)).as(other).isNull();
  }

  // --- The paths ---

  private static JsonNode grammar() throws IOException {
    var text=JSON.readTree(SCHEMAS.resolve("deferred/ouf.mapping-bundle.v1.schema.json").toFile()).findValues("pattern").stream()
        .map(JsonNode::textValue).filter(p->p!=null && p.contains("~[01]")).findFirst().orElseThrow();
    return JSON.createObjectNode().put("type","string").put("pattern",text);
  }

  @Test void aLongPathIsReadLikeAShortOne() throws IOException {
    var schema=grammar();
    var rules=new SchemaRules(schema,schema,false,HERE,this::file);
    for(String path:List.of("/"+"a".repeat(200_000),"/a~1b".repeat(50_000),"/".repeat(200_000))){
      assertThat(answer(()->rules.validate(TextNode.valueOf(path)))).isEqualTo("valid");
      assertThat(answer(()->rules.validate(TextNode.valueOf(path+"~2")))).startsWith("UDP_CONTRACT_INVALID");
    }
  }

  @Test void thePathGrammarOfTheContractsIsUnchanged() throws IOException {
    var schema=grammar();
    var both=pair(schema,schema,false,HERE);
    var texts=new ArrayList<>(List.of(""));
    for(int start=0,length=1;length<=6;length++){
      int end=texts.size();
      for(int i=start;i<end;i++)for(char c:"/~02a\n".toCharArray())texts.add(texts.get(i)+c);
      start=end;
    }
    assertThat(texts).hasSizeGreaterThan(50_000);
    var answers=new HashSet<String>();
    for(String text:texts)answers.add(both.same(TextNode.valueOf(text),"path"));
    assertThat(answers).hasSize(2);
  }

  @Test void anOrdinaryInstantIsReadByTheParser(){
    int ordinary=0;
    for(int n=0;n<200_000;n++){
      var text=new StringBuilder(TEXTS.get(15+random.nextInt(7)));
      for(int i=random.nextInt(3);i>0;i--)text.setCharAt(random.nextInt(text.length()),"0123456789-:.TZ+".charAt(random.nextInt(16)));
      if(!SchemaRules.ordinary(text.toString()))continue;
      ordinary++;
      assertThatCode(()->OffsetDateTime.parse(text)).as(text.toString()).doesNotThrowAnyException();
    }
    assertThat(ordinary).isGreaterThan(10_000);
    assertThat(SchemaRules.ordinary("2026-01-10T10:20:30Z")).isTrue();
  }
}
