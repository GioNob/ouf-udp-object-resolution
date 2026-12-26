package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.management.ManagementFactory;
import java.lang.ref.Reference;
import java.nio.file.*;
import java.util.*;
import java.util.function.Function;

/** Synthetic vocabularies as rich as the published ones, and the program that compiles them for many sources. */
final class VocabularyMemory {
  private static final String[] FIRST={"San","Castel","Monte","Villa","Borgo","Rocca","Torre","Pieve"};
  private static final String[] SECOND={"Giovanni","Franco","Rosso","Vecchio","Marina","Superiore","Lupo","Bianco","Secco","Fiorito"};
  private static final String[] THIRD={"al Fiume","in Colle","sul Mare","di Sopra","della Valle","Ligure","Veneto"};
  private static final String BASE="https://example.invalid/";
  private VocabularyMemory(){}

  static String code(int i){return Integer.toString(100000+i);}
  static String name(int i,String salt){
    return FIRST[i%8]+" "+SECOND[i/8%10]+" "+THIRD[i/80%7]+" "+Integer.toString(i/560,36)+salt;
  }
  /** Two notations, two identifiers, three labels, one period, two parents and one identity for each concept.
   * The only field is compared with the notations and, when named, with the names. */
  static ObjectNode rich(int size,String salt,boolean named)throws Exception{return rich(size,salt,named,true);}
  static ObjectNode rich(int size,String salt,boolean named,boolean third)throws Exception{
    var f=third?CodelistV3Test.vector("01-lexical"):CodelistV2Test.vector("01-lexical");
    var rule=f.withObject("/published/rule");
    var target=rule.get("target");
    var manifest=f.withObject("/manifest");
    ObjectNode prototype=f.at("/pages/0").deepCopy();
    prototype.remove("concepts");
    var pages=f.putArray("pages");
    for(int start=0;start<size;start+=256){
      var page=prototype.deepCopy().put("number",pages.size());
      pages.add(page);
      var concepts=page.putArray("concepts");
      for(int i=start;i<Math.min(size,start+256);i++){
        var c=concepts.addObject();
        String code=code(i),name=name(i,salt);
        c.put("iri",BASE+"controlled-vocabulary/territorial/cities/"+code+"-(1871-01-15)");
        c.putArray("types").add(target.get("rangeIri")).add(BASE+"onto/CLV/City").add(BASE+"core#Concept");
        c.putArray("branches").add(target.get("branchIri"));
        c.putArray("levels").add(target.get("level")).add("3");
        c.putArray("notations").add(code).add("0"+code.substring(1));
        c.putArray("identifiers");
        for(var id:Map.of("Codice catastale","H"+code.substring(2),"Codice ISTAT","0"+code.substring(1)).entrySet())
          c.withArray("identifiers").addObject().put("value",id.getValue()).putObject("identifierType")
              .put("predicate",BASE+"onto/CLV/hasIdentifierType").put("value",id.getKey()).put("language","it");
        var labels=c.putArray("labels");
        labels.addObject().put("kind","PREF").put("language","it").put("value",name);
        labels.addObject().put("kind","PREF").put("language","en").put("value",name);
        labels.addObject().put("kind","ALT").put("language","it").put("value",name.toUpperCase(Locale.ROOT));
        c.putArray("intervals").addObject().put("from",(1861+i%100)+"-01-01").put("until",i%4==3?(2030+i%10)+"-01-01":null);
        c.putArray("identities").addObject().put("predicate",BASE+"owl#sameAs").put("source",BASE+"anpr")
            .put("iri",BASE+"anpr/"+code);
        if(third)c.putArray("parents").add(BASE+"provinces/"+i%107).add(BASE+"regions/"+i%20);
      }
    }
    manifest.putObject("anomalies").put("emptyIntervals",0).put("invalidIntervals",0).put("multiplePositive",0);
    if(named){
      var route=rule.withArray("routes").addObject().put("field",str(rule,"field")).put("criterion","LABEL").put("comparison","G14");
      route.putObject("normalization").put("algorithm","G14").put("version",1).put("unicodeVersion","15.0.0");
      route.putArray("placeholders");
      var policy=route.putObject("labelPolicy");
      policy.putArray("languages").add("it");
      policy.putArray("kinds").add("PREF").add("ALT");
    }
    f.withObject("/receipt").put("status","VERIFIED");
    for(String k:List.of("rows","distinct")){
      var counts=f.withObject("/receipt/"+k);
      counts.fieldNames().forEachRemaining(name->counts.put(name,0));
      counts.put("total",1).put(third?"positive":"matched",1);
    }
    f.withObject("/evidence").putArray("observations").addObject().put("frequency",1)
        .putArray("input").addObject().put("field",str(rule,"field")).put("original",code(0));
    reseal(f);
    return f;
  }
  /** The pages changed: every seal above them follows. */
  static void reseal(ObjectNode f){
    var manifest=f.withObject("/manifest");
    var projection=JSON.createObjectNode();
    for(String k:List.of("schemeIri","edition","revisionId"))projection.set(k,manifest.get(k));
    var all=projection.putArray("concepts");
    var refs=manifest.putArray("pages");
    for(var page:f.get("pages")){
      page.get("concepts").forEach(all::add);
      refs.addObject().put("number",page.get("number").intValue()).put("conceptCount",page.get("concepts").size()).put("pageHash",hash(page));
    }
    manifest.put("conceptCount",all.size()).put("snapshotHash",hash(projection));
    manifest.put("indexHash",unsigned(manifest,"indexHash"));
    for(var pinned:List.of(f.withObject("/published/rule"),f.withObject("/receipt")))
      pinned.set("indexHash",manifest.get("indexHash"));
    f.withObject("/published/rule").set("snapshotHash",manifest.get("snapshotHash"));
    seal(f);
  }
  static void seal(ObjectNode f){
    var published=f.withObject("/published");
    var receipt=f.withObject("/receipt");
    published.put("ruleHash",hash(published.get("rule")));
    receipt.put("ruleHash",str(published,"ruleHash")).put("evidenceHash",hash(f.get("evidence")));
    published.withObject("/verification").put("receiptHash",hash(receipt));
  }
  /** The proofs of one source. The index stays the same object. */
  static ObjectNode source(ObjectNode f,String source){
    var mine=JSON.createObjectNode();
    for(String k:List.of("published","receipt","evidence"))mine.set(k,f.get(k).deepCopy());
    for(String k:List.of("manifest","pages"))mine.set(k,f.get(k));
    mine.withObject("/evidence/context").put("sourceId",source);
    mine.withObject("/receipt").put("sourceId",source);
    seal(mine);
    return mine;
  }

  /** A vocabulary that stays in memory, for the tests that need no budget. */
  static CodelistV2.Vocabulary held(CodelistV2Index index){
    var searches=new java.util.concurrent.ConcurrentHashMap<String,CodelistV3.Search>();
    return new CodelistV2.Vocabulary(){
      public <R> R index(Function<CodelistV2Index,R> call){return call.apply(index);}
      public <R> R search(String key,JsonNode request,Function<CodelistV3.Search,R> call){
        return call.apply(searches.computeIfAbsent(key,k->new CodelistV3.Search(request,index,bytes->{})));
      }
    };
  }
  static CodelistV2Index index(JsonNode f){
    return new CodelistV2Index(f.get("manifest"),(number,digest)->f.get("pages").get(number),bytes->{});
  }
  /** The files as this process reads them, with the number of the readings. */
  static CodelistIndexCache counting(Path directory,Map<String,Integer> read){
    var files=org.mockito.Mockito.spy(new CodelistIndexCache(directory.toString(),false));
    org.mockito.Mockito.doAnswer(call->{
      read.merge(call.getArgument(0),1,Integer::sum);
      return call.callRealMethod();
    }).when(files).artifact(org.mockito.Mockito.anyString());
    files.v3Enabled=true;
    files.configureV2(false,536870912);
    return files;
  }
  static CodelistV2 compile(JsonNode f){return new CodelistV2(f.get("published"),held(index(f)));}

  static CodelistIndexCache cache(Path directory,long bytes){
    var files=new CodelistIndexCache(directory.toString(),false);
    files.v3Enabled=true;
    files.configureV2(false,bytes);
    return files;
  }
  static JsonNode cell(JsonNode f,String original){
    var input=JSON.createArrayNode();
    input.addObject().put("original",original).set("field",f.at("/published/rule/field"));
    return input;
  }
  static CodelistValueVerifier reader(CodelistIndexCache files,JsonNode candidate,JsonNode f){
    return files.readers(candidate.get("mapping")).get(str(f.at("/published/rule"),"field"));
  }
  static long heap(){
    for(int i=0;i<2;i++)System.gc();
    return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
  }

  /** Writes the files of the index once and gives back the candidates of the sources, without the pages. */
  static List<JsonNode> install(Path directory,ObjectNode f,int sources)throws Exception{
    var manifest=(ObjectNode)f.get("manifest").deepCopy();
    String digest=str(manifest,"indexHash");
    manifest.remove("indexHash");
    write(directory,digest,manifest);
    for(var page:f.get("pages"))write(directory,hash(page),page);
    var candidates=new ArrayList<JsonNode>();
    for(int i=0;i<sources;i++){
      var one=source(f,"source-"+i);
      for(String k:List.of("receipt","evidence"))write(directory,hash(one.get(k)),one.get(k));
      candidates.add(CodelistV2FlowTest.candidate(one));
    }
    return candidates;
  }
  private static void write(Path directory,String digest,JsonNode value)throws Exception{
    Files.write(directory.resolve(digest.substring(7)+".json"),JSON.writeValueAsBytes(value));
  }

  /** Arguments: concepts, sources, vocabularies, cells. Every source installs its rule and then reads some cells. */
  public static void main(String[] args)throws Exception{
    int concepts=Integer.parseInt(args[0]),sources=Integer.parseInt(args[1]),vocabularies=Integer.parseInt(args[2]);
    int cells=Integer.parseInt(args[3]);
    var directory=Files.createTempDirectory("vocabulary");
    var field=JSON.createObjectNode();
    var candidates=new ArrayList<List<JsonNode>>();
    for(int v=0;v<vocabularies;v++){
      var f=rich(concepts,"v"+v,true);
      field.putObject("published").putObject("rule").set("field",f.at("/published/rule/field"));
      candidates.add(install(directory,f,sources));
    }
    var files=cache(directory,Long.getLong("bytes",536870912));
    long base=heap(),start=System.nanoTime();
    System.out.printf("START concepts=%d max=%d base=%d%n",concepts,Runtime.getRuntime().maxMemory(),base);
    for(int i=0;i<sources;i++)for(int v=0;v<vocabularies;v++){
      long begin=System.nanoTime();
      var reader=reader(files,candidates.get(v).get(i),field);
      long ready=System.nanoTime();
      for(int n=0;n<cells;n++)
        if(!reader.resolveV2(cell(field,name(n*7%concepts,"v"+v))).has("reason"))throw new AssertionError();
      long end=System.nanoTime();
      reader=null;
      System.out.printf("SOURCE %d VOCABULARY %d readerMs=%d cellMicros=%d counted=%d heldBytes=%d%n",i+1,v,(ready-begin)/1000000,
          (end-ready)/1000/Math.max(1,cells),files.v2.bytes(),heap()-base);
    }
    System.out.printf("DONE sources=%d ms=%d%n",sources,(System.nanoTime()-start)/1000000);
    Reference.reachabilityFence(files);
  }
}
