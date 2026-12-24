package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistExchange.*;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.same;
import static it.comune.trieste.ouf.udp.CodelistV2.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.function.Supplier;

/** Content-addressed files survive restart. The LRU charges the serialized UTF-8 bytes
 * of each shared index once, including its manifest. Eviction drops all its readers. */
final class CodelistV2Cache {
  private record Entry(CodelistV2Index index,long bytes,Map<String,CodelistValueVerifier> readers){}
  private final LinkedHashMap<String,Entry> indexes=new LinkedHashMap<>(16,.75f,true);
  private final CodelistIndexCache files;
  private final long limit;
  private long bytes;
  CodelistV2Cache(CodelistIndexCache files,long limit){
    this.files=files;
    this.limit=limit;
  }
  synchronized long bytes(){return bytes;}
  private synchronized Entry remember(Entry entry){
    String key=str(entry.index.manifest,"indexHash");
    var prior=indexes.get(key);
    if(prior!=null)return prior;
    while(bytes>limit-entry.bytes)bytes-=indexes.pollFirstEntry().getValue().bytes;
    indexes.put(key,entry);
    bytes+=entry.bytes;
    return entry;
  }
  CodelistValueVerifier cached(JsonNode leaf,String key){
    return cached(str(leaf.at("/codelist/rule"),"indexHash"),key);
  }
  synchronized CodelistValueVerifier cached(String digest,String key){
    var entry=indexes.get(digest);
    return entry==null?null:entry.readers.get(key);
  }

  private static JsonNode fetch(CodelistArtifacts.Fetch source,CodelistExchange route,ObjectNode query,JsonNode pin,String profile){
    query.putArray("extensions").add(profile);
    route.request(query);
    var answer=source.get(route,query,pin);
    route.response(query,answer);
    return query.has("kind")?answer.get("content"):answer;
  }

  private JsonNode get(String digest,CodelistArtifacts.Fetch source,Supplier<JsonNode> missing){
    if(source==null)return files.artifact(digest);
    // A file already there has just been read and proved: nothing to write, and no second reading.
    JsonNode data;
    if(files.stored(digest))data=files.artifact(digest);
    else{
      data=files.obtain(digest,missing);
      files.install(digest,data);
    }
    source.installed(digest);
    return data;
  }

  private JsonNode artifact(JsonNode bundle,String kind,String digest,CodelistArtifacts.Fetch source){
    return get(digest,source,()->fetch(source,CodelistExchange.valueOf("ARTIFACT_U_"+kind),
        CodelistArtifacts.request(bundle,kind,digest),null,profile(bundle)));
  }

  private long size(JsonNode value){
    try{return JSON.writeValueAsBytes(value).length;}
    catch(java.io.IOException failure){throw invalid();}
  }

  // Names need only the content-addressed index, not the receipt that verifies a column.
  CodelistV2Index vocabulary(JsonNode rule){return load(rule,null,false).index;}

  private Entry load(JsonNode rule,CodelistArtifacts.Fetch source,boolean fresh){
    String profile=rule.has("engineHash")?V3:V2;
    String digest=str(rule,"indexHash");
    Entry known;
    synchronized(this){known=indexes.get(digest);}
    // The digest names the content, so what this process has proved stays true. A new check only makes sure
    // that every file is still there for the next restart: reading a national list again takes many seconds.
    if(known!=null && (!fresh || stored(known,source)))return known;
    var data=get(digest,source,()->{
      ObjectNode manifest=fetch(source,MANIFEST_U,CodelistArtifacts.indexRequest(rule,-1),null,profile).deepCopy();
      manifest.remove("indexHash");
      return manifest;
    });
    check(data.isObject() && !data.has("indexHash"));
    ObjectNode manifest=((ObjectNode)data).put("indexHash",digest);
    CodelistV2Index.manifest(manifest);
    same(rule,manifest,"indexRef","generation","revisionId","edition","snapshotHash","publicationSetId");
    same(rule.get("target"),manifest,"schemeIri");
    long weight=size(manifest);
    require(weight<=limit,"CODELIST_INDEX_CAPACITY");
    var pages=JSON.createArrayNode();
    for(var pin:manifest.get("pages")){
      var page=get(str(pin,"pageHash"),source,()->{
        var q=CodelistArtifacts.indexRequest(rule,pin.get("number").intValue());
        var reply=fetch(source,PAGE_U,q,pin,profile);
        CodelistV2Index.page(pin,reply);
        same(manifest,reply,"indexRef","revisionId","generation");
        return reply;
      });
      weight+=size(page);
      require(weight<=limit,"CODELIST_INDEX_CAPACITY");
      pages.add(page);
    }
    var index=new CodelistV2Index(manifest,pages);
    return remember(new Entry(index,weight,new LinkedHashMap<>(16,.75f,true){
      protected boolean removeEldestEntry(Map.Entry<String,CodelistValueVerifier> e){return size()>32;}
    }));
  }

  /** The key of a reader names its practice, rule and receipt. Building it again compares every name of the list. */
  private boolean proved(JsonNode published,CodelistArtifacts.Fetch source){
    String receipt=str(published.get("verification"),"receiptHash");
    if(!files.stored(receipt))return false;
    String evidence=str(files.artifact(receipt),"evidenceHash");
    Entry entry;
    synchronized(this){entry=indexes.get(str(published.get("rule"),"indexHash"));}
    if(entry==null || !files.stored(evidence) || !stored(entry,source))return false;
    if(source!=null)for(var digest:List.of(receipt,evidence))source.installed(digest);
    return true;
  }

  private boolean stored(Entry entry,CodelistArtifacts.Fetch source){
    var digests=new ArrayList<String>();
    digests.add(str(entry.index.manifest,"indexHash"));
    for(var pin:entry.index.manifest.get("pages"))digests.add(str(pin,"pageHash"));
    if(!digests.stream().allMatch(files::stored))return false;
    if(source!=null)digests.forEach(source::installed);
    return true;
  }

  void prepare(JsonNode candidate,CodelistArtifacts.Fetch source){
    var b=candidate.get("mapping");
    if(source!=null)source=source.scoped(b.get("scope"));
    var planned=index(candidate.at("/evidence/model/plan/leaves"),"field");
    var maps=index(b.get("valueMaps"),"valueMapRef");
    var verified=new HashSet<String>();
    for(var leaf:b.get("include"))if(leaf(leaf)){
      var rule=leaf.at("/codelist/rule");
      verify(b,leaf,maps.get(str(leaf,"valueMapRef")),source,verified.add(str(rule,"indexHash")));
      var plan=planned.get(str(leaf,"field")).get("codelist");
      var receipt=files.artifact(str(plan.get("verification"),"receiptHash"));
      same(receipt,plan,"evidenceRef");
      if("CSV".equals(b.at("/source/mode").asText()))
        check(receipt.at("/rows/total").equals(candidate.at("/evidence/model/source/observed/rowCount")));
    }
  }

  CodelistValueVerifier verify(JsonNode b,JsonNode leaf,JsonNode descriptor,CodelistArtifacts.Fetch source,boolean fresh){
    require(files.active(b),UNSUPPORTED);
    check(descriptor!=null && "VALUE_MAP_V2".equals(str(leaf,"reader"))
        && "CONCEPT".equals(leaf.at("/target/role").asText())
        && !leaf.has("constructor") && !leaf.has("transformations") && !leaf.has("nativeList"));
    String key=CodelistIndexCache.key(b,leaf,descriptor);
    var policy=leaf.at("/codelist/rule/identityPolicy");
    if(!policy.isMissingNode()){
      schema("identityPolicy",policy);
      require(files.identity!=null && files.identity.approved(b.get("scope"),policy),"CODELIST_IDENTITY_NOT_AUTHORIZED");
    }
    var cached=cached(leaf,key);
    if(cached!=null && (!fresh || proved(leaf.get("codelist"),source)))return cached;
    ObjectNode published=leaf.get("codelist").deepCopy();
    same(published.remove("approval"),b.at("/model/approval"),"channel","receiptRef","basisHash","rulesHash");
    schema("published",published);
    var rule=published.get("rule");
    check(hash(rule).equals(str(published,"ruleHash")));
    same(rule,leaf,"field","valueMapRef");
    same(rule.get("target"),leaf.get("target"),"propertyIri","node");
    same(rule,b,"generation");
    same(rule,b.at("/model/catalog"),"publicationSetId");
    var dependencies=new HashSet<JsonNode>();
    for(var f:leaf.path("dependsOn"))check(dependencies.add(f));
    for(var f:rule.get("dependsOn"))check(dependencies.remove(f));
    check(dependencies.isEmpty());
    same(rule,descriptor,"valueMapRef","revisionId");
    var definition=descriptor.get("definition");
    same(rule,definition,"indexRef","indexHash");
    same(descriptor,definition,"targetVocabulary");
    check("INDEX_REF".equals(str(definition,"kind")) && hash(definition).substring(7).equals(str(descriptor,"definitionSha256"))
        && str(descriptor,"targetVocabulary").equals(str(rule.get("target"),"schemeIri")+"@"+str(rule,"publicationSetId")));
    var receipt=artifact(b,"receipt",str(published.get("verification"),"receiptHash"),source);
    schema("receipt",receipt);
    same(receipt,b.get("scope"),"tenant","sourceId");
    same(receipt,b.get("model"),"analysisId","revision");
    same(receipt,rule,"generation","indexHash","field");
    same(receipt,published,"ruleHash");
    check(receipt.get("catalogHash").equals(b.at("/model/catalog/hash"))
        && receipt.get("profileHash").equals(b.at("/model/binding/profileHash"))
        && ("CSV".equals(b.at("/source/mode").asText())?"CSV_FILE":"FIRST_API_LOT").equals(str(receipt,"basis")));
    var evidence=artifact(b,"evidence",str(receipt,"evidenceHash"),source);
    var entry=load(rule,source,fresh);
    var v2=new CodelistV2(published,entry.index);
    v2.verifyEvidence(receipt,evidence);
    var reader=new CodelistValueVerifier(v2);
    synchronized(this){entry.readers.put(key,reader);}
    return reader;
  }
}
