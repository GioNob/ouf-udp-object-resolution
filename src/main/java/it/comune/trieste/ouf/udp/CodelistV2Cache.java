package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistExchange.*;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.same;
import static it.comune.trieste.ouf.udp.CodelistV2.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.function.*;

/** Content-addressed files survive restart. What is compiled from them is lent by CodelistMemory: one index for each
 * content, one search for each different question, one small reader for each practice and rule. */
final class CodelistV2Cache {
  private record IndexKey(String digest){}
  private record SearchKey(String digest,String request){}
  private record ReaderKey(String digest,String key){}
  private final CodelistIndexCache files;
  CodelistV2Cache(CodelistIndexCache files){this.files=files;}
  long bytes(){return files.memory.bytes();}

  CodelistValueVerifier cached(String digest,String key){return files.memory.get(new ReaderKey(digest,key));}
  /** The rule is verified and its vocabulary is in memory: nothing has to be read before using it. */
  boolean compiled(JsonNode leaf,String key){
    String digest=str(leaf.at("/codelist/rule"),"indexHash");
    return cached(digest,key)!=null && files.memory.resident(new IndexKey(digest));
  }

  private CodelistV2Index read(String digest,CodelistMemory.Charge charge){
    var data=files.artifact(digest);
    check(data.isObject() && !data.has("indexHash"));
    return new CodelistV2Index(((ObjectNode)data).put("indexHash",digest),(n,page)->files.artifact(page),charge);
  }
  /** Reads the files when the vocabulary is not in memory. A missing or altered one is told as it is. */
  void ready(String digest){
    files.memory.<CodelistV2Index,Object>use(new IndexKey(digest),charge->read(digest,charge),index->null);
  }
  // A value being read is not wrong because the file has changed after its rule was verified.
  <R> R lend(String digest,Function<CodelistV2Index,R> call){
    return files.memory.use(new IndexKey(digest),charge->{
      try{return read(digest,charge);}
      catch(IllegalArgumentException damaged){throw new CodelistIndexCache.Unavailable(digest);}
    },call);
  }
  private Vocabulary vocabulary(String digest){
    return new Vocabulary(){
      public <R> R index(Function<CodelistV2Index,R> call){return lend(digest,call);}
      public <R> R search(String hash,JsonNode request,Function<CodelistV3.Search,R> call){
        return files.memory.use(new SearchKey(digest,hash),
            charge->index(vocabulary->new CodelistV3.Search(request,vocabulary,charge)),call);
      }
    };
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

  /** Gets what is missing on disk, so that the next restart does not need Semantic. */
  private void obtain(JsonNode rule,CodelistArtifacts.Fetch source){
    String profile=rule.has("engineHash")?V3:V2;
    String digest=str(rule,"indexHash");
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
    for(var pin:manifest.get("pages"))if(!files.stored(str(pin,"pageHash")))get(str(pin,"pageHash"),source,()->{
      var q=CodelistArtifacts.indexRequest(rule,pin.get("number").intValue());
      var reply=fetch(source,PAGE_U,q,pin,profile);
      CodelistV2Index.page(pin,reply);
      same(manifest,reply,"indexRef","revisionId","generation");
      return reply;
    });
  }

  /** The key of a reader names its practice, rule and receipt. Building it again compares every name of the list. */
  private boolean proved(JsonNode leaf,String key,CodelistArtifacts.Fetch source){
    var published=leaf.get("codelist");
    String receipt=str(published.get("verification"),"receiptHash");
    if(!files.stored(receipt))return false;
    String evidence=str(files.artifact(receipt),"evidenceHash");
    if(!compiled(leaf,key) || !files.stored(evidence) || !stored(str(published.get("rule"),"indexHash"),source))return false;
    if(source!=null)for(var digest:List.of(receipt,evidence))source.installed(digest);
    return true;
  }

  // The digest names the content, so what this process has proved stays true. A new check only makes sure
  // that every file is still there for the next restart: reading a national list again takes many seconds.
  private boolean stored(String digest,CodelistArtifacts.Fetch source){
    Set<String> digests=lend(digest,index->Set.copyOf(index.digests));
    if(!digests.stream().allMatch(files::stored))return false;
    if(source!=null)digests.forEach(source::installed);
    return true;
  }

  void prepare(JsonNode candidate,CodelistArtifacts.Fetch source){
    try{verify(candidate,source);}
    catch(CodelistWait wait){
      // Only CHECK has a source, and nobody has approved its candidate yet.
      if(source!=null && CodelistMemory.tooLarge(wait))throw new MemoryLimit();
      throw wait;
    }
  }

  private void verify(JsonNode candidate,CodelistArtifacts.Fetch source){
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
    String digest=str(leaf.at("/codelist/rule"),"indexHash");
    var cached=cached(digest,key);
    if(cached!=null){
      if(!fresh)ready(digest);
      if(!fresh || proved(leaf,key,source))return cached;
    }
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
    if(source!=null && fresh)obtain(rule,source);
    ready(digest);
    if(source!=null && fresh)stored(digest,source);
    var v2=new CodelistV2(published,vocabulary(digest));
    v2.verifyEvidence(receipt,evidence);
    var reader=new CodelistValueVerifier(v2);
    files.memory.keep(new ReaderKey(digest,key),reader,3*HeapWeight.tree(published));
    return reader;
  }
}
