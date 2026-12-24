package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

import java.nio.file.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.*;

@Component
final class CodelistIndexCache {
  // Reuse a single scheduler when both profiles are installed.
  @org.springframework.context.annotation.Bean
  @org.springframework.boot.autoconfigure.condition.ConditionalOnProperty(name={"ouf.udp.execution.enabled",
      "ouf.udp.deferred-visibility.enabled"},havingValue="true")
  @org.springframework.boot.autoconfigure.condition.ConditionalOnExpression("!${ouf.udp.codelist-v1-enabled:false} and (${ouf.udp.codelist-v2-enabled:false} or ${ouf.udp.codelist-v3-enabled:false})")
  static CodelistFetch v2OnlyFetch(org.springframework.jdbc.core.simple.JdbcClient db,
      org.springframework.transaction.support.TransactionTemplate tx,PublishedRuntimeConfiguration client){
    return new CodelistFetch(db,tx,client);
  }

  static final int MAX_BYTES=64*1024*1024;
  private final Path directory;
  final boolean enabled;
  @org.springframework.beans.factory.annotation.Autowired(required=false) CodelistIdentity identity;
  private boolean v2Enabled;
  @Value("${ouf.udp.codelist-v3-enabled:false}") boolean v3Enabled;
  CodelistV2Cache v2;
  @org.springframework.beans.factory.annotation.Autowired
  void configureV2(@Value("${ouf.udp.codelist-v2-enabled:false}") boolean active,
      @Value("${ouf.udp.codelist-v2-cache-bytes:536870912}") long bytes){
    check(bytes>0 && heapFraction>0 && heapFraction<1);
    byteLimit=bytes;
    v2Enabled=active;
    if(active || v3Enabled)v2=new CodelistV2Cache(this);
  }
  private long byteLimit=536870912;
  // The rest of the heap is for lots, files, proofs being read and requests.
  @Value("${ouf.udp.codelist-heap-fraction:0.4}") double heapFraction=.4;
  /** Everything compiled from the vocabularies, of every version. */
  CodelistMemory memory=new CodelistMemory(this::limit,CodelistMemory.TURN);
  /** What the heap can give, never more than what the installation allows. */
  long limit(){return Math.min(byteLimit,(long)(Runtime.getRuntime().maxMemory()*heapFraction));}
  boolean supportsV2(){return v2Enabled;}
  boolean supportsV3(){return v3Enabled;}
  boolean active(JsonNode b){
    if(b==null)return enabled;
    return switch(CodelistV2.profile(b)){
      case CodelistV2.V3 -> v3Enabled;
      case CodelistV2.V2 -> v2Enabled;
      default -> enabled;
    };
  }
  void version(JsonNode b){
    CodelistV2.require(!CodelistV2.bundle(b) || active(b),CodelistV2.UNSUPPORTED);
  }
  private record CompiledKey(String key){}

  CodelistIndexCache(@Value("${ouf.udp.codelist-index-directory:}") String directory,
      @Value("${ouf.udp.codelist-v1-enabled:false}") boolean enabled){
    this.enabled=enabled;
    this.directory=directory.isBlank()?null:Path.of(directory);
  }

  static final class Unavailable extends org.springframework.web.server.ResponseStatusException {
    final String digest;
    Unavailable(String digest){
      super(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE,"UDP_CODELIST_INDEX_UNAVAILABLE");
      this.digest=digest;
    }
  }

  // Bypass compiled readers. Only the exact failed file can supply fresh evidence.
  void probe(String digest){artifact(digest);}

  JsonNode artifact(String digest){
    check(directory!=null && digest.matches("sha256:[a-f0-9]{64}"));
    try{
      var file=directory.resolve(digest.substring(7)+".json");
      check(!Files.isSymbolicLink(file));
      try(var stream=Files.newInputStream(file,LinkOption.NOFOLLOW_LINKS)){
        var bytes=stream.readNBytes(MAX_BYTES+1);
        check(bytes.length<=MAX_BYTES);
        var data=decode(bytes);
        check(hash(data).equals(digest));
        return data;
      }
    }catch(java.io.IOException unavailable){
      throw new Unavailable(digest);
    }
  }

  boolean stored(String digest){
    return directory!=null && digest.matches("sha256:[a-f0-9]{64}")
        && Files.isRegularFile(directory.resolve(digest.substring(7)+".json"),LinkOption.NOFOLLOW_LINKS);
  }

  JsonNode obtain(String digest,java.util.function.Supplier<JsonNode> missing){
    try{return artifact(digest);}
    catch(Unavailable absent){
      check((enabled || v2Enabled || v3Enabled) && !Files.isSymbolicLink(directory));
      if(!Files.notExists(directory.resolve(digest.substring(7)+".json"),LinkOption.NOFOLLOW_LINKS))throw absent;
      var value=missing.get();
      check(hash(value).equals(digest));
      return value;
    }
  }

  synchronized void install(String digest,JsonNode data){
    check((enabled || v2Enabled || v3Enabled) && directory!=null && hash(data).equals(digest) && !Files.isSymbolicLink(directory));
    var file=directory.resolve(digest.substring(7)+".json");
    if(Files.exists(file,LinkOption.NOFOLLOW_LINKS)){artifact(digest);return;}
    try{
      var bytes=JSON.writeValueAsBytes(data);
      check(bytes.length<=MAX_BYTES);
      if(Files.getFileStore(directory).getUsableSpace()<MAX_BYTES+bytes.length)throw new Unavailable(digest);
      var temp=Files.createTempFile(directory,".pending-",".tmp");
      try{
        try(var channel=java.nio.channels.FileChannel.open(temp,StandardOpenOption.WRITE,LinkOption.NOFOLLOW_LINKS)){
          var buffer=java.nio.ByteBuffer.wrap(bytes);
          while(buffer.hasRemaining())channel.write(buffer);
          channel.force(true);
        }
        Files.move(temp,file,StandardCopyOption.ATOMIC_MOVE);
        if(directory.getFileSystem().supportedFileAttributeViews().contains("posix")){
          try(var dir=java.nio.channels.FileChannel.open(directory,StandardOpenOption.READ)){dir.force(true);}
        }
      }finally{Files.deleteIfExists(temp);}
      artifact(digest);
    }catch(java.io.IOException unavailable){throw new Unavailable(digest);}
  }

  void evidence(JsonNode planned){
    var receipt=artifact(str(planned.get("verification"),"receiptHash"));
    same(receipt,planned,"evidenceRef");
  }

  // INSTALL replays the candidate without a fetcher. A compiled reader is not a CSV attestation.
  void verifyCachedCsv(JsonNode bundle,JsonNode observed){
    var readers=readers(bundle);
    for(var leaf:bundle.get("include"))if(controlled(leaf)){
      var field=str(leaf,"field");
      var receipt=artifact(str(leaf.at("/codelist/verification"),"receiptHash"));
      var evidence=artifact(str(receipt,"evidenceHash"));
      readers.get(field).coverage(receipt,evidence).verifyCsv(observed,field);
    }
  }

  boolean compiled(JsonNode b){
    var maps=index(b.get("valueMaps"),"valueMapRef");
    for(var leaf:b.path("include"))if(controlled(leaf)){
      var descriptor=maps.get(str(leaf,"valueMapRef"));
      check(descriptor!=null);
      if(CodelistV2.leaf(leaf)){
        version(b);
        if(!v2.compiled(leaf,key(b,leaf,descriptor)))return false;
      }else if(cached(key(b,leaf,descriptor))==null)return false;
    }
    return true;
  }

  static String key(JsonNode b,JsonNode leaf,JsonNode descriptor){
    return hash(List.of(b.get("scope"),b.get("model"),b.get("source"),b.path("generation"),leaf,descriptor));
  }

  CodelistValueVerifier load(JsonNode b,JsonNode leaf,JsonNode descriptor){
    check(descriptor!=null);
    if(CodelistV2.leaf(leaf)){
      version(b);
      return v2.verify(b,leaf,descriptor,null,false);
    }
    var key=key(b,leaf,descriptor);
    var cached=cached(key);
    if(cached!=null)return cached;
    var weight=new long[1];
    var result=verify(b,leaf,descriptor,digest->{
      var document=artifact(digest);
      weight[0]+=2*HeapWeight.tree(document);
      return document;
    });
    // The reader keeps the concepts of the index and one entry for each notation.
    memory.keep(new CompiledKey(key),result,weight[0]);
    return result;
  }

  CodelistValueVerifier cached(String key){return memory.get(new CompiledKey(key));}

  CodelistValueVerifier verify(JsonNode b,JsonNode leaf,JsonNode descriptor,java.util.function.Function<String,JsonNode> get){
    var published=leaf.get("codelist");
    var rule=published.get("rule");
    check("VALUE_MAP_V2".equals(str(leaf,"reader")) && descriptor!=null
        && !leaf.has("constructor") && !leaf.has("transformations") && !leaf.has("nativeList")
        && "CONCEPT".equals(leaf.at("/target/role").asText()));
    same(rule,leaf,"field","valueMapRef");
    same(rule,leaf.get("target"),"propertyIri","node");
    same(rule,b.at("/model/catalog"),"publicationSetId");
    same(published.path("approval"),b.at("/model/approval"),"channel","receiptRef","basisHash","rulesHash");
    var deps=new HashSet<String>();
    for(var dep:leaf.path("dependsOn"))deps.add(dep.asText());
    for(var dep:List.of(rule.at("/match/descriptionField"),rule.at("/validity/field")))
      if(!dep.isMissingNode())check(deps.contains(dep.asText()) && !dep.equals(leaf.get("field")));
    var verification=published.path("verification");
    var receipt=get.apply(str(verification,"receiptHash"));
    validate("receipt",receipt);
    same(verification,receipt,"assessmentRef");
    same(receipt,b.get("scope"),"tenant","sourceId");
    same(receipt,published,"ruleHash");
    same(receipt,rule,"field");
    same(receipt,b.get("model"),"analysisId","revision");
    same(receipt,b,"generation");
    check(receipt.get("catalogHash").equals(b.at("/model/catalog/hash"))
        && receipt.get("profileHash").equals(b.at("/model/binding/profileHash"))
        && ("CSV".equals(b.at("/source/mode").asText())?"CSV_FILE":"FIRST_API_LOT").equals(str(receipt,"basis")));
    check(("VERIFIED_PARTIAL".equals(str(receipt,"status")))==(receipt.at("/distinct/unmatched").asLong()>0));
    check(Set.of("VERIFIED","VERIFIED_PARTIAL").contains(str(receipt,"status"))
        && receipt.at("/distinct/matched").asLong()>0 && receipt.at("/rows/matched").asLong()>0);
    for(String k:List.of("distinct","rows")){
      var counts=receipt.get(k);
      check(counts.path("total").asLong()==counts.path("matched").asLong()+counts.path("unmatched").asLong()
          +counts.path("missing").asLong() && counts.path("ambiguous").asLong()<=counts.path("unmatched").asLong());
    }
    var evidence=get.apply(str(receipt,"evidenceHash"));
    validate("evidence",evidence);
    same(evidence,receipt,"tenant","sourceId","analysisId","revision","field","practiceRef","profileHash",
        "pinVersion","catalogHash","generation","basis","evidenceRef");
    check(evidence.get("schemaHash").equals(b.at("/source/schemaHash")));
    return new CodelistValueVerifier(published,descriptor,get.apply(str(rule.get("vocabulary"),"indexHash")),
        rule.path("match").has("localMapHash")?get.apply(str(rule.get("match"),"localMapHash")):null,enabled);
  }

  Map<String,CodelistValueVerifier> readers(JsonNode b){
    if(!present(b))return Map.of();
    var maps=index(b.get("valueMaps"),"valueMapRef");
    var result=new HashMap<String,CodelistValueVerifier>();
    for(var leaf:b.get("include"))if(controlled(leaf))
      result.put(str(leaf,"field"),load(b,leaf,maps.get(str(leaf,"valueMapRef"))));
    return result;
  }
}
