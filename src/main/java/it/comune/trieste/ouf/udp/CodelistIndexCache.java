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
  private final Path directory;
  final boolean enabled;
  private final Map<String,CodelistValueVerifier> compiled=Collections.synchronizedMap(
      new LinkedHashMap<>(16,.75f,true){
        protected boolean removeEldestEntry(Map.Entry<String,CodelistValueVerifier> e){return size()>32;}
      });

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

  private JsonNode artifact(String digest){
    check(directory!=null && digest.matches("sha256:[a-f0-9]{64}"));
    try{
      var file=directory.resolve(digest.substring(7)+".json");
      try(var stream=Files.newInputStream(file)){
        var bytes=stream.readNBytes(67108865);
        check(bytes.length<=67108864);
        var data=decode(bytes);
        check(hash(data).equals(digest));
        return data;
      }
    }catch(java.io.IOException unavailable){
      throw new Unavailable(digest);
    }
  }

  void evidence(JsonNode planned){
    var receipt=artifact(str(planned.get("verification"),"receiptHash"));
    same(receipt,planned,"evidenceRef");
  }

  boolean compiled(JsonNode b){
    var maps=index(b.get("valueMaps"),"valueMapRef");
    for(var leaf:b.path("include"))if(controlled(leaf)){
      var descriptor=maps.get(str(leaf,"valueMapRef"));
      check(descriptor!=null);
      if(!compiled.containsKey(key(b,leaf.get("codelist"),descriptor)))return false;
    }
    return true;
  }

  private String key(JsonNode b,JsonNode published,JsonNode descriptor){
    return hash(List.of(b.get("scope"),b.get("model"),b.get("source"),published,descriptor));
  }

  CodelistValueVerifier load(JsonNode b,JsonNode leaf,JsonNode descriptor){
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
    var key=key(b,published,descriptor);
    var cached=compiled.get(key);
    if(cached!=null)return cached;
    var verification=published.path("verification");
    var receipt=artifact(str(verification,"receiptHash"));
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
    var evidence=artifact(str(receipt,"evidenceHash"));
    validate("evidence",evidence);
    same(evidence,receipt,"tenant","sourceId","analysisId","revision","field","practiceRef","profileHash",
        "pinVersion","catalogHash","generation","basis","evidenceRef");
    check(evidence.get("schemaHash").equals(b.at("/source/schemaHash")));
    var result=new CodelistValueVerifier(published,descriptor,artifact(str(rule.get("vocabulary"),"indexHash")),
        rule.path("match").has("localMapHash")?artifact(str(rule.get("match"),"localMapHash")):null);
    compiled.put(key,result);
    return result;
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
