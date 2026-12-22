package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistExchange.*;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.same;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.controlled;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Only CHECK supplies a fetcher. Normal readers never perform network I/O. */
final class CodelistArtifacts {
  interface Fetch {
    JsonNode get(CodelistExchange route,JsonNode request,JsonNode page);
    default void installed(String digest){}
  }

  static ObjectNode request(JsonNode bundle,String kind,String digest){
    var scope=bundle.get("scope");
    var q=JSON.createObjectNode().put("tenant",str(scope,"tenant")).put("sourceId",str(scope,"sourceId"))
        .put("generation",str(bundle,"generation")).put("kind",kind).put("digest",digest);
    q.putArray("extensions").add("ouf.codelist.v1");
    return q;
  }

  static ObjectNode indexRequest(JsonNode vocabulary,int ordinal){
    var q=JSON.createObjectNode().put("indexRef",str(vocabulary,"indexRef"))
        .put("indexHash",str(vocabulary,"indexHash")).put("ordinal",ordinal);
    q.putArray("extensions").add("ouf.codelist.v1");
    return q;
  }

  static JsonNode data(Fetch fetch,JsonNode bundle,String kind,String digest){
    var q=request(bundle,kind,digest);
    var route=CodelistExchange.valueOf("ARTIFACT_U_"+kind);
    var result=fetch.get(route,q,null);
    route.response(q,result);
    return result.get("content");
  }

  static void page(JsonNode request,JsonNode pin,JsonNode response){
    var concepts=response.get("concepts");
    same(request,pin,"ordinal");
    check(concepts.size()==pin.path("count").asInt() && hash(concepts).equals(str(pin,"hash")));
  }

  static JsonNode assemble(Fetch fetch,JsonNode rule){
    var vocabulary=rule.get("vocabulary");
    var q=indexRequest(vocabulary,-1);
    var manifest=fetch.get(MANIFEST_U,q,null);
    MANIFEST_U.response(q,manifest);
    same(manifest,vocabulary,"revisionId","edition","schemeIri");
    same(manifest,rule,"publicationSetId");
    ObjectNode result=manifest.deepCopy();
    result.remove(List.of("pages","order","indexHash"));
    var concepts=result.putArray("concepts");
    String prior="";
    long bytes=0;
    for(var pin:manifest.get("pages")){
      var request=indexRequest(vocabulary,pin.path("ordinal").asInt());
      var response=fetch.get(PAGE_U,request,pin);
      PAGE_U.response(request,response);
      page(request,pin,response);
      for(var concept:response.get("concepts")){
        var iri=str(concept,"iri");
        check(prior.compareTo(iri)<0);
        prior=iri;
        bytes+=concept.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length+1;
        check(bytes<=CodelistIndexCache.MAX_BYTES);
        concepts.add(concept);
      }
    }
    check(hash(result).equals(str(vocabulary,"indexHash")));
    return result;
  }

  static void prepare(CodelistIndexCache cache,JsonNode candidate,Fetch fetch){
    var b=candidate.get("mapping");
    var planned=index(candidate.at("/evidence/model/plan/leaves"),"field");
    var maps=index(b.get("valueMaps"),"valueMapRef");
    for(var leaf:b.get("include"))if(controlled(leaf)){
      var published=leaf.get("codelist");
      var rule=published.get("rule");
      check(hash(rule).equals(str(published,"ruleHash")));
      same(published.get("approval"),b.at("/model/approval"),"channel","receiptRef","basisHash","rulesHash");
      same(rule,leaf,"field","valueMapRef");
      same(rule,leaf.get("target"),"propertyIri","node");
      var descriptor=maps.get(str(leaf,"valueMapRef"));
      check(descriptor!=null && descriptor.path("definition").isObject());
      same(rule.get("vocabulary"),descriptor.get("definition"),"indexRef","indexHash");
      var checked=new LinkedHashMap<String,JsonNode>();
      String receiptHash=str(published.get("verification"),"receiptHash");
      var receipt=cache.obtain(receiptHash,()->data(fetch,b,"receipt",receiptHash));
      CodelistExchange.validate("receipt",receipt);
      same(receipt,planned.get(str(leaf,"field")).get("codelist"),"evidenceRef");
      same(receipt,published,"ruleHash");
      same(receipt,b,"generation");
      same(receipt,b.get("scope"),"tenant","sourceId");
      checked.put(receiptHash,receipt);
      String evidenceHash=str(receipt,"evidenceHash");
      var evidence=cache.obtain(evidenceHash,()->data(fetch,b,"evidence",evidenceHash));
      CodelistExchange.validate("evidence",evidence);
      if(candidate.has("asset"))check(evidence.get("inputHash").equals(candidate.at("/asset/fileHash")));
      checked.put(evidenceHash,evidence);
      String indexHash=str(rule.get("vocabulary"),"indexHash");
      checked.put(indexHash,cache.obtain(indexHash,()->assemble(fetch,rule)));
      if(rule.get("match").has("localMapHash")){
        String local=str(rule.get("match"),"localMapHash");
        var map=cache.obtain(local,()->data(fetch,b,"localMap",local));
        CodelistExchange.validate("localMap",map);
        checked.put(local,map);
      }
      var reader=cache.verify(b,leaf,descriptor,checked::get);
      long rows=reader.coverage(receipt,evidence);
      var source=candidate.at("/evidence/model/source");
      if("CSV".equals(source.path("mode").asText())){
        var count=source.at("/observed/rowCount");
        check(count.isIntegralNumber() && count.canConvertToLong() && rows==count.longValue());
      }
      checked.forEach(cache::install);
      checked.keySet().forEach(fetch::installed);
    }
  }
}
