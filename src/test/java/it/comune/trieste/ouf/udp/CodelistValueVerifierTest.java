package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

import java.nio.file.*;
import java.security.MessageDigest;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class CodelistValueVerifierTest {
  static final Path ROOT=Path.of("contracts","ouf.codelist.v1");
  static JsonNode vector(String prefix)throws Exception{
    try(var paths=Files.list(ROOT.resolve("vectors"))){
      return decode(Files.readAllBytes(paths.filter(p->p.getFileName().toString().startsWith(prefix))
          .findFirst().orElseThrow().resolve("case.json")));
    }
  }

  @Test void negotiationIsExplicitAndPreservesLegacy(){
    var proof=JSON.createObjectNode();
    assertSame(proof,LotCompatibility.negotiated(proof,false));
    assertThrows(IllegalArgumentException.class,()->LotCompatibility.negotiated(proof,true));
    proof.putArray("extensions").add("ouf.codelist.v1");
    assertTrue(LotCompatibility.negotiated(proof,true).isEmpty());
    assertTrue(proof.has("extensions"));
  }

  static ObjectNode installed(JsonNode v,Path dir)throws Exception{
    var published=v.get("published");
    var receipt=v.get("receipt");
    var b=JSON.createObjectNode().put("generation",str(receipt,"generation"));
    b.putObject("scope").put("tenant",str(receipt,"tenant")).put("sourceId",str(receipt,"sourceId"));
    b.putObject("source").put("mode","CSV").put("schemaHash",str(v.get("evidence"),"schemaHash"));
    var model=b.putObject("model").put("analysisId",str(receipt,"analysisId"));
    model.set("revision",receipt.get("revision"));
    model.set("approval",published.get("approval"));
    model.putObject("catalog").put("hash",str(receipt,"catalogHash"))
        .put("publicationSetId",published.at("/rule/publicationSetId").asText());
    model.putObject("binding").put("profileHash",str(receipt,"profileHash"));
    var leaf=b.putArray("include").addObject().put("reader","VALUE_MAP_V2").put("field",str(receipt,"field"))
        .put("valueMapRef",str(v.get("descriptor"),"valueMapRef"));
    leaf.set("codelist",published);
    leaf.putObject("target").put("role","CONCEPT").put("node",published.at("/rule/node").asText())
        .put("propertyIri",published.at("/rule/propertyIri").asText());
    b.putArray("valueMaps").add(v.get("descriptor"));
    for(String name:List.of("receipt","evidence","index"))
      Files.writeString(dir.resolve(hash(v.get(name)).substring(7)+".json"),v.get(name).toString());
    return b;
  }

  @Test void installedPartialRuleRequiresCompleteLocalArtifacts(@org.junit.jupiter.api.io.TempDir Path dir)throws Exception{
    var v=vector("10-");
    var b=installed(v,dir);
    var cache=new CodelistIndexCache(dir.toString(),true);
    assertEquals(1,cache.readers(b).size());
    var contract=new LotContract(new FrozenContractValidator(JSON));
    contract.codes=new CodelistIndexCache(dir.toString(),false);
    assertThrows(IllegalArgumentException.class,()->contract.publication(b));
    assertEquals(1,contract.readers(b).size());
    var file=dir.resolve(hash(v.get("index")).substring(7)+".json");
    Files.delete(file);
    var error=assertThrows(org.springframework.web.server.ResponseStatusException.class,
        ()->new CodelistIndexCache(dir.toString(),true).readers(b));
    assertEquals(503,error.getStatusCode().value());
    Files.writeString(file,"{}");
    assertThrows(IllegalArgumentException.class,()->new CodelistIndexCache(dir.toString(),true).readers(b));
  }

  @Test void sameOccurrenceAndCanonicalValueAreMandatory()throws Exception{
    var v=vector("06-");
    var input=v.at("/cases/0/input");
    var proof=v.at("/cases/0/expected");
    var reader=reader(v);
    assertThrows(IllegalArgumentException.class,()->reader.verify(v.at("/cases/1/input"),proof,proof.get("iri")));
    assertThrows(IllegalArgumentException.class,()->reader.verify(input,proof,null));
  }

  @Test void manifest()throws Exception{
    var manifest=decode(Files.readAllBytes(ROOT.resolve("manifest.json")));
    assertEquals(31,manifest.path("files").size());
    for(var file:manifest.get("files").properties()){
      var bytes=Files.readAllBytes(ROOT.resolve(file.getKey()));
      assertEquals(file.getValue().asText(),"sha256:"+HexFormat.of().formatHex(
          MessageDigest.getInstance("SHA-256").digest(bytes)),file.getKey());
    }
  }

  static CodelistValueVerifier reader(JsonNode v){
    return new CodelistValueVerifier(v.get("published"),v.get("descriptor"),v.get("index"),v.get("localMap"));
  }
  private static void verify(JsonNode v){
    var d=v.get("descriptor");
    check(hash(d.get("definition")).substring(7).equals(str(d,"definitionSha256")));
    if(!v.has("published")){
      check(!d.path("definition").has("kind") && v.path("expected").equals(
          index(d.at("/definition/entries"),"code").get(str(v,"input")).get("concept")));
      return;
    }
    var reader=reader(v);
    for(String kind:List.of("proposal","evidence","receipt","summary"))
      CodelistValueVerifier.validate(kind,v.path(kind));
    check(hash(v.get("receipt")).equals(v.at("/published/verification/receiptHash").asText()));
    check(hash(v.get("evidence")).equals(v.at("/receipt/evidenceHash").asText()));
    CodelistValueVerifier.same(v.get("summary"),v.get("receipt"),"field","rows","distinct","status");
    if(v.has("update"))check(v.at("/published/approval/delegateAdditiveUpdates").asBoolean()
        && v.at("/update/verified").asBoolean() && v.at("/update/additiveOnly").asBoolean()
        && v.at("/update/existingMatchesUnchanged").asBoolean());
    for(var test:v.path("cases")){
      var input=test.get("input");
      var proof=test.get("expected");
      reader.verify(input,proof,proof.get("iri"));
      var result=reader.resolve(input);
      check(Objects.equals(result.iri(),proof.path("iri").textValue())
          && Objects.equals(result.reason(),proof.path("reason").textValue())
          && Objects.equals(result.date(),proof.path("referenceDate").textValue()));
    }
    if(v.has("handoff")){
      var schema=JSON.createObjectNode().put("$ref","#/$defs/lotHandoff");
      schema.set("$defs",CodelistValueVerifier.schema("lot-outcome.v1.codelist-v1").get("$defs"));
      new FrozenContractValidator(JSON).validateDocument(schema,v.get("handoff"));
      String digest=contentHash(v.at("/handoff/payload"));
      check(digest.equals(v.at("/contentHashes/contentHash").asText())
          && digest.equals(v.at("/contentHashes/canonicalContentHash").asText())
          && hash(v.at("/handoff/payload")).equals(v.at("/handoff/item/payloadHash").asText()));
    }
    if(v.has("outcome"))new FrozenContractValidator(JSON).validateDocument(
        CodelistValueVerifier.schema("lot-outcome.v1.codelist-v1"),v.get("outcome"));
    if(v.has("request"))CodelistValueVerifier.validate("recovery",v.get("request"));
    if(v.has("completion")){
      CodelistValueVerifier.validate("recovery",v.get("completion"));
      CodelistRecoveryApi.correlate(v.get("request"),v.get("completion"));
    }
  }

  @Test void frozenCasesAndIndividualRejections()throws Exception{
    for(int n=1;n<=18;n++){
      String id=String.format(Locale.ROOT,"%02d-",n);
      var v=vector(id);
      assertDoesNotThrow(()->verify(v),id);
      for(var reject:v.path("reject")){
        JsonNode copy=v.deepCopy();
        String path=str(reject,"path");
        int split=path.lastIndexOf('/');
        JsonNode container=copy.at(path.substring(0,split));
        String key=path.substring(split+1);
        if(container instanceof com.fasterxml.jackson.databind.node.ArrayNode array){
          int at=Integer.parseInt(key);
          if(reject.path("remove").asBoolean())array.remove(at);
          else array.set(at,reject.get("set"));
        }else{
          ObjectNode parent=(ObjectNode)container;
          if(reject.path("remove").asBoolean())parent.remove(key);
          else parent.set(key,reject.get("set"));
        }
        assertThrows(RuntimeException.class,()->verify(copy),id+path);
      }
    }
  }

  @Test void unresolvedVersionDriftNeverPublishesAnIri()throws Exception{
    var v=vector("02-");
    var reader=reader(v);
    ObjectNode value=v.at("/cases/0/expected").deepCopy();
    value.put("ruleVersion",1);
    var input=v.at("/cases/0/input");
    reader.verify(input,value,null);
    assertThrows(IllegalArgumentException.class,()->reader.verify(input,value,JSON.valueToTree("foreign")));
    value.put("original","changed");
    assertThrows(IllegalArgumentException.class,()->reader.verify(input,value,null));
  }
}
