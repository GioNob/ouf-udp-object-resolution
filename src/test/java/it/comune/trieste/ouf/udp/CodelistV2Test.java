package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.file.*;
import org.junit.jupiter.api.Test;

class CodelistV2Test {
  static final Path ROOT=Path.of("contracts","ouf.codelist.v2");
  static ObjectNode fixture(String name)throws Exception{
    return (ObjectNode)decode(Files.readAllBytes(ROOT.resolve(name)));
  }

  static ObjectNode vector(String name)throws Exception{
    var base=fixture("index.json");
    base.setAll(fixture("vectors/"+name+".json"));
    return base;
  }

  static CodelistV2 reader(JsonNode base){
    var r=new CodelistV2(base.get("published"),new CodelistV2Index(base.get("manifest"),base.get("pages")));
    r.verifyEvidence(base.get("receipt"),base.get("evidence"));
    return r;
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void familySurvivesRepublicationWithinScope(boolean third)throws Exception{
    var v=third?CodelistV3Test.vector("08-intersection"):vector("08-intersection");
    var bundle=CodelistV2FlowTest.candidate(v).get("mapping");
    ((ObjectNode)bundle.get("source")).putObject("unitProfileRef").put("unitRef","unit");
    ((ObjectNode)bundle.get("scope")).put("typeCode","T");
    var leaf=bundle.at("/include/0");
    var before=CodelistPendingRepository.family(bundle,leaf);
    var rule=(ObjectNode)leaf.at("/codelist/rule");
    rule.put("ruleId","urn:rule:new").put("edition","8").put("generation","urn:g:new").put("indexHash",hash("new"));
    assertEquals(before,CodelistPendingRepository.family(bundle,leaf));
    var routes=(ArrayNode)rule.get("routes");
    routes.add(routes.remove(0));
    assertEquals(before,CodelistPendingRepository.family(bundle,leaf));
    for(String path:java.util.List.of("/target/schemeIri","/target/node","/target/propertyIri","/field","/routes/1/criterion")){
      var changed=leaf.deepCopy();
      int split=path.lastIndexOf('/');
      ((ObjectNode)changed.at("/codelist/rule"+path.substring(0,split))).put(path.substring(split+1),"other");
      assertNotEquals(before,CodelistPendingRepository.family(bundle,changed));
    }
    ((ObjectNode)bundle.get("scope")).put("tenant","other");
    assertNotEquals(before,CodelistPendingRepository.family(bundle,leaf));

    var typed=third?CodelistV3Test.vector("02-identifier"):vector("02-identifier");
    var mapping=CodelistV2FlowTest.candidate(typed).get("mapping");
    var identifier=mapping.at("/include/0");
    var family=CodelistPendingRepository.family(mapping,identifier);
    ((ObjectNode)identifier.at("/codelist/rule/routes/0/identifierType")).put("predicate","urn:other");
    assertNotEquals(family,CodelistPendingRepository.family(mapping,identifier));
  }

  private static void sealEvidence(ObjectNode v){
    ((ObjectNode)v.get("receipt")).put("evidenceHash",hash(v.get("evidence")));
    ((ObjectNode)v.at("/published/verification")).put("receiptHash",hash(v.get("receipt")));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void receiptCountsWholeTuplesButLiveCellsRejectExtraFields(boolean third)throws Exception{
    var v=third?CodelistV3Test.vector("01-lexical"):vector("01-lexical");
    var observations=(ArrayNode)v.at("/evidence/observations");
    ObjectNode extra=observations.get(0).deepCopy();
    var input=extra.withArray("input");
    input.addObject().put("field","description").put("original","aux");
    observations.add(extra.put("frequency",3));
    for(String key:java.util.List.of("distinct","rows")){
      var counts=(ObjectNode)v.get("receipt").get(key);
      int n=key.equals("rows")?3:1;
      counts.put("total",11+n).put(third?"positive":"matched",2+n);
    }
    sealEvidence(v);
    var resolver=reader(v);
    assertThrows(IllegalArgumentException.class,()->resolver.resolve(input));
    input.addObject().put("field","description").put("original","other");
    sealEvidence(v);
    assertThrows(IllegalArgumentException.class,()->reader(v));
    input.remove(2);
    ((ObjectNode)input.get(1)).putNull("original");
    sealEvidence(v);
    assertThrows(IllegalArgumentException.class,()->reader(v));
  }

  @Test void sharedDocuments()throws Exception{
    try(var files=Files.list(ROOT.resolve("vectors"))){
      for(var file:files.toList()){
        var base=fixture("index.json");
        base.setAll(fixture("vectors/"+file.getFileName()));
        var r=reader(base);
        for(var c:base.get("cases")){
          var actual=r.resolve(c.get("input"));
          assertTrue(actual.equals(c.get("expected")),"OUTCOME_MISMATCH");
          r.verify(c.get("input"),actual,actual.get("iri"));
          if(actual.has("iri")){
            var forged=actual.deepCopy();
            forged.put("ruleVersion",actual.get("ruleVersion").asLong()+1);
            assertThrows(IllegalArgumentException.class,()->r.verify(c.get("input"),forged,actual.get("iri")));
          }
        }
        for(var reject:base.get("reject")){
          var changed=base.deepCopy();
          String path=str(reject,"path");
          int end=path.lastIndexOf('/');
          var parent=changed.at(path.substring(0,end));
          var key=path.substring(end+1);
          if(parent.isArray())((ArrayNode)parent).set(Integer.parseInt(key),reject.get("set"));
          else ((ObjectNode)parent).set(key,reject.get("set"));
          assertEquals(str(reject,"error"),assertThrows(IllegalArgumentException.class,()->reader(changed)).getMessage());
        }
      }
    }
  }

  @Test void stableIdentityIsAdditionalAndRevocable()throws Exception{
    var v=vector("10-time");
    var reader=reader(v);
    var published=v.get("published");
    var policy=published.at("/rule/identityPolicy");
    var periods=new java.util.ArrayList<CodelistIdentity.Period>();
    String stable=null;
    for(var c:v.get("cases")){
      var proof=reader.resolve(c.get("input"));
      if(!proof.has("stableIri"))continue;
      stable=str(proof,"stableIri");
      assertFalse(proof.get("stableIri").equals(proof.get("iri")));
      periods.add(new CodelistIdentity.Period(v.at("/evidence/context"),published,proof));
      var forged=proof.deepCopy();
      forged.set("iri",proof.get("stableIri"));
      assertThrows(IllegalArgumentException.class,()->reader.verify(c.get("input"),forged,forged.get("iri")));
    }
    assertFalse(periods.isEmpty());
    assertTrue(CodelistIdentity.periods(null,policy,stable,periods).isEmpty());
    assertTrue(CodelistIdentity.periods((s,p)->false,policy,stable,periods).isEmpty());
    assertFalse(CodelistIdentity.periods((s,p)->true,policy,stable,periods).isEmpty());
  }

  @Test void everyNegotiation()throws Exception{
    for(var n:decode(Files.readAllBytes(ROOT.resolve("negotiation.json")))){
      var message=n.get("message");
      String result="ACCEPT";
      try{CodelistV2.negotiate(message,str(message,"stage"),str(n,"pinned"),n.get("supportsV2").booleanValue());}
      catch(IllegalArgumentException refused){result=refused.getMessage();}
      assertEquals(str(n,"expected"),result);
    }
  }

  @Test void noCoercionAndNoFallback(){
    var message=JSON.createObjectNode().put("stage","INSTALL");
    message.putArray("extensions").add(CodelistV2.V2);
    assertThrows(CodelistV2.Unsupported.class,()->CodelistV2.negotiate(message,"CHECK",CodelistV2.V2,true));
    message.withArray("extensions").add(CodelistV2.V1);
    assertThrows(CodelistV2.Unsupported.class,()->CodelistV2.negotiate(message,"INSTALL",CodelistV2.V2,true));
    assertThrows(IllegalArgumentException.class,()->read("{\"a\":1,\"a\":1}"));
    assertThrows(IllegalArgumentException.class,()->read("[9007199254740992]"));
    assertThrows(IllegalArgumentException.class,()->read("[1.0]"));
    assertThrows(IllegalArgumentException.class,()->read("[\"\\ud800\"]"));
  }

  @Test void longOutageDoesNotResetAttempts(){
    var now=java.time.Instant.EPOCH;
    var state=new CodelistRetry(CodelistRetry.State.READY,1,now,0,0,0,now,null);
    for(int i=1;i<=180;i++){
      now=state.due();
      var running=state.reserveV2(now);
      state=running.failedV2(now,null,PublicationAccessFailure.network());
      assertEquals(i,state.attempts());
      assertEquals(CodelistRetry.State.READY,state.state());
      if(i>=5)assertTrue(!state.due().isBefore(now.plusSeconds(900)) && !state.due().isAfter(now.plusSeconds(1080)));
    }
    assertTrue(state.exhausted(now));
    assertEquals(CodelistRetry.State.INVALID,state.reserveV2(state.due()).failedV2(state.due(),null,invalid()).state());
  }

  @Test void whitespaceAndRawAuthorityFollowReference()throws Exception{
    var label=vector("04-label");
    ObjectNode first=(ObjectNode)label.at("/cases/0/input/0");
    first.put("original"," \u00a0 ");
    assertEquals("FIELD_MISSING",str(reader(label).resolve(label.at("/cases/0/input")),"reason"));
    var v=vector("10-time");
    var policy=(ObjectNode)v.at("/published/rule/identityPolicy");
    policy.put("authority","https://REGISTRY.example");
    CodelistV2FlowTest.resize(v,v.at("/manifest/conceptCount").intValue());
    assertFalse(reader(v).resolve(v.at("/cases/0/input")).has("stableIri"));
    policy.put("authority","https://registry.example/");
    CodelistV2FlowTest.resize(v,v.at("/manifest/conceptCount").intValue());
    assertThrows(IllegalArgumentException.class,()->reader(v));
  }

  @Test void v2ReadFailuresRespectOwnerDelayAndMalformedResponses()throws Exception{
    var now=java.time.Instant.EPOCH;
    var route=CodelistExchange.MANIFEST_U;
    var q=CodelistArtifacts.indexRequest(vector("01-lexical").at("/published/rule"),-1);
    q.putArray("extensions").add(CodelistV2.V2);
    var cause=new CodelistRetry.Cause("read",route.name());
    var running=new CodelistRetry(CodelistRetry.State.READY,1,now,0,0,0,now,cause).reserveV2(now);
    var after=java.net.http.HttpHeaders.of(java.util.Map.of("Retry-After",java.util.List.of("7200")),(k,v)->true);
    for(int status:new int[]{401,403,404,408,425,429,500,503,599,400,409,410,422}){
      var error=assertThrows(RuntimeException.class,()->route.receive(q,status,after,new byte[0],now));
      var retry=running.failedV2(now,cause,error);
      if(java.util.Set.of(400,409,410,422).contains(status))assertEquals(CodelistRetry.State.INVALID,retry.state());
      else{
        assertEquals(CodelistRetry.State.READY,retry.state());
        assertEquals(now.plusSeconds(7200),retry.due());
        assertSame(retry,retry.reserveV2(now.plusSeconds(7199)));
      }
    }
    for(var failure:java.util.List.of(PublicationAccessFailure.invalid(),PublicationAccessFailure.credential(),
        PublicationAccessFailure.status(401,null,now),PublicationAccessFailure.status(403,null,now),
        PublicationAccessFailure.status(404,null,now),PublicationAccessFailure.status(425,null,now))){
      assertEquals(CodelistRetry.State.READY,running.failedV2(now,cause,failure).state());
    }
    var dated=java.net.http.HttpHeaders.of(java.util.Map.of("Retry-After",
        java.util.List.of("Thu, 01 Jan 1970 02:00:00 GMT")),(k,v)->true);
    var delayed=assertThrows(PublicationAccessFailure.class,()->route.receive(q,401,dated,new byte[0],now));
    assertEquals(now.plusSeconds(7200),running.failedV2(now,cause,delayed).due());
    var ok=java.net.http.HttpHeaders.of(java.util.Map.of("Content-Type",java.util.List.of("application/json"),
        "Cache-Control",java.util.List.of("no-store")),(k,v)->true);
    for(var body:java.util.List.of("{","{}","null")){
      var error=assertThrows(RuntimeException.class,()->route.receive(q,200,ok,body.getBytes(),now));
      assertEquals(CodelistRetry.State.READY,running.failedV2(now,cause,error).state());
    }
    var broken=vector("01-lexical").get("manifest");
    ((ObjectNode)broken).put("edition","8");
    var error=assertThrows(RuntimeException.class,()->route.receive(q,200,ok,JSON.writeValueAsBytes(broken),now));
    var retry=running.failedV2(now,cause,error);
    assertEquals(CodelistRetry.State.READY,retry.state());
    assertFalse(retry.due().isBefore(now.plusSeconds(900)));
  }

  @Test void pendingOperationBindsV2RuleAndKeepsEffectKey()throws Exception{
    var v=vector("10-time");
    var bundle=CodelistV2FlowTest.candidate(v).get("mapping");
    var leaf=bundle.at("/include/0");
    String next=java.util.UUID.randomUUID()+":2:"+hash("next");
    ((ObjectNode)bundle.get("scope")).put("bundleRef",next);
    var row=new java.util.HashMap<String,Object>();
    row.put("leaf_json",leaf.toString());
    row.put("proof_json",v.at("/cases/6/expected").toString());
    row.put("source_revision","1");
    row.put("tenant_id",str(bundle.get("scope"),"tenant"));
    row.put("source_id",str(bundle.get("scope"),"sourceId"));
    row.put("occurrence_id",java.util.UUID.randomUUID());
    row.put("pending_id",java.util.UUID.randomUUID());
    row.put("version",1);
    row.put("original_ref","lake://"+java.util.UUID.randomUUID());
    row.put("bundle_ref",java.util.UUID.randomUUID()+":1:"+hash("prior"));
    row.put("target_ref",next);
    row.put("generation",str(bundle,"generation"));
    var request=CodelistRecoveryApi.request(row,java.time.Instant.EPOCH);
    CodelistRecoveryApi.bind(request,bundle,leaf);
    assertEquals(CodelistRecoveryApi.key(request),CodelistRecoveryApi.key(CodelistRecoveryApi.request(row,java.time.Instant.now())));
    var context=JSON.createObjectNode();
    context.set("originals",v.at("/cases/0/input"));
    var input=CodelistRecoveryOutbox.inputs(leaf,context,true);
    var reader=new CodelistValueVerifier(reader(v));
    assertTrue(reader.resolveV2(input).equals(v.at("/cases/0/expected")));
    ((ArrayNode)context.get("originals")).remove(1);
    assertNull(CodelistRecoveryOutbox.inputs(leaf,context,false));
    assertNull(CodelistRecoveryOutbox.inputs(leaf,context,true));
    ((ObjectNode)request.get("target")).put("indexHash",hash("other"));
    assertThrows(IllegalArgumentException.class,()->CodelistRecoveryApi.bind(request,bundle,leaf));
  }

  @Test void currentUnresolvedRequiresCurrentRule()throws Exception{
    var v=vector("10-time");
    var r=reader(v);
    for(var c:v.get("cases"))if("UNRESOLVED".equals(c.at("/expected/status").asText())){
      ObjectNode proof=c.get("expected").deepCopy();
      r.verify(c.get("input"),proof,null);
      proof.put("ruleId","urn:fixture:rule:other");
      assertThrows(IllegalArgumentException.class,()->r.verify(c.get("input"),proof,null));
      proof.set("ruleId",c.at("/expected/ruleId"));
      proof.put("ruleVersion",proof.path("ruleVersion").asInt()+1);
      assertThrows(IllegalArgumentException.class,()->r.verify(c.get("input"),proof,null));
      return;
    }
    fail();
  }

  @Test void omittedDependencyCountsAsNull()throws Exception{
    var v=vector("10-time");
    var leaf=CodelistV2FlowTest.candidate(v).at("/mapping/include/0");
    ArrayNode input=v.at("/cases/0/input").deepCopy();
    ((ObjectNode)input.get(1)).putNull("original");
    var raw=JSON.createObjectNode();
    for(var slot:input)raw.set(str(slot,"field"),slot.get("original"));
    var proof=JSON.createObjectNode();
    proof.putArray("originals").add(input.get(0));
    assertEquals(input,CodelistPendingService.originals(leaf,raw,java.util.List.of(),true,proof));
  }

  @Test void oversizedEvidenceClosesVersion()throws Exception{
    var v=vector("10-time");
    var r=reader(v);
    var observations=((ObjectNode)v.get("evidence")).putArray("observations");
    for(int i=0;i<100000;i++)observations.addNull();
    CodelistV2.evidenceLimit(v.get("evidence"));
    observations.addNull();
    var error=assertThrows(RuntimeException.class,()->r.verifyEvidence(v.get("receipt"),v.get("evidence")));
    assertEquals("LIMIT",error.getMessage());
    var now=java.time.Instant.EPOCH;
    var cause=new CodelistRetry.Cause("read","ARTIFACT_U_evidence");
    var running=new CodelistRetry(CodelistRetry.State.READY,1,now,0,0,0,now,cause).reserveV2(now);
    assertEquals(CodelistRetry.State.INVALID,running.failedV2(now,cause,error).state());
  }

  @Test void v1OnlyReaderRefusesV2(){
    var proof=JSON.createObjectNode();
    proof.putArray("extensions").add("ouf.codelist.v2");
    assertEquals("CODELIST_VERSION_UNSUPPORTED",
        assertThrows(IllegalArgumentException.class,()->LotCompatibility.negotiated(proof,true)).getMessage());
  }
}
