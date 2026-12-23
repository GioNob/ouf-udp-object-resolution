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

  @Test void v1OnlyReaderRefusesV2(){
    var proof=JSON.createObjectNode();
    proof.putArray("extensions").add("ouf.codelist.v2");
    assertEquals("CODELIST_VERSION_UNSUPPORTED",
        assertThrows(IllegalArgumentException.class,()->LotCompatibility.negotiated(proof,true)).getMessage());
  }
}
