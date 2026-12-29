package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotReferences.*;
import static it.comune.trieste.ouf.udp.LotReferencesTest.*;
import static it.comune.trieste.ouf.udp.LotReferenceInstallation.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class LotReferencesIndexTest {
  @Test void restartCanAllocateNewRevisionsWithoutChangingTheIndexCheckpoint(){
    var doc=JSON.createObjectNode();
    var object=doc.putObject("objects").putObject(A.id().toString()).put("handoffId","h");
    object.putObject("properties").put("x","v");
    object.putObject("inputRefs").putObject("x").put("revisionId","one");
    var first=LotReferencePreparation.inputs(doc);
    object.put("revisionId","two");
    ((ObjectNode)object.at("/inputRefs/x")).put("revisionId","two");
    assertThat(LotReferencePreparation.inputs(doc)).isEqualTo(first);
    object.putObject("referenceOriginals").put("x"," v ");
    assertThat(LotReferencePreparation.inputs(doc)).isNotEqualTo(first);
    object.remove("referenceOriginals");
    object.put("handoffId","other");
    assertThat(LotReferencePreparation.inputs(doc)).isNotEqualTo(first);
  }

  @Test void activeRulesNeedAKeyEvenBeforeTheDeclarationArrives(){
    var spec=spec();
    spec.remove("declaration");
    ((ObjectNode)spec.at("/rule/a")).remove("chiave");
    assertThatThrownBy(()->LotReferenceIndex.parse(spec)).isInstanceOf(IllegalArgumentException.class);
    ((ObjectNode)spec.get("rule")).put("attiva",false);
    assertThat(LotReferenceIndex.parse(spec).plan()).isNull();
  }

  @Test void ownerConfigurationBindsEachListToItsTenantAndKeepsOriginalText(){
    var config=read("""
        {"tenant":"e","lists":[{"ente":"e","elenco":"a","sourceId":"s","typeCode":"T","partitionKey":"p"},
         {"ente":"e","elenco":"b","sourceId":"s2","typeCode":"T","partitionKey":"p"}]}
        """);
    var r=(ObjectNode)spec().get("rule");
    r.putObject("da").put("ente","e").put("elenco","a");
    ((ObjectNode)r.get("a")).put("ente","e");
    var translated=LotReferenceFeed.rule(config,r);
    assertThat(translated.path("da").textValue()).isEqualTo(hash(List.of("e","s","T","p")));
    assertThat(translated.at("/a/elenco").textValue()).isEqualTo(hash(List.of("e","s2","T","p")));
    ((ObjectNode)r.get("da")).put("ente","other");
    assertThatThrownBy(()->LotReferenceFeed.rule(config,r)).isInstanceOf(IllegalArgumentException.class);
    var body=read("""
        {"properties":{"x":1},"referenceOriginals":{"x":" 001 ","closed":"no"}}
        """);
    var values=LotReferenceIndex.inputs(body);
    assertThat(values.has("closed")).isFalse();
    assertThat(LotReferenceIndex.parse(spec()).plan().citations(values).getFirst().text()).isEqualTo(raw(" 001 "));
  }

  @Test void projectedComponentsCompleteOnlyTheirOwnTuple(){
    var spec=spec();
    var rule=(ObjectNode)spec.get("rule");
    ((ObjectNode)rule.get("a")).put("elenco","a");
    rule.remove("separatore");
    rule.putArray("colonne").add("x").add("second");
    ((ObjectNode)spec.at("/declaration/chiavi/K")).putArray("campi").add("k").add("second");
    var index=LotReferenceIndex.parse(spec);
    var body=read("""
        {"properties":{"x":"01"},"referenceOriginals":{"x":" 01 "},
         "projections":{"k":["02"],"second":["yes","no"],"unrelated":["private"]}}
        """);
    var offers=new HashSet<List<String>>();
    var citations=new HashSet<List<String>>();
    index.postInputs("a",A.id(),body,(posting,required)->{
      assertThat(required.has("unrelated")).isFalse();
      assertThat(required.has("k")).isEqualTo(posting.offered());
      if(!posting.offered())assertThat(posting.text().getFirst().asText()).isEqualTo(" 01 ");
      (posting.offered()?offers:citations).add(posting.key());
    });
    assertThat(offers).containsExactlyInAnyOrder(List.of("02","YES"),List.of("02","NO"));
    assertThat(citations).containsExactlyInAnyOrder(List.of("01","YES"),List.of("01","NO"));
  }

  @Test void judgeDistributionLeavesFourHundredThousandCitationsOpen(){
    var index=LotReferenceIndex.parse(spec());
    var waiting=new HashMap<List<String>,UUID>();
    for(int i=0;i<100_000;i++){
      StringJoiner row=new StringJoiner(";");
      for(int n=0;n<5;n++)row.add(""+(5*i+n));
      index.post("a",obj("a",i).id(),fields(row.toString(),null),p->waiting.put(p.key(),p.origin()));
    }
    assertThat(waiting).hasSize(500_000);
    long start=System.nanoTime();
    for(int i=0;i<100_000;i++){
      var key=index.plan().offer(fields(null,""+(5*i)));
      assertThat(waiting.remove(key)).isEqualTo(obj("a",i).id());
    }
    assertThat(waiting).hasSize(400_000);
    assertThat(System.nanoTime()-start).isLessThan(60_000_000_000L);
  }

  static ObjectNode spec(){
    return (ObjectNode)read("""
        {"tenant":"e","id":"r","version":1,"typeVersion":1,
         "rule":{"attiva":true,"da":"a","a":{"elenco":"b","tipo":"T","chiave":"K"},
             "relazione":"p","inversa":"q","verso":"diretto","colonne":["x"],"separatore":";",
             "segnaposto":["??"],"provenienza":"ouf","max_a":0},
         "declaration":{"tipo":"T","chiavi":{"K":{"campi":["k"],"confronto":"normalizzato"}}}}
        """);
  }

  @Test void resumeEveryPageAndNeverReuseACursorForADifferentGeneration(){
    var versions=read("{\"b\":\"1\",\"a\":\"2\"}");
    var changed=read("{\"a\":\"3\",\"b\":\"1\"}");
    var steps=List.of(new Page("a",null),new Page("a",A.id()),new Page("b",null),new Page("b",B.id()));
    var point=new Checkpoint(null,null,null);
    for(int n=0;n<steps.size();n++){
      assertThat(point.next(versions)).contains(steps.get(n));
      var restored=JSON.convertValue(JSON.valueToTree(point),Checkpoint.class);
      assertThat(restored.next(versions)).isEqualTo(point.next(versions));
      assertThat(restored.next(changed)).contains(steps.getFirst());
      assertThat(restored.next(JSON.createObjectNode())).isEmpty();
      var page=steps.get(n);
      point=new Checkpoint(versions,page.list(),n%2==0?steps.get(n+1).after():null);
    }
    assertThat(point.next(versions)).isEmpty();
    assertThat(point.next(changed)).contains(steps.getFirst());
  }

  @Test void aChangingSmallSideDoesNotResetTheLargeSideAfterRestart(){
    var saved=new Checkpoint(null,null,null,JSON.createObjectNode());
    var mark=saved.mark("b","large",B.id());
    var resumed=new Checkpoint(null,null,null,read(mark.toString()));
    for(int v=1;v<200;v++){
      var latest=JSON.createObjectNode().put("a","v"+v).put("b","large");
      assertThat(resumed.next(latest)).contains(new Page("b",B.id()));
      var finished=new Checkpoint(null,null,null,resumed.mark("b","large",null));
      assertThat(finished.next(latest)).contains(new Page("a",null));
    }
  }

  @Test void cursorReplayAndDefinitionReplacement(){
    var spec=spec();
    var index=LotReferenceIndex.parse(spec);
    var pending=new LinkedHashSet<LotReferenceIndex.Posting>();
    var batch=List.of(fields("01; 01;??;02",null),fields("02",null),fields("03",null));
    for(int crash=0;crash<=batch.size();crash++){
      pending.clear();
      for(int part=0;part<crash;part++)index.post("a",obj("a",part).id(),batch.get(part),pending::add);
      var resumed=LotReferenceIndex.parse(read(spec.toString()));
      for(int part=Math.max(0,crash-1);part<batch.size();part++)
        resumed.post("a",obj("a",part).id(),batch.get(part),pending::add);
      assertThat(pending).hasSize(5);
    }
    assertThat(index.plan().rule().maxOut()).isZero();
    assertThat(index.plan().offer(fields(null,"a/b"))).isEqualTo(List.of("AB"));
    spec.put("version",2);
    ((ObjectNode)spec.get("rule")).put("verso","inverso").put("provenienza","ontopia").put("relazione","new");
    var next=LotReferenceIndex.parse(spec);
    assertThat(next.id()).isNotEqualTo(index.id());
    assertThat(next.plan().rule().edge(A,B)).isEqualTo(new Edge(B,"new",A));
    spec.remove("declaration");
    assertThat(LotReferenceIndex.parse(spec).plan().citations(batch.getFirst())).hasSize(3).allMatch(t->t.key()==null);
    ((ObjectNode)spec.get("rule")).put("attiva",false);
    assertThat(LotReferenceIndex.parse(spec).plan()).isNull();
  }

  @Test void changingOnlyTheSecondListPreservesTheFirstCheckpoint(){
    var versions=read("{\"a\":\"1\",\"b\":\"1\"}");
    var changed=read("{\"a\":\"1\",\"b\":\"2\"}");
    assertThat(new Checkpoint(versions,"a",A.id()).next(changed)).contains(new Page("a",A.id()));
    assertThat(new Checkpoint(versions,"b",B.id()).next(changed)).contains(new Page("b",null));
  }

  @Test void changingOneOfOneHundredThousandKeysTouchesOnlyItsFiveReferences(){
    var index=LotReferenceIndex.parse(spec());
    var waiting=new HashMap<List<String>,List<UUID>>();
    for(int i=0;i<500_000;i++){
      index.post("a",obj("a",i).id(),fields(""+(i%100_000),null),
          p->waiting.computeIfAbsent(p.key(),k->new ArrayList<>()).add(p.origin()));
    }
    long start=System.nanoTime();
    int[] count={0};
    for(int i=0;i<100_000;i++){
      index.post("b",obj("b",i).id(),fields(null,""+i),p->{
        for(var origin:waiting.get(p.key())){
          var selected=index.plan().resolve(null,List.of(new Obj("b",p.origin()))).target();
          if(selected!=null && origin.getLeastSignificantBits()%100_000==selected.id().getLeastSignificantBits())count[0]++;
        }
      });
    }
    assertThat(count[0]).isEqualTo(500_000);
    assertThat(System.nanoTime()-start).isLessThan(60_000_000_000L);
    assertThat(waiting.get(index.plan().offer(fields(null,"0")))).hasSize(5);
    assertThat(waiting.get(index.plan().offer(fields(null,"Z")))).isNull();
  }
}
