package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotReferences.*;
import static it.comune.trieste.ouf.udp.LotReferencesTest.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class LotReferenceProfileTest {
  static ObjectNode spec(){
    return (ObjectNode)read("""
        {"tenant":"e","id":"r","version":1,"typeVersion":1,
         "rule":{"attiva":true,"da":"a","a":{"elenco":"b","tipo":"T","chiave":"K"},
             "relazione":"p","inversa":"q","verso":"diretto","colonne":["x","c"],
             "segnaposto":["??"],"profilo":{"modi":["nome","identico"],
             "categorie":{"LUNGO":["l.go"],"ANELLO":["an."]},"categoriaA":"g"}},
         "declaration":{"tipo":"T","chiavi":{"K":{"campi":["k","c","g"],"confronto":"nome"}}}}
        """);
  }

  private static ObjectNode source(String text){
    return JSON.createObjectNode().put("x",text).put("c","u7");
  }

  @Test void noProfilePreservesPostingAndFindingBytes() throws Exception {
    var index=LotReferenceIndex.parse(LotReferencesIndexTest.spec());
    var postings=new ArrayList<LotReferenceIndex.Posting>();
    index.post("b",B.id(),fields(null,"a-2"),postings::add);
    index.post("a",A.id(),fields(" A2 ;??",null),postings::add);
    assertThat(JSON.writeValueAsString(postings)).isEqualTo(
        "[{\"origin\":\""+B.id()+"\",\"offered\":true,\"text\":null,\"key\":[\"A2\"]},"
        +"{\"origin\":\""+A.id()+"\",\"offered\":false,\"text\":[\" A2 \"],\"key\":[\"A2\"]}]");
    var data=new Memory();
    data.put(A,fields(" A2 ;??",null));
    var finding=inspect(index.plan(),data,A);
    assertThat(JSON.writeValueAsString(finding)).isEqualTo(
        "{\"state\":\"OPEN\",\"edge\":null,\"proofs\":[{\"rule\":\"r\",\"origin\":{\"list\":\"a\",\"id\":\""
        +A.id()+"\"},\"text\":[\" A2 \"]}],\"candidates\":[]}");
  }

  @Test void plainNameInContextAndSeparateSourceCategoryWithInlineDestination(){
    var spec=spec();
    var rule=(ObjectNode)spec.get("rule");
    var definition=(ObjectNode)spec.at("/declaration/chiavi/K");
    definition.putArray("campi").add("k").add("c");
    var profile=(ObjectNode)rule.get("profilo");
    profile.remove("categoriaA");
    var plain=profile.deepCopy();
    plain.remove("categorie");
    rule.set("profilo",plain);
    var data=new Memory();
    data.put(A,source("Nubi Turchesi"));
    data.put(B,target("Turchesi Nubi","unused"));
    data.put(obj("b",3),target("Nubi Turchesi","unused").put("c","u8"));
    assertThat(inspect(LotReferenceIndex.parse(spec).plan(),data,A).edge()).isEqualTo(R.edge(A,B));
    rule.set("profilo",profile.put("categoriaDa","kind"));
    rule.putArray("colonne").add("kind").add("x").add("c");
    data.put(A,source("Nubi Turchesi").put("kind","l.go"));
    data.put(B,target("Lungo Turchesi Nubi","unused"));
    var plan=LotReferenceIndex.parse(spec).plan();
    assertThat(inspect(plan,data,A).edge()).isEqualTo(R.edge(A,B));
    data.put(A,source("Nubi Turchesi").put("kind","l.go").putNull("c"));
    assertThat(around(A,List.of(plan),data).certain()).isEmpty();
  }

  private static ObjectNode target(String name,String group){
    return JSON.createObjectNode().put("k",name).put("c","u7").put("g",group);
  }

  private static LotReferenceReader.Finding inspect(Plan plan,Memory data,Obj origin){
    var findings=LotReferenceReader.findings(around(origin,List.of(plan),data),origin);
    assertThat(findings).hasSize(1);
    return findings.getFirst();
  }

  @Test void oneCorrectionOrOneGroupPerContextAndVisibleCandidateSet(){
    var plan=LotReferenceIndex.parse(spec()).plan();
    var data=new Memory();
    var a2=obj("a",8);
    var b2=obj("b",9);
    data.put(A,source("an. Zefiro Opale"));
    data.put(a2,source("ANELLO OPÀLE zefiro"));
    data.put(B,target("opale zefiro","lungo"));
    var certain=inspect(plan,data,A);
    assertThat(certain.state()).isEqualTo("MATCH");
    assertThat(certain.corrected()).containsExactly(new Proof("r",A,raw("an. Zefiro Opale","u7")));
    data.put(b2,target("Zefiro Opale","Anello"));
    var doubt=inspect(plan,data,A);
    assertThat(doubt.state()).isEqualTo("MULTIPLE");
    assertThat(doubt.candidates()).containsExactly(B,b2);
    assertThat(doubt.group()).matches("sha256:[0-9a-f]{64}").isEqualTo(inspect(plan,data,a2).group());
    assertThat(around(b2,List.of(plan),data).certain()).isEmpty();
    data.put(obj("b",10),target("Zefiro Opale","Lungo"));
    assertThat(inspect(plan,data,A).group()).isNotEqualTo(doubt.group());
    var other=spec().put("tenant","other");
    assertThat(inspect(LotReferenceIndex.parse(other).plan(),data,A).group()).isNotEqualTo(inspect(plan,data,A).group());
    data.hidden.add(obj("b",10));
    data.hidden.add(B);
    assertThat(inspect(plan,data,A).corrected()).isEmpty();
    assertThat(inspect(plan,data,A).edge()).isEqualTo(R.edge(A,b2));
    data.put(A,source("Opale Opale Zefiro"));
    assertThat(inspect(plan,data,A).state()).isEqualTo("OPEN");
    assertThat(inspect(plan,data,A).group()).isNull();
  }

  @Test void preciseTupleRequiresConfirmationAndEveryCheckIncludingLeadingZeroes(){
    var spec=spec();
    var profile=(ObjectNode)spec.at("/rule/profilo");
    profile.put("verifiche",2).withArray("modi").add("identico").add("identico");
    ((ObjectNode)spec.get("rule")).withArray("colonne").add("n").add("z");
    ((ObjectNode)spec.at("/declaration/chiavi/K")).withArray("campi").add("m").add("z");
    var data=new Memory();
    data.put(A,source("l.go Opale").put("n","07/X").put("z","004"));
    data.put(B,target("Opale","Lungo").put("m","07/X").put("z","004"));
    data.choice=new Choice(B);
    assertThat(inspect(LotReferenceIndex.parse(spec).plan(),data,A).state()).isEqualTo("UNCONFIRMED");
    data.choice=null;
    profile.put("precisioneConfermata",true);
    var plan=LotReferenceIndex.parse(spec).plan();
    data.put(obj("b",4),target("Opale","Lungo").put("m","7/X").put("z","004"));
    assertThat(inspect(plan,data,A).edge()).isEqualTo(R.edge(A,B));
    assertThat(around(B,List.of(plan),data).certain()).containsExactly(R.edge(A,B));
    data.put(B,target("Opale","Lungo").put("m","07/X").put("z","4"));
    var conflict=inspect(plan,data,A);
    assertThat(conflict.state()).isEqualTo("INCONSISTENT");
    assertThat(conflict.group()).isNotNull();
    assertThat(around(B,List.of(plan),data).certain()).isEmpty();
    data.rows.clear();
    data.put(A,source("l.go Opale").put("n","07/X").put("z","004"));
    assertThat(inspect(plan,data,A).state()).isEqualTo("OPEN");
  }

  @Test void contradictoryGroupsBindAllVisibleAlternativesEvenBeyondTwo(){
    var spec=spec();
    ((ObjectNode)spec.at("/rule/profilo")).put("verifiche",1).put("precisioneConfermata",true);
    var plan=LotReferenceIndex.parse(spec).plan();
    var data=new Memory();
    data.put(A,source("Orlo"));
    for(int i=1;i<=3;i++)data.put(obj("b",i),target("Orlo","Lungo").put("c","u"+i));
    var all=inspect(plan,data,A);
    data.hidden.add(obj("b",3));
    var subset=inspect(plan,data,A);
    assertThat(all.group()).isNotEqualTo(subset.group());
    assertThat(all.candidates()).hasSize(3);
    assertThat(subset.candidates()).hasSize(2);
  }

  @Test void compatiblePublicationReusesTheDecisionButRechecksTheCurrentOffer(){
    var plan=LotReferenceIndex.parse(spec()).plan();
    var data=new Memory();
    var b2=obj("b",4);
    data.put(A,source("Oltra"));
    data.put(B,target("Oltra","Lungo"));
    data.put(b2,target("Oltra","Anello"));
    assertThat(inspect(plan,data,A).state()).isEqualTo("MULTIPLE");
    data.choice=new Choice(b2);
    assertThat(inspect(plan,data,A).edge()).isEqualTo(R.edge(A,b2));
    data.put(A,source("Oltra").put("extra","revision"));
    data.put(b2,target("Óltra","AN.").put("extra",2));
    var restored=LotReferenceIndex.parse(read(spec().toString())).plan();
    assertThat(restored).isEqualTo(plan);
    assertThat(around(b2,List.of(restored),data).certain()).containsExactly(R.edge(A,b2));
    data.put(b2,target("Oltra","Anello").put("c","u8"));
    assertThat(inspect(restored,data,A).state()).isEqualTo("INCONSISTENT");
    assertThat(around(b2,List.of(restored),data).certain()).isEmpty();
    data.choice=new Choice(null);
    assertThat(inspect(restored,data,A).state()).isEqualTo("WITHDRAWN");
  }

  @Test void literalSeparatorContextPlaceholdersAndIndependentOutcomes(){
    var spec=LotReferencesIndexTest.spec();
    var rule=(ObjectNode)spec.get("rule");
    rule.remove("max_a");
    rule.put("separatore","||").withArray("colonne").add("c");
    rule.withArray("segnaposto").add("skip");
    rule.putObject("profilo").putArray("modi").add("normalizzato").add("identico");
    ((ObjectNode)spec.at("/declaration/chiavi/K")).withArray("campi").add("c");
    var plan=LotReferenceIndex.parse(spec).plan();
    var data=new Memory();
    data.put(A,source("??|| skip |||| k-07 || k-07 ||...||08||09"));
    data.put(B,target("K07","unused"));
    data.put(obj("b",3),target("08","unused"));
    data.put(obj("b",4),target("08","unused"));
    data.put(obj("b",5),target("09","unused").put("c","U7"));
    data.put(obj("b",6),target("-","unused"));
    var graph=around(A,List.of(plan),data);
    assertThat(graph.certain()).containsExactly(R.edge(A,B));
    assertThat(graph.proofs(R.edge(A,B))).containsExactly(new Proof("r",A,raw(" k-07 ","u7")));
    assertThat(graph.unresolved().values()).extracting(Resolution::state)
        .containsExactlyInAnyOrder(State.OPEN,State.OPEN,State.MULTIPLE);
    assertThat(around(B,List.of(plan),data).certain()).containsExactly(R.edge(A,B));
    assertThat(plan.citations(source("??||skip|| "))).isEmpty();
    assertThat(plan.offer(target("??","unused"))).isNull();
  }

  @Test void invalidAliasAndMalformedModesHaveFixedReasonsAndLongInputIsLocal(){
    var bad=spec();
    ((ObjectNode)bad.at("/rule/profilo/categorie")).putArray("other").add("L.GO");
    var unknown=spec();
    ((ObjectNode)unknown.at("/rule/profilo")).putArray("modi").add("sensitive");
    for(var invalid:List.of(bad,unknown))
      assertThatThrownBy(()->LotReferenceIndex.parse(invalid)).hasMessage("UDP_LOT_INVALID");
    var index=LotReferenceIndex.parse(spec());
    var pending=new ArrayList<LotReferenceIndex.Posting>();
    for(String name:List.of("x ".repeat(65),"an.","...","an. Quarzo"))
      index.post("a",A.id(),source(name),pending::add);
    assertThat(pending).hasSize(4);
    assertThat(pending.subList(0,3)).allMatch(p->p.key()==null);
    assertThat(pending.getLast().key()).isEqualTo(index.plan().offer(target("Quarzo","Anello")));
  }

  @Test void splitAndInlineCategoriesPreserveContextAndOriginalInEitherOrder(){
    var index=LotReferenceIndex.parse(spec());
    var source=read("""
        {"x":" l.go Nùvola d'Oro ","c":"01-A"}
        """);
    var target=read("""
        {"k":"Oro D nuvola","c":"01-A","g":"Lungo"}
        """);
    for(boolean targetFirst:List.of(true,false)){
      var data=new Memory();
      var plans=List.of(index.plan());
      if(targetFirst)data.put(B,target);
      else data.put(A,source);
      assertThat(around(targetFirst?B:A,plans,data).certain()).isEmpty();
      data.put(A,source);
      data.put(B,target);
      data.put(obj("b",3),((ObjectNode)target.deepCopy()).put("c","01-a"));
      var edge=R.edge(A,B);
      var graph=around(A,plans,data);
      assertThat(graph.certain()).containsExactly(edge);
      assertThat(around(B,plans,data).certain()).containsExactly(edge);
      assertThat(graph.proofs(edge)).containsExactly(new Proof("r",A,raw(" l.go Nùvola d'Oro ","01-A")));
    }
  }
}
