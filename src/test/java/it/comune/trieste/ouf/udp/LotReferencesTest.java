package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotReferences.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class LotReferencesTest {
  @Test void anAlreadyContradictedStarDoesNotTriggerOneQueryPerNeighbour(){
    var visits=new ArrayList<Obj>();
    var data=new Memory(){
      @Override public void materialized(Graph graph,Obj near){
        visits.add(near);
        if(near.equals(A))for(int n=0;n<10000;n++)
          graph.add(R,A,obj("b",n),raw("x"));
      }
    };
    var plan=new Plan(rule("r","a","b",false,1,1),K);
    var graph=around(A,List.of(plan),data,new Graph(edge->fail("contradicted edge")));
    assertThat(graph.certain()).isEmpty();
    assertThat(visits).containsExactly(A);
    assertThat(graph.contradicted()).hasSizeLessThanOrEqualTo(2);
  }

  @Test void aContradictionAtTheFarEndNeedsOnlyTwoWitnesses(){
    var plan=new Plan(rule("r","a","b",false,null,1),K);
    var data=new Memory(){
      @Override public void materialized(Graph graph,Obj near){
        graph.add(plan.rule(),A,B,raw("x"));
        assertThat(graph.saturated(plan.rule())).isFalse();
        if(near.equals(B)){
          for(int n=2;n<10_000;n++)graph.add(plan.rule(),obj("a",n),B,raw("x"));
          assertThat(graph.saturated(plan.rule())).isTrue();
        }
      }
    };
    var result=around(A,List.of(plan),data,new Graph(e->fail("conflict")).direction(false));
    assertThat(result.certain()).isEmpty();
    assertThat(result.contradicted()).hasSize(2);
  }

  @Test void boundedDegreeCountsDistinctEdgesInBothDirectionsEvenOnSelfLoops(){
    var loop=rule("self","a","a",false,1,1);
    var plans=List.of(new Plan(loop,K));
    for(boolean inbound:List.of(false,true)){
      var data=new Memory(){
        @Override public void materialized(Graph graph,Obj near){
          if(!near.equals(A))return;
          for(int i=0;i<5;i++)graph.add(loop,A,A,raw("duplicate"));
          for(int n=2;n<10_000;n++){
            var other=obj("a",n);
            graph.add(loop,inbound?A:other,inbound?other:A,raw("x"));
          }
        }
      };
      var result=around(A,plans,data,new Graph(e->fail("conflict")).direction(inbound));
      assertThat(result.certain()).isEmpty();
      assertThat(result.contradicted().size()).isEqualTo(2);
    }
  }

  static Obj obj(String list,long id){return new Obj(list,new UUID(0,id));}
  static final Obj A=obj("a",1), B=obj("b",2), C=obj("c",3);
  static Rule rule(String id,String from,String to,boolean reversed,Integer out,Integer in){
    return new Rule(id,from,to,"p","q",reversed,List.of("x"),";",Set.of("??"),"T",out,in);
  }
  static final Rule R=rule("r","a","b",false,null,null);
  static final Key K=new Key("T",Set.of(),List.of("k"),Mode.identico);
  static JsonNode fields(String x,String k){return JSON.createObjectNode().put("x",x).put("k",k);}
  static List<JsonNode> raw(String... parts){return Arrays.stream(parts).map(x->(JsonNode)JSON.getNodeFactory().textNode(x)).toList();}

  @Test void compositeKeysNamesPlaceholdersAndOriginalText(){
    var r=new Rule("r","a","b","p","q",false,List.of("x","y"),null,Set.of("??"),"T",null,null);
    var plan=new Plan(r,new Key("T",Set.of(),List.of("k","l"),Mode.nome));
    var part=plan.citations(read("{\"x\":\"Blu, BLÙ e oro!\",\"y\":\"2\"}")).getFirst();
    assertThat(part.text()).isEqualTo(raw("Blu, BLÙ e oro!","2"));
    assertThat(part.key()).isEqualTo(plan.offer(read("{\"k\":\"oro e Blu blu\",\"l\":\"2\"}")));
    assertThat(part.key()).isNotEqualTo(plan.offer(read("{\"k\":\"oro e Blu\",\"l\":\"2\"}")));
    assertThat(plan.offer(read("{\"k\":\"oro e Blu blu\",\"l\":\" ?? \"}"))).isNull();
    assertThat(plan.citations(fields("3",null))).isEmpty();
    assertThat(plan.citations(read("{\"x\":\"x\",\"y\":\" \"}"))).isEmpty();
    assertThat(new Plan(R,K).citations(fields("01; 01;02;??;;01;?? ",null))).extracting(Token::text)
        .containsExactly(raw("01"),raw(" 01"),raw("02"));
    assertThat(Mode.identico.apply(" 01 ")).isNotEqualTo(Mode.identico.apply("1"));
    // The independent oracle removes .-/ and whitespace only. Backslash is significant.
    assertThat(Mode.normalizzato.apply(" à-/ B.\\ ")).isEqualTo("AB\\");
    assertThat(Mode.normalizzato.apply(" à-/ B. ")).isEqualTo("AB");
    assertThat(Mode.nome.apply("½ + Ω/È")).isEqualTo("+ E ½ Ω");
    assertThat(Mode.nome.apply("A+B")).isNotEqualTo(Mode.nome.apply("A B"));
    var punctuation=new Plan(R,new Key("T",Set.of(),List.of("k"),Mode.nome));
    assertThat(punctuation.offer(fields(null,"..."))).containsExactly("");
    assertThat(punctuation.citations(fields("!",null)).getFirst().key()).containsExactly("");
    assertThat(Mode.nome.apply("...")).isEmpty();
    assertThat(Mode.normalizzato.apply("A\ufe0f")).isEqualTo("A\ufe0f"); // class zero, despite Mn
    assertThat(Mode.identico.apply("\u001cA\u001f")).isEqualTo("A");
    assertThat(Mode.nome.apply("\ud83d\ude00 \ue000")).isEqualTo("\ue000 \ud83d\ude00");
  }

  @Test void decisionsTypeChangesAndReversals(){
    var p=new Plan(R,K);
    assertThat(p.resolve(null,List.of()).state()).isEqualTo(State.OPEN);
    assertThat(p.resolve(new Choice(null),List.of(B)).state()).isEqualTo(State.WITHDRAWN);
    var b2=obj("b",3);
    assertThat(p.resolve(null,List.of(B,b2)).state()).isEqualTo(State.MULTIPLE);
    assertThat(p.resolve(new Choice(B),List.of(b2)).target()).isEqualTo(B);
    assertThat(p.resolve(new Choice(A),List.of(b2)).target()).isEqualTo(b2);
    assertThat(new Plan(R,null).resolve(new Choice(B),List.of()).state()).isEqualTo(State.OPEN);
    assertThat(new Plan(R,new Key("U",Set.of(),K.fields(),K.mode())).resolve(new Choice(B),List.of()).state())
        .isEqualTo(State.TYPE);
    var newer=new Rule("r","a","b","p2","q2",true,List.of("x"),";",Set.of("??"),"T",null,1);
    var next=new Plan(newer,new Key("U",Set.of("T"),K.fields(),Mode.normalizzato));
    assertThat(next.resolve(new Choice(B),List.of()).target()).isEqualTo(B);
    assertThat(newer.edge(A,B)).isEqualTo(new Edge(B,"p2",A));
    assertThat(next.offer(fields(null,"a-b"))).isEqualTo(next.offer(fields("irrelevant","AB")));
    assertThat(next.citations(fields("a-b","a"))).isEqualTo(next.citations(fields("a-b","b")));
  }

  @Test void comparatorCanBeReplacedWithoutChangingTheOriginal(){
    var p=new Plan(R,new Key("T",Set.of(),List.of("k"),x->x.substring(0,1)));
    var token=p.citations(fields("AC",null)).getFirst();
    assertThat(token.text()).isEqualTo(raw("AC"));
    assertThat(token.key()).isEqualTo(p.offer(fields(null,"AB")));
  }

  @Test void repeatedCursorsDeletionsAndInverseLimit(){
    var data=new Memory();
    var reverse=rule("r","a","b",true,2,null);
    String[] keys={"z","z","b","b","b","a","a","a","a","a","a"};
    for(int i=0;i<keys.length;i++)data.put(obj("a",i),fields(keys[i],null));
    var direct=List.of(new Plan(R,K));
    var inverse=List.of(new Plan(reverse,K));
    for(int i=0;i<keys.length;i++)assertThat(around(obj("a",i),direct,data).certain()).isEmpty();
    for(char c:"cabzdef".toCharArray())data.put(obj("b",c),fields(null,""+c));
    for(int i=0;i<keys.length;i++){
      var source=obj("a",i);
      var target=obj("b",keys[i].charAt(0));
      assertThat(around(source,direct,data).certain()).containsExactly(R.edge(source,target));
      assertThat(around(source,inverse,data).certain().contains(reverse.edge(source,target))).isEqualTo(i<2);
    }
    data.rows.keySet().removeIf(o->o.list().equals("b"));
    for(int i=0;i<keys.length;i++)assertThat(around(obj("a",i),inverse,data).certain()).isEmpty();
  }

  @Test void relationMetadataIsIndependentOfProofsAndArrivalOrder(){
    var strict=new Rule("unused","d","e","p","first",false,List.of("x"),null,Set.of(),"T",1,null);
    var data=new Memory();
    var other=obj("b",4);
    data.put(A,fields("a;b",null));
    data.put(B,fields(null,"a"));
    data.put(other,fields(null,"b"));
    var loose=new Plan(rule("r","a","b",false,2,null),K);
    var plans=new ArrayList<>(List.of(loose,new Plan(strict,K)));
    for(int i=0;i<2;i++){
      Collections.reverse(plans);
      var g=around(A,plans,data);
      assertThat(g.certain()).isEmpty();
      assertThat(g.contradicted()).containsExactlyInAnyOrder(R.edge(A,B),R.edge(A,other));
      assertThat(around(B,plans,data).inverse(R.edge(A,B))).isEqualTo("first");
    }
    data.hidden.add(other);
    assertThat(around(B,plans,data).certain()).containsExactly(R.edge(A,B));
  }

  @Test void storedProofCannotEscapeAnAuthorizedContradiction(){
    var other=obj("b",5);
    var data=new Memory(){
      public void materialized(Graph graph,Obj near){
        if(!hidden.contains(other) && (near.equals(A) || near.equals(other)))
          graph.add(R.edge(A,other),new Proof("stored",A,List.of()));
      }
    };
    data.put(A,fields("a",null));
    data.put(B,fields(null,"a"));
    data.put(other,fields(null,"b"));
    var plans=List.of(new Plan(rule("r","a","b",false,1,null),K));
    assertThat(around(A,plans,data).contradicted()).containsExactlyInAnyOrder(R.edge(A,B),R.edge(A,other));
    assertThat(around(other,plans,data).certain()).isEmpty();
    data.hidden.add(other);
    assertThat(around(A,plans,data).certain()).containsExactly(R.edge(A,B));
    data.put(A,fields("z",null));
    assertThat(around(A,plans,data).unresolved().values()).extracting(Resolution::state).containsExactly(State.OPEN);
  }

  @Test void limitsAreNotCascadingAndProofsAreNotEdges(){
    var a2=obj("a",2);
    var b2=obj("b",3);
    var r=rule("r","a","b",false,2,1);
    var result=new Graph();
    result.add(r,A,B,raw("a"));
    result.add(r,A,B,raw(" a"));
    result.add(r,A,b2,raw("b"));
    result.add(r,a2,b2,raw("b"));
    assertThat(result.certain()).containsExactly(r.edge(A,B));
    assertThat(result.proofs(r.edge(A,B))).hasSize(2);
    assertThat(result.contradicted()).hasSize(2);
    result.add(rule("s","b","a",true,1,null),B,A,raw("1"));
    assertThat(result.certain()).isEmpty();
    assertThat(result.contradicted()).hasSize(3);
  }

  @Test void threeGeneratedSourcesHiddenContradictionCannotChangeEitherAnswer(){
    var s=rule("s","a","c",false,1,null);
    var reverse=rule("t","b","a",true,1,null);
    var data=Map.of(A,fields("2","1"),B,fields("1","2"),C,fields(null,"2"));
    for(int seed=0;seed<100;seed++){
      var rows=new ArrayList<>(data.keySet());
      Collections.shuffle(rows,new Random(seed));
      var sources=new Memory();
      var plans=List.of(new Plan(R,K),new Plan(s,K),new Plan(reverse,K));
      for(var row:rows){
        sources.put(row,data.get(row));
        sources.put(row,data.get(row));
      }
      sources.hidden.add(C);
      var graph=around(A,plans,sources);
      assertThat(graph.certain()).containsExactly(R.edge(A,B));
      assertThat(graph.proofs(R.edge(A,B))).hasSize(2);
      assertThat(around(B,plans,sources).inverse(R.edge(A,B))).isEqualTo("q");
      assertThat(around(C,plans,sources).certain()).isEmpty();
      sources.hidden.clear();
      assertThat(around(B,plans,sources).certain()).doesNotContain(R.edge(A,B));
      assertThat(around(A,plans,sources).contradicted()).hasSize(2);
      sources.hidden.add(A);
      assertThat(around(B,plans,sources).certain()).isEmpty();
      assertThat(around(obj("a",99),plans,sources).certain()).isEmpty();
    }
  }

  @Test void missingChoiceFallsBackAndInvisibleDuplicateNeverCausesAmbiguity(){
    var data=new Memory();
    var plans=List.of(new Plan(R,K));
    var other=obj("b",4);
    data.put(A,fields("2","1"));
    assertThat(around(A,plans,data).certain()).isEmpty();
    data.put(B,fields(null,"2"));
    data.put(other,fields(null,"2"));
    assertThat(around(A,plans,data).certain()).isEmpty();
    data.hidden.add(other);
    assertThat(around(A,plans,data).certain()).containsExactly(R.edge(A,B));
    data.hidden.clear();
    data.choice=new Choice(other);
    assertThat(around(other,plans,data).certain()).containsExactly(R.edge(A,other));
    data.put(other,fields(null,"different"));
    assertThat(around(other,plans,data).certain()).containsExactly(R.edge(A,other));
    data.rows.remove(other);
    assertThat(around(B,plans,data).certain()).containsExactly(R.edge(A,B));
    data.choice=new Choice(null);
    assertThat(around(A,plans,data).certain()).isEmpty();
  }

  // Exhaustive lookup oracle for small fixtures, with no dependency on PostgreSQL.
  static class Memory implements Lookup {
    final Map<Obj,JsonNode> rows=new LinkedHashMap<>();
    final Set<Obj> hidden=new HashSet<>();
    Choice choice;
    void put(Obj obj,JsonNode values){rows.put(obj,values);}
    public void each(Plan p,Obj near,java.util.function.Consumer<Citation> accept){
      citations(p,near).forEach(accept);
    }
    public Collection<Citation> citations(Plan p,Obj near){
      var all=new ArrayList<Citation>();
      rows.forEach((obj,row)->{
        if(obj.list().equals(p.rule().from()) && !hidden.contains(obj))
          for(var token:p.citations(row))all.add(new Citation(obj,token,choice));
      });
      return all;
    }
    public void permittedCandidates(Plan p,Obj origin,Token token,Selection selection){
      for(var obj:candidates(p,token))if(permitted(p,origin,obj))
        selection.accept(obj,p.offering(rows.get(obj)).text());
    }
    public Collection<Obj> candidates(Plan p,Token token){
      return rows.entrySet().stream().filter(e->e.getKey().list().equals(p.rule().to()))
          .filter(e->token.key()!=null && token.key().equals(p.offer(e.getValue()))).map(Map.Entry::getKey).toList();
    }
    public boolean permitted(Plan p,Obj origin,Obj target){
      return rows.containsKey(target) && !hidden.contains(origin) && !hidden.contains(target);
    }
  }
}
