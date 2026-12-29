package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.util.*;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/** A list is a UDP partition, an object its stable urban id. Never compare across tenants. */
final class LotReferences {
  record Obj(String list,UUID id){}
  record Token(List<JsonNode> text,List<String> key){}
  record Choice(Obj selected){} // absent Choice = no decision, absent selected = explicit rejection
  record Citation(Obj origin,Token token,Choice choice){}
  record Proof(String rule,Obj origin,List<JsonNode> text){}
  record Edge(Obj source,String relation,Obj target){
    UUID id(){
      return UUID.nameUUIDFromBytes((source.id()+"\n"+relation+"\n"+target.id()).getBytes(StandardCharsets.UTF_8));
    }
    Obj opposite(Obj anchor){return source.equals(anchor)?target:source;}
  }

  enum Mode implements UnaryOperator<String> {
    identico, normalizzato, nome;
    private static boolean space(int c){return ValueWhitespace.contains(c) || c>=28 && c<=31;}
    private static boolean punctuation(int c){
      return switch(Character.getType(c)){
        case Character.CONNECTOR_PUNCTUATION,Character.DASH_PUNCTUATION,Character.START_PUNCTUATION,
            Character.END_PUNCTUATION,Character.INITIAL_QUOTE_PUNCTUATION,Character.FINAL_QUOTE_PUNCTUATION,
            Character.OTHER_PUNCTUATION -> true;
        default -> false;
      };
    }
    static String trim(String s){
      int a=0,b=s.length();
      while(a<b && space(s.charAt(a)))a++;
      while(b>a && space(s.charAt(b-1)))b--;
      return s.substring(a,b);
    }

    // Combining class, not the general Mn category. A class-zero mark blocks
    // canonical reordering of the two surrounding marks (classes 240 and 1).
    private static boolean combining(int c){
      if(Character.getType(c)!=Character.NON_SPACING_MARK && Character.getType(c)!=Character.COMBINING_SPACING_MARK)return false;
      return !Normalizer.isNormalized("\u0345"+Character.toString(c)+"\u0334",Normalizer.Form.NFD);
    }

    static int compare(String a,String b){
      for(int i=0;i<Math.min(a.length(),b.length());){
        int left=a.codePointAt(i),right=b.codePointAt(i);
        if(left!=right)return Integer.compare(left,right);
        i+=Character.charCount(left);
      }
      return Integer.compare(a.length(),b.length());
    }

    public String apply(String value){
      String s=Mode.trim(value);
      if(this==identico)return s;
      var out=new StringBuilder();
      Normalizer.normalize(s.toUpperCase(Locale.ROOT),Normalizer.Form.NFD).codePoints().forEach(c->{
        if(combining(c))return;
        if(this==nome)out.appendCodePoint(space(c) || punctuation(c)?' ':c);
        else if(!space(c) && ".-/".indexOf(c)<0)out.appendCodePoint(c);
      });
      if(this!=nome)return out.toString();
      String[] words=out.toString().strip().split(" +");
      Arrays.sort(words,Mode::compare);
      return String.join(" ",words);
    }
  }

  record Key(String type,Set<String> parents,List<String> fields,UnaryOperator<String> mode){}
  record Rule(String id,String from,String to,String relation,String inverse,boolean reversed,
              List<String> columns,String separator,Set<String> placeholders,String expected,Integer maxOut,Integer maxIn){
    Edge edge(Obj who,Obj cited){return reversed?new Edge(cited,relation,who):new Edge(who,relation,cited);}
  }

  enum State { OPEN, MULTIPLE, TYPE, WITHDRAWN, MATCH }
  record Resolution(State state,List<Obj> candidates){
    Obj target(){return state==State.MATCH?candidates.getFirst():null;}
  }

  record Plan(Rule rule,Key key){
    private boolean valid(JsonNode value){
      if(value==null || value.isNull() || !value.isValueNode())return false;
      String s=Mode.trim(value.asText());
      return !s.isEmpty() && !rule.placeholders.contains(s);
    }

    private List<String> canonical(List<JsonNode> parts){
      if(key==null || key.fields.isEmpty() || parts.size()!=key.fields.size())return null;
      var values=new ArrayList<String>(parts.size());
      for(var part:parts){
        if(!valid(part))return null;
        String s=key.mode.apply(part.asText());
        values.add(s);
      }
      return values;
    }

    List<String> offer(JsonNode properties){
      return key==null?null:canonical(key.fields.stream().map(properties::get).toList());
    }

    List<Token> citations(JsonNode properties){
      var parts=rule.columns.stream().map(properties::get).toList();
      if(parts.size()==1 && parts.getFirst()!=null && parts.getFirst().isTextual() && rule.separator!=null){
        var tokens=new ArrayList<Token>();
        var seen=new HashSet<String>();
        for(String slice:parts.getFirst().asText().split(Pattern.quote(rule.separator),-1)){
          var value=TextNode.valueOf(slice);
          if(!valid(value) || !seen.add(slice))continue;
          List<JsonNode> text=List.of(value);
          tokens.add(new Token(text,canonical(text)));
        }
        return tokens;
      }
      return parts.stream().allMatch(this::valid)?List.of(new Token(parts,canonical(parts))):List.of();
    }

    Resolution resolve(Choice decision,Collection<Obj> candidates){
      if(decision!=null && decision.selected==null)return new Resolution(State.WITHDRAWN,List.of());
      if(key==null)return new Resolution(State.OPEN,List.of());
      var matches=decision!=null && rule.to.equals(decision.selected.list)?List.of(decision.selected):
          candidates.stream().distinct().sorted(Comparator.comparing(o->o.id.toString())).toList();
      if(matches.isEmpty())return new Resolution(State.OPEN,matches);
      if(matches.size()>1)return new Resolution(State.MULTIPLE,matches);
      return new Resolution(rule.expected.equals(key.type) || key.parents.contains(rule.expected)?State.MATCH:State.TYPE,matches);
    }
  }

  /** Only permitted evidence reaches this accumulator. Degrees never depend on iteration order. */
  static final class Graph {
    private final Map<Proof,Resolution> unresolved=new LinkedHashMap<>();
    private final java.util.function.Consumer<Edge> stream;
    Graph(){this(null);}
    Graph(java.util.function.Consumer<Edge> stream){this.stream=stream;}
    Map<Proof,Resolution> unresolved(){return Map.copyOf(unresolved);}
    private record End(String relation,Obj object){}
    private final Map<Edge,Set<Proof>> proofs=new LinkedHashMap<>();
    private final Map<String,String> inverses=new HashMap<>();
    private final Map<String,Integer> maxOut=new HashMap<>(),maxIn=new HashMap<>();
    private final Map<End,Integer> out=new HashMap<>(),in=new HashMap<>();

    // Only the endpoint being visited needs a degree proof. Once its limit
    // is exceeded, further neighbours cannot restore it. The opposite endpoint
    // gets its own visit, so a contradiction never cascades to another edge.
    private Obj anchor,focus;
    private Boolean inbound;
    Graph direction(boolean inbound){this.inbound=inbound;return this;}
    boolean constrained(String relation){return maxIn.containsKey(relation) || maxOut.containsKey(relation);}
    boolean retained(Edge edge){return proofs.containsKey(edge);}
    boolean saturated(Rule rule){
      // A same-list lookup can also prove a self-loop on the other side.
      if(stream==null || rule.from.equals(rule.to))return false;
      boolean incoming=focus.list.equals(rule.to)!=rule.reversed;
      var limit=(incoming?maxIn:maxOut).get(rule.relation);
      return limit!=null && (incoming?in:out).getOrDefault(new End(rule.relation,focus),0)>limit;
    }
    private boolean needed(Edge e){
      if(focus==null)return true;
      // A self-loop also depends on the opposite degree at this same anchor.
      if(focus.equals(anchor) && !requested(e) && !(inbound?maxOut:maxIn).containsKey(e.relation))return false;
      return focus.equals(e.source) && needs(e.relation,maxOut,out)
          || focus.equals(e.target) && needs(e.relation,maxIn,in);
    }
    private boolean requested(Edge edge){
      return inbound==null || anchor.equals(inbound?edge.target:edge.source);
    }
    private boolean needs(String relation,Map<String,Integer> limits,Map<End,Integer> counts){
      Integer limit=limits.get(relation);
      return limit==null?focus.equals(anchor):counts.getOrDefault(new End(relation,focus),0)<=limit;
    }

    void register(Rule r){
      if(r.maxOut!=null)maxOut.merge(r.relation,r.maxOut,Math::min);
      if(r.maxIn!=null)maxIn.merge(r.relation,r.maxIn,Math::min);
      inverses.merge(r.relation,r.inverse,(x,y)->Mode.compare(x,y)<0?x:y);
    }
    void add(Rule r,Obj origin,Obj cited,List<JsonNode> text){
      register(r);
      add(r.edge(origin,cited),new Proof(r.id,origin,text));
    }
    void add(Edge e,Proof proof){
      // With no degree constraints a match is final. A page collector need
      // retain only its best size+1 distinct IDs, however many citations arrive.
      if(stream!=null && !maxOut.containsKey(e.relation) && !maxIn.containsKey(e.relation)){
        stream.accept(e);
        return;
      }
      if(stream!=null && !needed(e))return;
      var evidence=proofs.computeIfAbsent(e,k->{
        out.merge(new End(k.relation,k.source),1,Integer::sum);
        in.merge(new End(k.relation,k.target),1,Integer::sum);
        return stream==null?new LinkedHashSet<>():Set.of();
      });
      if(stream==null)evidence.add(proof);
    }
    String inverse(Edge e){return inverses.getOrDefault(e.relation,e.relation);}
    Set<Proof> proofs(Edge e){return proofs.getOrDefault(e,Set.of());}
    private boolean conflict(Edge e){
      return out.get(new End(e.relation,e.source))>maxOut.getOrDefault(e.relation,Integer.MAX_VALUE)
          || in.get(new End(e.relation,e.target))>maxIn.getOrDefault(e.relation,Integer.MAX_VALUE);
    }
    List<Edge> certain(){return proofs.keySet().stream().filter(e->!conflict(e)).toList();}
    List<Edge> contradicted(){return proofs.keySet().stream().filter(this::conflict).toList();}
  }

  interface Lookup {
    default void materialized(Graph graph,Obj near){}
    default boolean readable(Plan p,Obj origin){return true;}
    void each(Plan p,Obj near,java.util.function.Consumer<Citation> accept);
    Collection<Obj> permittedCandidates(Plan p,Obj origin,Token token);
    boolean permitted(Plan p,Obj origin,Obj target);
  }

  static Graph around(Obj anchor,List<Plan> plans,Lookup lookup){
    return around(anchor,plans,lookup,new Graph());
  }

  static Graph around(Obj anchor,List<Plan> plans,Lookup lookup,Graph graph){
    plans.forEach(p->graph.register(p.rule));
    graph.anchor=anchor;
    collect(graph,anchor,plans,lookup);
    // The other end can be over its limit too. Only its direct neighbours matter.
    var opposite=new HashSet<Obj>();
    for(var e:graph.proofs.keySet()){
      if(graph.stream!=null && (!graph.requested(e) || graph.conflict(e)))continue;
      if(plans.stream().anyMatch(p->p.rule.relation.equals(e.relation)
          && (e.source.equals(anchor)?p.rule.maxIn:p.rule.maxOut)!=null))opposite.add(e.opposite(anchor));
    }
    opposite.remove(anchor);
    for(var obj:opposite)collect(graph,obj,plans,lookup);
    return graph;
  }

  private static void collect(Graph graph,Obj near,List<Plan> plans,Lookup lookup){
    graph.focus=near;
    lookup.materialized(graph,near);
    for(var p:plans){
      var rule=p.rule;
      if(!rule.from.equals(near.list) && !rule.to.equals(near.list))continue;
      lookup.each(p,near,c->{
        if(!lookup.readable(p,c.origin))return;
        var d=c.choice;
        if(d!=null && d.selected!=null && (!rule.to.equals(d.selected.list) || !lookup.permitted(p,c.origin,d.selected)))d=null;
        var matches=d!=null || c.token.key==null?List.<Obj>of():lookup.permittedCandidates(p,c.origin,c.token);
        var result=p.resolve(d,matches);
        if(graph.stream==null && result.state()!=State.MATCH && near.equals(c.origin))
          graph.unresolved.put(new Proof(rule.id,c.origin,c.token.text),result);
        var target=result.target();
        if(target!=null && (near.equals(c.origin) || near.equals(target)))graph.add(rule,c.origin,target,c.token.text);
      });
    }
  }
}
