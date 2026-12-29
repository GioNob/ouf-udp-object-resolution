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
    public String apply(String value){
      String s=ValueWhitespace.trim(value);
      if(this==identico)return s;
      var out=new StringBuilder();
      Normalizer.normalize(s.toUpperCase(Locale.ROOT),Normalizer.Form.NFD).codePoints().forEach(c->{
        if(Character.getType(c)==Character.NON_SPACING_MARK)return;
        if(this==nome)out.appendCodePoint(Character.isLetterOrDigit(c)?c:' ');
        else if(!ValueWhitespace.contains(c) && ".-/\\".indexOf(c)<0)out.appendCodePoint(c);
      });
      if(this!=nome)return out.toString();
      String[] words=out.toString().strip().split(" +");
      Arrays.sort(words);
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
      String s=ValueWhitespace.trim(value.asText());
      return !s.isEmpty() && !rule.placeholders.contains(s);
    }

    private List<String> canonical(List<JsonNode> parts){
      if(key==null || key.fields.isEmpty() || parts.size()!=key.fields.size())return null;
      var values=new ArrayList<String>(parts.size());
      for(var part:parts){
        if(!valid(part))return null;
        String s=key.mode.apply(part.asText());
        if(s.isEmpty())return null;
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
    private record End(String relation,Obj object){}
    private final Map<Edge,Set<Proof>> proofs=new LinkedHashMap<>();
    private final Map<String,String> inverses=new HashMap<>();
    private final Map<String,Integer> maxOut=new HashMap<>(),maxIn=new HashMap<>();
    private final Map<End,Integer> out=new HashMap<>(),in=new HashMap<>();

    void add(Rule r,Obj origin,Obj cited,List<JsonNode> text){
      var e=r.edge(origin,cited);
      if(r.maxOut!=null)maxOut.merge(r.relation,r.maxOut,Math::min);
      if(r.maxIn!=null)maxIn.merge(r.relation,r.maxIn,Math::min);
      inverses.merge(r.relation,r.inverse,(x,y)->x.compareTo(y)<0?x:y);
      proofs.computeIfAbsent(e,k->{
        out.merge(new End(k.relation,k.source),1,Integer::sum);
        in.merge(new End(k.relation,k.target),1,Integer::sum);
        return new LinkedHashSet<>();
      }).add(new Proof(r.id,origin,text));
    }
    String inverse(Edge e){return inverses.get(e.relation);}
    Set<Proof> proofs(Edge e){return proofs.getOrDefault(e,Set.of());}
    private boolean conflict(Edge e){
      return out.get(new End(e.relation,e.source))>maxOut.getOrDefault(e.relation,Integer.MAX_VALUE)
          || in.get(new End(e.relation,e.target))>maxIn.getOrDefault(e.relation,Integer.MAX_VALUE);
    }
    List<Edge> certain(){return proofs.keySet().stream().filter(e->!conflict(e)).toList();}
    List<Edge> contradicted(){return proofs.keySet().stream().filter(this::conflict).toList();}
  }

  interface Lookup {
    Collection<Citation> citations(Plan p,Obj near);
    Collection<Obj> candidates(Plan p,Token token);
    boolean permitted(Plan p,Obj origin,Obj target);
  }

  static Graph around(Obj anchor,List<Plan> plans,Lookup lookup){
    var graph=new Graph();
    collect(graph,anchor,plans,lookup);
    // The other end can be over its limit too. Only its direct neighbours matter.
    var opposite=new HashSet<Obj>();
    for(var e:graph.proofs.keySet()){
      if(plans.stream().anyMatch(p->p.rule.relation.equals(e.relation)
          && (e.source.equals(anchor)?p.rule.maxIn:p.rule.maxOut)!=null))opposite.add(e.opposite(anchor));
    }
    opposite.remove(anchor);
    for(var obj:opposite)collect(graph,obj,plans,lookup);
    return graph;
  }

  private static void collect(Graph graph,Obj near,List<Plan> plans,Lookup lookup){
    for(var p:plans){
      var rule=p.rule;
      if(!rule.from.equals(near.list) && !rule.to.equals(near.list))continue;
      for(var c:lookup.citations(p,near)){
        var d=c.choice;
        if(d!=null && d.selected!=null && (!rule.to.equals(d.selected.list) || !lookup.permitted(p,c.origin,d.selected)))d=null;
        var matches=d!=null || c.token.key==null?List.<Obj>of():lookup.candidates(p,c.token).stream()
            .filter(o->lookup.permitted(p,c.origin,o)).toList();
        var target=p.resolve(d,matches).target();
        if(target!=null && (near.equals(c.origin) || near.equals(target)))graph.add(rule,c.origin,target,c.token.text);
      }
    }
  }
}
