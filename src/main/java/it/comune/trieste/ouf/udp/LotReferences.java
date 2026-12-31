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
    static Mode parse(String value){
      try{return valueOf(value);}
      catch(IllegalArgumentException unknown){throw LotContract.invalid();}
    }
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

  enum State { OPEN, MULTIPLE, TYPE, WITHDRAWN, MATCH, INCONSISTENT, UNCONFIRMED }
  record Resolution(State state,List<Obj> candidates){
    Obj target(){return state==State.MATCH?candidates.getFirst():null;}
  }

  record Plan(Rule rule,Key key,LotReferenceProfile profile,List<String> sourceReaders,List<String> targetReaders){
    Plan(Rule rule,Key key,LotReferenceProfile profile){this(rule,key,profile,List.of(),List.of());}

    // Type the comparison tuple only. The original citation remains the decision evidence.
    Token project(List<JsonNode> parts,boolean offered){
      var readers=offered?targetReaders:sourceReaders;
      if(readers.isEmpty())return profile.project(parts,offered);
      if(parts.size()!=readers.size())return null;
      var typed=new ArrayList<JsonNode>();
      for(int i=0;i<parts.size();i++){
        var raw=parts.get(i);
        var reader=readers.get(i);
        var value=LotValues.keyPart(reader,raw);
        if(value==null)return null;
        typed.add(value.get("value"));
      }
      return profile.project(typed,offered);
    }

    Plan(Rule rule,Key key){this(rule,key,null);}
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

    Token offering(JsonNode properties){
      if(key==null || key.fields.isEmpty())return null;
      var parts=key.fields.stream().map(properties::get).toList();
      if(profile!=null)return parts.stream().allMatch(this::valid)?project(parts,true):null;
      var values=canonical(parts);
      return values==null?null:new Token(null,values);
    }

    List<String> offer(JsonNode properties){
      var offer=offering(properties);
      return offer==null?null:offer.key;
    }

    private Token citation(List<JsonNode> parts){
      if(profile==null)return new Token(parts,canonical(parts));
      var value=project(parts,false);
      return new Token(parts,value==null || key==null || key.fields.isEmpty()?null:value.key);
    }

    List<Token> citations(JsonNode properties){
      var parts=rule.columns.stream().map(properties::get).toList();
      int split=profile!=null && profile.sourceCategory()==0?1:0;
      if(rule.separator!=null && (parts.size()==1 || profile!=null) && parts.get(split)!=null && parts.get(split).isTextual()){
        var slices=parts.get(split).asText().split(Pattern.quote(rule.separator),1025);
        if(slices.length>1024)
          return List.of(new Token(parts,null));
        var tokens=new ArrayList<Token>();
        var seen=new HashSet<String>();
        for(String slice:slices){
          var value=TextNode.valueOf(slice);
          if(!valid(value) || !seen.add(slice))continue;
          if(parts.size()==1)tokens.add(citation(List.of(value)));
          else{
            var text=new ArrayList<>(parts);
            text.set(split,value);
            if(text.stream().allMatch(this::valid))tokens.add(citation(text));
          }
        }
        return tokens;
      }
      return parts.stream().allMatch(this::valid)?List.of(citation(parts)):List.of();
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

  /** Receives only authorized candidates. A category is evidence for a
   * correction, never a tie breaker. Checks must agree on every component. */
  static final class Selection {
    private final Plan plan;
    private final Choice choice;
    private final boolean diagnostic;
    private final List<JsonNode> evidence;
    private final LinkedHashSet<Obj> matches=new LinkedHashSet<>();
    private final Set<Obj> conflicts=new LinkedHashSet<>();
    private boolean incomplete;
    void incomplete(){incomplete=true;}
    private boolean corrected;

    Selection(Plan plan,Token token,Choice choice,boolean diagnostic){
      this.plan=plan;
      this.choice=choice;
      this.diagnostic=diagnostic;
      var projected=plan.profile==null || token.key==null?null:plan.project(token.text,false);
      evidence=projected==null || !projected.key.equals(token.key)?null:projected.text;
    }
    boolean search(){
      if(plan.profile==null)return choice==null;
      return evidence!=null && plan.profile.confirmed() && (choice==null || choice.selected!=null);
    }
    void accept(Obj target,List<JsonNode> offered){
      if(plan.profile!=null){
        if(evidence==null || offered==null || evidence.size()!=offered.size()
            || !evidence.subList(1,evidence.size()).equals(offered.subList(1,offered.size()))){
          if(diagnostic || conflicts.isEmpty())conflicts.add(target);
          return;
        }
        if(choice==null || target.equals(choice.selected))
          corrected=!evidence.getFirst().asText().isEmpty() && !offered.getFirst().asText().isEmpty()
              && !evidence.getFirst().equals(offered.getFirst());
      }
      // While serving, even a stale choice must not retain an entire bucket.
      if(diagnostic || matches.size()<2 || choice!=null && target.equals(choice.selected))matches.add(target);
    }
    boolean settled(){
      return choice==null?matches.size()>=2:matches.contains(choice.selected);
    }
    Obj retained(){return choice!=null?choice.selected:matches.size()==1?matches.getFirst():null;}
    Resolution result(){
      if(incomplete && choice==null && matches.size()<2)return new Resolution(State.OPEN,List.of());
      if(plan.profile!=null && (choice==null || choice.selected!=null)){
        if(evidence==null)return new Resolution(State.OPEN,List.of());
        if(!plan.profile.confirmed())return new Resolution(State.UNCONFIRMED,List.of());
        if(matches.isEmpty() && !conflicts.isEmpty())return new Resolution(State.INCONSISTENT,List.copyOf(conflicts));
        if(choice!=null && !matches.contains(choice.selected))
          return new Resolution(matches.isEmpty()?State.OPEN:State.INCONSISTENT,List.copyOf(matches));
      }
      return plan.resolve(choice,matches);
    }
  }

  /** Only permitted evidence reaches this accumulator. Degrees never depend on iteration order. */
  static final class Graph {
    private final Map<Proof,Resolution> unresolved=new LinkedHashMap<>();
    private final Map<Proof,String> groups=new HashMap<>();
    private final Set<Proof> corrections=new HashSet<>();
    String group(Proof proof){return groups.get(proof);}
    boolean corrected(Proof proof){return corrections.contains(proof);}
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
    void permittedCandidates(Plan p,Obj origin,Token token,Selection selection);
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
        var selection=new Selection(p,c.token,d,graph.stream==null);
        if(selection.search() && c.token.key!=null)lookup.permittedCandidates(p,c.origin,c.token,selection);
        var result=selection.result();
        if(graph.stream==null){
          var proof=new Proof(rule.id,c.origin,c.token.text);
          if(result.state()==State.MATCH && selection.corrected)graph.corrections.add(proof);
          if(result.state()!=State.MATCH && near.equals(c.origin)){
            graph.unresolved.put(proof,result);
            if(p.profile!=null && (result.state()==State.MULTIPLE || result.state()==State.INCONSISTENT))
              graph.groups.put(proof,LotContract.hash(List.of(p.profile.scope(),result.state().name(),
                  c.token.key,selection.evidence,result.candidates.stream().map(o->o.id.toString()).sorted().toList())));
          }
        }
        var target=result.target();
        if(target!=null && (near.equals(c.origin) || near.equals(target)))graph.add(rule,c.origin,target,c.token.text);
      });
    }
  }
}
