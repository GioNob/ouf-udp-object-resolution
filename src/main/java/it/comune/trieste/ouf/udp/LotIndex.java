package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

/**
 * What the parts of one grouped lot must agree on. LotGraph checks a part at a time, several together: a rule that looks
 * at the whole lot looks here. Digests and identifiers only, the rows never stay in memory.
 *
 * <pre>
 * first pass, in any order    root, canonical, wanted, occurrence
 * settle                      one binding order decides who owns a shared object, as in a single lot
 * second pass, in any order   element, object, unique, same, reference, edge
 * conclude                    what only the whole can prove
 * </pre>
 */
final class LotIndex {
  record Digest(long high,long low){
    static Digest of(String hash){
      int at=hash.length()-64;
      return new Digest(Long.parseUnsignedLong(hash,at,at+16,16),Long.parseUnsignedLong(hash,at+16,at+32,16));
    }
  }
  /** OWN gives the object its content. ALIAS repeats it, and must be equal. GROUP refers to the object of another row. */
  enum Kind {OWN,ALIAS,GROUP}
  private record Identity(UUID urban,Kind kind){}
  private record Canonical(String binding,UUID urban,String key,boolean scoped,boolean group){}
  record Stable(String binding,UUID urban){}
  private record Root(String classIri,Digest labels,Map<String,Digest> properties){}
  private static final UUID SEVERAL=new UUID(0,0);

  final UnaryOperator<UUID> revision;
  private final Map<Digest,UUID> keys=new ConcurrentHashMap<>();
  private final Queue<Canonical> canonical=new java.util.concurrent.ConcurrentLinkedQueue<>();
  final Set<String> wanted=ConcurrentHashMap.newKeySet();
  final Map<String,List<LotGraph.External>> available=new HashMap<>();
  final Map<String,Stable> stableKeys=new TreeMap<>();
  private final Map<Digest,Identity> identities=new HashMap<>();
  private final Set<UUID> shared=new HashSet<>(),targets=new HashSet<>();
  private final Map<Digest,List<Long>> occurrences=new ConcurrentHashMap<>();
  private final Map<Long,Integer> numbers=new HashMap<>();

  private final Set<Digest> elements=ConcurrentHashMap.newKeySet(),lineages=ConcurrentHashMap.newKeySet(),
      edges=ConcurrentHashMap.newKeySet();
  private final Set<UUID> objects=ConcurrentHashMap.newKeySet();
  private final Map<UUID,Digest> contents=new ConcurrentHashMap<>();
  private final Map<UUID,Root> roots=new ConcurrentHashMap<>();
  private final Map<UUID,Set<Root>> references=new ConcurrentHashMap<>();
  private final Map<String,Tuples> tuples=new ConcurrentHashMap<>();

  LotIndex(UnaryOperator<UUID> revision){this.revision=revision;}

  // --- First pass ---

  void root(String key,UUID urban){known(key,urban);}

  private void known(String key,UUID urban){
    keys.merge(Digest.of(key),urban,(before,now)->before.equals(now)?before:SEVERAL);
  }

  void canonical(String binding,UUID urban,String key,boolean scoped,boolean group){
    canonical.add(new Canonical(binding,urban,key,scoped,group));
  }

  /** Equal rows without a key are told apart by their number, in the order of the file. */
  void occurrence(String content,long ordinal){
    occurrences.computeIfAbsent(Digest.of(content),k->Collections.synchronizedList(new ArrayList<>(1))).add(ordinal);
  }

  /** The keys with an explicit scope, to be looked up in the previous generation before settling. */
  Set<String> scoped(){
    var found=new HashSet<String>();
    for(var c:canonical)if(c.scoped() && !c.group() && c.key()!=null)found.add(c.key());
    return found;
  }

  void settle(Map<String,UUID> before){
    var ordered=new ArrayList<>(canonical);
    canonical.clear();
    ordered.sort(Comparator.comparing(Canonical::binding));
    var owners=new HashMap<String,UUID>();
    for(var c:ordered){
      if(c.group()){
        if(c.key()==null)throw new LotGraph.Unresolved("NO_MATCH");
        var target=target(c.key());
        targets.add(target);
        identities.put(Digest.of(c.binding()),new Identity(target,Kind.GROUP));
        continue;
      }
      if(c.key()==null)continue;
      var owner=owners.get(c.key());
      if(owner!=null){
        shared.add(owner);
        identities.put(Digest.of(c.binding()),new Identity(owner,Kind.ALIAS));
        continue;
      }
      // Occurrence identifiers may change across snapshots. Only the explicit typed identity is stable.
      owner=c.scoped()?before.getOrDefault(c.key(),c.urban()):c.urban();
      owners.put(c.key(),owner);
      if(c.scoped())stableKeys.put(c.key(),new Stable(c.binding(),owner));
      if(!owner.equals(c.urban()))identities.put(Digest.of(c.binding()),new Identity(owner,Kind.OWN));
    }
    owners.forEach(this::known);
    for(var equal:occurrences.values())if(equal.size()>1){
      Collections.sort(equal);
      for(int n=1;n<equal.size();n++)numbers.put(equal.get(n),n+1);
    }
    occurrences.clear();
  }

  // --- Second pass ---

  boolean known(String key){return keys.containsKey(Digest.of(key));}

  UUID target(String key){
    var urban=keys.get(Digest.of(key));
    if(urban==null)throw new LotGraph.Unresolved("NO_MATCH");
    if(urban.equals(SEVERAL))throw new LotGraph.Unresolved("MULTIPLE_MATCHES");
    return urban;
  }

  private Identity identity(String binding){return identities.isEmpty()?null:identities.get(Digest.of(binding));}
  Kind kind(String binding){
    var identity=identity(binding);
    return identity==null?Kind.OWN:identity.kind();
  }
  UUID urban(String binding,UUID delivered){
    var identity=identity(binding);
    return identity==null?delivered:identity.urban();
  }
  int number(long ordinal){return numbers.getOrDefault(ordinal,1);}
  boolean shared(UUID urban){return shared.contains(urban);}

  boolean element(String binding,String lineage){
    return elements.add(Digest.of(binding)) && lineages.add(Digest.of(hash(lineage)));
  }
  boolean lineage(String lineage){return lineages.contains(Digest.of(hash(lineage)));}

  /** False for the second owner of one object. */
  boolean object(UUID urban){return objects.add(urban);}
  /** False for a link already present. Only a shared object can repeat one. */
  boolean edge(List<String> edge){return edges.add(Digest.of(hash(edge)));}

  void same(UUID urban,String content){
    var before=contents.putIfAbsent(urban,Digest.of(content));
    if(before!=null && !before.equals(Digest.of(content)))throw new LotGraph.Unresolved("MULTIPLE_MATCHES");
  }

  private static Root root(JsonNode classIri,JsonNode labels,JsonNode properties){
    var values=new HashMap<String,Digest>();
    properties.fields().forEachRemaining(e->values.put(e.getKey(),Digest.of(hash(e.getValue()))));
    return new Root(classIri.asText(),Digest.of(hash(labels)),values);
  }
  void content(UUID urban,JsonNode classIri,JsonNode labels,JsonNode properties){
    if(targets.contains(urban))roots.put(urban,root(classIri,labels,properties));
  }
  void reference(UUID urban,JsonNode classIri,JsonNode labels,JsonNode properties){
    references.computeIfAbsent(urban,k->ConcurrentHashMap.newKeySet()).add(root(classIri,labels,properties));
  }

  void unique(String space,List<String> tuple){tuples.computeIfAbsent(space,k->new Tuples(tuple.size())).add(tuple);}

  // --- The whole ---

  int objects(){return objects.size();}
  int edges(){return edges.size();}

  /** @param local the rows of the lot are identified by the declared key of the file */
  void conclude(boolean local){
    references.forEach((urban,all)->{
      var root=roots.get(urban);
      check(root!=null);
      for(var r:all){
        check(r.classIri().equals(root.classIri()) && r.labels().equals(root.labels()));
        r.properties().forEach((iri,value)->check(value.equals(root.properties().get(iri))));
      }
    });
    if(local)CsvLocalKey.require(tuples.keySet().stream().anyMatch(LotIndex::local),CsvLocalKey.USAGE);
    tuples.forEach((space,all)->{
      if(local(space))CsvLocalKey.require(all.minimal(),CsvLocalKey.NOT_MINIMAL);
      else check(all.minimal());
    });
  }
  static String local(JsonNode group){return "LOCAL "+str(group,"id");}
  private static boolean local(String space){return space.startsWith("LOCAL ");}

  /** A composite key is minimal when dropping any one component creates a duplicate. */
  private static final class Tuples {
    private final Set<Digest> whole=ConcurrentHashMap.newKeySet();
    private final List<Set<Digest>> reduced=new ArrayList<>();
    private final boolean[] necessary;
    Tuples(int width){
      necessary=new boolean[width];
      if(width==1)necessary[0]=true;
      for(int i=0;i<width;i++)reduced.add(new HashSet<>());
    }
    void add(List<String> tuple){
      if(!whole.add(Digest.of(hash(tuple))))throw new LotGraph.Unresolved("MULTIPLE_MATCHES");
      for(int i=0;i<necessary.length;i++){
        var seen=reduced.get(i);
        synchronized(seen){
          if(necessary[i])continue;
          var rest=new ArrayList<>(tuple);
          rest.remove(i);
          if(seen.add(Digest.of(hash(rest))))continue;
          necessary[i]=true;
          seen.clear();
        }
      }
    }
    boolean minimal(){
      for(boolean n:necessary)if(!n)return false;
      return true;
    }
  }
}
