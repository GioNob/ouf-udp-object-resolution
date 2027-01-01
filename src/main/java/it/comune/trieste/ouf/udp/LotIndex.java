package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import it.comune.trieste.ouf.udp.Digests.Digest;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.*;

/**
 * What the parts of one grouped lot must agree on. LotGraph checks a part at a time, several together: a rule that looks
 * at the whole lot looks here. Digests and identifiers only, side by side in arrays: the rows never stay in memory, and what
 * stays for each of them is a constant.
 *
 * <pre>
 * first pass, in any order    root, canonical, wanted, occurrence
 * settle                      one binding order decides who owns a shared object, as in a single lot
 * second pass, in any order   element, object, unique, same, reference, edge
 * conclude                    what only the whole can prove
 * </pre>
 *
 * The objects and the links are only counted: the database refuses a second one, hence a repeated one makes the count of
 * what was written different from this.
 */
final class LotIndex {
  /** OWN gives the content. ALIAS repeats it. GROUP identifies another row. OPEN has no target object. */
  enum Kind {OWN,ALIAS,GROUP,OPEN}
  interface Stable {void key(String key,String binding,UUID urban);}
  private static final Kind[] KINDS=Kind.values();
  private static final UUID NONE=new UUID(0,0),SEVERAL=new UUID(0,1);

  final UnaryOperator<UUID> revision;
  // digest of the key -> object
  private final Digests keys=new Digests(2);
  private final Hashes wanted=new Hashes();
  // digest of the key -> object, place of its generation in generations, how many
  private final Digests available=new Digests(4);
  private final List<String> generations=new ArrayList<>();
  // digest of the binding -> object, kind
  private final Digests identities=new Digests(3);
  private final Digests shared=new Digests(0),targets=new Digests(0);
  private final Canonicals canonicals=new Canonicals();
  private final Map<Long,long[]> occurrences=new ConcurrentHashMap<>();
  private final Map<Long,int[]> numbers=new ConcurrentHashMap<>();
  private final Digests following=new Digests(2);
  private long stable;

  private final Digests elements=new Digests(0),lineages=new Digests(0),repeatable=new Digests(0);
  private final AtomicLong objects=new AtomicLong(),edges=new AtomicLong();
  private final Digests contents=new Digests(2);
  // digest of an object and of one of its properties -> digest of the value, who has given it
  private final Digests values=new Digests(3);
  private final Map<String,Tuples> tuples=new ConcurrentHashMap<>();

  final boolean hasCodes;
  boolean versioned;
  LotIndex(UnaryOperator<UUID> revision){this(revision,false);}
  LotIndex(UnaryOperator<UUID> revision,boolean hasCodes){
    this.revision=revision;
    this.hasCodes=hasCodes;
  }

  private static void put(long[] table,int at,UUID id){
    table[at]=id.getMostSignificantBits();
    table[at+1]=id.getLeastSignificantBits();
  }
  private static UUID id(long[] table,int at){return new UUID(table[at],table[at+1]);}

  /** Whole SHA-256: these return to the database as text. */
  private static final class Hashes {
    private final Digests halves=new Digests(2);
    void add(String hash){
      var rest=rest(hash);
      halves.update(Digest.of(hash),(table,at)->{
        table[at]=rest.high();
        table[at+1]=rest.low();
      });
    }
    static Digest rest(String hash){
      int at=hash.length()-32;
      return new Digest(Long.parseUnsignedLong(hash,at,at+16,16),Long.parseUnsignedLong(hash,at+16,at+32,16));
    }
    static String text(Digest half,long high,long low){
      var text=new StringBuilder("sha256:");
      var hex=HexFormat.of();
      for(long part:new long[]{half.high(),half.low(),high,low})text.append(hex.toHexDigits(part));
      return text.toString();
    }
    void each(int size,Consumer<List<String>> use){
      var batch=new Batch(size,use);
      halves.each((half,table,at)->batch.add(text(half,table[at],table[at+1])));
      batch.end();
    }
  }
  private static final class Batch {
    private final int size;
    private final Consumer<List<String>> use;
    private List<String> open=new ArrayList<>();
    Batch(int size,Consumer<List<String>> use){this.size=size;this.use=use;}
    void add(String one){
      open.add(one);
      if(open.size()==size)end();
    }
    void end(){
      if(!open.isEmpty())use.accept(open);
      open=new ArrayList<>();
    }
  }

  /** The elements with a canonical key, in no order: binding, key and object, then the flags. */
  private static final class Canonicals {
    private static final int WIDTH=11,CHUNK=1_024;
    private static final long KEYED=1,SCOPED=2,GROUP=4,ISOLATE=8;
    private final List<long[]> chunks=new ArrayList<>();
    private int last=CHUNK;
    synchronized void add(String binding,UUID urban,String key,boolean scoped,boolean group,boolean isolate){
      if(last==CHUNK){
        chunks.add(new long[CHUNK*WIDTH]);
        last=0;
      }
      var chunk=chunks.getLast();
      int at=last++*WIDTH;
      hash(chunk,at,binding);
      if(key!=null)hash(chunk,at+4,key);
      put(chunk,at+8,urban);
      chunk[at+10]=(key==null?0:KEYED)|(scoped?SCOPED:0)|(group?GROUP:0)|(isolate?ISOLATE:0);
    }
    private static void hash(long[] chunk,int at,String hash){
      var half=Digest.of(hash);
      var rest=Hashes.rest(hash);
      chunk[at]=half.high();
      chunk[at+1]=half.low();
      chunk[at+2]=rest.high();
      chunk[at+3]=rest.low();
    }
    interface Each {void one(long[] chunk,int at,boolean keyed,boolean scoped);}
    /** The groups, or all the others. */
    void each(boolean group,Each use){
      for(var chunk:chunks)for(int at=0,end=chunk==chunks.getLast()?last*WIDTH:chunk.length;at<end;at+=WIDTH){
        long flags=chunk[at+10];
        if((flags&GROUP)!=0==group)use.one(chunk,at,(flags&KEYED)!=0,(flags&SCOPED)!=0);
      }
    }
    static Digest digest(long[] chunk,int at){return new Digest(chunk[at],chunk[at+1]);}
    static String text(long[] chunk,int at){return Hashes.text(digest(chunk,at),chunk[at+2],chunk[at+3]);}
  }

  // --- First pass ---

  void root(String key,UUID urban){known(Digest.of(key),urban);}

  private void known(Digest key,UUID urban){
    keys.update(key,(table,at)->{
      var before=id(table,at);
      put(table,at,before.equals(NONE) || before.equals(urban)?urban:SEVERAL);
    });
  }

  void wanted(String key){wanted.add(key);}
  /** The keys that another partition may own. */
  void wanted(int size,Consumer<List<String>> use){wanted.each(size,use);}
  void available(String key,LotGraph.External found){
    int generation;
    synchronized(generations){
      generation=generations.indexOf(found.visible());
      if(generation<0){
        generation=generations.size();
        generations.add(found.visible());
      }
    }
    int place=generation;
    available.update(Digest.of(key),(table,at)->{
      put(table,at,found.urban());
      table[at+2]=place;
      table[at+3]++;
    });
  }

  void canonical(String binding,UUID urban,String key,boolean scoped,boolean group){canonical(binding,urban,key,scoped,group,false);}
  void canonical(String binding,UUID urban,String key,boolean scoped,boolean group,boolean isolate){
    canonicals.add(binding,urban,key,scoped,group,isolate);
  }

  /** Equal rows without a key are told apart by their number, in the order of the file. */
  void occurrence(String content,long ordinal){
    var digest=Digest.of(content);
    var chunk=occurrences.computeIfAbsent(ordinal/ROWS,k->new long[2*ROWS]);
    int at=(int)(ordinal%ROWS)*2;
    chunk[at]=digest.high();
    chunk[at+1]=digest.low();
  }
  /**
   * The same numbers while the file is arriving, in place of occurrence, repeated and single: its rows come here in order,
   * some at a time, before the parts they belong to.
   *
   * @param contents the next rows
   * @param counted  which of these rows, also earlier ones, are among those to be told apart
   */
  void following(SortedMap<Long,String> contents,Function<Collection<Long>,Set<Long>> counted){
    // For each content the place of its first row from 1, then the next number: 0 until a second row asks for it.
    var doubts=new TreeSet<Long>();
    contents.forEach((row,content)->following.update(Digest.of(content),(table,at)->{
      if(table[at]==0)table[at]=row+1;
      else{
        doubts.add(row);
        if(table[at+1]==0)doubts.add(table[at]-1);
      }
    }));
    if(doubts.isEmpty())return;
    var telling=counted.apply(doubts);
    contents.forEach((row,content)->{
      if(doubts.contains(row))following.update(Digest.of(content),(table,at)->{
        long first=table[at]-1;
        if(table[at+1]==0)table[at+1]=telling.contains(first)?2:1;
        if(row==first || !telling.contains(row))return;
        int number=(int)table[at+1]++;
        if(number>1)numbers.computeIfAbsent(row/ROWS,k->new int[ROWS])[(int)(row%ROWS)]=number;
      });
    });
  }
  /** The rows whose content is also of another one: only for them the number depends on which rows count. */
  BitSet repeated(){
    var times=new Digests(1);
    contents((row,content)->times.count(content,1));
    var repeated=new BitSet();
    contents((row,content)->times.read(content,(table,at)->{if(table[at]>1)repeated.set(Math.toIntExact(row));}));
    return repeated;
  }
  /** This row is not among those to be told apart. */
  void single(long ordinal){
    var chunk=occurrences.get(ordinal/ROWS);
    int at=(int)(ordinal%ROWS)*2;
    chunk[at]=chunk[at+1]=0;
  }
  private void contents(BiConsumer<Long,Digest> use){
    for(long part:new TreeSet<>(occurrences.keySet())){
      var chunk=occurrences.get(part);
      for(int row=0;row<ROWS;row++)if(chunk[2*row]!=0 || chunk[2*row+1]!=0)use.accept(part*ROWS+row,new Digest(chunk[2*row],chunk[2*row+1]));
    }
  }
  private static final int ROWS=1_024;

  /** The keys with an explicit scope, to be looked up in the previous generation before settling. */
  void scoped(int size,Consumer<List<String>> use){
    var scoped=new Hashes();
    canonicals.each(false,(chunk,at,keyed,explicit)->{if(keyed && explicit)scoped.add(Canonicals.text(chunk,at+4));});
    scoped.each(size,use);
  }

  /** @param before the object of a key in the previous generation, null when there is none */
  void settle(Function<Digest,UUID> before){
    canonicals.each(true,(chunk,at,keyed,scoped)->{
      if(!keyed)throw new LotGraph.Unresolved("NO_MATCH");
      var key=Canonicals.digest(chunk,at+4);
      if((hasCodes || versioned || (chunk[at+10]&Canonicals.ISOLATE)!=0) && !keys.contains(key)){
        identity(Canonicals.digest(chunk,at),id(chunk,at+8),Kind.OPEN);
        return;
      }
      var target=target(key);
      targets.add(Digest.of(target));
      identity(Canonicals.digest(chunk,at),target,Kind.GROUP);
    });
    // The first binding owns the key, whatever the order of arrival: digest of the key -> binding, object.
    var owners=new Digests(6);
    canonicals.each(false,(chunk,at,keyed,scoped)->{
      if(!keyed)return;
      owners.update(Canonicals.digest(chunk,at+4),(table,to)->{
        boolean free=table[to]==0 && table[to+1]==0 && table[to+2]==0 && table[to+3]==0;
        if(!free && compare(chunk,at,table,to)>=0)return;
        System.arraycopy(chunk,at,table,to,4);
        System.arraycopy(chunk,at+8,table,to+4,2);
      });
    });
    canonicals.each(false,(chunk,at,keyed,scoped)->{
      if(!keyed || !scoped)return;
      var key=Canonicals.digest(chunk,at+4);
      owners.update(key,(table,to)->{
        if(compare(chunk,at,table,to)!=0)return;
        stable++;
        // Occurrence identifiers may change across snapshots. Only the explicit typed identity is stable.
        var previous=before.apply(key);
        if(previous==null || previous.equals(id(table,to+4)))return;
        put(table,to+4,previous);
        identity(Canonicals.digest(chunk,at),previous,Kind.OWN);
      });
    });
    canonicals.each(false,(chunk,at,keyed,scoped)->{
      if(keyed)owners.read(Canonicals.digest(chunk,at+4),(table,from)->{
        if(compare(chunk,at,table,from)==0)return;
        var owner=id(table,from+4);
        shared.add(Digest.of(owner));
        identity(Canonicals.digest(chunk,at),owner,Kind.ALIAS);
      });
    });
    owners.each((key,table,at)->known(key,id(table,at+4)));
  }
  /** Numbers in order the equal rows given with occurrence and not excluded with single. */
  void enumerate(){
    var equal=new Digests(1);
    for(long part:new TreeSet<>(occurrences.keySet())){
      var chunk=occurrences.remove(part);
      var ordered=new int[ROWS];
      boolean several=false;
      for(int row=0;row<ROWS;row++){
        var content=new Digest(chunk[2*row],chunk[2*row+1]);
        if(content.high()==0 && content.low()==0)continue;
        equal.count(content,1);
        ordered[row]=(int)equal.number(content);
        several|=ordered[row]>1;
      }
      if(several)numbers.put(part,ordered);
    }
  }
  // As the texts of the two hashes.
  private static int compare(long[] a,int at,long[] b,int from){
    for(int i=0;i<4;i++){
      int order=Long.compareUnsigned(a[at+i],b[from+i]);
      if(order!=0)return order;
    }
    return 0;
  }
  private void identity(Digest binding,UUID urban,Kind kind){
    identities.update(binding,(table,at)->{
      put(table,at,urban);
      table[at+2]=kind.ordinal();
    });
  }

  long stable(){return stable;}
  /** The explicit identities of this generation. */
  void stable(Stable use){
    canonicals.each(false,(chunk,at,keyed,scoped)->{
      String binding=Canonicals.text(chunk,at);
      if(keyed && scoped && kind(binding)==Kind.OWN)use.key(Canonicals.text(chunk,at+4),binding,urban(binding,id(chunk,at+8)));
    });
  }

  // --- Second pass ---

  boolean known(String key){return keys.contains(Digest.of(key));}
  UUID target(String key){return target(Digest.of(key));}
  private UUID target(Digest key){
    var urban=new UUID[1];
    if(!keys.read(key,(table,at)->urban[0]=id(table,at)))throw new LotGraph.Unresolved("NO_MATCH");
    if(urban[0].equals(SEVERAL))throw new LotGraph.Unresolved("MULTIPLE_MATCHES");
    return urban[0];
  }
  /** The object of another partition with this key, or null. */
  LotGraph.External external(String key){
    var found=new LotGraph.External[1];
    var many=new long[1];
    available.read(Digest.of(key),(table,at)->{
      synchronized(generations){found[0]=new LotGraph.External(id(table,at),generations.get((int)table[at+2]));}
      many[0]=table[at+3];
    });
    if(many[0]>1)throw new LotGraph.Unresolved("MULTIPLE_MATCHES");
    return found[0];
  }

  Kind kind(String binding){
    var kind=new Kind[]{Kind.OWN};
    identities.read(Digest.of(binding),(table,at)->kind[0]=KINDS[(int)table[at+2]]);
    return kind[0];
  }
  UUID urban(String binding,UUID delivered){
    var urban=new UUID[]{delivered};
    identities.read(Digest.of(binding),(table,at)->urban[0]=id(table,at));
    return urban[0];
  }
  int number(long ordinal){
    var chunk=numbers.get(ordinal/ROWS);
    return chunk==null?1:Math.max(1,chunk[(int)(ordinal%ROWS)]);
  }
  boolean shared(UUID urban){return shared.contains(Digest.of(urban));}

  /** Only for an interface: both identifiers of a row of a file derive from its occurrence, unique in the database. */
  boolean element(String binding,String lineage){
    return elements.add(Digest.of(binding)) && lineages.add(Digest.of(hash(lineage)));
  }
  boolean lineage(String lineage){return lineages.contains(Digest.of(hash(lineage)));}

  void object(){objects.incrementAndGet();}
  /** False for a link already present. Only a shared object can repeat one. */
  boolean edge(List<String> edge,boolean shared){
    if(shared && !repeatable.add(Digest.of(hash(edge))))return false;
    edges.incrementAndGet();
    return true;
  }

  void same(UUID urban,String content){
    var now=Digest.of(content);
    var before=new Digest[1];
    if(!contents.update(Digest.of(urban),(table,at)->{
      before[0]=new Digest(table[at],table[at+1]);
      if(table[at]==0 && table[at+1]==0){
        table[at]=now.high();
        table[at+1]=now.low();
      }
    }) && !before[0].equals(now))throw new LotGraph.Unresolved("MULTIPLE_MATCHES");
  }

  private void values(UUID urban,JsonNode classIri,JsonNode labels,JsonNode properties,long giver){
    value(List.of("class",urban.toString()),hash(classIri),giver);
    value(List.of("labels",urban.toString()),hash(labels),giver);
    properties.properties().forEach(e->value(List.of("property",urban.toString(),e.getKey()),hash(e.getValue()),giver));
  }
  private void value(List<String> place,String value,long giver){
    var now=Digest.of(value);
    values.update(Digest.of(hash(place)),(table,at)->{
      check(table[at+2]==0 || table[at]==now.high() && table[at+1]==now.low());
      table[at]=now.high();
      table[at+1]=now.low();
      table[at+2]|=giver;
    });
  }
  private static final long ROOT=1,REFERENCE=2;
  void content(UUID urban,JsonNode classIri,JsonNode labels,JsonNode properties){
    if(targets.contains(Digest.of(urban)))values(urban,classIri,labels,properties,ROOT);
  }
  void reference(UUID urban,JsonNode classIri,JsonNode labels,JsonNode properties){
    values(urban,classIri,labels,properties,REFERENCE);
  }

  void unique(String space,List<String> tuple){
    // Always check the full tuple. A partial sample needs no indexes of smaller combinations.
    tuples.computeIfAbsent(space,k->new Tuples(hasCodes?0:tuple.size())).add(tuple);
  }

  // --- The whole ---

  long objects(){return objects.get();}
  long edges(){return edges.get();}

  /** @param local the rows of the lot are identified by the declared key of the file */
  void conclude(boolean local){
    // What a reference says is said by its root too.
    values.each((property,table,at)->check((table[at+2]&ROOT)!=0));
    if(local)CsvLocalKey.require(tuples.keySet().stream().anyMatch(LotIndex::local),CsvLocalKey.USAGE);
    if(hasCodes)return;
    tuples.forEach((space,all)->{
      if(local(space))CsvLocalKey.require(all.minimal(),CsvLocalKey.NOT_MINIMAL);
      else check(all.minimal());
    });
  }
  static String local(JsonNode group){return "LOCAL "+str(group,"id");}
  private static boolean local(String space){return space.startsWith("LOCAL ");}

  /** A composite key is minimal when dropping any one component creates a duplicate. */
  private static final class Tuples {
    private final Digests whole=new Digests(0);
    private final Digests[] reduced;
    // Never back to false: the texts already seen without that component are no longer needed.
    private final boolean[] necessary;
    Tuples(int width){
      necessary=new boolean[width];
      if(width==1)necessary[0]=true;
      reduced=new Digests[width];
      for(int i=0;i<width;i++)reduced[i]=new Digests(0);
    }
    void add(List<String> tuple){
      if(!whole.add(Digest.of(hash(tuple))))throw new LotGraph.Unresolved("MULTIPLE_MATCHES");
      for(int i=0;i<necessary.length;i++){
        Digests seen;
        synchronized(this){seen=necessary[i]?null:reduced[i];}
        if(seen==null)continue;
        var rest=new ArrayList<>(tuple);
        rest.remove(i);
        if(seen.add(Digest.of(hash(rest))))continue;
        synchronized(this){
          necessary[i]=true;
          reduced[i]=null;
        }
      }
    }
    synchronized boolean minimal(){
      for(boolean n:necessary)if(!n)return false;
      return true;
    }
  }
}
