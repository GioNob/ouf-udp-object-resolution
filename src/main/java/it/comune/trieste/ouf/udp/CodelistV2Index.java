package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistV2.*;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.same;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.Normalizer;
import java.time.*;
import java.util.*;
import java.util.function.BiFunction;
import java.util.regex.Pattern;
import ouf.codelist.v3.Projection.*;
import ouf.codelist.v3.RowIndex;

/**
 * One immutable inverted index for all rules and all fields using this manifest.
 * It keeps what the rules and the names read, not the pages: equal parts of the concepts are one object.
 */
final class CodelistV2Index {
  private static final Pattern WHITE=Pattern.compile("\\p{IsWhite_Space}+");
  private static final Pattern DATE=Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
  final JsonNode manifest;
  /** The files this index was read from. */
  final Set<String> digests=new HashSet<>();
  private final Map<String,Concept> concepts=new LinkedHashMap<>();
  private final Map<Key,List<Hit>> keys=new HashMap<>();
  // Where a period begins or ends. Between two of them the search gives the same concepts.
  private final TreeSet<LocalDate> cuts=new TreeSet<>();
  private int empty,invalid,multiple;
  private record Key(String criterion,String text){}
  /** The term is the label or the identifier that was found, null for a notation. */
  record Hit(Concept concept,Object term){}
  /** A concept with no interval at all is timeless. One with an unusable interval has no period. */
  record Concept(Item item,boolean timeless,List<Identity> identities){
    String iri(){return item.iri();}
    boolean eligible(JsonNode target){
      return item.types().contains(target.get("rangeIri").textValue())
          && (!target.hasNonNull("branchIri") || item.branches().contains(target.get("branchIri").textValue()))
          && (!target.hasNonNull("level") || item.levels().contains(target.get("level").textValue()));
    }
    boolean invalid(boolean required){return item.period()==null && (required || !timeless);}
    boolean covers(LocalDate day){
      var p=item.period();
      return p==null || (p.from()==null || !day.isBefore(p.from())) && (p.until()==null || day.isBefore(p.until()));
    }
    Item at(boolean intervalRequired){
      if(item.period()!=null || intervalRequired || !timeless)return item;
      return new Item(item.iri(),item.types(),item.branches(),item.levels(),item.notations(),item.identifiers(),
          item.labels(),item.parents(),new RowIndex.Period(null,null));
    }
    /** What a person reads of the concept, as in the published page. */
    ObjectNode data(){
      var out=JSON.createObjectNode().put("iri",item.iri());
      item.notations().forEach(out.putArray("notations")::add);
      item.parents().forEach(out.putArray("parents")::add);
      var labels=out.putArray("labels");
      for(var l:item.labels())
        labels.addObject().put("kind",l.kind()).put("language",l.language()).put("value",l.value());
      return out;
    }
  }

  static boolean contains(JsonNode values,JsonNode item){
    for(var v:values)if(v.equals(item))return true;
    return false;
  }
  static String normalize(String criterion,String text){
    if(!"LABEL".equals(criterion))return text;
    String folded=WHITE.matcher(Normalizer.normalize(text,Normalizer.Form.NFC)).replaceAll(" ");
    var result=new StringBuilder();
    folded.codePoints().map(Character::toLowerCase).forEach(result::appendCodePoint);
    int end=result.length();
    if(end>0 && result.charAt(end-1)==' ')end--;
    return result.substring(end>0 && result.charAt(0)==' '?1:0,end);
  }
  static boolean date(String s){
    if(s==null || !DATE.matcher(s).matches())return false;
    try{LocalDate.parse(s);return true;}catch(DateTimeException bad){return false;}
  }
  static int interval(JsonNode v){
    String from=v.get("from").textValue(),until=v.get("until").textValue();
    if(from!=null && !date(from) || until!=null && !date(until))return -1;
    return from==null || until==null?1:until.compareTo(from);
  }
  static boolean covers(JsonNode interval,String date){
    return interval==null || ((!interval.hasNonNull("from") || date.compareTo(str(interval,"from"))>=0)
        && (!interval.hasNonNull("until") || date.compareTo(str(interval,"until"))<0));
  }
  static final class Integrity extends IllegalArgumentException {
    Integrity(String code){super(code);}
  }
  static void integrity(boolean valid,String code){
    if(!valid)throw new Integrity(code);
  }
  static void manifest(JsonNode m){
    schema("manifest",m);
    integrity(unsigned(m,"indexHash").equals(str(m,"indexHash")),"CODELIST_INDEX_HASH");
    long remaining=m.get("conceptCount").longValue();
    int n=0;
    for(var ref:m.get("pages")){
      check(ref.get("number").longValue()==n++ && ref.get("conceptCount").longValue()==Math.min(256,remaining));
      remaining-=ref.get("conceptCount").longValue();
    }
    check(remaining==0);
  }
  static void page(JsonNode pin,JsonNode page){
    schema("page",page);
    integrity(hash(page).equals(str(pin,"pageHash")),"CODELIST_PAGE_HASH");
    same(pin,page,"number");
    check(page.get("concepts").size()==pin.get("conceptCount").intValue());
  }

  /** Equal values become one object. Counts the bytes of what is kept. */
  private static final class Pool {
    private final Map<Object,Object> known=new HashMap<>();
    long bytes;
    @SuppressWarnings("unchecked")
    <T> T one(T value,long weight){
      var prior=known.putIfAbsent(value,value);
      if(prior!=null)return (T)prior;
      bytes+=weight;
      return value;
    }
    String text(JsonNode value){
      String s=value.textValue();
      return s==null?null:one(s,HeapWeight.text(s));
    }
    List<String> texts(JsonNode values){
      var all=new ArrayList<String>();
      for(var value:values)all.add(text(value));
      return list(List.copyOf(all));
    }
    <T> List<T> list(List<T> values){return one(values,HeapWeight.list(values.size()));}
  }

  /** Gets each page by its number and digest, one at a time, and asks for the room before keeping more. */
  CodelistV2Index(JsonNode manifest,BiFunction<Integer,String,JsonNode> pages,CodelistMemory.Charge charge){
    manifest(manifest);
    this.manifest=manifest.deepCopy();
    boolean third=third(manifest);
    var pool=new Pool();
    digests.add(str(manifest,"indexHash"));
    for(var pin:manifest.get("pages"))digests.add(str(pin,"pageHash"));
    pool.bytes=HeapWeight.tree(manifest)+digests.size()*(48+HeapWeight.text(str(manifest,"indexHash")));
    // The canonical form puts the concepts first. Feed them a page at a time, never a second copy of the list.
    var digest=sha256();
    digest.update("{\"concepts\":[".getBytes(StandardCharsets.UTF_8));
    long expected=0,total=manifest.get("conceptCount").longValue();
    String prior="";
    int number=0;
    for(var pin:manifest.get("pages")){
      var page=pages.apply(number,str(pin,"pageHash"));
      require(page!=null,"CODELIST_INCOMPLETE");
      check(third(page)==third);
      page(pin,page);
      same(manifest,page,"indexRef","revisionId","generation");
      for(var c:page.get("concepts")){
        String iri=str(c,"iri");
        check(iri.compareTo(prior)>0);
        var text=new StringBuilder(concepts.isEmpty()?"":",");
        ApiObservation.appendCanonical(c,text);
        digest.update(text.toString().getBytes(StandardCharsets.UTF_8));
        prior=iri;
        add(c,third,pool);
      }
      number++;
      if(pool.bytes>expected)charge.expect(expected=pool.bytes/Math.max(1,concepts.size())*total/20*21);
      charge.upTo(pool.bytes);
    }
    var tail=JSON.createObjectNode();
    for(var k:List.of("schemeIri","edition","revisionId"))tail.set(k,manifest.get(k));
    var text=new StringBuilder();
    ApiObservation.appendCanonical(tail,text);
    digest.update(("],"+text.substring(1)).getBytes(StandardCharsets.UTF_8));
    var anomalies=manifest.get("anomalies");
    check(empty==anomalies.get("emptyIntervals").longValue() && invalid==anomalies.get("invalidIntervals").longValue()
        && multiple==anomalies.get("multiplePositive").longValue());
    require(("sha256:"+HexFormat.of().formatHex(digest.digest())).equals(str(manifest,"snapshotHash")),"CODELIST_SNAPSHOT_HASH");
    keys.replaceAll((key,hits)->List.copyOf(hits));
  }
  private static MessageDigest sha256(){
    try{return MessageDigest.getInstance("SHA-256");}
    catch(NoSuchAlgorithmException impossible){throw new IllegalStateException(impossible);}
  }

  private RowIndex.Period period(JsonNode intervals){
    RowIndex.Period single=null;
    int positive=0;
    boolean bad=false;
    for(var v:intervals){
      int result=interval(v);
      if(result==0)empty++;
      else if(result<0){invalid++;bad=true;}
      else{positive++;single=new RowIndex.Period(day(v.get("from")),day(v.get("until")));}
    }
    if(positive>1)multiple++;
    return positive==1 && !bad?single:null;
  }
  private static LocalDate day(JsonNode value){return value.isNull()?null:LocalDate.parse(value.textValue());}

  // Entries of the maps, with their part of the table.
  private static final long KEY=24+32+12,ENTRY=40+12;
  private void add(JsonNode c,boolean third,Pool pool){
    var labels=new ArrayList<Label>();
    for(var l:c.get("labels"))labels.add(new Label(pool.text(l.get("kind")),pool.text(l.get("language")),pool.text(l.get("value"))));
    var ids=new ArrayList<Identifier>();
    for(var id:c.get("identifiers")){
      var type=id.get("identifierType");
      ids.add(new Identifier(pool.one(new IdentifierType(pool.text(type.path("predicate")),pool.text(type.path("value")),
          pool.text(type.path("language")),pool.text(type.path("datatype"))),32),pool.text(id.get("value"))));
    }
    var links=new ArrayList<Identity>();
    for(var l:c.get("identities"))
      links.add(new Identity(pool.text(l.get("predicate")),pool.text(l.get("source")),pool.text(l.get("iri"))));
    var period=period(c.get("intervals"));
    var item=new Item(pool.text(c.get("iri")),pool.texts(c.get("types")),pool.texts(c.get("branches")),
        pool.texts(c.get("levels")),pool.texts(c.get("notations")),List.copyOf(ids),List.copyOf(labels),
        pool.texts(c.path("parents")),period==null?null:pool.one(period,24+2*24));
    var concept=new Concept(item,c.get("intervals").isEmpty(),List.copyOf(links));
    concepts.put(item.iri(),concept);
    pool.bytes+=ENTRY+24+48+24L*(ids.size()+labels.size()+links.size())
        +HeapWeight.list(ids.size())+HeapWeight.list(labels.size())+HeapWeight.list(links.size());
    if(period!=null)for(var cut:Arrays.asList(period.from(),period.until()))if(cut!=null && cuts.add(cut))pool.bytes+=40;
    if(third)return;
    for(var notation:item.notations())put("NOTATION",notation,new Hit(concept,null),pool);
    for(var id:ids)put("IDENTIFIER",id.value(),new Hit(concept,id),pool);
    for(var label:labels)put("LABEL",label.value(),new Hit(concept,label),pool);
  }
  private void put(String criterion,String value,Hit hit,Pool pool){
    String text=normalize(criterion,value);
    keys.computeIfAbsent(new Key(criterion,pool.one(text,HeapWeight.text(text))),k->{
      pool.bytes+=KEY+HeapWeight.list(1);
      return new ArrayList<>(1);
    }).add(hit);
    pool.bytes+=24+8;
  }

  /** The day the interval of this date begins with, null before every other. */
  LocalDate interval(LocalDate day){return cuts.floor(day);}
  List<Hit> hits(String criterion,String normalized){
    return keys.getOrDefault(new Key(criterion,normalized),List.of());
  }
  Collection<Concept> concepts(){return concepts.values();}
  Concept concept(String iri){return concepts.get(iri);}
  Map<String,String> preferred(String iri){
    var concept=concepts.get(iri);
    if(concept==null)return null;
    Label best=null;
    int score=0;
    for(var label:concept.item.labels()){
      String language=label.language()==null?"":label.language();
      int rank=language.equals("it")?2:language.startsWith("it-")?1:0;
      if(rank==0)continue;
      if("PREF".equals(label.kind()))rank+=2;
      if(rank>score){best=label;score=rank;}
    }
    return best==null?null:Map.of("language",best.language(),"text",best.value());
  }
}
