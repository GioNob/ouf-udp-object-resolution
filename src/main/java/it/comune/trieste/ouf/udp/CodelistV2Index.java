package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistV2.*;
import static it.comune.trieste.ouf.udp.CodelistValueVerifier.same;
import com.fasterxml.jackson.databind.JsonNode;
import java.text.Normalizer;
import java.time.*;
import java.util.*;
import java.util.regex.Pattern;

/** One immutable inverted index for all rules and all fields using this manifest. */
final class CodelistV2Index {
  private static final Pattern WHITE=Pattern.compile("\\p{IsWhite_Space}+");
  private static final Pattern DATE=Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
  final JsonNode manifest;
  private final Map<String,Concept> concepts=new HashMap<>();
  private final Map<Key,List<Hit>> keys=new HashMap<>();
  private record Key(String criterion,String text){}
  record Hit(Concept concept,JsonNode term){}
  record Concept(JsonNode data,JsonNode interval){
    String iri(){return data.get("iri").textValue();}
    boolean eligible(JsonNode target){
      return contains(data.get("types"),target.get("rangeIri"))
          && (!target.hasNonNull("branchIri") || contains(data.get("branches"),target.get("branchIri")))
          && (!target.hasNonNull("level") || contains(data.get("levels"),target.get("level")));
    }
    boolean invalid(boolean required){return interval==null && (required || !data.get("intervals").isEmpty());}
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

  CodelistV2Index(JsonNode manifest,JsonNode pages){
    manifest(manifest);
    this.manifest=manifest.deepCopy();
    require(pages.isArray() && pages.size()==manifest.get("pages").size(),"CODELIST_INCOMPLETE");
    var snapshot=JSON.createObjectNode();
    for(var k:List.of("schemeIri","edition","revisionId"))snapshot.set(k,manifest.get(k));
    var all=snapshot.putArray("concepts");
    String prior="";
    int number=0,empty=0,invalid=0,multiple=0;
    for(var page:pages){
      check(third(page)==third(manifest));
      page(manifest.get("pages").get(number++),page);
      same(manifest,page,"indexRef","revisionId","generation");
      for(var entry:page.get("concepts")){
        var c=entry.deepCopy();
        String iri=str(c,"iri");
        check(iri.compareTo(prior)>0);
        prior=iri;
        all.add(c);
        int positive=0;
        boolean bad=false;
        JsonNode period=null;
        for(var v:c.get("intervals")){
          int result=interval(v);
          if(result==0)empty++;
          else if(result<0){invalid++;bad=true;}
          else{positive++;period=v;}
        }
        if(positive>1)multiple++;
        var concept=new Concept(c,positive==1 && !bad?period:null);
        concepts.put(iri,concept);
        if(third(manifest))continue;
        add(concept,"NOTATION","notations");
        add(concept,"IDENTIFIER","identifiers");
        add(concept,"LABEL","labels");
      }
    }
    var anomalies=manifest.get("anomalies");
    check(empty==anomalies.get("emptyIntervals").longValue() && invalid==anomalies.get("invalidIntervals").longValue()
        && multiple==anomalies.get("multiplePositive").longValue());
    require(hash(snapshot).equals(str(manifest,"snapshotHash")),"CODELIST_SNAPSHOT_HASH");
  }
  private void add(Concept c,String criterion,String name){
    for(var term:c.data.get(name)){
      String value=term.isTextual()?term.textValue():term.get("value").textValue();
      keys.computeIfAbsent(new Key(criterion,normalize(criterion,value)),k->new ArrayList<>(1)).add(new Hit(c,term));
    }
  }
  List<Hit> hits(String criterion,String normalized){
    return keys.getOrDefault(new Key(criterion,normalized),List.of());
  }
  Collection<Concept> concepts(){return concepts.values();}
  Concept concept(String iri){return concepts.get(iri);}
  Map<String,String> preferred(String iri){
    var concept=concepts.get(iri);
    if(concept==null)return null;
    JsonNode best=null;
    int score=0;
    for(var label:concept.data.get("labels")){
      String language=label.path("language").asText("");
      int rank=language.equals("it")?2:language.startsWith("it-")?1:0;
      if(rank==0)continue;
      if("PREF".equals(str(label,"kind")))rank+=2;
      if(rank>score){best=label;score=rank;}
    }
    return best==null?null:Map.of("language",str(best,"language"),"text",best.get("value").textValue());
  }
}
