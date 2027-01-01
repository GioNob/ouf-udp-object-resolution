package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** The rule alone, the example shared with the other modules, and the guard on the readings to come. */
class VisibilityTest {
  static final String KEY="urn:key",NAME="urn:name",SUMMARY="urn:summary",PLACE="urn:place",DAY="urn:day",HAS="urn:has";

  /** A file with a key, a name, a summary made from the name, and another object with a place and a day. */
  static ObjectNode mapping(){return mapping(KEY,NAME,SUMMARY,PLACE,DAY,HAS);}
  static ObjectNode mapping(String key,String name,String summary,String place,String day,String link){
    var mapping=JSON.createObjectNode().put(CsvColumnAccess.CHOICE,true);
    mapping.putObject("source").put("mode","CSV");
    var leaves=mapping.putArray("include");
    leaf(mapping,"key","record",key);
    leaf(mapping,"name","record",name);
    leaf(mapping,"summary","record",summary).putArray("dependsOn").add("name");
    leaf(mapping,"place","where",place);
    leaf(mapping,"day","where",day);
    leaves.forEach(leaf->CsvColumnAccess.label((ObjectNode)leaf,true));
    mapping.putArray("groups").addObject().put("id","all").put("action","INCLUDE").putArray("key").add("key");
    mapping.putArray("nodes").addObject().put("id","where").put("parent","record").putArray("path").addObject()
        .put("propertyIri",link).put("direction","FORWARD").putArray("key").add("key");
    mapping.putArray("projections").addObject().put("typeCode","ROW").put("node","record");
    mapping.withArray("projections").addObject().put("typeCode","WHERE").put("node","where");
    return mapping;
  }
  private static ObjectNode leaf(ObjectNode mapping,String field,String node,String iri){
    var leaf=mapping.withArray("include").addObject().put("field",field).put("policyRef","urn:ouf:csv:access:v1").put("reader","IDENTITY");
    leaf.putObject("target").put("node",node).put("propertyIri",iri).put("role","PROPERTY");
    leaf.putArray("dependsOn");
    return leaf;
  }
  static Visibility.Open open(Collection<String> columns,Collection<String> links){
    return new Visibility.Open(new TreeSet<>(columns),new TreeSet<>(links));
  }

  private static Set<Integer> bits(int mask){
    var out=new HashSet<Integer>();
    for(int n=0;n<31;n++)if((mask>>n&1)==1)out.add(n);
    return out;
  }
  private static Visibility.Open some(List<String> columns,int mask,boolean link){
    return open(bits(mask).stream().map(columns::get).toList(),link?List.of(HAS):List.of());
  }
  private static ObjectNode labelled(ObjectNode mapping,Set<String> columns){
    var out=mapping.deepCopy();
    for(var leaf:out.get("include"))CsvColumnAccess.label((ObjectNode)leaf,columns.contains(leaf.at("/target/propertyIri").textValue()));
    return out;
  }

  /** Whatever is in force, asked for and named: nothing opens by itself, and a link follows the columns left open. */
  @Test void nothingOpensUnlessNamedAndLinksFollowTheColumnsLeftOpen(){
    var columns=List.of(KEY,NAME,SUMMARY,PLACE);
    var mapping=mapping();
    // The fourth and the fifth column have the same meaning in two objects: closed together.
    ((ObjectNode)mapping.at("/include/4/target")).put("propertyIri",KEY);
    int tried=0,earlier=0;
    var states=new ArrayList<Visibility.Open>();
    for(int mask=0;mask<16;mask++){
      var set=some(columns,mask,false).columns();
      if(set.contains(SUMMARY) && !set.contains(NAME))continue;
      states.add(open(set,List.of()));
      if(!Visibility.approved(labelled(mapping,set)).links().isEmpty())states.add(open(set,List.of(HAS)));
    }
    assertThat(states).hasSizeGreaterThan(12);
    for(var now:states)for(int asked=0;asked<32;asked++)for(int named=0;named<32;named++){
      if((named&~asked)!=0)continue;
      var wanted=some(columns,asked&15,asked>15);
      var approved=some(columns,named&15,named>15);
      var next=Visibility.next(mapping,now,wanted,approved);
      tried++;
      String as=now+" "+wanted+" "+approved;
      assertThat(wanted.columns()).as(as).containsAll(next.columns());
      assertThat(wanted.links()).as(as).containsAll(next.links());
      for(String iri:next.columns())assertThat(now.columns().contains(iri) || approved.columns().contains(iri)).as(as).isTrue();
      for(String iri:next.links())assertThat(now.links().contains(iri) || approved.links().contains(iri)).as(as).isTrue();
      // The rule itself accepts these columns, and opens at least these links.
      var own=Visibility.approved(labelled(mapping,next.columns()));
      assertThat(own.columns()).as(as).isEqualTo(next.columns());
      assertThat(own.links()).as(as).containsAll(next.links());
      if(!own.links().containsAll(judgedOnTheColumnsAskedFor(mapping,now,wanted,approved).links()))earlier++;
    }
    assertThat(tried).isGreaterThan(3_000);
    // The order this class must never go back to: it leaves links open next to columns that have been closed.
    assertThat(earlier).isPositive();
  }
  private static Visibility.Open judgedOnTheColumnsAskedFor(ObjectNode mapping,Visibility.Open now,Visibility.Open asked,Visibility.Open named){
    var everything=Visibility.next(mapping,asked,asked,asked);
    everything.links().removeIf(iri->!now.links().contains(iri) && !named.links().contains(iri));
    return everything;
  }

  @Test void aLinkThatWouldOpenWithItsColumnsWaitsForItsName(){
    var closed=open(List.of(KEY,NAME,SUMMARY,PLACE),List.of());
    var asked=open(List.of(KEY,NAME,SUMMARY,PLACE,DAY),List.of(HAS));
    assertThat(Visibility.next(mapping(),closed,asked,open(List.of(DAY),List.of()))).isEqualTo(open(asked.columns(),List.of()));
    assertThat(Visibility.next(mapping(),closed,asked,open(List.of(DAY),List.of(HAS)))).isEqualTo(asked);
  }

  @Test void whatComesFromAClosedColumnClosesWithIt(){
    var all=Visibility.approved(mapping());
    assertThat(all).isEqualTo(open(List.of(KEY,NAME,SUMMARY,PLACE,DAY),List.of(HAS)));
    var asked=open(List.of(KEY,SUMMARY,PLACE,DAY),List.of(HAS));
    assertThat(Visibility.next(mapping(),all,asked,Visibility.Open.NOTHING)).isEqualTo(open(List.of(KEY,PLACE,DAY),List.of(HAS)));
  }

  static JsonNode example() throws Exception {
    try(var in=VisibilityTest.class.getResourceAsStream("/visibility/visibility.json")){return decode(in.readAllBytes());}
  }
  @Test void theSharedExampleHasTheFingerprintsOfThisModule() throws Exception {
    assertThat(hash(example())).isEqualTo("sha256:8dab22411314e924ef3422b085ee0c389a59b624fcb8c688e6c6c087d240325a");
    for(var one:example().get("cases")){
      assertThat(hash(one.get("body"))).isEqualTo(str(one,"bodyHash"));
      var state=one.at("/ack/state");
      var columns=new TreeSet<String>();
      var links=new TreeSet<String>();
      state.at("/open/columns").forEach(iri->columns.add(iri.textValue()));
      state.at("/open/links").forEach(iri->links.add(iri.textValue()));
      assertThat(new Visibility.Open(columns,links).hash(state.get("withdrawn").booleanValue())).as(str(one,"name")).isEqualTo(str(state,"stateHash"));
    }
  }

  // --- The readings to come ---

  /**
   * How many times each class touches the labels stored with a version, or computes them from the mapping. Those that
   * write or check a delivery do it before the publication. The others are the only readings: LotServing asks for the type
   * and the place of an object and takes the history from its view, LotOverview takes the access from lot_visible_object,
   * ConceptLabels goes through original_label, Visibility starts from the approved labels. LotLifecycle filters the
   * copied body with retained_body before publication. Its other statement compares which delivery two copies come from.
   * CsvApplication carries the kept objects into the next version before its publication. OpenDataRows takes from a body
   * only the delivery that an object comes from, to find its row: values and labels still come from the views.
   * A number that grows is a new reading: it must start from lot_visible_object or codelist_visible_object.
   */
  private static final Map<String,Integer> STORED=new TreeMap<>(Map.ofEntries(
      // retain checks only handoffId and conceptStatus before publication. No labels are copied.
      Map.entry("CodelistPendingRepository.java",1),
      Map.entry("ConceptLabels.java",1),
      Map.entry("CsvApplication.java",1),
      Map.entry("CsvLocalKey.java",1),
      Map.entry("LotBuild.java",3),
      Map.entry("LotClasses.java",2),
      Map.entry("LotCompatibility.java",1),
      Map.entry("LotContract.java",1),
      Map.entry("LotElements.java",1),
      Map.entry("LotGroupIntake.java",1),
      Map.entry("LotLifecycle.java",2),
      Map.entry("LotOverview.java",3),
      Map.entry("LotPromotion.java",1),
      // One of them takes the body from the view and only the state hash from the generation.
      Map.entry("LotServing.java",4),
      Map.entry("OpenDataRows.java",1),
      Map.entry("Visibility.java",2)));

  /** A new reading that takes labels or bodies from the tables instead of the views would ignore every closure. */
  @Test void noReadingTakesTheLabelsWithoutTheStateInForce() throws Exception {
    var text=Pattern.compile("\"\"\".*?\"\"\"|\"(?:[^\"\\\\\n]|\\\\.)*\"",Pattern.DOTALL);
    var rule=Pattern.compile("\\b(CsvColumnAccess\\.classification|Visibility\\.approved)\\(");
    var found=new TreeMap<String,Integer>();
    try(var files=Files.walk(Path.of("src/main/java"))){
      for(var file:files.filter(f->f.toString().endsWith(".java")).toList()){
        String source=Files.readString(file,StandardCharsets.UTF_8);
        int times=(int)rule.matcher(source).results().count();
        for(var m=text.matcher(source);m.find();)if(storedLabels(m.group()))times++;
        if(times>0)found.put(file.getFileName().toString(),times);
      }
    }
    assertThat(found).isEqualTo(STORED);
    assertThat(storedLabels("select body->'columnAccess' from ouf_udp.lot_object")).isTrue();
    assertThat(storedLabels("select b.shared from ouf_udp.lot_build b")).isTrue();
    assertThat(storedLabels("select leaf->>'dataAccessLabel' from ouf_udp.lot_profile p")).isTrue();
    assertThat(storedLabels("select body from ouf_udp.lot_visible_object")).isFalse();
  }
  @Test void privateReferenceInputsCannotBecomeAServingView() throws Exception {
    var root=Path.of("src/main/java");
    var readers=new TreeSet<String>();
    try(var files=Files.walk(root)){
      for(var file:files.filter(f->f.toString().endsWith(".java")).toList()){
        if(Files.readString(file).contains("ouf_udp.lot_reference_input"))readers.add(file.getFileName().toString());
      }
    }
    assertThat(readers).containsExactly("LotReferenceFeed.java","LotReferenceIndex.java","LotReferencePreparation.java");
    var migration=Files.readString(Path.of("src/main/resources/db/lot/V89__reference_publication.sql"));
    var input=migration.substring(migration.indexOf("create view ouf_udp.lot_reference_input"),migration.indexOf("from ouf_udp.lot_object;"));
    assertThat(input).contains("body->'properties'","body->'referenceOriginals'","body->'handoffId'")
        .doesNotContain("columnAccess","labels","body as");
    var serving=Files.readString(Path.of("src/main/resources/db/lot/V90__reference_visibility.sql"));
    var posting=serving.substring(serving.indexOf("create or replace view ouf_udp.lot_reference_posting"));
    assertThat(posting).contains("join ouf_udp.lot_visible_object")
        .doesNotContain("ouf_udp.lot_object","ouf_udp.lot_reference_input");
  }

  static boolean storedLabels(String sql){
    if(!sql.contains("ouf_udp."))return false;
    boolean tables=Pattern.compile("ouf_udp\\.(lot_object|lot_build|lot_class|lot_generation)\\b").matcher(sql).find();
    return tables && Pattern.compile("\\b(body|shared|columnAccess)\\b").matcher(sql).find() || sql.contains("dataAccessLabel'");
  }
}
