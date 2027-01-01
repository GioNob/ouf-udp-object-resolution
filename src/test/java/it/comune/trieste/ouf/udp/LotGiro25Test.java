package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.nio.file.*;
import java.util.*;
import java.util.regex.Pattern;
import org.junit.jupiter.api.*;

/** Synthetic giro 25. Only the producer of contributions is simulated. */
class LotGiro25Test {
  private static final Path INPUT=Path.of("src/test/resources/giro25");
  private static final Path OUTPUT=Path.of("target/lot-exchange");
  private static JsonNode load(String version,String name) throws Exception {
    return decode(Files.readAllBytes(INPUT.resolve(version).resolve(name)));
  }

  static JsonNode exchange(String name) throws Exception {
    var pins=Map.of(
        "withdrawals","sha256:2d1b3d08e8be7723e24301f7aedde01ac3909989ce89cac43eef3be0cad9c38b",
        "lot-control","sha256:edae37df0bc824bedebcb1478cc7983f3d3c16e5093015903e6abeee8178e9e1",
        "row-model-exchange","sha256:48460bbf05efaa2f89b14a0f5e748b798601f51b0a5288d2c09c9e5dc99ffc65",
        "ths-api","sha256:7fd05c34cdbbe375b432066819929259581ceee7ad6c3368e6691ddde58acbe6");
    var dir=Path.of(System.getenv().getOrDefault("OUF_LOT_VECTORS","src/test/resources/exchange"));
    var doc=decode(Files.readAllBytes(dir.resolve(name+".json")));
    assertThat(hash(doc)).isEqualTo(pins.get(name));
    return doc;
  }

  static JsonNode verifiedExample(String file) throws Exception {
    var pins=load("v2","impronte.json");
    assertThat(hash(pins)).isEqualTo("sha256:13c3b274aab5f3727469dbe9578f198acd016015dd087cef9f27566b1bd30f04");
    var example=load("v2",file);
    assertThat(hash(example)).isEqualTo(str(pins,file));
    return example;
  }

  @BeforeAll static void originalsFirst() throws Exception {
    var pins=load("v2","impronte.json");
    assertThat(hash(pins)).isEqualTo("sha256:13c3b274aab5f3727469dbe9578f198acd016015dd087cef9f27566b1bd30f04");
    assertThat(pins.size()).isEqualTo(51);
    for(var i=pins.fields();i.hasNext();){
      var entry=i.next();
      assertThat(hash(load("v2",entry.getKey()))).as(entry.getKey()).isEqualTo(entry.getValue().asText());
    }
    Files.createDirectories(OUTPUT);
  }

  @Test void contractProjectionAndCrossOwnerExchange() throws Exception {
    for(String name:List.of("attesa","liste","decimali","esclusione")){
      var model=load("v2","casi-riferimento/"+name+".json").get("model");
      var bundle=load("v2","esempi/bundle-"+name+".json");
      LotCompatibility.projection(bundle,model);
    }
    for(String file:List.of("no-etichetta.json","no-proiezione.json")){
      var reasons=load("v2","esempi/motivi.json").get(file);
      assertThat(str(reasons,"error")).isEqualTo("MODEL_PROJECTION");
      var model=load("v2","casi-riferimento/"+str(reasons,"base").substring(7)+".json").get("model");
      var invalid=load("v2","esempi/"+file);
      assertThatThrownBy(()->LotCompatibility.projection(invalid,model)).isInstanceOf(IllegalArgumentException.class);
    }
    var vector=exchange("lot-control");
    var cases=new ArrayList<JsonNode>();
    cases.add(vector.get("apiChild"));
    vector.get("csvRows").forEach(cases::add);
    for(var item:cases){
      var pos=LotOccurrence.parse(item);
      var b=JSON.createObjectNode();
      b.putObject("source").set("unitProfileRef",item.get("unitProfileRef"));
      String row=pos.row(item.get("lot"),b);
      assertThat(row).isEqualTo(str(item,"rowRef"));
      assertThat(pos.key(row)).startsWith("sha256:").isEqualTo(str(item,"sourceObjectId"));
    }
    exchange("row-model-exchange");
    for(var stream:List.of("withdrawals","decisions"))for(var event:exchange("withdrawals").get(stream))assertThat(hash(event.get("body"))).isEqualTo(str(event,"bodyHash"));
  }

  @Test void graphAfterTurtleReadback() throws Exception {
    var matrix=JSON.createArrayNode();
    int comparisons=0;
    for(String version:List.of("v1","v2")){
      List<Path> cases;
      try(var stream=Files.list(INPUT.resolve(version).resolve("casi-riferimento"))){
        cases=stream.sorted().toList();
      }
      assertThat(cases).hasSize(version.equals("v1")?8:10);
      for(Path path:cases){
        String name=path.getFileName().toString().replace(".json","");
        var fixture=decode(Files.readAllBytes(path));
        var entry=matrix.addObject().put("case",version+"/"+name);
        var expected=fixture.at("/expected/triples");
        entry.set("expected",expected);
        if(expected.isEmpty()){
          entry.put("owner",name.equals("csv-errore")?"31/32/34":"31/32").put("reason","NO_EXPORTED_GRAPH");
          continue;
        }
        var actual=render(version,fixture);
        Path turtle=OUTPUT.resolve(version+"-"+name+".ttl");
        Files.writeString(turtle,actual);
        var triples=new ArrayList<List<String>>();
        for(var line:Files.readAllLines(turtle)){
          var m=TRIPLE.matcher(line);
          assertThat(m.matches()).as(line).isTrue();
          triples.add(List.of(m.group(1),m.group(2),m.group(3)));
        }
        triples.sort(Comparator.comparing((List<String> t)->t.get(0)).thenComparing(t->t.get(1)).thenComparing(t->t.get(2)));
        JsonNode observed=JSON.valueToTree(triples);
        entry.set("observed",observed);
        entry.put("difference",!expected.equals(observed));
        comparisons++;
      }
    }
    Files.writeString(OUTPUT.resolve("matrix.json"),matrix.toPrettyString());
    assertThat(comparisons).isEqualTo(6);
    for(var row:matrix)if(row.has("observed"))
      assertThat(row.get("observed")).as(str(row,"case")).isEqualTo(row.get("expected"));
  }

  // N-Triples subset of Turtle, restricted to the terms in the frozen corpus.
  private static final Pattern TRIPLE=Pattern.compile(
      "(<[^<>\\s]+>) (<[^<>\\s]+>) (<[^<>\\s]+>|\"[^\"\\\\]*\"(?:@it|\\^\\^<[^<>\\s]+>)?) \\.");
  private static void triple(StringBuilder t,String subject,String predicate,String term){
    t.append('<').append(subject).append("> <").append(predicate).append("> ").append(term).append(" .\n");
  }
  private static String render(String version,JsonNode fixture){
    var plan=fixture.at("/model/plan");
    ObjectNode b=plan.deepCopy();
    b.set("source",fixture.at("/model/source"));
    var include=b.putArray("include");
    for(var leaf:plan.get("leaves"))if(str(leaf,"action").equals("INCLUDE"))include.add(leaf);
    b.putArray("obligations");
    b.putArray("projections").addObject().put("node","record").put("step",0)
        .put("resolutionStrategy","SOURCE").put("typeCode","MOD").set("classIri",plan.at("/roots/record"));
    b.put("changeRepresentationProfile","FULL_SNAPSHOT");
    var event=JSON.createObjectNode().put("status","COMPLETE");
    event.putObject("lot").put("lotId",hash(fixture.get("input")));
    event.putArray("reviews");
    event.putArray("measures");
    var contributions=new ArrayList<LotGraph.Contribution>();
    var names=new HashMap<String,String>();
    var lines=fixture.at("/input/csv").asText().lines().toList();
    var header=Arrays.asList(lines.getFirst().split(";",-1));
    String identity=null;
    for(var leaf:include)if(leaf.has("nativeList") && leaf.at("/nativeList/kind").asText().equals("LIST"))
      assertThat(leaf.at("/nativeList/scope").asText()).isEqualTo("serie");
    for(int i=1;i<lines.size();i++){
      String[] cells=lines.get(i).split(";",-1);
      var raw=JSON.createObjectNode();
      var values=JSON.createObjectNode();
      for(var leaf:include){
        String field=str(leaf,"field"),iri=str(leaf.get("target"),"propertyIri");
        String text=cells[header.indexOf(field)];
        raw.put(field,text);
        if(leaf.has("transformations"))text=text.strip().replaceAll(" +"," ").toUpperCase(Locale.ROOT);
        if("DECIMAL_DOT_V1".equals(str(leaf,"reader")))
          values.putObject(iri).put("decimal",new BigDecimal(text).stripTrailingZeros().toPlainString());
        else values.put(iri,text);
        if("IDENTITY".equals(leaf.at("/target/role").asText()))identity=iri;
      }
      UUID urban=UUID.randomUUID();
      var p=JSON.createObjectNode().put("operation","UPSERT").put("handoffId",UUID.randomUUID().toString())
          .put("lineageId",UUID.randomUUID().toString());
      p.putObject("lotOccurrence").put("ordinal",i-1).put("step",0).put("node","record")
          .put("group",str(plan.at("/groups/0"),"id")).putArray("indices");
      var pos=LotOccurrence.parse(p);
      p.putObject("sourceIdentity").put("typeCode","MOD").put("sourceObjectId",pos.key(pos.row(event.get("lot"),b)));
      p.putArray("dataAccessLabels").addObject().put("labelId","OPEN");
      p.set("canonicalPayload",values);
      LotOccurrence.verify(b,event.get("lot"),p,raw,null);
      contributions.add(new LotGraph.Contribution(urban,p,raw));
    }
    int count=contributions.size();
    event.put("rows",count).put("represented",count).put("handoffCount",count);
    var graph=LotParts.build(contributions,Map.of(),b,event);
    assertThat(graph.get("objects").size()).isEqualTo(count);
    assertThat(graph.get("edges").size()).isZero();
    String rdf=version.equals("v1")?"http://www.w3.org/1999/02/22-rdf-syntax-ns#":"urn:ns:rdf:";
    String xsd=version.equals("v1")?"http://www.w3.org/2001/XMLSchema#":"urn:ns:xsd:";
    String base="urn:lot:tabella:";
    var turtle=new StringBuilder();
    for(var it=graph.get("nativeLists").fields();it.hasNext();){
      var e=it.next();
      var item=e.getValue();
      if(item.has("identifier"))names.put(e.getKey(),base+"liste-condivise:"+item.at("/namespace/1").asText()+":"+str(item,"identifier"));
    }
    for(var it=graph.get("nativeLists").fields();it.hasNext();){
      var e=it.next();
      var item=e.getValue();
      if(item.has("scheme")){
        String scheme=names.get(str(item,"scheme"));
        String concept=scheme+":voce:"+str(item,"notation");
        names.put(e.getKey(),concept);
        triple(turtle,concept,"urn:ns:skos:inScheme","<"+scheme+">");
        triple(turtle,concept,"urn:ns:skos:notation",item.get("notation").toString());
        triple(turtle,concept,"urn:ns:skos:prefLabel",item.at("/prefLabel/it")+"@it");
      }else triple(turtle,names.get(e.getKey()),"urn:ns:dcterms:identifier",item.get("identifier").toString());
      triple(turtle,names.get(e.getKey()),rdf+"type","<urn:ns:"+str(item,"class")+">");
    }
    for(var it=graph.get("objects").fields();it.hasNext();){
      var e=it.next();
      var item=e.getValue();
      String subject=base+str(item.get("properties"),identity);
      names.put(e.getKey(),subject);
      triple(turtle,subject,rdf+"type","<"+str(item,"classIri")+">");
      item.get("properties").fields().forEachRemaining(prop->{
        var v=prop.getValue();
        String iri=prop.getKey();
        var lexeme=item.get("decimalLexemes").get(iri);
        String term=v.has("localConcept")?"<"+names.get(str(v,"localConcept"))+">":
            lexeme!=null?lexeme+"^^<"+xsd+"decimal>":v+"^^<"+xsd+"string>";
        triple(turtle,subject,iri,term);
      });
    }
    assertThat(new HashSet<>(names.values())).hasSize(names.size());
    return turtle.toString();
  }
}
