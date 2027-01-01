package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.CanonicalValueType.XSD;
import static it.comune.trieste.ouf.udp.OpenDataFilesTest.*;
import static it.comune.trieste.ouf.udp.LotContract.JSON;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.apache.jena.riot.Lang;
import org.junit.jupiter.api.Test;

class OpenDataTermTest extends OpenDataFixture {
  static final String SET=id(7).toString();

  static ObjectNode term(ObjectNode rule,int i){
    return ((ObjectNode)rule.at("/columns/"+i)).putObject("term").put("revisionId",id(i+10).toString())
        .put("semanticVersion","1.0.0").put("publicationSetId",SET).put("label","Significato "+(i+1));
  }

  private static ObjectNode quantities(){
    var d=draft(NUMBER,LINK,CODE,TEXT);
    term(d,0).put("datatype",XSD+"integer").putObject("unit").put("label","posti");
    term(d,1).put("datatype",XSD+"integer").putObject("unit").put("label","spogliatoi").put("iri",NS+"unit");
    term(d,2).put("vocabularyRef",NS+"discipline");
    return d;
  }

  private static ObjectNode mapping(){
    var m=JSON.createObjectNode();
    m.putObject("model").putObject("catalog").put("publicationSetId",SET).put("hash","approved");
    m.putArray("projections").addObject().put("node","record").put("step",0).put("classIri",KIND);
    m.putArray("nodes").addObject().put("id","other").put("parent","record").putArray("path")
        .addObject().put("propertyIri",RELATION);
    for(var k:List.of(NUMBER,LINK,CODE,TEXT)){
      var leaf=m.withArray("include").addObject().put("reader",k==CODE?"VALUE_MAP_V2":k==TEXT?"IDENTITY":"INTEGER_V1");
      leaf.putObject("target").put("node",k.node()).put("propertyIri",k.iri());
      if(k==CODE)leaf.putObject("codelist").putObject("rule").put("publicationSetId",SET)
          .putObject("target").put("schemeIri",NS+"discipline");
    }
    return m;
  }

  private static Visibility.Open open(){
    return new Visibility.Open(new TreeSet<>(Set.of(NUMBER.iri(),LINK.iri(),CODE.iri(),TEXT.iri())),new TreeSet<>(Set.of(RELATION)));
  }

  private static OpenDataTable schema(ObjectNode m,ObjectNode d){
    return OpenDataTable.from(m,open(),Map.of(CODE,ENTRIES::get),rule(d));
  }

  @Test void quantityAndVocabulary() throws Exception {
    var d=quantities();
    var schema=schema(mapping(),d);
    var row=row(id(1),Map.of(NUMBER,List.of(Cell.scalar("INTEGER_V1","500")),
        LINK,List.of(new Cell("2",JSON.getNodeFactory().numberNode(2),id(2))),CODE,one(NS+"b"),TEXT,one("uno")),link(id(1),id(2)));
    var result=write(d,schema,List.of(row));
    assertThat(result.csv()).isEqualTo("id,number,label,code,code_uri,code_fino_al,text\r\n"
        +id(1)+",500,2,Cessata,"+NS+"b,2025-01-01,uno\r\n");
    assertThat(result.ttl()).contains("\"500\"^^<"+XSD+"integer>","\"2\"^^<"+XSD+"integer>",
        "<"+CODE.iri()+"> <"+NS+"b>","<"+NS+"discipline>","posti","spogliatoi")
        .doesNotContain(SET,id(10).toString(),NS+"posti");
    var graph=graph(result.ttl(),Lang.TURTLE);
    assertThat(graph.isIsomorphicWith(graph(result.json(),Lang.JSONLD))).isTrue();
    var mu=graph.getProperty("https://w3id.org/italia/onto/MU/hasMeasurementUnit");
    assertThat(graph.getResource(NUMBER.iri()).hasProperty(mu)).isFalse();
    assertThat(graph.getResource(LINK.iri()).getPropertyResourceValue(mu).getURI()).isEqualTo(NS+"unit");
    var empty=write(d,schema,List.of());
    assertThat(graph(empty.ttl(),Lang.TURTLE).isIsomorphicWith(graph(empty.json(),Lang.JSONLD))).isTrue();
  }

  @Test void accessibleFieldsAndAllCatalogueSerializations() throws Exception {
    var d=quantities();
    d.withObject("/columns/0").put("header","posti_spettatori");
    d.withObject("/columns/0/term/unit").put("label","posti <&>");
    var r=rule(d);
    var cat=new OpenDataCatalog(CONFIG);
    var date=OpenDataCatalogTest.DATE1;
    var t=new OpenDataCatalog.Table(r,date,date,OpenDataCatalogTest.REPORT,layout(mapping(),open(),r));
    assertThat(cat.page(t)).contains("<caption>Campi del file</caption>","scope=\"col\"","scope=\"row\"",
        "Significato","Unità","Elenco","posti_spettatori","Significato 1","Numero intero","posti &lt;&amp;&gt;",
        "spogliatoi","Voce di un elenco",NS+"discipline","code_uri","code_fino_al","Testo","1 cella non riconosciuta")
        .doesNotContain("posti <&>",SET,"revisionId");
    var docs=cat.render(List.of(t),date);
    var g=graph(docs.turtle(),Lang.TURTLE);
    assertThat(g.isIsomorphicWith(graph(docs.jsonLd(),Lang.JSONLD))).isTrue();
    assertThat(g.isIsomorphicWith(graph(docs.xml(),Lang.RDFXML))).isTrue();
    assertThat(g.getResource(OpenDataCatalogTest.DATASET).getProperty(g.getProperty(OpenDataCatalog.DCT+"description")).getString())
        .contains("posti_spettatori","Numero intero","posti <&>","spogliatoi",NS+"discipline");
    assertThat(docs.xml()).contains("mu:hasMeasurementUnit",NS+"unit",NS+"discipline");
    var gone=new OpenDataCatalog.Table(r,date,date,null);
    assertThat(cat.page(gone)+cat.render(List.of(gone),date)).doesNotContain("spogliatoi","posti",NS+"discipline","downloadURL");
  }

  @Test void closedObjectsExclusiveShapesAndUnambiguousRevisions(){
    for(String field:List.of("revisionId","semanticVersion","publicationSetId","label","datatype","unit")){
      var d=quantities();
      d.withObject("/columns/0/term").remove(field);
      assertThatIllegalArgumentException().isThrownBy(()->rule(d));
    }
    for(var pair:Map.of("revisionId","1-1-1-1-1","semanticVersion","1.0","publicationSetId","invalid",
        "datatype",XSD+"string","extra","x","label"," ","vocabularyRef",NS+"v","unit","posti").entrySet()){
      var d=quantities();
      d.withObject("/columns/0/term").put(pair.getKey(),pair.getValue());
      assertThatIllegalArgumentException().isThrownBy(()->rule(d)).withMessage("INVALID_OPEN_DATA_RULE");
    }
    for(var pair:Map.of("iri","relative","label"," ","extra","x").entrySet()){
      var d=quantities();
      d.withObject("/columns/0/term/unit").put(pair.getKey(),pair.getValue());
      assertThatIllegalArgumentException().isThrownBy(()->rule(d));
    }
    var d=quantities();
    d.withObject("/columns/2/term").put("revisionId",id(10).toString());
    assertThatIllegalArgumentException().isThrownBy(()->rule(d));
    d.withObject("/columns/2").putNull("term");
    assertThatIllegalArgumentException().isThrownBy(()->rule(d));
  }

  @Test void installedTypePublicationSchemeAndPathAreMandatory(){
    var d=quantities();
    var m=mapping();
    var before=OpenDataSource.meaning(m,d);
    assertThat(OpenDataSource.meaning(m,draft(NUMBER))).isEqualTo(OpenDataSource.meaning(m));
    for(var name:List.of("revisionId","semanticVersion","publicationSetId")){
      var changed=d.deepCopy();
      changed.withObject("/columns/0/term").put(name,name.equals("semanticVersion")?"1.0.1":id(50).toString());
      assertThat(OpenDataSource.meaning(m,changed)).isNotEqualTo(before);
      if(name.equals("publicationSetId"))assertThatIllegalArgumentException().isThrownBy(()->schema(m,changed));
    }
    for(boolean closeLink:List.of(true,false)){
      var visible=open();
      if(closeLink)visible.links().clear();else visible.columns().remove(NUMBER.iri());
      assertThatIllegalArgumentException().isThrownBy(()->layout(m,visible,rule(d))).withMessage("COLUMN_NOT_OPEN");
    }
    var mismatch=d.deepCopy();
    mismatch.withObject("/columns/0/term").put("datatype",XSD+"decimal");
    assertThatIllegalArgumentException().isThrownBy(()->schema(m,mismatch));
    mismatch.withObject("/columns/0/term").put("datatype",XSD+"integer");
    mismatch.withObject("/columns/2/term").put("vocabularyRef",NS+"other");
    assertThatIllegalArgumentException().isThrownBy(()->schema(m,mismatch));
    m.withObject("/model/catalog").put("publicationSetId",id(50).toString());
    assertThat(OpenDataSource.meaning(m,d)).isNotEqualTo(before);
    assertThatIllegalArgumentException().isThrownBy(()->schema(m,d));
  }

  @Test void noTermKeepsTheOriginalBytes() throws Exception {
    var d=draft(NUMBER);
    var out=write(d,schema(mapping(),d),List.of(new Row(id(1),Map.of(NUMBER,List.of(Cell.scalar("INTEGER_V1","500"))))));
    String subject=BASE+"/items#"+id(1);
    assertThat(out.csv()).isEqualTo("id,number\r\n"+id(1)+",500\r\n");
    assertThat(out.ttl()).isEqualTo("<"+subject+"> <"+OpenDataRdf.TYPE+"> <"+KIND+"> .\n"
        +"<"+subject+"> <"+NUMBER.iri()+"> \"500\"^^<"+XSD+"integer> .\n");
    assertThat(out.json()).isEqualTo("[{\"@id\":\""+subject+"\",\"@type\":[\""+KIND+"\"],\""
        +NUMBER.iri()+"\":[{\"@value\":\"500\",\"@type\":\""+XSD+"integer\"}]}]\n");
    var date=OpenDataCatalogTest.DATE1;
    var t=new OpenDataCatalog.Table(rule(d),date,date,out.report());
    assertThat(new OpenDataCatalog(CONFIG).page(t)).contains("<h3>Colonne</h3><ul><li>id</li><li>number</li></ul>")
        .doesNotContain("<table>");
  }

  @Test void readyEditionCannotOutliveTheAttestationEvenWithTheSamePermit(){
    var m=mapping();
    var d=quantities();
    var source=new OpenDataSource(new Visibility.DataSet("p","ref",m),new Visibility.State(1,open(),"h",false),
        null,null,3,"tenant","permit");
    var meaning=OpenDataSource.meaning(m,d);
    for(boolean draft:List.of(true,false)){
      var ready=new OpenDataState.Edition(id(1),"p",1,d,draft,"READY",null,"base","draft",3,1,"permit",meaning,null,null);
      assertThat(ready.matches(source)).isTrue();
      m.withObject("/model/catalog").put("hash","different");
      assertThat(ready.matches(source)).isFalse();
      m.withObject("/model/catalog").put("hash","approved");
      d.withObject("/columns/0/term/unit").put("label","sedute");
      assertThat(ready.matches(source)).isFalse();
      d.withObject("/columns/0/term/unit").put("label","posti");
    }
  }

  @Test void vocabularyMustMatchTheInstalledSchemeAlsoForTheFirstIndexFormat(){
    var m=mapping();
    var d=quantities();
    var code=m.withObject("/include/2/codelist/rule");
    code.set("vocabulary",code.remove("target"));
    assertThat(schema(m,d).fields().get(CODE).term().vocabularyRef()).isEqualTo(NS+"discipline");
    code.put("publicationSetId",id(99).toString());
    assertThatIllegalArgumentException().isThrownBy(()->schema(m,d));
    code.put("publicationSetId",SET).withObject("/vocabulary").put("schemeIri",NS+"different");
    assertThatIllegalArgumentException().isThrownBy(()->schema(m,d));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void storedDecimalsArePlainAndExact(boolean annotated) throws Exception {
    var d=draft(NUMBER);
    if(annotated)term(d,0).put("datatype",XSD+"decimal").putObject("unit").put("label","metri");
    var m=mapping();
    m.withObject("/include/0").put("reader","DECIMAL_DOT_V1");
    var schema=schema(m,d);
    accept(d,NUMBER,"PHONE");
    for(String value:List.of("0.000000000000000001","12345678901234567890.123456789012345678","50000000000000000000")){
      var read=LotServing.stored("{\"n\":"+value+"}").get("n");
      var row=new Row(id(1),Map.of(NUMBER,List.of(new Cell(value,read))));
      var output=write(d,schema,List.of(row));
      var scalar=Cell.scalar("DECIMAL_DOT_V1",value);
      assertThat(write(d,schema,List.of(new Row(id(1),Map.of(NUMBER,List.of(scalar)))))).isEqualTo(output);
      assertThat(output.report().unread()).isEmpty();
      assertThat(output.csv()).contains(","+value+"\r\n");
      assertThat(output.ttl()).contains("\""+value+"\"^^<"+XSD+"decimal>");
      assertThat(output.json()).contains("\"@value\":\""+value+"\",\"@type\":\""+XSD+"decimal\"");
    }
  }
}
