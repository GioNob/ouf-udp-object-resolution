package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataCatalog.*;
import static it.comune.trieste.ouf.udp.OpenDataFiles.*;
import static it.comune.trieste.ouf.udp.OpenDataFilesTest.graph;
import static org.assertj.core.api.Assertions.*;
import java.io.*;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;
import org.apache.jena.rdf.model.*;
import org.apache.jena.riot.*;
import org.apache.jena.shacl.*;
import org.apache.jena.vocabulary.RDF;
import org.junit.jupiter.api.*;

class OpenDataCatalogTest extends OpenDataFixture {
  static final LocalDate DATE1=LocalDate.of(2026,1,1);
  static final String DATASET=BASE+"/items#dataset";
  static final Report REPORT=new Report(3,2,1,List.of(new FileInfo(Format.csv,45),new FileInfo(Format.jsonld,75),
      new FileInfo(Format.ttl,89)),List.of(),List.of(),List.of(new Count(TEXT.node(),TEXT.iri(),1)),"");
  static final String OWL="http://www.w3.org/2002/07/owl#";

  private static Table sample(boolean hvd){
    var d=draft(TEXT).put("title","Titolo <script> & \"è\"").put("description","prima\nseconda > 😀");
    if(hvd)d.put("hvd",OpenDataConfig.HVD+CATEGORY);
    return new Table(rule(d),DATE1,DATE1.plusDays(2),REPORT);
  }

  private static Model catalog(boolean hvd) throws Exception {
    var docs=new OpenDataCatalog(CONFIG).render(List.of(sample(hvd)),DATE1);
    var model=graph(docs.turtle(),Lang.TURTLE);
    assertThat(model.isIsomorphicWith(graph(docs.xml(),Lang.RDFXML))).isTrue();
    assertThat(model.isIsomorphicWith(graph(docs.jsonLd(),Lang.JSONLD))).isTrue();
    return model;
  }

  @Test void formatsItalianFieldsAndOntology() throws Exception {
    var g=catalog(true);
    assertThat(g.listObjectsOfProperty(g.getResource(DATASET),g.getProperty(DCAT+"distribution")).toList()).hasSize(3);
    assertThat(g.getResource(DATASET).getPropertyResourceValue(g.getProperty(DCAT+"landingPage")).getURI())
        .isEqualTo(BASE+"/items");
    assertThat(g.getResource(DATASET).hasProperty(g.getProperty(AP+"hvdCategory"))).isTrue();
    assertThat(g.listStatements(null,g.getProperty(AP+"applicableLegislation"),(RDFNode)null).toList()).hasSize(4);
    assertThat(g.getResource(CONFIG.license().type()).getProperty(g.getProperty(SKOS+"prefLabel"))
        .getLiteral().getLanguage()).isEqualTo("it");
    for(var file:REPORT.files()){
      var dist=g.getResource(BASE+"/items#"+file.format());
      var size=dist.getProperty(g.getProperty(DCAT+"byteSize")).getLiteral();
      assertThat(size.getDatatypeURI()).isEqualTo(CanonicalValueType.XSD+"nonNegativeInteger");
      assertThat(size.getLong()).isEqualTo(file.bytes());
      assertThat(dist.getPropertyResourceValue(g.getProperty(DCAT+"downloadURL")).getURI())
          .isEqualTo(BASE+"/items/"+CONFIG.fileStem()+"."+file.format());
    }
    mandatory(g);
    cardinality(g);
    g.removeAll(g.getResource(DATASET),g.getProperty(DCT+"rightsHolder"),null);
    assertThatThrownBy(()->mandatory(g)).isInstanceOf(AssertionError.class);
    assertThatThrownBy(()->cardinality(g)).isInstanceOf(AssertionError.class);
  }

  private static void mandatory(Model g){
    var required=Map.of("Catalog",List.of(DCT+"title",DCT+"description",DCT+"publisher",DCT+"modified",DCAT+"dataset"),
        "Dataset",List.of(DCT+"identifier",DCT+"title",DCT+"description",DCT+"modified",DCAT+"theme",DCT+"rightsHolder",
            DCT+"accrualPeriodicity",DCAT+"distribution",DCT+"publisher",DCAT+"contactPoint",DCT+"issued",DCT+"language",DCAT+"landingPage"),
        "Distribution",List.of(DCT+"format",DCAT+"accessURL",DCT+"license",DCAT+"byteSize",DCAT+"downloadURL"),
        "Agent",List.of(DCT+"identifier",FOAF+"name"),"Organization",List.of(VCARD+"fn",VCARD+"hasEmail"));
    required.forEach((type,fields)->{
      var instances=g.listResourcesWithProperty(RDF.type,g.getResource(IT+type)).toList();
      assertThat(instances).isNotEmpty();
      for(var s:instances)for(String p:fields)assertThat(s.hasProperty(g.getProperty(p))).as(p).isTrue();
    });
  }

  private static void cardinality(Model g) throws IOException {
    Model ontology=ModelFactory.createDefaultModel();
    try(var input=OpenDataCatalogTest.class.getResourceAsStream("/open-data/it/DCAT-AP_IT.ttl")){
      RDFDataMgr.read(ontology,input,Lang.TURTLE);
    }
    int checks=0;
    for(var clazz:ontology.listResourcesWithProperty(RDF.type,ontology.getResource(OWL+"Class")).toList()){
      if(!clazz.isURIResource())continue;
      // The Italian guide uses HTTP. Only the Catalog class in ontology 2.0 uses HTTPS.
      String type=clazz.getURI().replace("https://dati.gov.it/onto/dcatapit#Catalog",IT+"Catalog");
      for(var instance:g.listResourcesWithProperty(RDF.type,g.getResource(type)).toList()){
        for(String relation:List.of(RDFS+"subClassOf",OWL+"equivalentClass")){
          for(var value:ontology.listObjectsOfProperty(clazz,ontology.getProperty(relation)).toList()){
            if(!value.isResource())continue;
            var restriction=value.asResource();
            if(!restriction.hasProperty(RDF.type,ontology.getResource(OWL+"Restriction")))continue;
            var property=restriction.getPropertyResourceValue(ontology.getProperty(OWL+"onProperty"));
            for(String bound:List.of("cardinality","minCardinality","maxCardinality",
                "qualifiedCardinality","minQualifiedCardinality","maxQualifiedCardinality")){
              var limit=restriction.getProperty(ontology.getProperty(OWL+bound));
              if(limit==null)continue;
              int n=g.listObjectsOfProperty(instance,g.getProperty(property.getURI())).toList().size();
              int expected=limit.getInt();
              checks++;
              var actual=assertThat(n).as(type+" "+property.getURI());
              if(bound.startsWith("max"))actual.isLessThanOrEqualTo(expected);
              else if(bound.startsWith("min"))actual.isGreaterThanOrEqualTo(expected);
              else actual.isEqualTo(expected);
            }
          }
        }
      }
    }
    assertThat(checks).isGreaterThan(15);
  }

  @Test void withdrawnTerritorialAndStaticHtml() throws Exception {
    var cat=new OpenDataCatalog(CONFIG);
    var active=sample(false);
    var removed=new Table(active.rule(),DATE1,DATE1.plusDays(3),null);
    var territory=new Table(rule(draft(TEXT).put("name","area").put("territorial",true)),DATE1,DATE1,REPORT);
    var tables=List.of(territory,removed);
    var docs=cat.render(tables,DATE1);
    var g=graph(docs.turtle(),Lang.TURTLE);
    var dataset=g.getResource(DATASET);
    assertThat(dataset.getPropertyResourceValue(g.getProperty("http://www.w3.org/ns/adms#status")))
        .isEqualTo(g.getResource("http://publications.europa.eu/resource/authority/dataset-status/WITHDRAWN"));
    var modified=dataset.getRequiredProperty(g.getProperty(DCT+"modified")).getLiteral();
    assertThat(modified.getLexicalForm()).isEqualTo("2026-01-04");
    assertThat(modified.getDatatypeURI()).isEqualTo(CanonicalValueType.XSD+"date");
    assertThat(g.isIsomorphicWith(graph(docs.xml(),Lang.RDFXML))).isTrue();
    assertThat(g.isIsomorphicWith(graph(docs.jsonLd(),Lang.JSONLD))).isTrue();
    assertThat(docs.turtle()).doesNotContain(DCAT+"distribution",DCAT+"Distribution",DCAT+"downloadURL",DCAT+"accessURL",BASE+"/area");
    assertThat(cat.page(removed)).contains("Non più pubblica dal ").doesNotContain("Ritirata").doesNotContain(CONFIG.fileStem()+".csv");
    assertThat(cat.index(tables)).contains(BASE+"/area");
    assertThat(cat.page(active)).contains("&lt;script&gt;","&amp;","&quot;","2 righe non incluse",
        "1 cella non riconosciuta",CONFIG.license().uri(),CONFIG.fileStem()+".csv").doesNotContain("<script>");
    var enabled=new OpenDataCatalog(config(Map.of("catalog-territorial","true")));
    assertThat(enabled.render(tables,DATE1).turtle()).contains(BASE+"/area#dataset");
    assertThat(enabled.render(tables,DATE1)).isEqualTo(enabled.render(tables.reversed(),DATE1));
  }

  @Test void shaclEurope() throws Exception {shacl(false,"dcat-ap-SHACL.ttl");}
  @Test void shaclHighValue() throws Exception {shacl(true,"hvd-SHACL.ttl");}

  private static void shacl(boolean hvd,String name) throws Exception {
    var g=catalog(hvd);
    var shapes=ModelFactory.createDefaultModel();
    String external=System.getenv("OUF_UDP_OPEN_DATA_TEST_SOURCES");
    try(var input=external==null?OpenDataCatalogTest.class.getResourceAsStream("/open-data/semic/"+name)
        :Files.newInputStream(Path.of(external,"semic",name))){
      Assumptions.assumeTrue(input!=null,"Missing licensed SEMIC resources. Set OUF_UDP_OPEN_DATA_TEST_SOURCES.");
      RDFDataMgr.read(shapes,input,Lang.TURTLE);
    }
    // The published file refers to property shapes that it does not define. Jena refuses it as it is.
    var property=shapes.createProperty("http://www.w3.org/ns/shacl#property");
    var path=shapes.createProperty("http://www.w3.org/ns/shacl#path");
    var undefined=shapes.listStatements(null,property,(RDFNode)null).filterKeep(s->!s.getResource().hasProperty(path)).toList();
    assertThat(undefined).allMatch(s->s.getSubject().getURI().endsWith("DataServiceShape"));
    shapes.remove(undefined);
    var rules=Shapes.parse(shapes.getGraph());
    var validator=ShaclValidator.get();
    var report=validator.validate(rules,g.getGraph());
    assertThat(report.conforms()).as("%s",report.getEntries()).isTrue();
    var active=sample(hvd);
    var withdrawn=graph(new OpenDataCatalog(CONFIG).render(List.of(new Table(active.rule(),DATE1,DATE1.plusDays(3),null)),DATE1).turtle(),Lang.TURTLE);
    report=validator.validate(rules,withdrawn.getGraph());
    assertThat(report.conforms()).as("%s",report.getEntries()).isTrue();
    g.removeAll(g.getResource(DATASET),g.getProperty(hvd?AP+"hvdCategory":DCT+"title"),null);
    assertThat(validator.validate(rules,g.getGraph()).conforms()).isFalse();
  }
}
