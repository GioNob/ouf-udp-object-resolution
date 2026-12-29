package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.RestController;

/** Official names in the published page, always observed through the HTTP response. */
class PublishedNamesTest {
  private static final String P="urn:fixture:property";
  @TempDir Path directory;

  static ObjectNode vector(boolean third) throws Exception {
    return third?CodelistV3Test.vector("01-lexical"):CodelistV2Test.vector("01-lexical");
  }

  private static ArrayNode labels(JsonNode v,int concept){
    int page=concept/256;
    return ((ObjectNode)v.at("/pages/"+page+"/concepts/"+concept%256)).putArray("labels");
  }

  private static void label(ArrayNode labels,String kind,String language,String value){
    labels.addObject().put("kind",kind).put("language",language).put("value",value);
  }

  private static String iri(JsonNode v,int concept){
    return v.at("/pages/"+concept/256+"/concepts/"+concept%256+"/iri").textValue();
  }

  static void seal(ObjectNode v){
    CodelistV2FlowTest.resize(v,v.at("/manifest/conceptCount").intValue());
  }

  /** Both the row and its linked objects use the same vocabulary. */
  static ObjectNode bundle(ObjectNode v,String... columns){
    var b=(ObjectNode)CodelistV2FlowTest.candidate(v).get("mapping");
    var include=(ArrayNode)b.get("include");
    var leaf=include.remove(0);
    for(String column:columns){
      ObjectNode copy=leaf.deepCopy();
      ((ObjectNode)copy.get("target")).put("node",column.split(" ")[0]).put("propertyIri",column.split(" ")[1]);
      include.add(copy);
    }
    return b;
  }

  static CodelistIndexCache cache(Path directory,ObjectNode v){
    var files=spy(new CodelistIndexCache(directory.toString(),false));
    files.v3Enabled=true;
    files.configureV2(true,1<<24);
    if(v!=null){
      ObjectNode manifest=v.get("manifest").deepCopy();
      String digest=str(manifest,"indexHash");
      manifest.remove("indexHash");
      files.install(digest,manifest);
      for(var page:v.get("pages"))files.install(hash(page),page);
      clearInvocations(files);
    }
    return files;
  }

  private static JdbcClient database(JsonNode bundle){
    var db=CsvColumnAccessTest.database();
    var query=mock(JdbcClient.MappedQuerySpec.class);
    when(db.sql("query").query(String.class)).thenReturn(query);
    when(query.optional()).thenReturn(Optional.of(bundle.toString()));
    return db;
  }

  static ObjectNode page(ObjectNode request){
    var page=JSON.createObjectNode().put("contract",CsvLinks.CONTRACT).put("publicationRef",str(request,"publicationRef"))
        .put("visibleHash",hash("v")).put("count",1).put("linksRestricted",false).putNull("nextCursor");
    page.putArray("items").addObject().put("id",new UUID(0,1).toString()).putArray("properties");
    ((ObjectNode)page.at("/items/0")).putArray("groups");
    return page;
  }

  static ObjectNode property(JsonNode owner,String node,String iri,Object value){
    return ((ArrayNode)owner.get("properties")).addObject().put("node",node).put("propertyIri",iri)
        .set("value",JSON.valueToTree(value));
  }

  static JsonNode read(ConceptLabels labels,ObjectNode request,GovernedServingService service) throws Exception {
    var result=new byte[1][];
    new ApplicationContextRunner().withBean(GovernedServingService.class,()->service)
        .withBean(ServingSnapshot.class,()->mock(ServingSnapshot.class))
        .withBean(ConceptLabels.class,()->labels)
        .withPropertyValues("ouf.udp.published-data.enabled=true","ouf.udp.links-choice=true",
            "ouf.udp.deferred-visibility.enabled=true","ouf.udp.codelist-v3-enabled=true")
        .withUserConfiguration(ServingApi.class).run(ctx->{
          var mvc=MockMvcBuilders.standaloneSetup(ctx.getBeansWithAnnotation(RestController.class).values().toArray()).build();
          var response=mvc.perform(post("/api/udp/v1/objects/published").contentType("application/json")
              .content(request.toString()).with(r->{
                TestAuthorization.bind(r,"a","HUMAN",Set.of("urban.object.search"));return r;
              })).andReturn().getResponse();
          assertThat(response.getStatus()).isEqualTo(200);
          result[0]=response.getContentAsByteArray();
        });
    return JSON.readTree(result[0]);
  }

  static JsonNode read(ConceptLabels labels,ObjectNode request,JsonNode page) throws Exception {
    var service=mock(GovernedServingService.class);
    when(service.publishedV2(any(),any())).thenReturn(page.deepCopy());
    return read(labels,request,service);
  }

  private static ObjectNode request(){
    return PublishedDataTest.selector().put("contract",CsvLinks.CONTRACT);
  }

  private static JsonNode name(String value,String label,String language){
    var result=JSON.createArrayNode();
    result.addObject().put("value",value).put("label",label).put("language",language);
    return result;
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void preferredNameFollowsItalianUndeclaredThenAnyLanguage(boolean third) throws Exception {
    var v=vector(third);
    String[][][] concepts={
        {{"ALT","it","Alias"},{"PREF","de","See"},{"PREF",null,"Lacus"},{"PREF","it","Lago"}},
        {{"ALT","it","Alias"},{"PREF","de","See"},{"PREF",null,"Lacus"}},
        {{"ALT","it","Alias"},{"PREF","fr","Lac"},{"PREF","de","See"}},
        {{"ALT","de","Teich"},{"ALT",null,"Stagnum"},{"ALT","it","Stagno"}},
        {{"PREF","it","Uno\ndue"},{"PREF",null,"x".repeat(513)},{"PREF","en","One"}},
        {{"PREF","it","Zeta"},{"PREF","it","Alfa"}},
        {}};
    for(int i=0;i<concepts.length;i++){
      var labels=labels(v,i);
      for(var label:concepts[i])label(labels,label[0],label[1],label[2]);
    }
    seal(v);
    var request=request();
    var page=page(request);
    for(int i=0;i<concepts.length;i++)property(page.at("/items/0"),"record",P+i,iri(v,i));
    var columns=new String[concepts.length];
    for(int i=0;i<columns.length;i++)columns[i]="record "+P+i;
    var files=cache(directory,v);
    var answer=read(new ConceptLabels(database(bundle(v,columns)),files),request,page);
    String[][] expected={{"Lago","it"},{"Lacus",null},{"See","de"},{"Stagno","it"},{"One","en"},{"Alfa","it"}};
    for(int i=0;i<expected.length;i++)
      assertThat(answer.at("/items/0/properties/"+i+"/labels")).isEqualTo(name(iri(v,i),expected[i][0],expected[i][1]));
    assertThat(answer.at("/items/0/properties/6").has("labels")).isFalse();
    // One vocabulary, one read, whatever the number of columns.
    verify(files,times(1)).artifact(str(v.get("manifest"),"indexHash"));
    // Values and every other byte stay as they were.
    for(var property:answer.at("/items/0/properties"))((ObjectNode)property).remove("labels");
    assertThat(JSON.writeValueAsBytes(answer)).isEqualTo(JSON.writeValueAsBytes(page));
  }

  @Test void severalValuesHaveOneNameEachAndUnknownOnesLeaveNoTrace() throws Exception {
    var v=vector(true);
    label(labels(v,0),"PREF","it","Primo");
    label(labels(v,1),"PREF","it","Secondo");
    seal(v);
    String a=iri(v,0),b=iri(v,1);
    var request=request();
    var page=page(request);
    var row=page.at("/items/0");
    property(row,"record",P,Arrays.asList(b,"urn:other:x",a,b,7,true,null));
    property(row,"record","urn:unknown","urn:other:x");
    property(row,"record","urn:plain",a);
    property(row,"record","urn:number",12);
    var bundle=bundle(v,"record "+P,"record urn:unknown","record urn:number","linked urn:plain");
    var answer=read(new ConceptLabels(database(bundle),cache(directory,v)),request,page);
    var expected=JSON.createArrayNode();
    expected.addAll((ArrayNode)name(b,"Secondo","it")).addAll((ArrayNode)name(a,"Primo","it"));
    assertThat(answer.at("/items/0/properties/0/labels")).isEqualTo(expected);
    for(int i=1;i<4;i++)assertThat(answer.at("/items/0/properties/"+i).size()).isEqualTo(3);
  }

  @Test void missingOrDamagedIndexRemovesOnlyItsOwnNames() throws Exception {
    var v=vector(true);
    label(labels(v,0),"PREF","it","Primo");
    seal(v);
    String digest=str(v.get("manifest"),"indexHash");
    var request=request();
    var page=page(request);
    for(String column:List.of("urn:a","urn:b"))property(page.at("/items/0"),"record",column,iri(v,0));
    var absent=v.deepCopy();
    ((ObjectNode)absent.at("/manifest")).put("edition","other");
    seal(absent);
    var bundle=bundle(v,"record urn:a");
    ((ArrayNode)bundle.get("include")).add(bundle(absent,"record urn:b").at("/include/0"));
    var partial=read(new ConceptLabels(database(bundle),cache(directory,v)),request,page);
    assertThat(partial.at("/items/0/properties/0/labels/0/label").textValue()).isEqualTo("Primo");
    assertThat(partial.at("/items/0/properties/1").has("labels")).isFalse();

    var twice=bundle(v,"record urn:a","record urn:b");
    var file=directory.resolve(digest.substring(7)+".json");
    for(boolean damaged:List.of(true,false)){
      if(damaged)Files.writeString(file,"{}");
      else Files.delete(file);
      var files=cache(directory,null);
      assertThat(read(new ConceptLabels(database(twice),files),request,page)).isEqualTo(page);
      verify(files,times(1)).artifact(digest);
    }
    var db=CsvColumnAccessTest.database();
    when(db.sql("query").query(String.class)).thenThrow(new org.springframework.dao.DataAccessResourceFailureException("down"));
    assertThat(read(new ConceptLabels(db,cache(directory,null)),request,page)).isEqualTo(page);
  }

  @Test void namesGiveWayToRowsAtTheSizeLimit() throws Exception {
    var v=vector(true);
    label(labels(v,0),"PREF","it","Città");
    seal(v);
    var request=request();
    var page=page(request);
    property(page.at("/items/0"),"record",P,iri(v,0));
    property(page.at("/items/0"),"record","urn:text","");
    var labels=new ConceptLabels(database(bundle(v,"record "+P)),cache(directory,v));
    int room=3*1024*1024-JSON.writeValueAsBytes(read(labels,request,page)).length;
    var text=(ObjectNode)page.at("/items/0/properties/1");
    text.put("value","x".repeat(room));
    var exact=read(labels,request,page);
    assertThat(JSON.writeValueAsBytes(exact)).hasSize(3*1024*1024);
    assertThat(exact.at("/items/0/properties/0/labels/0/label").textValue()).isEqualTo("Città");
    text.put("value","x".repeat(room+1));
    assertThat(read(labels,request,page)).isEqualTo(page);
  }

  @Test void linkedObjectsAndContinuationsNameOnlyReadableValues() throws Exception {
    var v=vector(true);
    CodelistV2FlowTest.resize(v,65);
    for(int i=14;i<65;i++)label(labels(v,i),"PREF","it","Nome "+i);
    label(labels(v,0),"PREF","it","Riservato");
    seal(v);
    String prefix=iri(v,14).substring(0,iri(v,14).length()-2);
    var labels=new ConceptLabels(database(bundle(v,"child urn:p","child urn:private","record urn:private")),cache(directory,v));
    var lots=PublishedDataTest.graph(1,64,prefix,"OPEN",iri(v,0),mock(java.sql.ResultSet.class));
    var service=mock(GovernedServingService.class);
    var person=new ServingAuthorizationContext[]{PublishedDataTest.access("a","OPEN")};
    when(service.publishedV2(any(),any())).thenAnswer(call->lots.publishedV2(call.getArgument(0),person[0]));
    var request=request();
    var first=read(labels,request,service);
    assertThat(first.at("/items/0/groups/0/objects")).hasSize(50);
    assertThat(first.at("/items/0/groups/0/objects/49/properties/0/labels/0/label").textValue()).isEqualTo("Nome 50");
    assertThat(first.toString()).doesNotContain("Riservato",iri(v,0)+"\"");
    var more=read(labels,request.deepCopy().put("cursor",first.at("/items/0/groups/0/nextCursor").textValue()),service);
    assertThat(more.at("/items/0/groups/0/objects")).hasSize(14);
    assertThat(more.at("/items/0/groups/0/objects/13/properties/0/labels/0/label").textValue()).isEqualTo("Nome 64");
    person[0]=PublishedDataTest.access("a","OPEN","RESTRICTED");
    assertThat(read(labels,request,service).at("/items/0/properties/1/labels/0/label").textValue()).isEqualTo("Riservato");
  }

  @Test void firstVocabularyProfileKeepsItsNames() throws Exception {
    var bundle=CodelistValueVerifierTest.installed(CodelistValueVerifierTest.vector("10-"),directory);
    var request=request();
    var page=page(request);
    property(page.at("/items/0"),"record","urn:ouf:test:p","urn:ouf:test:k1");
    for(boolean enabled:List.of(true,false)){
      var answer=read(new ConceptLabels(database(bundle),new CodelistIndexCache(directory.toString(),enabled)),request,page);
      if(enabled)assertThat(answer.at("/items/0/properties/0/labels")).isEqualTo(name("urn:ouf:test:k1","T1","it"));
      else assertThat(answer).isEqualTo(page);
    }
  }

  @Test void previousContractIsUntouched() throws Exception {
    var labels=mock(ConceptLabels.class);
    var service=mock(GovernedServingService.class);
    var request=PublishedDataTest.selector();
    var page=new LotServing.PublishedPage("ouf.published-data.v1",str(request,"publicationRef"),hash("v"),1,0,
        List.of(new LotServing.Column(P)),List.of(new LotServing.Item(new UUID(0,1),Map.of(P,TextNode.valueOf("urn:x")))),null);
    when(service.published(any(),any())).thenReturn(page);
    assertThat(read(labels,request,service)).isEqualTo(JSON.valueToTree(page));
    verifyNoInteractions(labels);
  }
}
