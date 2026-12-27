package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.TestAuthorization;
import java.io.IOException;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.server.ResponseStatusException;

class LotContractTest {
  private static LotContract contract;
  private static JsonNode load(String path){
    try(var file=LotContractTest.class.getResourceAsStream(path)){
      return decode(Objects.requireNonNull(file).readAllBytes());
    }catch(IOException failure){throw new AssertionError(failure);}
  }
  static ObjectNode vector(String name){
    String f=name+".json";
    var result=load("/deferred/"+f);
    assertThat(hash(result)).isEqualTo(load("/deferred/impronte.json").get(f).asText());
    return (ObjectNode)result;
  }
  /** An outcome of an interface, with what Ingestion says of the held rows. The vectors are older. */
  static ObjectNode outcome(String name){
    var event=vector("esempi/"+name);
    boolean signed=unsigned(event,"outcomeHash").equals(event.path("outcomeHash").asText());
    event.set(HELD_ROWS,heldRows(0,0,true,List.of(),List.of()));
    if(signed)event.put("outcomeHash",unsigned(event,"outcomeHash"));
    return event;
  }
  static ObjectNode heldRows(int rows,int withoutId,boolean complete,List<String> ids,List<String> excluded){
    var held=JSON.createObjectNode().put("contract","ouf.held-rows.v1").put("rows",rows).put("withoutId",withoutId).put("complete",complete);
    ids.forEach(held.putArray("ids")::add);
    excluded.forEach(held.putArray("excludedIds")::add);
    return held;
  }

  @BeforeAll static void verifyFixtures() throws Exception {
    contract=new LotContract(new FrozenContractValidator(JSON));
    for(String name:List.of("mapping-bundle","lot-outcome")){
      String f="ouf."+name+".v1.schema.json";
      assertThat(hash(load("/contracts/deferred/"+f))).isEqualTo(load("/deferred/impronte.json").get(f).asText());
    }
    vector("intento");
    vector("catalogo");
    var basis=vector("casi-riferimento/attesa").get("model");
    var b=vector("esempi/bundle-attesa");
    assertThat(b.at("/model/approval")).isEqualTo(basis.at("/result/approval"));
    assertThat(unsigned(basis,"result")).isEqualTo(b.at("/model/binding/basisHash").asText());
  }

  @Test void exactVectorsAndNonInterchangeableBranches(){
    var b=vector("esempi/bundle-attesa");
    for(String name:List.of("esito","esito-bloccato","esito-list_changed","esito-list_missing")){
      var event=outcome(name);
      contract.envelope(event,false);
      contract.binding(b,event.get("lot"));
      report(b,event);
      assertThatThrownBy(()->contract.envelope(event,true)).isInstanceOf(RuntimeException.class);
    }
    for(String name:List.of("esito","esito-bloccato")){
      var event=outcome(name);
      var lot=vector(name.equals("esito")?"lotto-sintetico":"lotto-duplicato");
      assertThat(hash(lot.get("manifest"))).isEqualTo(str(event,"handoffsHash"));
      var expected=new ArrayList<String>();
      for(var row:lot.get("records"))for(var projection:b.get("projections"))expected.add(hash(List.of(row,projection)));
      for(var item:lot.get("manifest"))assertThat(expected.remove(str(item,"payloadHash"))).isTrue();
      assertThat(expected).isEmpty();
    }
    for(String name:List.of("liste","decimali","esclusione")){
      var csv=vector("esempi/bundle-"+name);
      var lot=JSON.createObjectNode();
      lot.set("scope",csv.get("scope"));
      lot.set("revision",csv.at("/model/revision"));
      lot.set("bundleHash",csv.get("bundleHash"));
      contract.binding(csv,lot);
      if(name.equals("esclusione"))
        assertThatThrownBy(()->contract.binding(vector("esempi/no-proiezione"),lot)).isInstanceOf(RuntimeException.class);
    }
  }

  @Test void rejectDriftAndFalsePositiveReports(){
    var b=vector("esempi/bundle-attesa");
    for(String name:List.of("no-lotto","no-incompleto","no-falso-ok","no-distribuzione","no-originale")){
      var event=outcome(name);
      assertThatThrownBy(()->{
        contract.envelope(event,false);
        contract.binding(b,event.get("lot"));
        report(b,event);
      }).as(name).isInstanceOf(RuntimeException.class);
    }
    var lot=vector("esempi/esito").get("lot");
    for(String name:List.of("no-etichetta","no-hash","no-policy")){
      var invalid=vector("esempi/"+name);
      assertThatThrownBy(()->contract.binding(invalid,lot)).isInstanceOf(RuntimeException.class);
    }
    for(String bad:List.of("{\"x\":1,\"x\":2}","1.5","9007199254740992","\"\\ud800\"","{} {}"))
      assertThatThrownBy(()->read(bad)).isInstanceOf(IllegalArgumentException.class);
  }

  /** The identifiers as Ingestion computes them, and the same schema in the three modules. */
  @Test void theHeldRowsAreNamedInTheAgreedWay() throws Exception {
    Map.of("A-1","d88d9b428ed26c47b6c92883b5488bcae830b9f824bb1cc79c7c29f6c71503d9",
        "A-2","5444a9802322e6323e881241383f7db1232b6fd7abb8d5a675ad135ab67120e9",
        "A-3","fdfd2714f33cb687f3c06bbef3e49185a3d315e4860d80c9b686c0207d86f443",
        "Perch\u00e9/7","187682144bd368c56dae41dd341409e559ca5ce899e9c2d5f1506ee8d303d446").forEach((id,expected)->
          assertThat(hash(List.of("comune-prova","fonte-prova","PraticaProva",id))).isEqualTo("sha256:"+expected));
    try(var in=LotContractTest.class.getResourceAsStream("/contracts/deferred/ouf.held-rows.v1.schema.json")){
      assertThat(RuntimeLakeApi.hash(in.readAllBytes())).isEqualTo("sha256:0fd44cd1a7a5633f87b24b60a69702cfb195ad6dfc9e95578a18d3f5c6eb9fab");
    }
  }

  @Test void theHeldRowsMustAgreeWithTheExcludedOnes(){
    var b=vector("esempi/bundle-attesa");
    String one="sha256:"+"1".repeat(64),two="sha256:"+"2".repeat(64);
    // Rows, without identifier, complete, held, excluded: all of these leave no doubt.
    for(var good:List.of(heldRows(0,0,true,List.of(),List.of()),heldRows(2,0,true,List.of(one,two),List.of()),heldRows(2,0,true,List.of(),List.of()),
        heldRows(2,1,true,List.of(one),List.of(two)),heldRows(2,0,false,List.of(one),List.of(two))))
      held(b,good,good.get("rows").intValue());
    for(var wrong:List.of(heldRows(1,0,true,List.of(one),List.of()),heldRows(2,3,true,List.of(),List.of()),heldRows(2,1,true,List.of(one,two),List.of()),
        heldRows(2,0,true,List.of(two,one),List.of()),heldRows(2,0,true,List.of(one),List.of(two)),heldRows(2,1,true,List.of(one),List.of(one)),
        heldRows(2,0,true,List.of("A-1"),List.of()),heldRows(2,0,true,List.of(one,one),List.of()),
        heldRows(2,0,true,List.of(one),List.of()).put("other",1),heldRows(2,0,true,List.of(one),List.of()).put("contract","ouf.held-rows.v2")))
      assertThatThrownBy(()->held(b,wrong,2)).as(wrong.toString()).isInstanceOf(RuntimeException.class);
    var many=java.util.stream.IntStream.range(0,10_001).mapToObj("sha256:%064x"::formatted).toList();
    held(b,heldRows(10_001,0,false,many.subList(0,10_000),List.of()),10_001);
    assertThatThrownBy(()->held(b,heldRows(10_001,1,true,many.subList(0,10_000),List.of(two)),10_001)).isInstanceOf(RuntimeException.class);
    var silent=vector("esempi/esito");
    assertThatThrownBy(()->report(b,silent)).isInstanceOf(RuntimeException.class);
  }
  private static void held(JsonNode bundle,ObjectNode held,int excluded){
    var event=outcome("esito");
    event.put("rows",2+excluded+1);
    var list=event.putArray("excluded");
    if(excluded>0)list.addObject().put("reason","QUARANTINE_SCHEMA").put("count",excluded);
    // Its object is in the lot with another row.
    list.addObject().put("reason","QUARANTINE_OLDER_OBJECT").put("count",1);
    event.set(HELD_ROWS,held);
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    contract.envelope(event,false);
    report(bundle,event);
  }

  @Test void onlyKnownCodesCanOccupyAnAttestedPosition() throws Exception {
    var candidate=CsvLocalKeyTest.candidate(CsvLocalKeyTest.vector(2).get("revision1"));
    var asset=(ObjectNode)candidate.get("asset");
    var groups=asset.withArray("rowGroups");
    for(String reason:List.of("!NO_GROUP","!KEY_REPEATED","!COLUMN_COUNT","!KEY_MISSING",
        "!HEADER_REPEATED","!NODE_KEY_MISSING","!NOT_A_RECORD","!IDENTICAL_COPY")){
      groups.set(0,JSON.getNodeFactory().textNode(reason));
      LotOccurrence.verifyAsset(candidate,asset);
    }
    for(String other:List.of("!UNKNOWN","!KEY_MISSING ","!node_key_missing","unlisted")){
      groups.set(0,JSON.getNodeFactory().textNode(other));
      assertThatThrownBy(()->LotOccurrence.verifyAsset(candidate,asset)).hasMessage("UDP_LOT_INVALID");
    }
    groups.set(0,JSON.getNodeFactory().textNode("!NO_GROUP"));
    for(String key:List.of("id","reason")){
      var changed=candidate.deepCopy();
      ((ObjectNode)changed.at("/mapping/groups/0")).put(key,"!NO_GROUP");
      if(key.equals("id"))((ObjectNode)changed.get("asset")).putArray("rowGroups").add("!NO_GROUP").add("!NO_GROUP").add("!NO_GROUP");
      assertThatThrownBy(()->LotOccurrence.verifyAsset(changed,changed.get("asset"))).hasMessage("UDP_LOT_INVALID");
    }
  }

  @Test void typedReferencesUseTheReaderAndKeepAmbiguityEvenWithCodes(){
    var numbers=references("INTEGER_V1",List.of("8","7"));
    assertThat(numbers.get("edges")).hasSize(1);
    assertThat(numbers.has("openLinks")).isFalse();
    var text=references("IDENTITY",List.of("8","7"));
    assertThat(text.get("edges")).isEmpty();
    assertThat(text.get("openLinks")).hasSize(1);
    var mixed=references("IDENTITY",List.of("8","7","07"));
    assertThat(mixed.get("edges")).hasSize(1);
    assertThat(mixed.get("openLinks")).hasSize(1);
    assertThatThrownBy(()->references("INTEGER_V1",List.of("8","7","07")))
        .isInstanceOf(LotGraph.Unresolved.class).hasMessage("MULTIPLE_MATCHES");
  }

  // A root can carry the foreign key itself, without an alias handoff.
  private static JsonNode references(String reader,List<String> keys){
    var mapping=vector("esempi/bundle-esclusione");
    var group=mapping.at("/groups/0");
    for(var leaf:mapping.get("include"))((ObjectNode)leaf).put("reader",reader);
    String key=str(mapping.at("/include/0"),"field"),ref=str(mapping.at("/include/1"),"field");
    var node=mapping.withArray("nodes").addObject().put("id","peer").put("parent","record").put("portion","");
    node.putArray("path").addObject().put("classIri",str(group,"classIri")).put("direction","FORWARD")
        .put("recordGroup",str(group,"id")).put("propertyIri","urn:related").putArray("key").add(ref);
    mapping.withArray("projections").addObject().put("node","peer").put("step",1)
        .put("typeCode","PEER").put("resolutionStrategy","CANONICAL_KEY");
    var event=JSON.createObjectNode().put("status","COMPLETE").put("rows",keys.size()+1)
        .put("represented",keys.size()).put("handoffCount",keys.size());
    event.putObject("lot");
    event.putArray("reviews");
    event.putArray("measures");
    event.putArray("excluded").addObject().put("reason","!NOT_A_RECORD").put("count",1);
    var items=new ArrayList<LotGraph.Contribution>();
    for(String value:keys){
      var raw=JSON.createObjectNode().put(key,value).putNull(ref);
      if(items.isEmpty())raw.put(ref,"07");
      if(items.size()==1 && keys.size()==3)raw.put(ref,"99");
      var p=JSON.createObjectNode().put("operation","UPSERT").put("handoffId",value).put("lineageId",value);
      p.putObject("sourceIdentity").put("typeCode",str(mapping.get("scope"),"typeCode")).put("sourceObjectId",value);
      p.putArray("dataAccessLabels");
      p.putObject("lotOccurrence").put("ordinal",items.size()).put("group",str(group,"id")).put("node","record")
          .put("step",0).putArray("indices");
      var values=p.putObject("canonicalPayload");
      for(var leaf:mapping.get("include")){
        var typed=LotValues.lotScalar(reader,raw.get(str(leaf,"field")));
        if(typed!=null)values.set(str(leaf.get("target"),"propertyIri"),typed);
      }
      items.add(new LotGraph.Contribution(UUID.randomUUID(),p,raw));
    }
    return LotParts.build(items,Map.of(),mapping,event);
  }

  @Test void lateCanonicalKeyRequiresUniqueScopedTarget(){
    var k=new LotGraph.Key("a","b","scope",List.of(read("\"01\"")));
    var other=new LotGraph.Key("a","b","elsewhere",k.parts());
    var candidates=new HashMap<LotGraph.Key,Set<UUID>>();
    candidates.put(other,Set.of(UUID.randomUUID()));
    assertThatThrownBy(()->LotGraph.resolve(candidates,k)).hasMessage("NO_MATCH");
    UUID id=UUID.randomUUID();
    candidates.put(k,Set.of(id));
    assertThat(LotGraph.resolve(candidates,k)).isEqualTo(id);
    candidates.put(k,Set.of(id,UUID.randomUUID()));
    assertThatThrownBy(()->LotGraph.resolve(candidates,k)).hasMessage("MULTIPLE_MATCHES");
  }

  @Test void offMeansNoIntakeOrWorker(){
    try(var context=new AnnotationConfigApplicationContext()){
      context.register(LotApi.class,LotContract.class,LotIntake.class,LotPromotion.class,LotServing.class,LotHead.class,LotHeadApi.class,LotCompatibility.class,LotRecovery.class,LotControl.class,LotApprovalApi.class,LotGroupApi.class,LotGroupIntake.class,LotClosure.class);
      context.refresh();
      for(var type:List.of(LotApi.class,LotContract.class,LotIntake.class,LotPromotion.class,LotServing.class,LotHead.class,LotHeadApi.class,LotCompatibility.class,LotRecovery.class,LotControl.class,LotApprovalApi.class,LotGroupApi.class,LotGroupIntake.class,LotClosure.class))
        assertThat(context.getBeanNamesForType(type)).isEmpty();
    }
  }

  @Test void workloadScopeAndTenantBeforeStorage() throws Exception {
    var store=mock(LotIntake.class);
    var api=new LotApi(new RuntimeIntakeAuthorization("tenant-a","ingestion"),store,contract);
    byte[] body=JSON.writeValueAsBytes(outcome("esito"));
    for(String client:List.of("other","ingestion")){
      for(String scope:List.of("udp.candidate.write",LotApi.WRITE)){
        var request=new MockHttpServletRequest();
        TestAuthorization.bind(request,client,"SERVICE",Set.of(scope));
        assertThatThrownBy(()->api.outcome(body,request)).isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(()->api.handoff(body,request)).isInstanceOf(ResponseStatusException.class);
      }
    }
    verifyNoInteractions(store);
  }

  private static JsonNode typedKeys(String reader,List<List<String>> keys){
    var mapping=vector("esempi/bundle-esclusione");
    var group=(ObjectNode)mapping.at("/groups/0");
    var names=group.putArray("key");
    for(int i=0;i<2;i++){
      var leaf=(ObjectNode)mapping.at("/include/"+i);
      if(i==1)leaf.put("reader",reader);
      names.add(str(leaf,"field"));
    }
    var event=JSON.createObjectNode().put("status","COMPLETE").put("rows",keys.size())
        .put("represented",keys.size()).put("handoffCount",keys.size());
    event.putObject("lot");
    for(String empty:List.of("reviews","measures","excluded"))event.putArray(empty);
    var items=new ArrayList<LotGraph.Contribution>();
    for(var key:keys){
      String id="row"+items.size();
      var raw=JSON.createObjectNode();
      var p=JSON.createObjectNode().put("operation","UPSERT").put("handoffId",id).put("lineageId",id);
      p.putObject("sourceIdentity").put("typeCode",str(mapping.get("scope"),"typeCode")).put("sourceObjectId",id);
      p.putArray("dataAccessLabels");
      p.putObject("lotOccurrence").put("ordinal",items.size()).put("group",str(group,"id")).put("node","record")
          .put("step",0).putArray("indices");
      var values=p.putObject("canonicalPayload");
      for(int i=0;i<2;i++){
        var leaf=mapping.at("/include/"+i);
        raw.put(str(leaf,"field"),key.get(i));
        values.set(str(leaf.get("target"),"propertyIri"),LotValues.lotScalar(str(leaf,"reader"),raw.get(str(leaf,"field"))));
      }
      items.add(new LotGraph.Contribution(UUID.randomUUID(),p,raw));
    }
    return LotParts.build(items,Map.of(),mapping,event);
  }

  @Test void aRepeatedKeyIsRecognizedAfterReading(){
    var keys=List.of(List.of("A","7"),List.of("A","07"),List.of("B","7"));
    assertThatThrownBy(()->typedKeys("INTEGER_V1",keys)).isInstanceOf(LotGraph.Unresolved.class).hasMessage("MULTIPLE_MATCHES");
  }

  @Test void aColumnIsNecessaryAfterReading(){
    // Without the first column the two rows are the same number, and without the second the two texts A.
    assertThat(typedKeys("INTEGER_V1",List.of(List.of("A","7"),List.of("B","07"),List.of("A","8"))).get("objects")).hasSize(3);
  }

  @Test void textKeysKeepTheirSpelling(){
    assertThat(typedKeys("IDENTITY",List.of(List.of("A","7"),List.of("A","07"),List.of("B","7"))).get("objects")).hasSize(3);
  }
}
