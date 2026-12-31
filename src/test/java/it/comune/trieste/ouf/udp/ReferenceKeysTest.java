package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.ReferenceIngressTest.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.Test;

class ReferenceKeysTest {
  final String type="https://v.invalid/cabinet";
  final String code=type+"Code";
  final ObjectNode bundle=JSON.createObjectNode();
  final ObjectNode plan=JSON.createObjectNode();
  final ObjectNode group=plan.putArray("groups").addObject().put("roleRef",new UUID(0x4000,0x8000000000000021L).toString())
      .put("group","g").put("scope","LOT");
  final ObjectNode mapping=bundle.putArray("groups").addObject().put("id","g").put("scope","LOT")
      .put("classIri",type).put("action","INCLUDE");

  ReferenceKeysTest(){
    bundle.putArray("projections").addObject().put("node","record").put("classIri",type);
    plan.putArray("nodes");
    component("k",code,"IDENTITY");
    leaf("other","urn:other","IDENTITY","PROPERTY");
  }

  void leaf(String field,String iri,String reader,String role){
    bundle.withArray("include").addObject().put("action","INCLUDE").put("field",field).put("reader",reader)
        .putObject("target").put("node","record").put("role",role).put("propertyIri",iri);
  }
  void component(String field,String iri,String reader){
    mapping.withArray("key").add(field);
    group.withArray("key").addObject().put("field",field).put("type",LotValues.keyType(reader))
        .put("componentRef",new UUID(0x4000,0x8000000000000021L+mapping.get("key").size()).toString());
    leaf(field,iri,reader,"IDENTITY");
  }
  List<ReferenceKeys.Key> keys(){
    return ReferenceKeys.keys(bundle,plan,null);
  }

  @Test void frozenRequestAndPage() throws Exception {
    var q=fixture("keys");
    closed(q.deepCopy().putNull("targetType"),ReferenceWire::keys);
    ReferenceWire.keys(q);
    for(String name:List.of("targetType","targetSourceId","relationIri","cursor")){
      var missing=q.deepCopy();
      missing.remove(name);
      assertThrows(ReferenceWire.Error.class,()->ReferenceWire.keys(missing));
    }
    for(var bad:List.of(q.deepCopy().put("targetSourceId","csv-"+new UUID(0,0)),
        q.deepCopy().put("cursor","a".repeat(513)),q.deepCopy().put("relationIri","relative"),
        q.deepCopy().put("contract","wrong"),q.deepCopy().put("targetType",4)))
      assertThrows(RuntimeException.class,()->ReferenceWire.keys(bad));
    var extra=q.deepCopy();
    extra.withObject("/binding").putObject("spec");
    assertThrows(RuntimeException.class,()->ReferenceWire.keys(extra));
    var page=fixture("keys-page");
    var item=page.at("/items/0");
    var key=keys().getFirst();
    assertEquals(item,key.item(str(item,"sourceId"),str(item,"label")));
    var offer=new ReferenceKeys.Offer(item,str(q.get("binding"),"configurationHash"),null);
    assertEquals(page,ReferenceKeys.page(q,"reader","policy:1",List.of(offer),PageCursor.LOCAL,100));
    assertThrows(ReferenceWire.Error.class,()->ReferencePreview.validate(fixture("preview")));
  }

  @Test void opaqueCursorIsScopedToAuthorizedSnapshotAndExpires() throws Exception {
    var q=fixture("keys");
    var offers=new ArrayList<ReferenceKeys.Offer>();
    for(int i=1;i<=51;i++){
      var item=keys().getFirst().item("csv-"+new UUID(1,i),"Label");
      offers.add(new ReferenceKeys.Offer(item,hash(i),null));
    }
    var cursor=PageCursor.LOCAL;
    var first=ReferenceKeys.page(q,"reader","p",offers,cursor,100);
    assertEquals(50,first.get("items").size());
    assertEquals(first,ReferenceKeys.page(q,"reader","p",offers.reversed(),cursor,100));
    q.put("cursor",str(first,"nextCursor"));
    assertEquals(1,ReferenceKeys.page(q,"reader","p",offers,cursor,999).get("items").size());
    assertThrows(ReferenceWire.Error.class,()->ReferenceKeys.page(q,"reader","p",offers,cursor,1000));
    assertThrows(ReferenceWire.Error.class,()->ReferenceKeys.page(q,"other","p",offers,cursor,101));
    assertThrows(ReferenceWire.Error.class,()->ReferenceKeys.page(q,"reader","p",offers.subList(1,51),cursor,101));
    assertThrows(ReferenceWire.Error.class,()->ReferenceKeys.page(q.put("relationIri","urn:x"),"reader","p",offers,cursor,101));
  }

  @Test void orderedContextAndLexicalIdentity(){
    var first=keys().getFirst();
    assertEquals(List.of(code),first.properties());
    assertFalse(first.properties().contains("urn:other"));
    component("context","urn:context","INTEGER_V1");
    var composite=keys().getFirst();
    assertEquals(List.of(code,"urn:context"),composite.properties());
    assertNotEquals(first.id(),composite.id());
    assertEquals("INTEGER",composite.components().get(1).path("kind").asText());
    var profile=ReferencePreview.comparison(read("""
        {"modes":["identico","identico"],"context":[1],"aliases":[]}
        """));
    var key=profile.project(List.of(read("\"001\""),read("1")),true);
    assertEquals(List.of("001","1"),key.key());
    assertNotEquals(key.key(),profile.project(List.of(read("\"001\""),read("2")),false).key());
    assertNotEquals(key.key(),profile.project(List.of(read("\"1\""),read("1")),false).key());
    ((ObjectNode)bundle.at("/include/0")).put("field","renamed");
    ((ObjectNode)group.at("/key/0")).put("field","renamed");
    mapping.withArray("key").set(0,JSON.getNodeFactory().textNode("renamed"));
    assertEquals(composite.id(),keys().getFirst().id());
  }

  @Test void onlyTheApprovedKeySurvivesEqualPropertyLists() throws Exception {
    var event=fixture("discovery-install");
    var spec=event.withObject("/binding/spec");
    var definition=fixture("active-definition");
    var source=bundle.deepCopy();
    source.withObject("/projections/0").put("classIri",str(definition,"domain"));
    source.withObject("/include/1/target").put("propertyIri",spec.at("/components/0/from").asText());
    var from=new ReferenceRules.Partition("b","g",source,plan,null,null);
    var declaration=JSON.createObjectNode().put("tipo",type);
    declaration.putObject("chiavi").putObject("alt").put("confronto","identico").putArray("campi").add(code);
    var target=new ReferenceRules.Partition("a","h",bundle,plan,declaration,null);
    String approved=fixture("keys-page").requiredAt("/items/0/keyId").asText();
    assertEquals(2,target.keys().size());
    for(var key:target.keys()){
      assertEquals(key,target.key(spec,key.id()));
      assertEquals(key.id(),str(ReferenceRules.translate(event,definition,from,target,key.id()),"keyId"));
    }
    assertEquals(approved,target.key(spec,approved).id());
    group.put("roleRef",new UUID(2,3).toString());
    assertEquals(2,target.keys().size());
    assertNull(target.key(spec,approved));
  }

  @Test void noTechnicalOrIncompleteIdentity(){
    assertTrue(ReferenceKeys.keys(bundle,null,null).isEmpty());
    var target=bundle.withObject("/include/0/target");
    target.put("role","LOCAL_KEY");
    assertTrue(keys().isEmpty());
    target.put("role","IDENTITY");
    component("zone","urn:zone","DATE_ISO_V1");
    ((ObjectNode)group.at("/key/1")).remove("componentRef");
    assertTrue(keys().isEmpty());
  }

  @Test void readersAreAppliedOnBothSidesWithoutReplacingEvidence() throws Exception {
    assertEquals("DATE",ReferenceKeys.kind("DATE_DMY_V1"));
    assertEquals("BOOLEAN",ReferenceKeys.kind("BOOLEAN_IT_V1"));
    assertEquals("DATETIME",ReferenceKeys.kind("DATETIME_ISO_OFFSET_V1"));
    assertNull(ReferenceKeys.kind("VALUE_MAP_V1"));
    var spec=translated();
    spec.putArray("sourceReaders").add("DECIMAL_COMMA_V1");
    spec.putArray("targetReaders").add("DECIMAL_DOT_V1");
    var plan=LotReferenceIndex.parse(spec).plan();
    var citation=plan.citations(JSON.createObjectNode().put(plan.rule().columns().getFirst(),"1,50")).getFirst();
    assertEquals("1,50",citation.text().getFirst().textValue());
    assertEquals(List.of("1.5"),citation.key());
    assertEquals(citation.key(),plan.offer(JSON.createObjectNode().put(plan.key().fields().getFirst(),"1.50")));
  }

  @Test void unrelatedMaterialPropertyCannotBecomeAnInstalledKey() throws Exception {
    var request=fixture("install");
    var spec=request.withObject("/binding/spec");
    spec.withObject("/target").put("type",type);
    spec.withObject("/components/0").put("from",code).put("to","urn:other");
    var definition=fixture("definition").put("domain",type).put("range",type);
    spec.put("definitionHash",hash(definition));
    var p=new ReferenceRules.Partition("a","h",bundle,plan,null,null);
    assertEquals("REFERENCE_COMPONENT_INVALID",assertThrows(ReferenceWire.Error.class,
        ()->ReferenceRules.translate(request,definition,p,p,keys().getFirst().id())).getMessage());
    spec.withObject("/components/0").put("from","urn:other").put("to",code);
    ((ObjectNode)bundle.at("/include/1")).put("reader","INTEGER_V1");
    assertThrows(ReferenceWire.Error.class,()->ReferenceRules.translate(request,definition,p,p,keys().getFirst().id()));
  }

  @Test void noPartialPostingsWithoutAliases(){
    var i=LotReferenceIndex.parse(LotReferencesIndexTest.spec());
    var r=i.plan().rule();
    var rule=new LotReferences.Rule("r","a","b","urn:r","urn:i",false,List.of("f"),";",Set.of(),r.expected(),null,null);
    var plan=new LotReferences.Plan(rule,i.plan().key());
    var values=JSON.createObjectNode().put("f","x;".repeat(1024)+"y");
    var citations=plan.citations(values);
    assertEquals(1,citations.size());
    assertNull(citations.getFirst().key());
    assertEquals(2,plan.citations(values.put("f","x;".repeat(1023)+"y")).size());
  }
}
