package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

class LotCsvVersionTest extends LotPostgresContext {
  static final String CLEAR="""
      truncate ouf_udp.csv_source,ouf_udp.csv_input,ouf_udp.csv_slot,ouf_udp.csv_identity,ouf_udp.csv_member,
        ouf_udp.csv_support,ouf_udp.csv_last_root,ouf_udp.csv_effect cascade""";
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;
  @Autowired FrozenContractValidator validator;
  JsonNode examples;
  Instant now;
  CsvComparison service;
  final Queue<UUID> ids=new ArrayDeque<>();
  final CsvComparison.Access access=(op,start,page)->{
    for(var x:examples)if(x.at("/start/baseSequenceNo").equals(start.path("baseSequenceNo")))
      return x.at("/result/visibilityBase");
    return examples.at("/1/result/visibilityBase");
  };

  @BeforeEach void setup() throws Exception {
    try(var in=getClass().getResourceAsStream("/csv-version.json")){examples=JSON.readTree(in);}
    db.execute(CLEAR);
    service=new CsvComparison(db,tx,validator,()->now,()->ids.isEmpty()?UUID.randomUUID():ids.remove(),146800);
    now=Instant.parse(str(examples.at("/0/opened"),"openedAt"));
  }

  JsonNode call(String op,JsonNode input){return service.call(op,input,access);}
  static void same(JsonNode expected,JsonNode actual){
    // Avoid rendering confidential messages in assertion diagnostics.
    assertTrue(canonicalText(expected).equals(canonicalText(actual)));
  }

  @Test void contractSequence() {
    var known=new HashSet<String>();
    for(var x:examples){
      now=Instant.parse(str(x.get("opened"),"openedAt"));
      UUID ref=UUID.fromString(str(x.get("opened"),"comparisonRef"));
      ids.add(ref);
      for(var o:x.get("objects"))if(o.path("sequenceNo").asInt()==x.at("/receipt/sequenceNo").asInt()){
        boolean fresh=known.add(str(o,"id"));
        ids.add(fresh?UUID.fromString(str(o,"id")):UUID.randomUUID());
        ids.add(fresh?UUID.fromString(o.at("/linkedIds/0").asText()):UUID.randomUUID());
      }
      same(x.get("opened"),call("start",x.get("start")));
      for(var g:x.get("groups"))same(x.get("progress"),call("group",g));
      same(x.get("progress"),call("resume",x.get("resume")));
      same(x.get("result"),call("finish",x.get("finish")));
      for(String op:List.of("lookup","start","resume","finish"))same(x.get("result"),call(op,x.get(op)));
      same(x.get("result"),call("group",x.at("/groups/0")));
      ObjectNode query=x.get("differences").deepCopy();
      for(var page:x.get("pages")){
        same(page,call("differences",query));
        query.set("offset",page.get("nextOffset"));
      }
      same(x.get("listGroup"),call("lists",x.get("lists")));
      String hash=str(x,"candidateHash");
      same(x.get("result"),service.checkCandidate(x.get("candidate"),hash,access));
      same(x.get("bound"),service.bind(x.get("candidate"),x.get("installAsset"),hash,access));
      var resolved=service.resolve(ref,hash,0,1000,access);
      for(var o:x.get("objects")){
        if(o.get("sequenceNo").asInt()!=x.at("/receipt/sequenceNo").asInt())continue;
        var matches=resolved.stream().filter(r->r.ordinal()==o.get("ordinal").asInt()).toList();
        assertEquals(2,matches.size());
        assertEquals(str(o,"id"),matches.getFirst().id().toString());
        assertEquals(o.at("/linkedIds/0").asText(),matches.getLast().id().toString());
      }
      var pub=new CsvComparison.Publication(UUID.fromString(x.at("/applied/generationRef").asText()),
          UUID.fromString(x.at("/receipt/lotId").asText()),str(x,"outcomeHash"));
      same(x.get("applied"),service.promote(ref,hash,pub,access,()->{}));
      same(x.get("applied"),service.promote(ref,hash,pub,access,()->fail("duplicate publication")));
      same(x.get("applied"),call("lookup",x.get("lookup")));
      assertEquals(x.get("objects").size()*2,db.queryForObject(
          "select count(*) from ouf_udp.csv_member where generation=?",Integer.class,pub.generation()));
      assertTrue(ids.isEmpty());
    }
  }

  @Test void absenceDoesNotResetDeadlineOrProgressAndRevocationIsFinal(){
    var x=examples.get(0);
    ids.add(UUID.fromString(x.at("/lookup/comparisonRef").asText()));
    call("start",x.get("start"));
    call("group",x.at("/groups/0"));
    now=now.plus(Duration.ofHours(30));
    assertThrows(CsvComparison.Wait.class,()->service.call("lookup",x.get("lookup"),(o,s,p)->{throw new CsvComparison.Wait(90);}));
    same(x.get("progress"),call("resume",x.get("resume")));
    var result=service.call("lookup",x.get("lookup"),(o,s,p)->{throw new CsvComparison.Revoked("CSV_WITHDRAWN");});
    assertEquals("BLOCKED",result.path("state").asText());
    same(result,call("finish",x.get("finish")));
  }

  @Test void concurrentOpeningAndExpiry() throws Exception {
    var x=examples.get(0);
    var replica=new CsvComparison(db,tx,validator,()->now,UUID::randomUUID,10000);
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      Future<JsonNode> a=pool.submit(()->call("start",x.get("start")));
      Future<JsonNode> b=pool.submit(()->replica.call("start",x.get("start"),access));
      same(a.get(),b.get());
      now=now.plus(Duration.ofDays(7));
      var expired=call("start",x.get("start"));
      assertEquals("EXPIRED",expired.path("state").asText());
      same(expired,replica.call("start",x.get("start"),access));
    }
  }

  @Test void immutableMessagesAndDeniedReplay(){
    var x=examples.get(0);
    ids.add(UUID.fromString(x.at("/lookup/comparisonRef").asText()));
    call("start",x.get("start"));
    ObjectNode different=x.get("start").deepCopy();
    different.put("fileHash",hash("changed"));
    assertEquals("CSV_DRIFT",assertThrows(CsvComparison.Refusal.class,()->call("start",different)).getMessage());
    call("group",x.at("/groups/0"));
    ObjectNode group=x.at("/groups/0").deepCopy();
    ((ObjectNode)group.at("/items/0")).put("rowHash",hash("other"));
    group.put("itemsHash",hash(group.get("items")));
    assertEquals("CSV_GROUP_CONFLICT",assertThrows(CsvComparison.Refusal.class,()->call("group",group)).getMessage());
    var denied=assertThrows(CsvComparison.Refusal.class,()->service.call("lookup",x.get("lookup"),(o,s,p)->{
      throw new CsvComparison.Refusal("CSV_AUTHORITY");
    }));
    assertEquals("CSV_AUTHORITY",denied.getMessage());
    same(x.get("result"),call("finish",x.get("finish")));
    assertThrows(CsvComparison.Refusal.class,()->service.call("differences",x.get("differences"),(o,s,page)->{
      if(page!=null)throw new CsvComparison.Refusal("CSV_AUTHORITY");
      return JSON.getNodeFactory().nullNode();
    }));
    same(x.get("result"),call("lookup",x.get("lookup")));
    same(x.at("/pages/0"),call("differences",x.get("differences")));
    assertEquals("BLOCKED",service.call("differences",x.get("differences"),(o,s,page)->{
      if(page!=null)throw new CsvComparison.Revoked("CSV_AUTHORITY");
      return JSON.getNodeFactory().nullNode();
    }).path("state").asText());
    assertEquals("BLOCKED",call("lookup",x.get("lookup")).path("state").asText());
    same(x.get("result"),read(db.queryForObject("select frozen from ouf_udp.csv_comparison",String.class)));
  }

  private ObjectNode plan(String json){
    ObjectNode plan=examples.at("/0/start/identityPlan").deepCopy();
    plan.setAll((ObjectNode)read(json.replace("'","\"")));
    return plan;
  }
  private void continues(String code,ObjectNode next,ObjectNode previous){
    ObjectNode start=examples.at("/0/start").deepCopy(), old=start.deepCopy();
    start.set("identityPlan",next);
    start.put("identityPlanHash",hash(next));
    old.set("identityPlan",previous);
    if(code==null)new CsvIdentities(start).continuity(old);
    else assertEquals(code,assertThrows(CsvComparison.Refusal.class,()->new CsvIdentities(start).continuity(old)).getMessage());
  }

  private String entry(String section){return examples.at("/0/start/identityPlan/"+section+"/0").toString();}
  private static String part(int n,String field){
    return "{'componentRef':'30000000-0000-4000-8000-00000000000"+n+"',"+field+"}";
  }
  private String group(String key){
    return "{'group':'added','roleRef':'"+str(examples.at("/0/start/identityPlan/groups/0"),"roleRef")+"','scope':'LOT','key':["+key+"]}";
  }

  @Test void linkedKeyKeepsItsTypeAcrossRelationsAndRetirement(){
    var before=plan("{}");
    var node=(ObjectNode)before.at("/nodes/0");
    node.remove("singlePerParent");
    node.put("resolutionStrategy","CANONICAL_KEY").put("identityScope","LOT").put("optionalKey",false);
    node.putArray("key").addObject().put("componentRef","30000000-0000-4000-8000-000000000001")
        .put("field","amount").put("type","NUMBER");
    var retired=plan("{'nodes':[]}");
    ((ObjectNode)retired.get("retired")).putArray("nodes").add(node);
    continues(null,retired,before);
    var next=retired.deepCopy();
    var other=node.deepCopy().put("node","other").put("propertyIri","urn:test:other")
        .put("roleRef","30000000-0000-4000-8000-000000000002");
    var part=(ObjectNode)other.at("/key/0");
    part.put("componentRef","30000000-0000-4000-8000-000000000003");
    next.putArray("nodes").add(other);
    for(var previous:List.of(before,retired)){
      part.put("type","NUMBER");
      continues(null,next,previous);
      part.put("type","DATE");
      continues("CSV_KEY_CHANGE",next,previous);
    }
  }

  /** The same cases as the verifier of the contract. */
  @Test void theModelGrowsAndKnownRolesAreNeverForgotten(){
    String root=str(examples.at("/0/start/identityPlan/groups/0"),"roleRef"),all=entry("groups"),detail=entry("nodes");
    String code="'field':'code','type':'TEXT'",added=group(part(1,code));
    String other=detail.replace("urn:test:detail","urn:test:other").replace("\"node\":\"detail\"","\"node\":\"added\"")
        .replace(str(examples.at("/0/start/identityPlan/nodes/0"),"roleRef"),"30000000-0000-4000-8000-000000000002");
    var base=plan("{}");
    var grown=plan("{'groups':["+all+","+added+"],'nodes':["+detail+","+other+"]}");
    var less=plan("{'groups':["+added+"],'nodes':["+other+"],'retired':{'groups':["+all+"],'nodes':["+detail+"]}}");
    continues(null,base,base);
    continues(null,grown,base);
    continues(null,less,grown);
    continues(null,less,less);
    continues(null,grown,less);
    // A confirmed name reaches the retired entries too.
    String rename="{'correspondences':[{'kind':'RENAME','from':'code','to':'identifier','decisionRef':'"+root+"'}],";
    var named=(ObjectNode)read(less.toString().replace("\"code\"","\"identifier\""));
    named.setAll((ObjectNode)read((rename+"'x':0}").replace("'","\"")));
    named.remove("x");
    continues(null,named,less);
    var forgotten=less.deepCopy();
    ((ObjectNode)forgotten.get("retired")).putArray("nodes");
    continues("CSV_KEY_CHANGE",forgotten,grown);
    String composite=group(part(1,code)+","+part(3,"'field':'title','type':'TEXT'"));
    continues(null,plan("{'groups':["+all+","+composite+"]}"),base);
    for(String bad:List.of(
        "{'retired':{'groups':["+added+"],'nodes':[]}}",
        "{'groups':["+all+","+group(part(1,"'field':'title','type':'TEXT'"))+"]}",
        "{'groups':["+group(part(1,"'field':'code','type':'NUMBER'"))+"],'retired':{'groups':["+all+"],'nodes':[]}}",
        "{'groups':["+composite+"],'retired':{'groups':["+all+"],'nodes':[]}}",
        "{'nodes':["+other.replace("urn:test:other","urn:test:detail")+"]}"))
      continues("CSV_KEY_CHANGE",plan(bad),base);
    continues("CSV_ROLE",plan("{'retired':{'groups':[],'nodes':["+detail+"]}}"),base);
    continues("CSV_ROLE",plan("{'nodes':["+other.replace("urn:test:other","urn:test:detail")
        +"],'retired':{'groups':[],'nodes':["+detail+"]}}"),base);
  }

  @Test void theNumberOfLinkedObjectsIsProvedForEachVersion(){
    continues(null,plan("{'nodes':["+entry("nodes").replace("\"singlePerParent\":true","\"singlePerParent\":false")+"]}"),plan("{}"));
  }

  @Test void anAbsentVersionDoesNotHideAnotherKey(){
    String root=str(examples.at("/0/start/identityPlan/groups/0"),"roleRef"),all=entry("groups"),detail=entry("nodes");
    String code="'field':'code','type':'TEXT'",added=group(part(1,code));
    String other=detail.replace("urn:test:detail","urn:test:other").replace("\"node\":\"detail\"","\"node\":\"added\"")
        .replace(str(examples.at("/0/start/identityPlan/nodes/0"),"roleRef"),"30000000-0000-4000-8000-000000000002");
    var base=plan("{}");
    String numeric=added.replace("added","numeric").replace("'code'","'number'").replace("TEXT","NUMBER");
    var wide=plan("{'groups':["+all+","+numeric+"]}");
    var parted=plan("{'retired':{'groups':["+numeric+"],'nodes':[]}}");
    continues(null,wide,base);
    continues(null,parted,wide);
    continues(null,wide,parted);
    String textual=group(part(1,"'field':'number','type':'TEXT'")+","+part(3,code));
    continues("CSV_KEY_CHANGE",plan("{'groups':["+all+","+textual.replace("added","numeric")+"]}"),parted);
    continues("CSV_KEY_CHANGE",plan("{'groups':["+all+","+textual+"],'retired':{'groups':["+numeric+"],'nodes':[]}}"),parted);
    java.util.function.BiFunction<String,String,String> keyed=(field,type)->other.replace("OCCURRENCE","CANONICAL_KEY")
        .replace("\"singlePerParent\":true","'identityScope':'LOT','optionalKey':false,'key':["
            +part(8,"'field':'"+field+"','type':'"+type+"'")+"]");
    String link=keyed.apply("note","TEXT");
    var linked=plan("{'nodes':["+detail+","+link+"]}");
    var unlinked=plan("{'retired':{'groups':[],'nodes':["+link+"]}}");
    continues(null,linked,base);
    continues(null,unlinked,linked);
    continues(null,linked,unlinked);
    for(String changed:List.of(keyed.apply("note","NUMBER"),keyed.apply("title","TEXT"),other))
      continues("CSV_KEY_CHANGE",plan("{'nodes':["+detail+","+changed+"]}"),unlinked);
    // The name of a retired key does not pass to another column.
    var taken=unlinked.deepCopy();
    taken.withArray("correspondences").addObject().put("kind","RENAME").put("from","title").put("to","note").put("decisionRef",root);
    continues("CSV_KEY_CHANGE",taken,unlinked);
  }

  @Test void sharedKeyAndNestedOccurrence(){
    var x=examples.get(0);
    ObjectNode start=x.get("start").deepCopy();
    ObjectNode group=x.at("/groups/0").deepCopy();
    ObjectNode def=(ObjectNode)start.at("/identityPlan/nodes/0");
    ObjectNode child=def.deepCopy();
    child.put("parentRoleRef",str(def,"roleRef")).put("roleRef",UUID.randomUUID().toString()).put("step",2);
    ((com.fasterxml.jackson.databind.node.ArrayNode)start.at("/identityPlan/nodes")).add(child);
    def.remove("singlePerParent");
    def.put("resolutionStrategy","CANONICAL_KEY").put("identityScope","LOT").put("optionalKey",false);
    def.set("key",start.at("/identityPlan/groups/0/key"));
    start.put("identityPlanHash",hash(start.get("identityPlan")));
    for(var row:group.get("items"))if(!row.get("nodes").isEmpty()){
      ObjectNode link=(ObjectNode)row.at("/nodes/0");
      var nodes=(com.fasterxml.jackson.databind.node.ArrayNode)row.get("nodes");
      nodes.add(link.deepCopy().put("roleRef",str(child,"roleRef")).put("step",2));
      ObjectNode key=group.at("/items/0/identity").deepCopy();
      link.set("identity",key.put("roleRef",str(def,"roleRef")));
    }
    group.put("itemsHash",hash(group.get("items")));
    ids.add(UUID.fromString(str(group,"comparisonRef")));
    call("start",start);
    var progress=call("group",group);
    ObjectNode finish=x.get("finish").deepCopy();
    finish.put("groupsHash",hash(progress.get("received")));
    var ready=call("finish",finish);
    ObjectNode candidate=x.get("candidate").deepCopy();
    var asset=(ObjectNode)candidate.get("asset");
    asset.set("groupsHash",finish.get("groupsHash"));
    var version=(ObjectNode)asset.get("version");
    version.set("identityPlan",start.get("identityPlan"));
    version.set("identityPlanHash",start.get("identityPlanHash"));
    version.set("comparisonHash",ready.get("comparisonHash"));
    String digest=hash(candidate);
    service.bind(candidate,asset,digest,access);
    var ref=UUID.fromString(str(group,"comparisonRef"));
    var resolved=service.resolve(ref,digest,0,100,access);
    assertEquals(9,resolved.size());
    assertEquals(5,resolved.stream().map(CsvComparison.Resolved::id).distinct().count());
    assertEquals(0,db.queryForObject("select count(*) from ouf_udp.csv_identity",Integer.class));
    var pub=new CsvComparison.Publication(UUID.randomUUID(),UUID.randomUUID(),str(x,"outcomeHash"));
    service.promote(ref,digest,pub,access,()->{});
    assertEquals(5,db.queryForObject("select count(*) from ouf_udp.csv_member",Integer.class));
    assertEquals(6,db.queryForObject("select count(*) from ouf_udp.csv_support",Integer.class));
    for(String kind:List.of("parent_id is null","parent_id is not null")){
      assertThrows(org.springframework.dao.DataIntegrityViolationException.class,()->db.update("""
          insert into ouf_udp.csv_identity(source,object_id,role_id,parent_id,digest,canonical)
          select source,gen_random_uuid(),role_id,parent_id,digest,canonical from ouf_udp.csv_identity where
          """+kind+" limit 1"));
    }
  }
}
