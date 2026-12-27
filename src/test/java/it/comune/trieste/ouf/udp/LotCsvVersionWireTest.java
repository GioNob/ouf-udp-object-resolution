package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import java.util.function.BiFunction;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.mock.web.MockHttpServletRequest;

class LotCsvVersionWireTest {
  static JsonNode codes() throws Exception {
    return JSON.readTree(LotCsvVersionWireTest.class.getResourceAsStream("/ouf.csv-version.v1.schema.json"))
        .requiredAt("/$defs/row/properties/group/oneOf/1/enum");
  }

  @Test void independentPositionsKeepTheirClassification() throws Exception {
    var random=new Random(775);
    var example=JSON.readTree(getClass().getResourceAsStream("/csv-version.json")).get(0);
    var plan=new CsvIdentities(example.get("start"));
    ObjectNode group=example.at("/groups/0").deepCopy();
    var items=group.withArray("items");
    items.remove(3); // the fourth position in the vector is already held
    group.put("lastRow",2).put("itemsHash",hash(items));
    UUID seed=new UUID(0,775);
    var baseline=plan.inspect(group,()->seed);
    var candidate=CsvLocalKeyTest.candidate(CsvLocalKeyTest.vector(2).get("revision1"));
    var asset=(ObjectNode)candidate.get("asset");
    for(var reason:codes())for(int trial=0;trial<8;trial++){
      int pos=random.nextInt(items.size());
      var changed=group.deepCopy();
      var row=(ObjectNode)changed.get("items").get(pos);
      row.set("group",reason);
      row.putArray("nodes");
      if(!"!NODE_IDENTITY_AMBIGUOUS".equals(reason.asText()))row.putNull("identity");
      changed.put("itemsHash",hash(changed.get("items")));
      var actual=plan.inspect(changed,()->seed);
      String expected=switch(reason.asText()){
        case "!NOT_A_RECORD" -> "OTHER";
        case "!IDENTICAL_COPY" -> "COPY";
        default -> "HELD";
      };
      assertEquals(expected,actual.rows().get(pos).path("kind").asText());
      for(int i=0;i<items.size();i++)if(i!=pos)assertTrue(baseline.rows().get(i).equals(actual.rows().get(i)));
      var slots=JSON.createArrayNode();
      for(var slot:baseline.slots())if(slot.path("pos").asInt()!=pos)slots.add(slot);
      assertTrue(slots.equals(actual.slots()));
      asset.withArray("rowGroups").set(0,reason);
      LotOccurrence.verifyAsset(candidate,asset);
    }
  }

  @Test void mixedFileTransmitsMissingKeyWithoutIdentity() throws Exception {
    var runtime=new LotRuntimeTest();
    runtime.owner=mock(PublishedRuntimeConfiguration.class);
    runtime.contract=new LotContract(new FrozenContractValidator(JSON));
    runtime.contract.linksChoice=true;
    var csv=new CsvLotFixture(runtime,"part-0",4,SOURCE,1,null);
    csv.asset.withArray("rowGroups").set(0,JSON.getNodeFactory().textNode("!NODE_IDENTITY_AMBIGUOUS"));
    csv.asset.withArray("rowGroups").set(1,JSON.getNodeFactory().textNode("!KEY_MISSING"));
    var answer=JSON.readTree(getClass().getResourceAsStream("/csv-version.json")).at("/0/result");
    compact(csv,null,(op,body)->{
      if("group".equals(op)){
        assertTrue(body.at("/items/1/identity").isNull());
        assertTrue(body.at("/items/0/identity").isObject());
      }
      return answer;
    });
  }

  @Test @EnabledIfSystemProperty(named="csv.check.file",matches=".+")
  void onboardingCheck() throws Exception {
    var candidate=decode(Files.readAllBytes(Path.of(System.getProperty("csv.check.file"))));
    CodelistExchange.CHECK_U.request(candidate);
    LotOccurrence.verifyAsset(candidate,candidate.required("asset"));
    ((ObjectNode)candidate.at("/asset/version")).put("extra",true);
    assertThrows(CsvComparison.Refusal.class,()->CodelistExchange.CHECK_U.request(candidate));
  }

  @Test void v1CheckWithCompactAsset() throws Exception {
    ObjectNode check=CodelistExchangeTest.vectors().at("/CHECK_U/request/body").deepCopy();
    vocabularyAsset(check);
    assertEquals(check,decode(CodelistExchange.CHECK_U.request(check)));
    // A compact request must never relax the document used for the next ordinary file.
    ((ObjectNode)check.get("asset")).remove("version");
    assertThrows(FrozenContractValidator.ContractViolation.class,()->CodelistExchange.CHECK_U.request(check));
  }

  static void vocabularyAsset(ObjectNode check) throws Exception {
    ObjectNode compact=JSON.readTree(LotCsvVersionWireTest.class.getResourceAsStream("/csv-version.json"))
        .at("/0/candidate/asset").deepCopy();
    var asset=check.get("asset");
    compact.set("fileHash",asset.get("fileHash"));
    compact.set("unitProfileRef",asset.get("unitProfileRef"));
    compact.put("rows",asset.get("rowHashes").size()).put("rowHashesHash",hash(asset.get("rowHashes")))
        .put("rowGroupsHash",hash(asset.get("rowGroups")));
    var plan=(ObjectNode)compact.at("/version/identityPlan");
    plan.putArray("nodes");
    ((ObjectNode)plan.at("/groups/0/key/0")).put("field","sigla");
    ((ObjectNode)compact.get("version")).put("identityPlanHash",hash(plan));
    check.set("asset",compact);
    LotOccurrence.verifyAsset(check,compact);
  }

  static final String SOURCE="csv-10000000-0000-4000-8000-000000000001";
  record Base(CsvLotFixture csv,JsonNode start,JsonNode result,JsonNode event){}

  /** Owner-side protocol. The lists only travel in groups, never in the CHECK or the installation. */
  static ObjectNode compact(CsvLotFixture csv,Base previous,BiFunction<String,JsonNode,JsonNode> call){
    var mapping=csv.mapping;
    var start=JSON.createObjectNode().put("contract","ouf.csv-version.v1").put("practiceRef",csv.practice)
        .put("requestHash",hash(csv.practice)).put("choicesHash",hash(List.of())).put("rows",csv.rows.size())
        .put("confirmUncertainCessations",false);
    for(String name:List.of("tenant","sourceId","typeCode"))start.set(name,mapping.get("scope").get(name));
    for(String name:List.of("profileHash","basisHash","planHash"))start.set(name,mapping.at("/model/binding").get(name));
    start.set("revision",mapping.at("/model/revision"));
    start.set("partitionKey",csv.query.get("partitionKey"));
    var labels=csv.asset.remove("rowGroups");
    var hashes=csv.asset.remove("rowHashes");
    start.put("rowHashesHash",hash(hashes)).put("rowGroupsHash",hash(labels));
    start.setAll(csv.asset);
    var plan=start.putObject("identityPlan");
    plan.putArray("correspondences");
    var retired=plan.putObject("retired");
    retired.putArray("nodes");
    retired.putArray("groups");
    String root=new UUID(1,1).toString();
    plan.putArray("groups").addObject().put("group","all").put("roleRef",root).put("scope","LOT")
        .putArray("key").addObject().put("field","sigla").put("componentRef",new UUID(2,1).toString()).put("type","TEXT");
    var nodes=plan.putArray("nodes");
    String parent=root;
    for(var node:mapping.get("nodes")){
      String role=new UUID(3,nodes.size()+1).toString();
      var link=nodes.addObject().put("node",str(node,"id")).put("step",1).put("roleRef",role).put("parentRoleRef",parent)
          .put("propertyIri","urn:related").put("direction","INVERSE");
      if(node.at("/path/0").has("recordGroup"))link.put("recordGroup","all").putArray("key")
          .addObject().put("field","titolo").put("componentRef",new UUID(2,2).toString()).put("type","TEXT");
      else link.put("resolutionStrategy","OCCURRENCE").put("singlePerParent",true);
      parent=role;
    }
    start.put("identityPlanHash",hash(plan));
    var dest=start.putObject("destination").put("mode","NEW");
    if(previous!=null){
      dest.put("mode","REPLACE").put("sourceId",SOURCE).put("basePracticeRef",previous.csv.practice)
          .put("basePublicationRef",previous.csv.ref);
      start.put("baseSequenceNo",previous.event.at("/lot/sequenceNo").asInt())
          .put("baseGenerationRef",str(previous.result,"generationRef")).put("baseOutcomeHash",str(previous.event,"outcomeHash"));
      ObjectNode continuity=start.putObject("continuity").setAll(dest);
      continuity.remove("mode");
      for(String k:List.of("tenant","identityPlanHash","planHash"))continuity.set(k,previous.start.get(k));
      continuity.set("baseOutcomeHash",start.get("baseOutcomeHash"));
      continuity.set("decisionId",previous.csv.candidate.at("/evidence/thsApproval/decisionId"));
    }
    String ref=str(call.apply("start",start),"comparisonRef");
    var pairs=JSON.createArrayNode();
    for(int first=0;first<labels.size();first+=500){
      int last=Math.min(first+500,labels.size())-1;
      var group=JSON.createObjectNode().put("comparisonRef",ref).put("groupNo",pairs.size()+1)
          .put("firstRow",first).put("lastRow",last);
      var items=group.putArray("items");
      for(int i=first;i<=last;i++){
        var row=items.addObject().put("ordinal",i);
        row.set("group",labels.get(i));
        row.set("rowHash",hashes.get(i));
        if("!KEY_MISSING".equals(labels.get(i).asText()))row.putNull("identity");
        else row.putObject("identity").put("roleRef",root).put("scope","LOT").putArray("parts")
            .addObject().put("type","TEXT").set("value",csv.rows.get(i).get("sigla"));
        var live=row.putArray("nodes");
        if("all".equals(labels.get(i).asText()))for(var node:nodes){
          var child=live.addObject().putNull("identity");
          if(node.has("recordGroup"))child.putObject("identity").put("roleRef",root).put("scope","LOT")
              .putArray("parts").addObject().put("type","TEXT").set("value",csv.rows.get(i).get("titolo"));
          for(String k:List.of("node","step","roleRef"))child.set(k,node.get(k));
        }
      }
      group.put("itemsHash",hash(items));
      call.apply("group",group);
      pairs.addObject().put("groupNo",group.get("groupNo").intValue()).set("itemsHash",group.get("itemsHash"));
    }
    var finish=JSON.createObjectNode().put("comparisonRef",ref).put("groupCount",pairs.size()).put("groupsHash",hash(pairs));
    var result=call.apply("finish",finish);
    assertEquals("READY",result.path("state").asText());
    var asset=csv.asset;
    asset.setAll(finish);
    asset.remove("comparisonRef");
    for(String k:List.of("rows","rowHashesHash","rowGroupsHash"))asset.set(k,start.get(k));
    ObjectNode v=asset.putObject("version").setAll(dest);
    v.put("comparisonRef",ref).put("comparisonHash",str(result,"comparisonHash"));
    for(String k:List.of("identityPlan","identityPlanHash","confirmUncertainCessations"))v.set(k,start.get(k));
    if(previous!=null){
      for(String k:List.of("baseSequenceNo","baseGenerationRef","baseOutcomeHash"))v.set(k,start.get(k));
      var counts=result.required("counts");
      v.put("confirmReplacement",counts.required("recognized").intValue()==0 && counts.required("ceased").intValue()>0)
          .set("visibilityBase",result.get("visibilityBase"));
    }
    var counts=v.putObject("confirmedCounts");
    for(String k:List.of("new","recognized","returned","kept","heldRows","ceased"))counts.set(k,result.get("counts").get(k));
    csv.candidate.set("asset",asset.deepCopy());
    return start;
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void versionedDeliveriesUseTheApprovedIdentities(boolean references) throws Exception {
    var runtime=new LotRuntimeTest();
    runtime.owner=mock(PublishedRuntimeConfiguration.class);
    runtime.contract=new LotContract(new FrozenContractValidator(JSON));
    runtime.contract.linksChoice=true;
    var schema=JSON.readTree(getClass().getResourceAsStream("/ouf.csv-version.v1.schema.json"));
    var examples=JSON.readTree(getClass().getResourceAsStream("/csv-version.json"));
    var validator=new FrozenContractValidator(JSON);
    Base previous=null;
    for(int sequence=1;sequence<=2;sequence++){
      var csv=new CsvLotFixture(runtime,"part-0",4,SOURCE,sequence,references?LotCsvHeldRowsTest::reference:null);
      var labels=csv.asset.get("rowGroups");
      ObjectNode answer=examples.get(sequence-1).get("result").deepCopy();
      answer.put("generationRef",UUID.randomUUID().toString());
      answer.putObject("counts").put("recognized",0).put("new",4).put("kept",0).put("heldRows",0).put("returned",0).put("ceased",0);
      var pages=new ArrayList<CsvComparison.Resolved>();
      var plan=new CsvIdentities[1];
      var prior=previous;
      var manifest=JSON.createArrayNode();
      var start=compact(csv,prior,(op,body)->{
        validator.validateFragment(schema,op,body);
        if("group".equals(op))manifest.add(((ObjectNode)body).deepCopy().retain("groupNo","itemsHash"));
        if("finish".equals(op))assertEquals(hash(manifest),str(body,"groupsHash"));
        if("start".equals(op)){
          plan[0]=new CsvIdentities(body);
          plan[0].continuity(prior==null?null:prior.start());
        }
        if("group".equals(op))for(var s:plan[0].inspect(body,UUID::randomUUID).slots())
          pages.add(new CsvComparison.Resolved(s.get("pos").asInt(),UUID.fromString(str(s,"role_id")),
              "REFERENCE".equals(s.path("kind").asText())?null:UUID.randomUUID(),s.path("canonical").textValue()));
        return answer;
      });
      LotCompatibility.verifyCandidate(decode(JSON.writeValueAsBytes(csv.candidate)),runtime.contract);
      csv.commonRaw=mock(LakeCatalogRepository.LakeObject.class);
      when(csv.commonRaw.id()).thenReturn(UUID.randomUUID());
      csv.prepare(sequence,previous==null?null:LotBuild.visible(previous.event()),labels);
      var registry=mock(CsvComparison.class);
      when(registry.resolve(any(),anyString(),eq(0),eq(4),any(),eq(true))).thenReturn(pages);
      var application=new CsvApplication(registry,null,csv.asset,hash(csv.candidate),csv.mapping,csv.outcome);
      var items=new ArrayList<LotGraph.Contribution>();
      for(var d:csv.deliveries){
        var p=d.get("payload");
        int i=p.at("/lotOccurrence/ordinal").asInt(),step=p.at("/lotOccurrence/step").asInt();
        var c=new LotGraph.Contribution(UUID.randomUUID(),p,csv.rows.get(i));
        var resolved=application.apply(c);
        items.add(resolved);
        if(step==0 || !references)assertEquals(pages.get(2*i+step).id(),resolved.urban());
        if(step==0)assertThrows(CsvComparison.Refusal.class,()->application.apply(
            new LotGraph.Contribution(c.urban(),p,csv.rows.get((i+1)%4))));
      }
      var graph=new LotGraph(csv.mapping,csv.outcome,JSON.createObjectNode(),
          csv.candidate.at("/evidence/model/source/projection/columns"));
      graph.versioned=true;
      graph.prepareIdentities(items);
      var document=graph.build(items);
      assertEquals(references?4:8,document.get("objects").size());
      for(var slot:pages)if(slot.id()!=null)assertTrue(document.get("objects").has(slot.id().toString()));
      previous=new Base(csv,start,answer,csv.outcome);
    }
  }

  @Test void compactCheckIsClosedAndGated() throws Exception {
    var runtime=new LotRuntimeTest();
    runtime.owner=mock(PublishedRuntimeConfiguration.class);
    runtime.contract=new LotContract(new FrozenContractValidator(JSON));
    runtime.contract.linksChoice=true;
    var csv=new CsvLotFixture(runtime,"part-0",4,SOURCE,1,null);
    var schema=JSON.readTree(getClass().getResourceAsStream("/ouf.csv-version.v1.schema.json"));
    var validator=new FrozenContractValidator(JSON);
    var result=JSON.readTree(getClass().getResourceAsStream("/csv-version.json")).at("/0/result");
    compact(csv,null,(op,body)->{
      validator.validateFragment(schema,op,body);
      return result;
    });
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.require(any(),anyString(),eq(SOURCE),nullable(String.class))).thenReturn(LotRuntimeTest.TENANT);
    var gate=new LotCompatibility(auth,runtime.contract,runtime.owner,null,null);
    byte[] wire=JSON.writeValueAsBytes(csv.candidate);
    assertEquals("CSV_VERSION_DISABLED",assertThrows(CsvComparison.Refusal.class,
        ()->gate.checkMapping(wire,new MockHttpServletRequest())).getMessage());
    LotCompatibility.verifyCandidate(decode(wire),runtime.contract);
    when(auth.ownerBound(any())).thenReturn(true);
    gate.ownerClient=mock(CsvOwnerClient.class);
    gate.versions=mock(CsvComparison.class);
    when(gate.versions.checkCandidate(any(),eq(hash(csv.candidate)),any())).thenThrow(new CsvComparison.Wait(17));
    var wait=assertThrows(CsvComparison.Wait.class,()->gate.checkMapping(wire,new MockHttpServletRequest()));
    assertEquals("17",gate.csvWait(wait).getHeaders().getFirst("Retry-After"));
    ((ObjectNode)csv.candidate.get("asset")).putArray("rowGroups");
    assertThrows(CsvComparison.Refusal.class,()->LotCompatibility.verifyCandidate(csv.candidate,runtime.contract));
  }
}
