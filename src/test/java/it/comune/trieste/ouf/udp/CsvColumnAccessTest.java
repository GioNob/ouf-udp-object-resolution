package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.jdbc.core.simple.JdbcClient;

class CsvColumnAccessTest {
  static final String CODE="urn:fixture:prisma:sigla", TITLE="urn:fixture:prisma:titolo";
  private final LotRuntimeTest runtime=new LotRuntimeTest();
  private CsvLotFixture csv;

  @BeforeEach void setup() throws Exception {
    runtime.contract=new LotContract(new FrozenContractValidator(JSON));
    runtime.owner=mock(PublishedRuntimeConfiguration.class);
    csv=new CsvLotFixture(runtime,"partition",false,Set.of("titolo"));
  }

  static void swap(JsonNode publication){
    var policies=publication.get("dataAccessPolicies");
    var before=CsvColumnAccess.handoffLabels(policies);
    assertThat(policies.size()).isEqualTo(3);
    assertThat(policies.get(1).get("label")).isNotEqualTo(policies.get(2).get("label"));
    ((ObjectNode)policies.get(1)).put("label","OPEN");
    ((ObjectNode)policies.get(2)).put("label","RESTRICTED");
    assertThat(CsvColumnAccess.handoffLabels(policies)).isEqualTo(before);
  }

  @Test void contract129IncludesOnlyApprovedProperties() throws Exception {
    for(var opened:List.of(Set.<String>of(),Set.of("titolo"),Set.of("sigla","titolo"))){
      var sample=new CsvLotFixture(runtime,"partition",false,opened);
      LotCompatibility.verifyCandidate(sample.candidate,runtime.contract);
      LotOccurrence.verifyProfile(sample.candidate.at("/evidence/model/source"),10000);
      LotCompatibility.nativePins(sample.mapping,runtime.owner.lotPublication(sample.mapping));
    }
  }

  @Test void policySwapCannotPassTheSharedLivePublicationCheck() throws Exception {
    csv=new CsvLotFixture(runtime,"partition",false,Set.of("collaudo"));
    LotCompatibility.verifyCandidate(csv.candidate,runtime.contract);
    var profiles=runtime.owner.lotPublication(csv.mapping);
    LotCompatibility.nativePins(csv.mapping,profiles);
    var pub=csv.candidate.get("publication");
    swap(pub);
    var bad=new PublishedRuntimeConfiguration.Profiles(LotIntake.map(pub),null,profiles.materialization(),null);
    LotCompatibility.installPins(csv.mapping,profiles,hash(profiles.bundle()));
    Assertions.assertAll(
        ()->assertThatThrownBy(()->LotCompatibility.installPins(csv.mapping,bad,hash(bad.bundle()))).hasMessage("UDP_LOT_INVALID"),
        ()->assertThatThrownBy(()->LotCompatibility.nativePins(csv.mapping,bad)).hasMessage("UDP_LOT_INVALID"));
  }

  @Test void duplicateMissingOrAdditionalPolicyAndMaterializationAreInvalid(){
    for(String path:List.of("/dataAccessPolicies","/extractionProfile/runtime/udp/materialization/properties")){
      var profiles=runtime.owner.lotPublication(csv.mapping);
      for(String change:List.of("missing","duplicate","extra","swap")){
        ObjectNode pub=csv.candidate.get("publication").deepCopy();
        var list=pub.withArray(path);
        String target=path.startsWith("/data")?"target":"propertyIri";
        switch(change){
          case "missing" -> list.remove(0);
          case "duplicate" -> list.add(list.get(0).deepCopy());
          case "extra" -> list.add(((ObjectNode)list.get(0)).deepCopy().put(target,"urn:extra"));
          case "swap" -> {
            ((ObjectNode)list.get(0)).put(target,TITLE);
            ((ObjectNode)list.get(1)).put(target,CODE);
          }
        }
        assertThatThrownBy(()->LotCompatibility.nativePins(csv.mapping,new PublishedRuntimeConfiguration.Profiles(
            LotIntake.map(pub),null,profiles.materialization(),null))).as(path+change).hasMessage("UDP_LOT_INVALID");
      }
    }
  }

  @Test void excludedCannotBeOpenedEvenWithAConsistentReason(){
    var model=csv.candidate.at("/evidence/model");
    var excluded=(ObjectNode)model.at("/plan/leaves/2");
    assertThat(str(excluded,"action")).isEqualTo("EXCLUDE");
    CsvLotFixture.classify(excluded,true);
    assertThatThrownBy(()->CsvColumnAccess.verifyPlan(csv.mapping,model)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void includedRequiresConsistentReason(){
    var model=csv.candidate.at("/evidence/model");
    ((ObjectNode)model.at("/plan/leaves/1")).put("accessReason","Riservata per difetto.");
    assertThatThrownBy(()->CsvColumnAccess.verifyPlan(csv.mapping,model)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void columnClassificationRequiresCompleteUniqueHeader(){
    var model=csv.candidate.at("/evidence/model");
    var header=(com.fasterxml.jackson.databind.node.ArrayNode)model.at("/source/projection/header");
    var last=header.remove(2);
    assertThatThrownBy(()->CsvColumnAccess.verifyPlan(csv.mapping,model)).hasMessage("UDP_LOT_INVALID");
    header.add(header.get(0));
    assertThatThrownBy(()->CsvColumnAccess.verifyPlan(csv.mapping,model)).hasMessage("UDP_LOT_INVALID");
    header.set(2,JSON.getNodeFactory().textNode("another"));
    assertThatThrownBy(()->CsvColumnAccess.verifyPlan(csv.mapping,model)).hasMessage("UDP_LOT_INVALID");
    header.set(2,last);
    CsvColumnAccess.verifyPlan(csv.mapping,model);
  }

  @Test void classificationRejectsCyclesAndConflictingRelationInputs(){
    var mapping=csv.mapping;
    var field=(ObjectNode)mapping.at("/include/0");
    field.withArray("dependsOn").add("sigla");
    assertThatThrownBy(()->CsvColumnAccess.classification(mapping)).hasMessage("UDP_LOT_INVALID");
    field.putArray("dependsOn");
    var path=mapping.withArray("nodes").addObject().putArray("path");
    var hop=path.addObject().put("direction","FORWARD").put("propertyIri","urn:related");
    hop.putArray("key").add("sigla");
    var repeated=hop.deepCopy();
    path.add(repeated);
    CsvColumnAccess.classification(mapping);
    repeated.putArray("key").add("titolo");
    assertThatThrownBy(()->CsvColumnAccess.classification(mapping)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void equalCountsCannotHideDuplicateTargets(){
    var pub=csv.candidate.get("publication");
    for(String path:List.of("/dataAccessPolicies","/extractionProfile/runtime/udp/materialization/properties")){
      ObjectNode copy=pub.deepCopy();
      var list=copy.withArray(path);
      list.set(1,list.get(0).deepCopy());
      assertThatThrownBy(()->CsvColumnAccess.verifyPublication(csv.mapping,copy)).as(path).hasMessage("UDP_LOT_INVALID");
    }
    ((ObjectNode)csv.mapping.at("/include/1/target")).put("propertyIri",CODE);
    assertThatThrownBy(()->CsvColumnAccess.classification(csv.mapping)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void excludedAndDerivedCannotBypassThePolicy(){
    for(String label:List.of("ANONYMOUS","PERSONAL","SENSITIVE")){
      var model=csv.candidate.at("/evidence/model").deepCopy();
      ((ObjectNode)model.at("/plan/leaves/2")).put("dataAccessLabel",label);
      assertThatThrownBy(()->LotCompatibility.projection(csv.mapping,model)).hasMessage("UDP_LOT_INVALID");
    }
    ((ObjectNode)csv.mapping.at("/include/1")).withArray("dependsOn").add("sigla");
    assertThatThrownBy(()->LotCompatibility.plan(csv.mapping)).hasMessage("UDP_LOT_INVALID");
  }

  private void prepare() throws Exception {
    runtime.lake=mock(LakeLifecycleService.class);
    var raw=mock(LakeCatalogRepository.LakeObject.class);
    when(raw.id()).thenAnswer(call->UUID.randomUUID());
    when(runtime.lake.store(any(),anyString(),anyString(),anyString(),eq("RAW"),eq("application/json"),
        eq("AUDIT"),eq("RESTRICTED"),any(),anyString())).thenReturn(raw);
    csv.prepare(1,null);
  }

  @Test void labelsAreOrderedAndRawIsRestrictedEvenWhenEverythingIsOpen() throws Exception {
    prepare();
    var contributions=new ArrayList<LotGraph.Contribution>();
    for(int i=0;i<csv.rows.size();i++)contributions.add(new LotGraph.Contribution(UUID.randomUUID(),
        csv.deliveries.get(i).get("payload"),csv.rows.get(i)));
    var document=new LotGraph(csv.mapping,csv.outcome).build(contributions);
    assertThat(document.get("objects").size()).isEqualTo(2);
    for(var object:document.get("objects"))assertThat(object.get("properties").size()).isEqualTo(2);
    var payload=(ObjectNode)csv.deliveries.getFirst().get("payload");
    LotContract.payload(csv.mapping,payload);
    var order=CsvColumnAccess.handoffLabels(csv.candidate.at("/publication/dataAccessPolicies"));
    assertThat(order).isEqualTo(payload.get("dataAccessLabels"));
    assertThat(order.get(0).path("labelId").asText()).isEqualTo("RESTRICTED");
    payload.withArray("dataAccessLabels").addObject().put("labelId","OPEN");
    assertThatThrownBy(()->LotContract.payload(csv.mapping,payload)).hasMessage("UDP_LOT_INVALID");
    var open=new CsvLotFixture(runtime,"partition",false,Set.of("sigla","titolo"));
    assertThat(CsvColumnAccess.rawAllowed(open.mapping,"OPEN")).isFalse();
    assertThat(CsvColumnAccess.rawAllowed(open.mapping,"RESTRICTED")).isTrue();
    var legacy=LotContractTest.vector("esempi/bundle-esclusione");
    assertThat(CsvColumnAccess.rawAllowed(legacy,"OPEN")).isTrue();
    assertThat(CsvColumnAccess.rawAllowed(legacy,"RESTRICTED")).isFalse();
  }

  @Test void incompletePoliciesAndApiModeAreRejected(){
    for(String key:List.of("policyRef","dataAccessLabel","accessReason")){
      for(int i=0;i<3;i++){
        var model=csv.candidate.at("/evidence/model").deepCopy();
        ((ObjectNode)model.at("/plan/leaves/"+i)).remove(key);
        assertThatThrownBy(()->LotCompatibility.projection(csv.mapping,model)).hasMessage("UDP_LOT_INVALID");
      }
    }
    ((ObjectNode)csv.mapping.get("source")).put("mode","SCHEMA");
    assertThatThrownBy(()->LotCompatibility.plan(csv.mapping)).hasMessage("UDP_LOT_INVALID");
  }

  static JdbcClient database(){
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(sql);
    var current=mock(JdbcClient.MappedQuerySpec.class);
    when(sql.query(Boolean.class)).thenReturn(current);
    when(current.single()).thenReturn(true);
    return db;
  }

  static Map<String,Object> row(ObjectNode body){
    return new HashMap<>(Map.of("visible_hash","h","_policy_source","s","_policy_job","j","lot_body",body.toString(),
        "canonical_type","module","urban_object_id",UUID.randomUUID(),"current_revision_id",UUID.randomUUID(),"revision",1));
  }

  @Test void denyOnRootRevisionAlsoHidesChildJoin() throws Exception {
    csv=new CsvLotFixture(runtime,"partition",false,Set.of());
    prepare();
    var title=(ObjectNode)csv.mapping.at("/include/1");
    ((ObjectNode)title.get("target")).put("node","child");
    title.withArray("dependsOn").add("sigla");
    var join=title.putObject("constructor").put("constructorId","TEXT_JOIN_V1");
    join.putObject("params").put("separator"," ");
    for(String field:List.of("sigla","titolo"))
      join.withArray("inputs").addObject().put("role","part").put("fieldName",field).put("reader","IDENTITY");
    csv.mapping.withArray("nodes").addObject().put("id","child").put("parent","record").putArray("path")
        .addObject().put("propertyIri","urn:child").put("direction","FORWARD").putArray("key");
    csv.mapping.withArray("projections").addObject().put("typeCode","CHILD").put("node","child").put("step",1)
        .put("classIri","urn:Child").put("resolutionStrategy","SOURCE");
    var items=new ArrayList<LotGraph.Contribution>();
    for(int i=0;i<csv.rows.size();i++){
      var root=(ObjectNode)csv.deliveries.get(i).get("payload");
      var child=root.deepCopy().put("lineageId","child"+i).put("handoffId","child"+i);
      ((ObjectNode)child.get("sourceIdentity")).put("typeCode","CHILD");
      ((ObjectNode)child.get("lotOccurrence")).put("node","child").put("step",1);
      var values=(ObjectNode)root.get("canonicalPayload");
      child.putObject("canonicalPayload").put(TITLE,str(values,CODE)+" "+values.remove(TITLE).asText());
      items.add(new LotGraph.Contribution(UUID.randomUUID(),root,csv.rows.get(i)));
      items.add(new LotGraph.Contribution(UUID.randomUUID(),child,csv.rows.get(i)));
    }
    var graph=new LotGraph(csv.mapping,csv.outcome.put("handoffCount",items.size())).build(items);
    var rows=new ArrayList<Map<String,Object>>();
    for(var item:items){
      ObjectNode body=(ObjectNode)graph.get("objects").get(item.urban().toString());
      body.putObject("datatypes").put(CODE,"string").put(TITLE,"string");
      body.set("columnAccess",CsvColumnAccess.classification(csv.mapping));
      var row=row(body);
      row.put("urban_object_id",item.urban());
      row.put("canonical_type",str(body,"classIri"));
      if(item.type().equals(csv.type))row.put("current_revision_id",UUID.fromString(str(body,"revisionId")));
      rows.add(row);
    }
    var root=rows.getFirst();
    var child=rows.get(1);
    var serving=new LotServing(database());
    var now=Instant.parse("2026-01-01T10:00:00Z");
    String cap="urban.object.read";
    var human=PrincipalContext.ActorType.HUMAN;
    var principal=new PrincipalContext("reader","tenant",human,null,"decision","issuer","audience",Set.of(cap));
    var descriptor=new CapabilityDescriptor(cap,"QUERY",cap,Set.of(human));
    var allow=new GrantConstraints("ALLOW",null,"object",null,Map.of(),Set.of("RESTRICTED"),Set.of(),null,Set.of(),null);
    var deny=new GrantConstraints("DENY",null,"object",root.get("urban_object_id").toString(),
        Map.of("canonicalType",root.get("canonical_type").toString(),"propertyIri",CODE,
            "revisionRef",root.get("current_revision_id").toString()),Set.of("RESTRICTED"),Set.of(),null,Set.of(),null);
    var grants=new ArrayList<Grant>();
    for(var constraint:List.of(allow,deny)){
      grants.add(new Grant("g"+grants.size(),cap,"tenant","reader",null,null,now.minusSeconds(1),now.plusSeconds(60),constraint));
      var bundle=new PolicyBundle("test",1,now,List.of(descriptor),List.copyOf(grants));
      var owner=mock(OwnerAuthorization.class);
      when(owner.decide(eq(cap),any())).thenAnswer(call->AuthorizationPolicy.evaluate(bundle,principal,call.getArgument(1),cap,"QUERY",now));
      var auth=new ServingAuthorizationContext("HUMAN","reader","tenant",Set.of(cap),Set.of(),"d","r",owner);
      if(constraint==allow){
        assertThat(serving.project(child,cap,auth).get("properties")).isEqualTo(Map.of(TITLE,"M01 Luce"));
        var unproven=new HashMap<>(child);
        var stored=(ObjectNode)read(child.get("lot_body").toString());
        stored.remove("inputRefs");
        unproven.put("lot_body",stored.toString());
        assertThat(serving.project(unproven,cap,auth)).isNull();
      }else{
        assertThat(serving.project(root,cap,auth)).isNull();
        assertThat(serving.project(rows.get(3),cap,auth)).isNotNull();
        assertThat(serving.project(child,cap,auth)).isNull();
      }
    }
  }

  @Test void explicitGrantIsScopedToInputAndRevisionAndCannotOverrideDeny(){
    var serving=new LotServing(database());
    String cap="urban.object.read";
    var body=JSON.createObjectNode();
    body.putObject("properties").put(CODE,"M01");
    body.putObject("datatypes").put(CODE,"string");
    ((ObjectNode)csv.mapping.at("/include/0")).withArray("dependsOn").add("titolo");
    body.set("columnAccess",CsvColumnAccess.classification(csv.mapping));
    var row=row(body);
    body.putObject("inputRefs").putObject(TITLE).put("objectId",row.get("urban_object_id").toString())
        .put("canonicalType","module").put("revisionId",row.get("current_revision_id").toString());
    row.put("lot_body",body.toString());
    var now=Instant.parse("2026-01-01T10:00:00Z");
    var principal=new PrincipalContext("reader","tenant",PrincipalContext.ActorType.HUMAN,
        null,"decision","issuer","audience",Set.of(cap));
    var descriptor=new CapabilityDescriptor(cap,"QUERY",cap,Set.of(PrincipalContext.ActorType.HUMAN));
    for(String mode:List.of("valid","deny","expired","wrong tenant","wrong source","wrong job","wrong revision","no label")){
      var grants=new ArrayList<Grant>();
      for(String iri:List.of(CODE,TITLE)){
        var attrs=Map.of("sourceRef",mode.equals("wrong source")?"other":"s","jobRef",mode.equals("wrong job")?"other":"j",
            "propertyIri",iri,"revisionRef",mode.equals("wrong revision")?"other":row.get("current_revision_id").toString());
        var labels=Set.of(CODE.equals(iri) && !mode.equals("no label")?"RESTRICTED":"OPEN");
        var allow=new GrantConstraints("ALLOW",null,"object",row.get("urban_object_id").toString(),attrs,labels,Set.of(),null,Set.of(),null);
        grants.add(new Grant(iri,cap,mode.equals("wrong tenant")?"other":"tenant","reader",null,null,
            now.minusSeconds(120),now.plusSeconds(mode.equals("expired")?-1:60),allow));
        if(mode.equals("deny") && TITLE.equals(iri)){
          var deny=new GrantConstraints("DENY",null,"object",null,attrs,labels,Set.of(),null,Set.of(),null);
          grants.add(new Grant("veto",cap,"tenant","reader",null,null,now.minusSeconds(120),now.plusSeconds(60),deny));
        }
      }
      var bundle=new PolicyBundle("test",1,now,List.of(descriptor),grants);
      var owner=mock(OwnerAuthorization.class);
      when(owner.decide(eq(cap),any())).thenAnswer(call->AuthorizationPolicy.evaluate(bundle,principal,call.getArgument(1),cap,"QUERY",now));
      var auth=new ServingAuthorizationContext("HUMAN","reader","tenant",Set.of(cap),Set.of(),"d","r",owner);
      var result=serving.project(row,cap,auth);
      if(mode.equals("valid"))assertThat(result).isNotNull();
      else assertThat(result).as(mode).isNull();
    }
  }

  @Test void relationshipRequiresRestrictedGrantAndKeyInputAtBothEnds(){
    var hop=csv.mapping.withArray("nodes").addObject().putArray("path").addObject()
        .put("propertyIri","urn:related").put("direction","FORWARD");
    hop.putArray("key").add("sigla");
    var pub=csv.candidate.get("publication");
    var policy=((ObjectNode)pub).withArray("dataAccessPolicies").addObject()
        .put("scope","RELATIONSHIP").put("target","urn:related").put("label","OPEN");
    assertThatThrownBy(()->CsvColumnAccess.verifyPublication(csv.mapping,pub)).hasMessage("UDP_LOT_INVALID");
    policy.put("label","RESTRICTED");
    CsvColumnAccess.verifyPublication(csv.mapping,pub);
    var body=JSON.createObjectNode();
    body.putObject("properties").put(TITLE,"Luce");
    body.set("columnAccess",CsvColumnAccess.classification(csv.mapping));
    var a=row(body);
    var b=row(body);
    Map<String,Object> edge=Map.of("relationship_id",UUID.randomUUID(),"relation_iri","urn:related",
        "source_object_id",a.get("urban_object_id"),"target_object_id",b.get("urban_object_id"));
    var db=database();
    var edges=mock(JdbcClient.ResultQuerySpec.class);
    var target=mock(JdbcClient.ResultQuerySpec.class);
    when(edges.listOfRows()).thenReturn(List.of(edge));
    when(target.listOfRows()).thenReturn(List.of(b));
    when(db.sql("query").query()).thenReturn(edges,target,edges,target,edges,target);
    var serving=new LotServing(db);
    var auth=mock(ServingAuthorizationContext.class);
    when(auth.principalType()).thenReturn("HUMAN");
    when(auth.tenantId()).thenReturn("tenant");
    var denied=new HashSet<String>();
    when(auth.permits(anyString(),anyString(),any(),anyString(),anyMap())).thenAnswer(call->{
      var attributes=call.<Map<String,String>>getArgument(4);
      if("relationship".equals(call.getArgument(1)))
        return "RESTRICTED".equals(call.getArgument(3)) && !denied.contains("relation");
      return !CODE.equals(attributes.get("propertyIri")) || !denied.contains(call.getArgument(2).toString());
    });
    assertThat(serving.relationships(a,false,null,10,auth).items()).containsExactly(edge);
    denied.add("relation");
    assertThat(serving.relationships(a,false,null,10,auth).items()).isEmpty();
    denied.clear();
    denied.add(b.get("urban_object_id").toString());
    assertThat(serving.relationships(a,false,null,10,auth).items()).isEmpty();
  }

  @Test void mixedProjectionDoesNotExposeHiddenMetadata(){
    var serving=new LotServing(database());
    var body=JSON.createObjectNode().put("lineageId","lineage").put("handoffId","handoff");
    body.putObject("properties").put(CODE,"M01").put(TITLE,"Luce");
    body.putObject("datatypes").put(CODE,"string").put(TITLE,"string");
    var access=CsvColumnAccess.classification(csv.mapping);
    body.set("columnAccess",access);
    for(String label:List.of("RESTRICTED","OPEN"))body.withArray("labels").addObject().put("labelId",label);
    var row=row(body);
    var auth=new ServingAuthorizationContext("HUMAN","user","tenant",
        Set.of("urban.object.search","urban.object.read","lineage.object.read"),Set.of("OPEN"),"d","r");
    var result=serving.project(row,"urban.object.read",auth);
    assertThat(result).isNotNull();
    assertThat(result.get("properties")).isEqualTo(Map.of(TITLE,"Luce"));
    assertThat(result.get("propertyDatatypes")).isEqualTo(Map.of(TITLE,"string"));
    assertThat(serving.lineage(row,null,auth)).extracting(x->x.get("propertyIri")).containsExactly(TITLE);
    access.withObject("/inputs").withArray(TITLE).add(CODE);
    row.put("lot_body",body.toString());
    assertThat(serving.project(row,"urban.object.search",auth)).isNull();
    assertThatThrownBy(()->serving.lineage(row,null,auth)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    access.withObject("/inputs").putArray(TITLE);
    body.withObject("/properties").putObject(TITLE).putObject("geoJson");
    row.put("lot_body",body.toString());
    assertThat(serving.project(row,"urban.object.read",auth)).isNull();
    assertThatThrownBy(()->serving.lineage(row,null,auth)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
  }
}
