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

  @Test void approvedClassificationBytes() throws Exception {
    String mixed="""
        {"labels":{"urn:fixture:prisma:sigla":"RESTRICTED","urn:fixture:prisma:titolo":"OPEN"},"inputs":{"urn:fixture:prisma:sigla":[],"urn:fixture:prisma:titolo":[]},"geometries":{},"relations":{}}""";
    String local="""
        {"labels":{"urn:fixture:prisma:titolo":"RESTRICTED"},"inputs":{"urn:fixture:prisma:titolo":[]},"geometries":{},"relations":{}}""";
    assertThat(JSON.writeValueAsBytes(CsvColumnAccess.classification(csv.mapping))).isEqualTo(mixed.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    for(int n:List.of(1,2)){
      var b=CsvLocalKeyTest.vector(n).at("/revision1/mapping");
      assertThat(JSON.writeValueAsBytes(CsvColumnAccess.classification(b))).isEqualTo(local.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
  }

  @Test void localKeyKeepsBothSourceMappingsAndOneRule() throws Exception {
    var v=CsvLocalKeyTest.vector(1);
    var b=(ObjectNode)v.at("/revision1/mapping");
    var pub=(ObjectNode)v.at("/revision1/configuration");
    ObjectNode extra=b.at("/include/1").deepCopy();
    ((ObjectNode)extra.get("target")).put("node","hall");
    b.withArray("include").add(extra.put("field","hallTitle"));
    var mappings=pub.withArray("/semanticMapping/propertyMappings");
    mappings.add(((ObjectNode)mappings.get(0)).deepCopy().put("sourceField","hallTitle"));
    ((ObjectNode)pub.at("/extractionProfile/projection")).withArray(str(b.get("scope"),"typeCode")).add("hallTitle");
    CsvLocalKey.publication(b,pub);
    var group=b.at("/groups/0");
    assertThat(CsvLocalKey.digest(b.get("scope"),group,CsvLocalKey.tuple(v.at("/rawRows/0"),group)))
        .isEqualTo(v.at("/expected/local/0").textValue());
    mappings.remove(1);
    assertThatThrownBy(()->CsvLocalKey.publication(b,pub)).hasMessage("CSV_PROPERTY_MATERIALIZATION_CONFLICT");
  }

  @Test void publishedProfileBindsEveryColumnToItsOwnMapping() throws Exception {
    var revision=CsvLocalKeyTest.vector(3).get("revision1");
    var b=(ObjectNode)revision.get("mapping");
    var pub=(ObjectNode)revision.get("configuration");
    ObjectNode extra=b.at("/include/1").deepCopy();
    ((ObjectNode)extra.get("target")).put("node","venue");
    b.withArray("include").add(extra.put("field","venueName"));
    var mappings=pub.withArray("/semanticMapping/propertyMappings");
    mappings.add(((ObjectNode)mappings.get(1)).deepCopy().put("sourceField","venueName"));
    var scope=(ObjectNode)b.get("scope");
    ((ObjectNode)pub.at("/extractionProfile/projection")).withArray(str(scope,"typeCode")).add("venueName");
    pub.put("checksum",unsigned(pub,"checksum"));
    scope.put("bundleRef",str(pub,"bundleId")+":"+str(pub,"bundleVersion")+":"+str(pub,"checksum"));
    b.put("bundleHash",unsigned(b,"bundleHash"));
    var resolver=CsvLocalKeyTest.resolver(pub,str(scope,"tenant"));
    var profile=resolver.lotCandidate(b,pub);
    assertThat(profile.materialization().properties()).hasSize(2);
    LotCompatibility.nativePins(b,profile);
    var rules=pub.withArray("/extractionProfile/runtime/udp/materialization/properties");
    var duplicate=((ObjectNode)rules.get(1)).deepCopy();
    rules.add(duplicate);
    duplicate.put("accessLabel","OPEN");
    assertThatThrownBy(()->CsvColumnAccess.verifyPublication(b,pub)).hasMessage("CSV_PROPERTY_ACCESS_CONFLICT");
    duplicate.put("datatype",CanonicalValueType.XSD+"integer");
    assertThatThrownBy(()->CsvColumnAccess.verifyPublication(b,pub)).hasMessage("CSV_PROPERTY_DATATYPE_CONFLICT");
  }

  @Test void sharedConceptChecksEachSourceAndKeepsOneSkosRule() throws Exception {
    var candidate=CodelistExchangeTest.vectors().at("/CHECK_U/request/body");
    var b=(ObjectNode)candidate.get("mapping");
    var pub=(ObjectNode)candidate.get("publication");
    for(var leaf:b.get("include"))((ObjectNode)leaf).put("policyRef","urn:ouf:csv:access:v1")
        .put("accessReason","Apertura esplicita in THS.");
    ObjectNode extra=b.at("/include/1").deepCopy();
    extra.put("field","venueTitle");
    ((ObjectNode)extra.get("target")).put("node","venue");
    var rule=(ObjectNode)extra.at("/codelist/rule");
    rule.put("field","venueTitle").put("node","venue");
    ((ObjectNode)extra.get("codelist")).put("ruleHash",hash(rule));
    b.withArray("include").add(extra);
    var mappings=pub.withArray("/semanticMapping/propertyMappings");
    ObjectNode source=mappings.get(1).deepCopy();
    mappings.add(source.put("sourceField","venueTitle"));
    CsvColumnAccess.verifyPublication(b,pub);
    var resolver=CsvLocalKeyTest.resolver(pub,str(b.get("scope"),"tenant"));
    resolver.lotContract=runtime.contract;
    runtime.contract.codes=new CodelistIndexCache("",true);
    Runnable pins=()->org.springframework.test.util.ReflectionTestUtils.invokeMethod(
        resolver,"verifyLotPins",b,LotIntake.map(pub));
    pins.run();
    source.put("valueMapRef","urn:wrong");
    assertThatThrownBy(pins::run).isInstanceOf(IllegalArgumentException.class);
    rule.put("unmatchedPolicy","REJECT");
    assertThatThrownBy(()->CsvColumnAccess.classification(b)).hasMessage("CSV_PROPERTY_MATERIALIZATION_CONFLICT");
  }

  @Test void repeatedPropertyConflictsAreDistinct(){
    var other=csv.mapping.at("/include/1").deepCopy();
    var leaf=(ObjectNode)other;
    leaf.put("field","artist");
    ((ObjectNode)leaf.get("target")).put("node","artist");
    csv.mapping.withArray("include").add(leaf);
    String reader=str(leaf,"reader");
    leaf.put("reader","INTEGER_V1");
    assertThatThrownBy(()->CsvColumnAccess.classification(csv.mapping)).hasMessage("CSV_PROPERTY_DATATYPE_CONFLICT");
    leaf.put("reader",reader.equals("IDENTITY")?"TEXT_NFC_TRIM_V1":"IDENTITY");
    assertThatThrownBy(()->CsvColumnAccess.classification(csv.mapping)).hasMessage("CSV_PROPERTY_MATERIALIZATION_CONFLICT");
    leaf.put("reader",reader).put("dataAccessLabel","RESTRICTED").put("accessReason","Riservata per difetto.");
    assertThatThrownBy(()->CsvColumnAccess.classification(csv.mapping)).hasMessage("CSV_PROPERTY_ACCESS_CONFLICT");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"exhibit,artist,urn:art:caption","route,station,urn:rail:designation"})
  void scopedGrantCannotReadOtherObject(String parent,String child,String iri) throws Exception {
    csv=new CsvLotFixture(runtime,"partition",false,Set.of());
    var root=(ObjectNode)csv.mapping.at("/include/1");
    root.put("field",parent);
    ((ObjectNode)root.get("target")).put("propertyIri",iri);
    var second=root.deepCopy().put("field",child);
    ((ObjectNode)second.get("target")).put("node",child);
    csv.mapping.withArray("include").add(second);
    csv.mapping.withArray("nodes").addObject().put("id",child).putArray("path");
    csv.mapping.withArray("projections").addObject().put("node",child).put("typeCode","B").put("step",0);
    var access=CsvColumnAccess.classification(csv.mapping);
    assertThat(access.get("labels").size()).isEqualTo(2);
    var body=JSON.createObjectNode().put("typeCode",csv.type).put("lineageId","l").put("handoffId","h");
    body.set("columnAccess",access);
    body.putObject("properties").put(iri,"first");
    body.putObject("datatypes").put(iri,"string");
    var a=row(body);
    body.put("typeCode","B").withObject("/properties").put(iri,"secret");
    var b=row(body);
    var auth=mock(ServingAuthorizationContext.class);
    when(auth.principalType()).thenReturn("HUMAN");
    when(auth.tenantId()).thenReturn("tenant");
    when(auth.permits(anyString(),eq("object"),eq(a.get("urban_object_id")),eq("RESTRICTED"),anyMap())).thenReturn(true);
    var serving=new LotServing(planned());
    assertThat(serving.project(a,"urban.object.read",auth).get("properties")).isEqualTo(Map.of(iri,"first"));
    assertThat(serving.project(b,"urban.object.read",auth)).isNull();
    assertThatThrownBy(()->serving.lineage(b,null,auth)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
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
    var document=LotParts.build(contributions,Map.of(),csv.mapping,csv.outcome);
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
    when(current.optional()).thenReturn(Optional.of(false)); // current generation without OWNER binding
    return db;
  }

  /** The same, that knows the installed plan. */
  private JdbcClient planned(){
    return planned(csv.type,csv.mapping);
  }

  static JdbcClient planned(String type,JsonNode mapping){
    var db=database();
    var plan=JSON.createObjectNode().put("type",type).put("mode","CSV");
    for(String part:List.of("include","nodes","projections"))if(mapping.has(part))plan.set(part,mapping.get(part));
    var known=mock(JdbcClient.MappedQuerySpec.class);
    when(known.optional()).thenAnswer(call->Optional.of(plan.toString()));
    when(db.sql("plan").query(String.class)).thenReturn(known);
    return db;
  }

  static Map<String,Object> row(ObjectNode body){
    return new HashMap<>(Map.of("visible_hash","h","_policy_source","s","_policy_job","j","lot_body",body.toString(),
        "canonical_type","module","urban_object_id",UUID.randomUUID(),"current_revision_id",UUID.randomUUID(),"revision",1));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void denyOnRootRevisionAlsoHidesChildJoin(boolean shared) throws Exception {
    csv=new CsvLotFixture(runtime,"partition",false,Set.of());
    prepare();
    var title=(ObjectNode)csv.mapping.at("/include/1");
    ((ObjectNode)title.get("target")).put("node","child");
    title.withArray("dependsOn").add("sigla");
    if(shared){
      ObjectNode second=csv.mapping.at("/include/0").deepCopy();
      ((ObjectNode)second.get("target")).put("node","child").put("role","PROPERTY");
      csv.mapping.withArray("include").add(second.put("field","other"));
      title.withArray("dependsOn").add("other");
    }
    var join=title.putObject("constructor").put("constructorId","TEXT_JOIN_V1");
    join.putObject("params").put("separator"," ");
    for(String field:shared?List.of("sigla","titolo","other"):List.of("sigla","titolo"))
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
      var props=child.putObject("canonicalPayload").put(TITLE,str(values,CODE)+" "+values.remove(TITLE).asText()+(shared?" B":""));
      if(shared){
        ((ObjectNode)csv.rows.get(i)).put("other","B");
        props.put(CODE,"B");
      }
      items.add(new LotGraph.Contribution(UUID.randomUUID(),root,csv.rows.get(i)));
      items.add(new LotGraph.Contribution(UUID.randomUUID(),child,csv.rows.get(i)));
    }
    var graph=LotParts.build(items,Map.of(),csv.mapping,csv.outcome.put("handoffCount",items.size()));
    var rows=new ArrayList<Map<String,Object>>();
    for(var item:items){
      ObjectNode body=(ObjectNode)graph.get("objects").get(item.urban().toString());
      body.putObject("datatypes").put(CODE,"string").put(TITLE,"string");
      body.set("columnAccess",CsvColumnAccess.classification(csv.mapping));
      var row=row(body);
      row.put("urban_object_id",item.urban());
      row.put("canonical_type",str(body,"classIri"));
      if(body.has("revisionId"))row.put("current_revision_id",UUID.fromString(str(body,"revisionId")));
      rows.add(row);
    }
    var root=rows.getFirst();
    var child=rows.get(1);
    var serving=new LotServing(planned());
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
        assertThat(serving.project(child,cap,auth).get("properties")).isEqualTo(
            shared?Map.of(TITLE,"M01 Luce B",CODE,"B"):Map.of(TITLE,"M01 Luce"));
        var unproven=new HashMap<>(child);
        var stored=(ObjectNode)read(child.get("lot_body").toString());
        stored.remove("inputRefs");
        unproven.put("lot_body",stored.toString());
        if(shared)assertThat(serving.project(unproven,cap,auth).get("properties")).isEqualTo(Map.of(CODE,"B"));
        else assertThat(serving.project(unproven,cap,auth)).isNull();
      }else{
        assertThat(serving.project(root,cap,auth)).isNull();
        assertThat(serving.project(rows.get(3),cap,auth)).isNotNull();
        if(shared)assertThat(serving.project(child,cap,auth).get("properties")).isEqualTo(Map.of(CODE,"B"));
        else assertThat(serving.project(child,cap,auth)).isNull();
      }
    }
  }

  @Test void explicitGrantIsScopedToInputAndRevisionAndCannotOverrideDeny(){
    var serving=new LotServing(planned());
    String cap="urban.object.read";
    var body=JSON.createObjectNode().put("typeCode",csv.type);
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
      if(mode.equals("valid"))assertThat(result.get("properties")).isEqualTo(Map.of(CODE,"M01"));
      else if(mode.equals("no label")){
        // The other column of the row may be read, and is empty: the row is there, and says nothing of this one.
        assertThat(result.get("properties")).isEqualTo(Map.of());
        assertThat(result.toString()).doesNotContain("M01",CODE);
      }
      else assertThat(result).as(mode).isNull();
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
      "false,false,false","false,false,true","false,true,false","false,true,true",
      "true,false,false","true,false,true","true,true,false","true,true,true"})
  void linkChoiceMatrix(boolean key,boolean child,boolean choice) throws Exception {
    var opened=new HashSet<String>();
    if(key)opened.add("sigla");
    if(child)opened.add("titolo");
    csv=new CsvLotFixture(runtime,"partition",false,opened);
    var b=csv.mapping;
    var evidence=csv.candidate.get("evidence");
    if(choice){
      b.put("openLinksV1",true);
      ((ObjectNode)evidence.get("thsApproval")).put("openLinksV1",true);
    }
    ((ObjectNode)b.at("/include/1/target")).put("node","child");
    b.withArray("nodes").addObject().put("id","child").put("parent","record").putArray("path")
        .addObject().put("propertyIri","urn:related").put("direction","INVERSE").putArray("key");
    var pub=(ObjectNode)csv.candidate.get("publication");
    String expected=key && child && choice?"OPEN":"RESTRICTED";
    var policy=pub.withArray("dataAccessPolicies").addObject()
        .put("scope","RELATIONSHIP").put("target","urn:related").put("label",expected);
    assertThat(CsvColumnAccess.classification(b).at("/relations/urn:related/label").asText()).isEqualTo(expected);
    LotCompatibility.decisions(b,evidence);
    CsvColumnAccess.verifyPublication(b,pub);
    policy.put("label",expected.equals("OPEN")?"RESTRICTED":"OPEN");
    assertThatThrownBy(()->CsvColumnAccess.verifyPublication(b,pub)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void choiceBoundToApprovedCandidateAndClosedHandoff() throws Exception {
    for(boolean choice:List.of(false,true)){
      var linked=CsvLotFixture.linked(runtime,"partition",choice);
      var candidate=linked.candidate;
      var b=linked.mapping;
      runtime.contract.linksChoice=false;
      if(choice)assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,runtime.contract))
          .hasMessage("CSV_LINK_APPROVAL_INVALID");
      else LotCompatibility.verifyCandidate(candidate,runtime.contract);
      runtime.contract.linksChoice=true;
      LotCompatibility.verifyCandidate(candidate,runtime.contract);
      var evidence=(ObjectNode)candidate.get("evidence");
      var approval=(ObjectNode)evidence.get("thsApproval");
      for(var bad:List.of(approval.deepCopy().putNull("openLinksV1"),approval.deepCopy().put("openLinksV1",false),
          approval.deepCopy().put("openLinksV1","true"),approval.deepCopy().put("configurationHash",hash("changed")))){
        var copy=evidence.deepCopy();
        copy.set("thsApproval",bad);
        assertThatThrownBy(()->LotCompatibility.decisions(b,copy)).isInstanceOf(IllegalArgumentException.class);
      }
      var wrong=evidence.deepCopy();
      ((ObjectNode)wrong.get("nativeDecision")).put("configRevision",999);
      assertThatThrownBy(()->LotCompatibility.decisions(b,wrong)).isInstanceOf(IllegalArgumentException.class);
      if(choice)approval.remove("openLinksV1");else approval.put("openLinksV1",true);
      assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,runtime.contract)).hasMessage("CSV_LINK_APPROVAL_INVALID");
      assertThat(CsvColumnAccess.rawAllowed(b,"OPEN")).isFalse();
      assertThat(CsvColumnAccess.rawAllowed(b,"RESTRICTED")).isTrue();
    }
  }

  @Test void schemaExtensionsKeepPinnedCopiesClosed() throws Exception {
    var validator=new FrozenContractValidator(JSON);
    var candidate=(ObjectNode)CodelistExchangeTest.vectors().at("/CHECK_U/request/body");
    var controlled=(ObjectNode)candidate.get("mapping");
    var local=(ObjectNode)CsvLocalKeyTest.vector(1).at("/revision1/mapping");
    var localSchema=decode(CsvLocalKeyTest.bytes("/contracts/deferred/ouf.mapping-bundle.v1.csv-key-128.schema.json"));
    for(var b:List.of(local,controlled)){
      var schema=b==local?localSchema:CodelistValueVerifier.schema("mapping-bundle.v1.codelist-v1");
      b.put("openLinksV1",true);
      b.put("bundleHash",unsigned(b,"bundleHash"));
      validator.validateDocument(CsvColumnAccess.choiceSchema(schema),b);
      assertThatThrownBy(()->validator.validateDocument(schema,b)).isInstanceOf(FrozenContractValidator.ContractViolation.class);
      var invalid=b.deepCopy().put("openLinksV1",false);
      assertThatThrownBy(()->validator.validateDocument(CsvColumnAccess.choiceSchema(schema),invalid))
          .isInstanceOf(FrozenContractValidator.ContractViolation.class);
    }
    ((ObjectNode)candidate.get("evidence")).set("bundleHash",controlled.get("bundleHash"));
    ((ObjectNode)candidate.at("/evidence/thsApproval")).put("openLinksV1",true);
    assertThat(decode(CodelistExchange.CHECK_U.request(candidate))).isEqualTo(candidate);
  }

  @Test void linkedProjectionPreservesCanonicalHandoffsAndRejectsChangedLabels() throws Exception {
    for(boolean choice:List.of(false,true)){
      csv=CsvLotFixture.linked(runtime,"partition",choice);
      runtime.contract.linksChoice=choice;
      prepare();
      var items=new ArrayList<LotGraph.Contribution>();
      for(var envelope:csv.deliveries){
        var p=(ObjectNode)envelope.get("payload");
        LotContract.payload(csv.mapping,p);
        assertThat(p.get("dataAccessLabels").size()).isEqualTo(choice?1:2);
        var bad=p.deepCopy();
        var labels=bad.withArray("dataAccessLabels");
        if(choice)labels.addObject().put("labelId","RESTRICTED");else labels.remove(1);
        assertThatThrownBy(()->LotContract.payload(csv.mapping,bad)).hasMessage("UDP_LOT_INVALID");
        items.add(new LotGraph.Contribution(UUID.randomUUID(),p,csv.rows.get(p.at("/lotOccurrence/ordinal").asInt())));
      }
      var graph=LotParts.build(items,Map.of(),csv.mapping,csv.outcome);
      assertThat(graph.path("edges").size()).isEqualTo(2);
      assertThat(graph.path("objects").size()).isEqualTo(4);
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
      "true,false,false,true,OPEN","false,false,false,true,RESTRICTED",
      "true,true,false,true,OPEN","true,true,true,true,OPEN","false,true,false,true,RESTRICTED","true,false,false,false,RESTRICTED"})
  void localRowKeyLinks(boolean nameOpen,boolean mixed,boolean partOpen,boolean choice,String expected) throws Exception {
    var b=CsvLotFixture.linked(runtime,"partition",choice).mapping;
    var key=(ObjectNode)b.at("/include/0");
    var name=((ObjectNode)b.at("/include/1")).deepCopy().put("field","nome");
    ((ObjectNode)name.get("target")).put("node","record").put("propertyIri","urn:name");
    CsvLotFixture.classify(name,nameOpen);
    b.withArray("include").add(name);
    if(mixed){
      var part=key.deepCopy().put("field","zona");
      ((ObjectNode)part.get("target")).put("propertyIri","urn:zone");
      CsvLotFixture.classify(part,partOpen);
      b.withArray("include").add(part);
      ((ObjectNode)b.at("/groups/0")).withArray("key").add("zona");
    }
    CsvLotFixture.classify(key,false);
    ((ObjectNode)key.get("target")).put("role","LOCAL_KEY").remove("propertyIri");
    var access=CsvColumnAccess.classification(b);
    assertThat(access.toString()).doesNotContain("sigla");
    var rule=access.at("/relations/urn:related");
    assertThat(rule.path("label").asText()).isEqualTo(expected);
    for(String side:List.of("source","target"))assertThat(rule.path(side).size()).isZero();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"true,false,OPEN","false,false,RESTRICTED","true,true,RESTRICTED"})
  void reservedRowKeyLinks(boolean nameOpen,boolean toAnotherRow,String expected) throws Exception {
    var b=CsvLotFixture.linked(runtime,"partition",true).mapping;
    var name=((ObjectNode)b.at("/include/1")).deepCopy().put("field","nome");
    ((ObjectNode)name.get("target")).put("node","record").put("propertyIri","urn:name");
    CsvLotFixture.classify(name,nameOpen);
    b.withArray("include").add(name);
    CsvLotFixture.classify((ObjectNode)b.at("/include/0"),false);
    // A link to another row of the file tells the key of that row.
    if(toAnotherRow)((ObjectNode)b.at("/nodes/0/path/0")).set("recordGroup",b.at("/groups/0/id"));
    var access=CsvColumnAccess.classification(b);
    assertThat(access.at("/relations/urn:related/label").asText()).isEqualTo(expected);
    assertThat(access.at("/labels").get(CODE).asText()).isEqualTo("RESTRICTED");
    if(toAnotherRow){
      CsvLotFixture.classify((ObjectNode)b.at("/include/0"),true);
      assertThat(CsvColumnAccess.classification(b).at("/relations/urn:related/label").asText()).isEqualTo("OPEN");
    }
  }

  /** The same cases hold in Onboarding and Ingestion: three different answers would stop the installation. */
  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
      "true,true,none,OPEN","true,false,none,RESTRICTED","false,true,none,RESTRICTED",
      "true,true,open,OPEN","true,true,restricted,RESTRICTED"})
  void rowsWithoutACodeCanHaveOpenLinks(boolean row,boolean child,String linkKey,String expected) throws Exception {
    var b=CsvLotFixture.linked(runtime,"partition",true).mapping;
    var group=(ObjectNode)b.at("/groups/0");
    group.putArray("key");
    CsvLotFixture.classify((ObjectNode)b.at("/include/0"),row);
    CsvLotFixture.classify((ObjectNode)b.at("/include/1"),child);
    if(!linkKey.equals("none")){
      var leaf=((ObjectNode)b.at("/include/1")).deepCopy().put("field","code");
      ((ObjectNode)leaf.get("target")).put("propertyIri","urn:code");
      CsvLotFixture.classify(leaf,linkKey.equals("open"));
      b.withArray("include").add(leaf);
      ((ObjectNode)b.at("/nodes/0/path/0")).putArray("key").add("code");
    }
    assertThat(CsvColumnAccess.classification(b).at("/relations/urn:related/label").asText()).isEqualTo(expected);
    // With and without a code in the same file nothing is open.
    var other=b.withArray("groups").addObject().put("id","other").put("action","INCLUDE");
    other.putArray("key").add(str(b.at("/include/0"),"field"));
    assertThat(CsvColumnAccess.classification(b).at("/relations/urn:related/label").asText()).isEqualTo("RESTRICTED");
  }

  @Test void sharedIriInheritsEveryPathsRestrictions() throws Exception {
    var b=CsvLotFixture.linked(runtime,"partition",true).mapping;
    var other=((ObjectNode)b.at("/nodes/0")).deepCopy().put("id","second");
    ((ObjectNode)other.at("/path/0")).withArray("key").add("sigla");
    b.withArray("nodes").add(other);
    var leaf=((ObjectNode)b.at("/include/1")).deepCopy().put("field","second");
    ((ObjectNode)leaf.get("target")).put("node","second").put("propertyIri","urn:other");
    b.withArray("include").add(leaf);
    for(boolean open:List.of(false,true)){
      CsvLotFixture.classify(leaf,open);
      var rule=CsvColumnAccess.classification(b).at("/relations/urn:related");
      assertThat(rule.get("label").asText()).isEqualTo(open?"OPEN":"RESTRICTED");
      assertThat(rule.at("/source/0").asText()).isEqualTo(CODE);
    }
    var key=(ObjectNode)b.at("/include/0");
    CsvLotFixture.classify(key,false);
    ((ObjectNode)key.get("target")).put("role","LOCAL_KEY").remove("propertyIri");
    ((ObjectNode)other.at("/path/0")).putArray("key");
    assertThat(CsvColumnAccess.classification(b).at("/relations/urn:related/label").asText()).isEqualTo("RESTRICTED");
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
    // Both rows are returned by LotServing.SELECT, which always projects an explicit status.
    a.put("status","ACTIVE");
    b.put("status","ACTIVE");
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
    JdbcClient.MappedQuerySpec<String> active=mock();
    when(db.sql("query").query(String.class)).thenReturn(active);
    when(active.list()).thenReturn(List.of());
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
    denied.clear();
    denied.add(a.get("urban_object_id").toString());
    when(db.sql("query").query()).thenReturn(edges,target);
    assertThat(serving.relationships(a,false,null,10,auth)).isEqualTo(new GovernedServingService.Page<>(List.of(),null));
  }

  @Test void mixedProjectionDoesNotExposeHiddenMetadata(){
    var serving=new LotServing(planned());
    var body=JSON.createObjectNode().put("typeCode",csv.type).put("lineageId","lineage").put("handoffId","handoff");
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
