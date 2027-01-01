package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.net.http.HttpResponse;
import java.security.MessageDigest;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

class CsvLocalKeyTest {
  static final String DIR="/giro25/v2/", DATA=DIR+"csv-130/";
  static final List<String> VECTORS=List.of("128-01-local.json","128-02-composite.json","128-03-property.json");

  static byte[] bytes(String path) throws Exception {
    try(var in=CsvLocalKeyTest.class.getResourceAsStream(path)){
      return Objects.requireNonNull(in,path).readAllBytes();
    }
  }

  static ObjectNode vector(int n) throws Exception {
    return (ObjectNode)decode(bytes(DATA+VECTORS.get(n-1)));
  }

  static String digest(String path) throws Exception {
    return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes(path)));
  }

  @Test void postgresFixtureUsesTheNativePublication() throws Exception {
    for(int n:List.of(1,2))for(int revision:List.of(1,2)){
      var runtime=new LotRuntimeTest();
      runtime.contract=new LotContract(new FrozenContractValidator(JSON),true);
      runtime.owner=mock(PublishedRuntimeConfiguration.class);
      var csv=new CsvLotFixture(runtime,"part-0",n,revision);
      LotCompatibility.verifyCandidate(csv.candidate,runtime.contract);
      LotCompatibility.nativePins(csv.mapping,runtime.owner.lotPublication(csv.mapping));
      runtime.lake=mock(LakeLifecycleService.class);
      var raw=mock(LakeCatalogRepository.LakeObject.class);
      when(raw.id()).thenAnswer(call->UUID.randomUUID());
      when(runtime.lake.store(any(),anyString(),anyString(),anyString(),eq("RAW"),eq("application/json"),
          eq("AUDIT"),eq("RESTRICTED"),any(),anyString())).thenReturn(raw);
      csv.prepare(1,null);
      LotContract.report(csv.mapping,csv.outcome);
      var items=new ArrayList<LotGraph.Contribution>();
      for(var delivery:csv.deliveries){
        var p=delivery.get("payload");
        LotContract.payload(csv.mapping,p);
        items.add(new LotGraph.Contribution(UUID.randomUUID(),p,csv.rows.get(items.size())));
      }
      LotParts.build(items,Map.of(),csv.mapping,csv.outcome);
    }
  }

  @Test void scopeAndOrderAreIndependentOfTransport() throws Exception {
    var v=vector(1);
    var r=v.get("revision1");
    var b=r.get("mapping");
    ObjectNode scope=b.get("scope").deepCopy();
    ObjectNode group=b.at("/groups/0").deepCopy();
    var first=v.at("/rawRows/0");
    var tuple=CsvLocalKey.tuple(first,group);
    String local=CsvLocalKey.digest(scope,group,tuple);
    assertThat(CsvLocalKey.digest(scope.deepCopy().put("sourceId","csv-10000000-0000-4000-8000-000000000002"),group,tuple))
        .isEqualTo("sha256:6e6045626e37a09a89c706b020210239f1337d28b30d547a4aba238db07e41de");
    assertThat(CsvLocalKey.digest(scope.deepCopy().put("tenant","other"),group,tuple)).isNotEqualTo(local);
    assertThat(CsvLocalKey.digest(scope,group.deepCopy().put("classIri","urn:other"),tuple)).isNotEqualTo(local);
    var at=LotOccurrence.parse(r.at("/handoffs/1/payload"));
    assertThat(at.key(at.row(r.at("/handoffs/0/lot"),b))).isNotEqualTo(str(r,"K"));
    assertThat(local).isEqualTo(str(r,"L")).isNotEqualTo(str(r,"K"));
    var index=new CsvLocalKey.Index();
    index.add(scope,group,tuple,UUID.randomUUID());
    index.add(scope,group.deepCopy().put("id","another"),tuple,UUID.randomUUID());
    index.verify();
    var next=new CsvLocalKey.Index();
    next.add(scope,group,tuple,UUID.randomUUID());
    next.verify();
    var variant=JSON.createObjectNode().put("id_sede","\u0085 0  07\u00a0");
    assertThat(CsvLocalKey.tuple(variant,group)).containsExactly("0  07");
    assertThat(CsvLocalKey.tuple(variant.put("id_sede","\ufeff007"),group)).containsExactly("\ufeff007");
    assertThat(CsvLocalKey.tuple(variant.put("id_sede"," e\u0301 "),group)).containsExactly("\u00e9");
    assertThat(variant.path("id_sede").textValue()).isEqualTo(" e\u0301 ");
  }

  @ParameterizedTest
  @CsvSource({"IDENTITY,A,B,A,B", "INTEGER_GROUP_DOT_V1,1.234,2.345,1234,2345"})
  void mixedKeyOnlyMaterializesTheSemanticComponent(String reader,String first,String second,
                                                    String expectedFirst,String expectedSecond) throws Exception {
    var v=vector(2);
    var r=v.get("revision2");
    var b=(ObjectNode)r.get("mapping");
    ObjectNode zone=(ObjectNode)b.at("/include/0");
    zone.put("reader",reader);
    for(var row:v.get("rawRows")){
      var raw=(ObjectNode)row;
      raw.put("zona","A".equals(str(raw,"zona"))?first:second);
    }
    ((ObjectNode)zone.get("target")).put("role","IDENTITY").put("propertyIri",CsvColumnAccessTest.CODE);
    b.put("bundleHash",unsigned(b,"bundleHash"));
    new LotContract(new FrozenContractValidator(JSON),true).verifyStoredMapping(b);
    var event=outcome(v,r);
    var items=new ArrayList<LotGraph.Contribution>();
    for(var h:r.get("handoffs")){
      var raw=v.get("rawRows").get(items.size());
      var p=h.get("payload");
      ((ObjectNode)p.get("canonicalPayload")).put(CsvColumnAccessTest.CODE,
          first.equals(str(raw,"zona"))?expectedFirst:expectedSecond);
      LotGraph.verifyProjection(b,h.get("lot"),p,raw,r.at("/model/source/projection/columns"));
      items.add(new LotGraph.Contribution(UUID.randomUUID(),p,raw));
    }
    var graph=new LotGraph(b,event);
    graph.prepareIdentities(items);
    var doc=graph.build(items);
    for(var obj:doc.get("objects"))assertThat(obj.get("properties").properties()).extracting(Map.Entry::getKey)
        .containsExactlyInAnyOrder(CsvColumnAccessTest.CODE,CsvColumnAccessTest.TITLE);
    assertThat(doc.get("stableKeys").size()).isZero();
    ((ObjectNode)event.at("/measures/1/coverage")).put("matchedRows",0);
    assertThatThrownBy(()->LotParts.build(items,Map.of(),b,event)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void fourMemberSourceRequiresEnabledVerifiedMapping() throws Exception {
    var r=vector(1).get("revision1");
    var b=(ObjectNode)r.get("mapping");
    var pub=r.get("configuration");
    var runtime=resolver(pub,str(b.get("scope"),"tenant"));
    runtime.lotContract=new LotContract(new FrozenContractValidator(JSON));
    assertThatThrownBy(()->runtime.lotCandidate(b,pub)).isInstanceOf(FrozenContractValidator.ContractViolation.class);
    runtime.lotContract=new LotContract(new FrozenContractValidator(JSON),true);
    b.put("bundleHash",hash("changed"));
    assertThatThrownBy(()->runtime.lotCandidate(b,pub)).hasMessage("UDP_LOT_INVALID");
    var v3=vector(3).get("revision1");
    var semantic=(ObjectNode)v3.get("mapping");
    var original=(ObjectNode)v3.get("configuration");
    ((ObjectNode)original.at("/extractionProfile/runtime/udp/resolution")).remove(List.of("canonicalKeyProperty","matchProperty"));
    original.put("checksum",unsigned(original,"checksum"));
    ((ObjectNode)semantic.get("scope")).put("bundleRef",str(original,"bundleId")+":1:"+str(original,"checksum"));
    semantic.put("bundleHash",unsigned(semantic,"bundleHash"));
    var resolver=resolver(original,str(semantic.get("scope"),"tenant"));
    resolver.lotContract=runtime.lotContract;
    assertThatThrownBy(()->resolver.lotCandidate(semantic,original)).hasMessage("UDP_RESOLUTION_PROFILE_UNSUPPORTED");
  }

  @Test void rechecksOwnerOnInstallBeforeResolvingTheLivePublication() throws Exception {
    var r=vector(1).get("revision1");
    var b=r.get("mapping");
    var hashes=r.get("hashes");
    String digest=str(hashes,"candidateHash"),evidence=str(hashes,"evidenceHash");
    var id=UUID.randomUUID();
    var receipts=JSON.createArrayNode();
    for(String consumer:List.of("UDP","INGESTION_RUNTIME")){
      var a=receipts.addObject().put("consumer",consumer).put("compatible",true)
          .put("expiresAt",java.time.OffsetDateTime.now().plusMinutes(5).toString())
          .put("attestationRef",consumer.equals("UDP")?id.toString():"ingestion:"+digest.substring(7));
      for(String key:List.of("bundleHash","configurationHash","configRevision"))a.set(key,b.get(key));
    }
    Map<String,Object> request=Map.of("attempts",1,"mapping",b.toString(),"attestations",receipts.toString(),
        "attestation_ref",id,"candidate_hash",digest,"expected_hash",digest,"bundle_hash",str(b,"bundleHash"),
        "publication_hash",hash(r.get("configuration")),"binding","OWNER","evidence_hash",evidence);
    var db=mock(org.springframework.jdbc.core.simple.JdbcClient.class);
    var sql=mock(org.springframework.jdbc.core.simple.JdbcClient.StatementSpec.class,RETURNS_SELF);
    var result=mock(org.springframework.jdbc.core.simple.JdbcClient.ResultQuerySpec.class);
    when(db.sql(anyString())).thenReturn(sql);
    JdbcClient.MappedQuerySpec<String> held=mock();
    when(sql.query(String.class)).thenReturn(held);
    when(held.list()).thenReturn(List.of());
    when(sql.query()).thenReturn(result);
    when(result.listOfRows()).thenReturn(List.of(request));
    var publications=mock(PublishedRuntimeConfiguration.class);
    var gate=new LotCompatibility(null,new LotContract(new FrozenContractValidator(JSON),true),publications,db,null);
    gate.ownerClient=mock(CsvOwnerClient.class);
    when(gate.ownerClient.candidate(b.get("scope"),digest,evidence))
        .thenThrow(PublicationAccessFailure.status(403,null,java.time.Instant.now()));
    gate.installNext();
    verify(gate.ownerClient).candidate(b.get("scope"),digest,evidence);
    verifyNoInteractions(publications);
    // No installation without the owner. The request stays open in case the permission returns.
    verify(sql).param("reason","UDP_PUBLICATION_ACCESS_DENIED");
    verify(sql).param("retry",true);
  }

  @Test void exactCopies() throws Exception {
    assertThat(digest(DATA+"impronte.json")).isEqualTo("sha256:7aabb1cc7a05feab2e8b6ca2ac4688175248d6141369d44295d6697893cb5c02");
    var manifest=decode(bytes(DATA+"impronte.json"));
    assertThat(manifest.size()).isEqualTo(6);
    for(var file:manifest.properties()){
      String name=file.getKey();
      assertThat(digest((name.contains(".schema.")?DIR:DATA)+name)).isEqualTo(file.getValue().asText());
      if(name.contains(".schema."))assertThat(digest("/contracts/deferred/"+name)).isEqualTo(file.getValue().asText());
    }
  }

  static ObjectNode candidate(JsonNode r){
    var candidate=JSON.createObjectNode();
    candidate.set("publication",r.get("configuration"));
    for(String k:List.of("evidence","mapping","asset"))candidate.set(k,r.get(k));
    return candidate;
  }

  private static void rebind(ObjectNode candidate){
    var model=(ObjectNode)candidate.at("/evidence/model");
    var binding=(ObjectNode)model.at("/result/binding");
    binding.put("planHash",hash(model.get("plan"))).put("profileHash",hash(model.get("source")))
        .put("basisHash",unsigned(model,"result"));
    ((ObjectNode)model.at("/result/approval")).put("basisHash",str(binding,"basisHash"))
        .put("rulesHash",hash(model.at("/result/rules")));
    var b=(ObjectNode)candidate.get("mapping");
    for(String k:List.of("binding","approval"))((ObjectNode)b.get("model")).set(k,model.get("result").get(k));
    var pub=(ObjectNode)candidate.get("publication");
    pub.put("checksum",unsigned(pub,"checksum"));
    ((ObjectNode)b.get("scope")).put("bundleRef",str(pub,"bundleId")+":"+str(pub,"bundleVersion")+":"+str(pub,"checksum"));
    b.put("bundleHash",unsigned(b,"bundleHash"));
    for(String k:List.of("scope","bundleHash"))((ObjectNode)candidate.get("evidence")).set(k,b.get(k));
  }

  @ParameterizedTest @CsvSource({"1,PROPERTY","3,LOCAL_KEY"})
  void rejectsAlternativeBeforeProjection(int vector,String role) throws Exception {
    var candidate=candidate(vector(vector).get("revision2"));
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    var leaf=(ObjectNode)candidate.at("/evidence/model/plan/leaves/1");
    var alternative=leaf.withArray("alternatives").addObject().put("fact","f").put("scope","s")
        .put("unknown","u").put("reason","r");
    var target=alternative.putObject("target").put("node","record").put("direction","FORWARD")
        .put("role","PROPERTY").put("propertyIri",CsvColumnAccessTest.TITLE);
    rebind(candidate);
    LotCompatibility.verifyCandidate(candidate,contract);
    target.put("role",role).remove("propertyIri");
    rebind(candidate);
    if(vector==3)LotCompatibility.verifyCandidate(candidate,new LotContract(new FrozenContractValidator(JSON)));
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract)).hasMessage(CsvLocalKey.INVALID);
  }

  @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings={"column","name","evidence","rules"})
  void checksWholeApprovedModel(String change) throws Exception {
    var candidate=candidate(vector(3).get("revision2"));
    var model=candidate.at("/evidence/model");
    var columns=(ObjectNode)model.at("/source/projection/columns");
    switch(change){
      case "column" -> ((ObjectNode)columns.get("titolo")).put("unexpected",true);
      case "name" -> columns.set("",columns.get("titolo"));
      case "evidence" -> ((ObjectNode)model.at("/evidence/0")).put("kind","ATTESTED");
      case "rules" -> model.at("/result/rules").forEach(rule->
          ((ObjectNode)rule).put("status","FAIL").put("counterexample","example").remove("proof"));
    }
    rebind(candidate);
    LotCompatibility.verifyCandidate(candidate,new LotContract(new FrozenContractValidator(JSON)));
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract)).hasMessage(CsvLocalKey.INVALID);
  }

  @Test void publicationMustPinTheAssetFile() throws Exception {
    var candidate=candidate(vector(1).get("revision2"));
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    ((ObjectNode)candidate.at("/publication/extractionProfile/runtime")).put("contentHash",hash("other-file"));
    rebind(candidate);
    assertThat(candidate.at("/asset/fileHash")).isEqualTo(candidate.at("/evidence/model/source/observed/fileHash"));
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract)).hasMessage(CsvLocalKey.PINS);
  }

  @Test void conceptLengthStillAppliesAlongsideIriReference() throws Exception {
    var validator=new FrozenContractValidator(JSON);
    var schema=decode(bytes(DIR+"ouf.row-model.v2.csv-key-128.schema.json"));
    var model=vector(1).at("/revision2/evidence/model");
    String id=UUID.randomUUID().toString(),pin="urn:vocab@"+id;
    var map=((ObjectNode)model.get("plan")).withArray("valueMaps").addObject()
        .put("revisionId",id).put("valueMapRef",pin).put("targetVocabulary",pin).put("definitionSha256","a".repeat(64));
    var entry=map.putObject("definition").put("targetVocabulary",pin).putArray("entries").addObject()
        .put("code","one").put("concept","urn:"+"a".repeat(508));
    validator.validateDocument(schema,model);
    entry.put("concept","urn:"+"a".repeat(509));
    assertThatThrownBy(()->validator.validateDocument(schema,model)).isInstanceOf(FrozenContractValidator.ContractViolation.class);
  }

  @Test void approvedFileEvidenceMustStillMatchAfterRebinding() throws Exception {
    var candidate=candidate(vector(1).get("revision2"));
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    ((ObjectNode)candidate.at("/evidence/model/evidence/0")).put("detail",hash("other-file"));
    rebind(candidate);
    new FrozenContractValidator(JSON).validateDocument(decode(bytes(DIR+"ouf.row-model.v2.csv-key-128.schema.json")),
        candidate.at("/evidence/model"));
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract)).hasMessage(CsvLocalKey.INVALID);
  }

  @ParameterizedTest @CsvSource({"<html>busy</html>,true","'{\"contract\":',true","'',true","{},false"})
  void onlyAReadableDifferentMappingIsDefinitive(String answer,boolean temporary) throws Exception {
    var v=vector(3);
    var pub=v.at("/revision1/configuration");
    var envelope=JSON.createObjectNode().put("tenantId",str(v,"tenant")).put("sourceId",str(v,"sourceId"))
        .put("checksum",str(pub,"checksum"));
    envelope.set("bundle",pub);
    var gateway=new PublishedRuntimeConfiguration(JSON,"https://offline.invalid","unused",str(v,"tenant"),
        new ReferenceBatchSettings(65536,100,100,1000000,1,1,1)){
      @Override HttpResponse<byte[]> exchange(String path,byte[] body){
        var response=mock(HttpResponse.class);
        when(response.body()).thenReturn((path.contains("/mapping-bundles/")?answer:envelope.toString())
            .getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return response;
      }
    };
    var failure=catchThrowableOfType(RuntimeException.class,()->gateway.lotPublication(v.at("/revision1/mapping")));
    assertThat(failure).hasMessage(temporary?"UDP_PUBLICATION_RESPONSE_INVALID":"UDP_PINNED_PROFILE_INVALID");
    assertThat(LotRetry.of(failure).temporary()).isEqualTo(temporary);
  }

  // Keep the native resolver, including checksum and binding checks. Only the registry is offline.
  static PublishedRuntimeConfiguration resolver(JsonNode pub,String tenant){
    return new PublishedRuntimeConfiguration(JSON,"https://offline.invalid","unused",tenant,
        new ReferenceBatchSettings(65536,100,100,1000000,1,1,1)){
      @Override HttpResponse<byte[]> exchange(String path,byte[] body){
        assertThat(path).endsWith("-batch");
        var page=JSON.createObjectNode().put("contract","ouf.semantic.reference-batch.v1").put("registryVersion","test");
        var results=page.putArray("results");
        for(var pin:pub.get("semanticReferenceBindings")){
          int i=results.size();
          var result=results.addObject().put("index",i).put("outcome","RESOLVED");
          result.setAll((ObjectNode)pin);
          result.putObject("resolved").put("semantic_id",str(pin,"semanticId")).put("semantic_version",str(pin,"semanticVersion"))
              .put("revision_id",str(pin,"revisionId")).put("publication_set_id",str(pin,"publicationSetId"))
              .put("status","ACTIVE").put("artifact_type",i==0?"CLASS":"PROPERTY");
        }
        var response=mock(HttpResponse.class);
        when(response.statusCode()).thenReturn(200);
        when(response.body()).thenReturn(page.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return response;
      }
    };
  }

  @ParameterizedTest @CsvSource({"1,1","1,2","2,1","2,2","3,1","3,2"})
  void common(int n,int rev) throws Exception {
    var v=vector(n);
    var r=v.get("revision"+rev);
    var b=r.get("mapping");
    var pub=r.get("configuration");
    var candidate=candidate(r);
    var hashes=r.get("hashes");
    assertThat(hash(candidate)).isEqualTo(str(hashes,"candidateHash"));
    assertThat(hash(r.get("reviewInput"))).isEqualTo(str(hashes,"configurationHash"));
    assertThat(hash(r.get("evidence"))).isEqualTo(str(hashes,"evidenceHash"));
    assertThat(unsigned(pub,"checksum")).isEqualTo(str(hashes,"checksum"));
    assertThat(hash(r.get("firstRaw"))).isEqualTo(str(hashes,"rawHash"));
    for(String k:List.of("planHash","basisHash","profileHash"))assertThat(b.at("/model/binding/"+k)).isEqualTo(hashes.get(k));
    assertThat(b.at("/model/approval/rulesHash")).isEqualTo(hashes.get("rulesHash"));
    assertThat(b.get("bundleHash")).isEqualTo(hashes.get("bundleHash"));
    assertThat(r.at("/handoffs/0/item/payloadHash")).isEqualTo(hashes.get("payloadHash"));
    assertThat(r.at("/handoffs/0/payload/contentHash")).isEqualTo(hashes.get("contentHash"));
    assertThat(r.at("/handoffs/0/payload/changeRepresentation/canonicalContentHash")).isEqualTo(hashes.get("canonicalContentHash"));
    var old=new LotContract(new FrozenContractValidator(JSON));
    if(n==3)LotCompatibility.verifyCandidate(candidate,old);
    else assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,old))
        .isInstanceOf(FrozenContractValidator.ContractViolation.class);
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    LotCompatibility.verifyCandidate(candidate,contract);
    var runtime=resolver(pub,str(v,"tenant"));
    runtime.lotContract=contract;
    var profiles=runtime.lotCandidate(b,pub);
    LotCompatibility.nativePins(b,profiles);
    for(String type:List.of("ouf.mapping-bundle.v1","ouf.row-model.v2")){
      var doc=decode(bytes(DIR+type+".csv-key-128.schema.json"));
      new FrozenContractValidator(JSON).validateDocument(doc,type.contains("mapping")?b:r.get("model"));
    }
    graph(v,r,contract);
    if(n==3)graph(v,r,old);
    for(var h:r.get("handoffs")){
      contract.envelope(h,true);
      LotContract.payload(b,h.get("payload"));
    }
  }

  @Test void missingBitemporalPropertiesIsExplicit() throws Exception {
    var r=vector(3).get("revision1");
    var pub=(ObjectNode)r.get("configuration");
    ((ObjectNode)pub.at("/extractionProfile/runtime/udp/materialization")).remove("bitemporalProperties");
    var b=(ObjectNode)r.get("mapping");
    for(boolean enabled:List.of(false,true)){
      var contract=new LotContract(new FrozenContractValidator(JSON),enabled);
      assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate(r),contract))
          .isInstanceOf(PublishedRuntimeConfiguration.MissingBitemporal.class).hasMessage("UDP_CSV_BITEMPORAL_PROPERTIES_REQUIRED");
    }
    pub.put("checksum",unsigned(pub,"checksum"));
    ((ObjectNode)b.get("scope")).put("bundleRef",str(pub,"bundleId")+":1:"+str(pub,"checksum"));
    b.put("bundleHash",unsigned(b,"bundleHash"));
    var runtime=resolver(pub,str(b.get("scope"),"tenant"));
    assertThatThrownBy(()->runtime.lotCandidate(b,pub)).hasMessage("UDP_CSV_BITEMPORAL_PROPERTIES_REQUIRED");
  }

  @Test void theRuntimeAcceptsAPublicationWithoutAKeyOnlyForRowsWithoutACode() throws Exception {
    var r=vector(3).get("revision1");
    var pub=(ObjectNode)r.get("configuration");
    var b=(ObjectNode)r.get("mapping");
    var resolution=(ObjectNode)pub.at("/extractionProfile/runtime/udp/resolution");
    resolution.remove(List.of("canonicalKeyProperty","matchProperty"));
    pub.put("checksum",unsigned(pub,"checksum"));
    ((ObjectNode)b.get("scope")).put("bundleRef",str(pub,"bundleId")+":1:"+str(pub,"checksum"));
    var runtime=resolver(pub,str(b.get("scope"),"tenant"));
    assertThatThrownBy(()->runtime.lotCandidate(b,pub)).hasMessage("UDP_RESOLUTION_PROFILE_UNSUPPORTED");
    for(var group:b.get("groups"))((ObjectNode)group).putArray("key");
    LotCompatibility.nativePins(b,runtime.lotCandidate(b,pub));
    ((ObjectNode)b.get("source")).put("mode","SCHEMA");
    assertThatThrownBy(()->runtime.lotCandidate(b,pub)).hasMessage("UDP_RESOLUTION_PROFILE_UNSUPPORTED");
  }

  static ObjectNode outcome(JsonNode v,JsonNode r){
    var rows=v.get("rawRows");
    var event=JSON.createObjectNode().put("contract","ouf.lot-outcome.v1").put("status","COMPLETE")
        .put("rows",rows.size()).put("represented",rows.size()).put("duplicateRows",0).put("handoffCount",rows.size());
    event.set("lot",r.at("/handoffs/0/lot"));
    event.set("handoffsHash",r.at("/hashes/handoffsHash"));
    for(String key:List.of("excluded","blocks","anomalies","reviews","results"))event.putArray(key);
    for(var leaf:r.at("/mapping/include")){
      String field=str(leaf,"field");
      var counts=new TreeMap<String,Integer>();
      rows.forEach(row->counts.merge(hash(ValueWhitespace.trim(row.get(field).textValue())),1,Integer::sum));
      var metric=event.withArray("measures").addObject().put("field",field).put("observations",rows.size())
          .put("missing",0).put("distinct",counts.size());
      counts.forEach((key,count)->metric.withArray("distribution").addObject().put("bucketHash",key).put("count",count.intValue()));
      metric.putObject("coverage").put("matched",counts.size()).put("matchedRows",rows.size()).put("unmatched",0)
          .put("unmatchedRows",0).put("ambiguous",0).put("ambiguousRows",0);
    }
    return event.put("outcomeHash",hash(event));
  }

  static void graph(JsonNode v,JsonNode r,LotContract contract){
    var event=outcome(v,r);
    contract.envelope(event,false);
    graphWithManifest(v,r,event);
  }

  private static void graphWithManifest(JsonNode v,JsonNode r,JsonNode event){
    var b=r.get("mapping");
    LotContract.report(b,event);
    var items=new ArrayList<LotGraph.Contribution>();
    var manifest=new ArrayList<JsonNode>();
    var labels=CsvColumnAccess.handoffLabels(r.at("/configuration/dataAccessPolicies"),b);
    var group=b.at("/groups/0");
    for(var h:r.get("handoffs")){
      int i=items.size();
      var raw=v.get("rawRows").get(i);
      var p=h.get("payload");
      var proof=LotOccurrence.verify(b,h.get("lot"),p,raw,null);
      assertThat(hash(raw)).isEqualTo(r.at("/asset/rowHashes/"+i).textValue());
      var tuple=CsvLocalKey.tuple(raw,group);
      assertThat(JSON.<JsonNode>valueToTree(tuple)).isEqualTo(v.at("/expected/tuples/"+i));
      assertThat(CsvLocalKey.digest(b.get("scope"),group,tuple)).isEqualTo(v.at("/expected/local/"+i).textValue());
      if(i==0){
        assertThat(proof.row()).isEqualTo(str(r,"rowRef"));
        assertThat(proof.key()).isEqualTo(str(r,"K"));
      }
      assertThat(p.get("dataAccessLabels")).isEqualTo(labels);
      assertThat(p.get("canonicalPayload")).isEqualTo(v.at("/expected/payload/"+i));
      LotGraph.verifyProjection(b,h.get("lot"),p,raw,r.at("/model/source/projection/columns"));
      items.add(new LotGraph.Contribution(UUID.randomUUID(),p,raw));
      manifest.add(h.get("item"));
    }
    manifest.sort(Comparator.comparing(i->str(i,"handoffId")));
    assertThat(hash(manifest)).isEqualTo(str(event,"handoffsHash"));
    var instance=new LotGraph(b,event);
    instance.prepareIdentities(items);
    var doc=instance.build(items);
    assertThat(doc.get("objects").size()).isEqualTo(items.size());
    assertThat(doc.get("stableKeys").size()).isZero();
    var replay=LotParts.build(items.reversed(),Map.of(),b,event);
    for(String k:List.of("objects","bindings"))assertThat(doc.get(k)).isEqualTo(replay.get(k));
    for(var c:items){
      var object=doc.get("objects").get(c.urban().toString());
      assertThat(object.get("properties")).isEqualTo(c.payload().get("canonicalPayload"));
      assertThat(doc.toString()).doesNotContain(str(r,"L"));
    }
  }

  private static void patch(JsonNode v,JsonNode operations){
    for(var op:operations){
      String path=str(op,"path");
      int slash=path.lastIndexOf('/');
      String name=path.substring(slash+1);
      var parent=v.at(path.substring(0,slash));
      if(!"add".equals(str(op,"op")))assertThat(v.at(path).isMissingNode()).as(path).isFalse();
      if(parent instanceof ArrayNode array){
        if(name.equals("-"))array.add(op.get("value"));
        else if("remove".equals(str(op,"op")))array.remove(Integer.parseInt(name));
        else array.set(Integer.parseInt(name),op.get("value"));
      }else if("remove".equals(str(op,"op")))((ObjectNode)parent).remove(name);
      else ((ObjectNode)parent).set(name,op.get("value"));
    }
  }

  static void refreshManifest(Iterable<? extends JsonNode> deliveries,ObjectNode event){
    var manifest=new ArrayList<JsonNode>();
    for(var h:deliveries)manifest.add(((ObjectNode)h.get("item")).put("payloadHash",hash(h.get("payload"))));
    manifest.sort(Comparator.comparing(i->str(i,"handoffId")));
    event.put("handoffsHash",hash(manifest));
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
  }

  @ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings={"","/lot","/lot/scope","/item","/payload/lotOccurrence"})
  void closedEnvelope(String path) throws Exception {
    var v=vector(1);
    var r=v.get("revision2");
    var h=r.at("/handoffs/0");
    ((ObjectNode)h.at(path)).put("extra","unrelated");
    refreshManifest(r.get("handoffs"),outcome(v,r));
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    assertThatThrownBy(()->contract.envelope(h,true))
        .isInstanceOfAny(FrozenContractValidator.ContractViolation.class,IllegalArgumentException.class);
  }

  @ParameterizedTest @CsvSource({"extra","qualitySummary","sourceRevision","relationshipResolutionStrategyRefs",
      "baseRevisionRef","version","missingMappingRefs"})
  void closedTechnicalPayload(String field) throws Exception {
    var v=vector(1);
    var r=v.get("revision2");
    var h=r.at("/handoffs/0");
    var p=(ObjectNode)h.get("payload");
    switch(field){
      case "qualitySummary" -> p.putObject(field).put("note","unrelated");
      case "sourceRevision" -> ((ObjectNode)p.get("sourceIdentity")).put(field,"unrelated");
      case "relationshipResolutionStrategyRefs" -> ((ObjectNode)p.get("contractRefs")).putArray(field).add("unrelated");
      case "missingMappingRefs" -> ((ObjectNode)p.get("contractRefs")).remove("mappingRefs");
      case "baseRevisionRef" -> ((ObjectNode)p.get("changeRepresentation")).put(field,"unrelated");
      case "version" -> ((ObjectNode)p.at("/dataAccessLabels/0")).put(field,"unrelated");
      default -> p.put(field,"unrelated");
    }
    var event=outcome(v,r);
    refreshManifest(r.get("handoffs"),event);
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    contract.envelope(event,false);
    contract.envelope(h,true);
    assertThatThrownBy(()->LotContract.payload(r.get("mapping"),p)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void technicalCheckPinsTheVerifiedPublication() throws Exception {
    var r=vector(1).get("revision2");
    var candidate=candidate(r);
    var mapping=r.get("mapping");
    var pub=r.get("configuration");
    var scope=mapping.get("scope");
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    var runtime=resolver(pub,str(scope,"tenant"));
    runtime.lotContract=contract;
    var request=new org.springframework.mock.web.MockHttpServletRequest();
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.require(request,LotCompatibility.CHECK,str(scope,"sourceId"),null)).thenReturn(str(scope,"tenant"));
    when(auth.ownerBound(request)).thenReturn(true);
    var gate=new LotCompatibility(auth,contract,runtime,null,mock(TransactionTemplate.class));
    gate.csvPartitionKey="configured";
    gate.ownerClient=mock(CsvOwnerClient.class);
    gate.head=mock(LotHead.class);
    gate.checkMapping(JSON.writeValueAsBytes(candidate),request);
    var caps=org.mockito.ArgumentCaptor.forClass(ObjectNode.class);
    verify(gate.head).recordProfile(caps.capture(),eq(mapping),eq(pub));
    assertThat(caps.getValue().get("mappingRefs")).isEqualTo(pub.at("/extractionProfile/runtime/execution/mappingRefs"));
    assertThat(str(caps.getValue(),"csvPartitionKey")).isEqualTo("configured");
  }

  @ParameterizedTest @org.junit.jupiter.params.provider.EnumSource(value=CsvOwnerClient.Operation.class,names={"HANDOFF","OUTCOME"})
  void technicalConfirmationDoesNotInsertBeforeValidation(CsvOwnerClient.Operation operation) throws Exception {
    var r=vector(1).get("revision2");
    var lot=r.at("/handoffs/0/lot");
    var scope=lot.get("scope");
    var key=new CsvOwnerClient.Key(str(scope,"tenant"),str(scope,"sourceId"),str(lot,"ingestionRunId"),operation);
    var proof=new CsvOwnerClient.Proof(key,hash("grant"),UUID.randomUUID().toString(),str(lot,"lotId"),
        str(scope,"bundleRef"),Long.MAX_VALUE,null);
    var client=mock(CsvOwnerClient.class);
    when(client.run(key.tenant(),key.source(),key.run(),operation)).thenReturn(proof);
    var head=mock(LotHead.class);
    when(head.csvInstalled(key.tenant(),key.source(),proof.ref(),null,null)).thenReturn(r.get("mapping"));
    var db=CsvColumnAccessTest.database();
    var sql=db.sql("setup");
    when(sql.query()).thenReturn(mock(JdbcClient.ResultQuerySpec.class));
    var tx=mock(TransactionTemplate.class);
    doAnswer(call->{ call.<java.util.function.Consumer<org.springframework.transaction.TransactionStatus>>getArgument(0)
        .accept(null); return null; }).when(tx).executeWithoutResult(any());
    var authority=new CsvRunAuthority(db,tx,head,client);
    assertThat(authority.confirm(lot,operation,()->{})).isSameAs(proof);
    verify(sql,never()).update();
    if(operation==CsvOwnerClient.Operation.HANDOFF)verify(db).sql(contains("select exists(select from ouf_udp.lot_owner_run"));
    else {
      authority.verify(proof,lot,operation);
      verify(sql).update();
    }
  }

  @ParameterizedTest @CsvSource({"append","replace","remove","reverse","missingPin","partition","item","source","bundle","time","raw","valid"})
  void technicalIntakeBeforeRaw(String change) throws Exception {
    var v=vector(1);
    var r=v.get("revision2");
    var h=r.at("/handoffs/0");
    var p=(ObjectNode)h.get("payload");
    var refs=(ObjectNode)p.get("contractRefs");
    var sent=refs.withArray("mappingRefs");
    var expected=(ArrayNode)r.at("/configuration/extractionProfile/runtime/execution/mappingRefs");
    String code=str(r.get("firstRaw"),"id_sede");
    switch(change){
      case "append" -> sent.add(code);
      case "replace" -> sent.set(0,TextNode.valueOf(code));
      case "remove" -> sent.removeAll();
      case "reverse" -> { expected.add("second"); sent.insert(0,"second"); }
      case "item" -> ((ObjectNode)h.get("item")).put("typeCode",code);
      case "source" -> ((ObjectNode)p.get("sourceIdentity")).put("sourceId",code);
      case "bundle" -> { refs.put("bundleRef",code); p.put("publicationRef",code); }
      case "time" -> p.put("acquiredAt","2026-01-02T00:01:00+00:00");
      case "raw" -> p.put("rawObjectRef","lake://"+str(p,"rawObjectRef").substring(7).toUpperCase(Locale.ROOT));
    }
    var event=outcome(v,r);
    refreshManifest(r.get("handoffs"),event);
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    contract.envelope(event,false);
    if(change.equals("append")){
      contract.envelope(h,true);
      LotContract.payload(r.get("mapping"),p);
      graphWithManifest(v,r,event);
    }
    var db=CsvColumnAccessTest.database();
    var sql=db.sql("setup");
    var pins=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(pins);
    when(pins.listOfRows()).thenReturn(List.of(Map.of("version","1","bundle",r.get("mapping").toString())));
    var row=new HashMap<String,Object>();
    row.put("mapping_refs",change.equals("missingPin")?null:expected.toString());
    row.put("partition_key",change.equals("partition")?"other":"part-0");
    row.put("columns",r.at("/model/source/projection/columns").toString());
    when(pins.singleRow()).thenReturn(row);
    var lake=mock(HandoffIntakeService.class);
    var reachedRaw=new IllegalStateException("RAW");
    when(lake.sourceRaw(any(),any())).thenThrow(reachedRaw);
    var tx=mock(TransactionTemplate.class);
    var intake=new LotIntake(db,tx,lake,contract);
    intake.runs=spy(new CsvRunAuthority(null,null,null,mock(CsvOwnerClient.class)));
    doReturn(mock(CsvOwnerClient.Proof.class)).when(intake.runs).confirm(any(),any(),any());
    var failure=catchThrowable(()->intake.ownerAccept(h,true,"handoff:"+str(r,"K").substring(7),
        str(r.get("asset"),"fileHash"),null,()->{}));
    if(change.equals("valid"))assertThat(failure).isSameAs(reachedRaw);
    else assertThat(failure).isInstanceOf(IllegalArgumentException.class).hasMessage("UDP_LOT_INVALID");
    verifyNoInteractions(tx);
  }

  @Test void sameTextInApprovedPropertyIsAllowed() throws Exception {
    var v=vector(1);
    var r=v.get("revision2");
    var row=(ObjectNode)v.at("/rawRows/0");
    var p=(ObjectNode)r.at("/handoffs/0/payload");
    row.set("titolo",row.get("id_sede"));
    ((ObjectNode)p.get("canonicalPayload")).set(CsvColumnAccessTest.TITLE,row.get("titolo"));
    p.put("contentHash",hash(p.get("canonicalPayload")));
    ((ObjectNode)p.get("changeRepresentation")).set("canonicalContentHash",p.get("contentHash"));
    refreshManifest(r.get("handoffs"),outcome(v,r));
    LotContract.payload(r.get("mapping"),p);
    LotGraph.verifyProjection(r.get("mapping"),r.at("/handoffs/0/lot"),p,row,r.at("/model/source/projection/columns"));
  }

  @Test void assetMatchAloneCannotProveRawOwnership() throws Exception {
    var r=vector(1).get("revision2");
    var db=CsvColumnAccessTest.database();
    var query=mock(org.springframework.jdbc.core.simple.JdbcClient.StatementSpec.class,RETURNS_SELF);
    var missing=mock(org.springframework.jdbc.core.simple.JdbcClient.MappedQuerySpec.class);
    when(db.sql(contains("lot_owner_raw"))).thenReturn(query);
    when(query.query(Boolean.class)).thenReturn(missing);
    when(missing.single()).thenReturn(false);
    var p=r.at("/handoffs/0/payload");
    String file=str(r.get("asset"),"fileHash");
    assertThatThrownBy(()->LotOccurrence.verifyRow(db,r.get("mapping"),p,r.get("firstRaw"),file))
        .hasMessage(CsvLocalKey.MISMATCH);
    verify(query).param(anyString(),eq(str(r.at("/mapping/scope"),"tenant")));
    verify(query).param(anyString(),eq(UUID.fromString(str(p,"ingestionRunId"))));
    verify(query).param(anyString(),eq("raw:"+str(r,"K").substring(7)));
    verify(query).param(anyString(),eq(UUID.fromString(str(p,"rawObjectRef").substring(7))));
  }

  @Test void occurrenceMustBelongToTheLotRun() throws Exception {
    var r=vector(1).get("revision2");
    var h=r.at("/handoffs/0");
    var p=(ObjectNode)h.get("payload");
    p.put("ingestionRunId",UUID.randomUUID().toString());
    assertThatThrownBy(()->LotOccurrence.verify(r.get("mapping"),h.get("lot"),p,r.get("firstRaw"),null))
        .hasMessage(CsvLocalKey.MISMATCH);
  }

  @TestFactory List<DynamicTest> mutations() throws Exception {
    var tests=new ArrayList<DynamicTest>();
    var validator=new FrozenContractValidator(JSON);
    var contract=new LotContract(validator,true);
    var schemas=new HashMap<String,JsonNode>();
    for(String type:List.of("ouf.mapping-bundle.v1","ouf.row-model.v2")){
      var doc=decode(bytes(DIR+type+".csv-key-128.schema.json"));
      schemas.put(type,doc);
    }
    for(var m:decode(bytes(DATA+"mutazioni.json"))){
      String stage=str(m,"stage"),id=str(m,"id"),code=str(m,"expectedCode");
      if(!Set.of("row-schema","bundle-schema","plan","values","binding","proposal","publication","install","delivery").contains(stage)
          && !id.equals("no-visible-root"))continue;
      tests.add(DynamicTest.dynamicTest(id,()->{
        var v=vector(Integer.parseInt(str(m,"vector").substring(1)));
        patch(v,m.get("patch"));
        var r=v.get(Set.of("publication","install","delivery").contains(stage)?"revision2":"revision1");
        var b=r.get("mapping");
        var model=r.get("model");
        switch(stage){
          case "row-schema","bundle-schema" -> {
            var input=stage.equals("row-schema")?model:b;
            assertThatThrownBy(()->validator.validateDocument(schemas.get(str(input,"contract")),input))
                .isInstanceOf(FrozenContractValidator.ContractViolation.class);
            if(stage.equals("row-schema"))
              assertThatThrownBy(()->contract.verifyCsvModel(model)).hasMessage(code);
            else assertThatThrownBy(()->contract.verifyStoredMapping(b))
                .isInstanceOfAny(IllegalArgumentException.class,FrozenContractValidator.ContractViolation.class);
          }
          case "proposal" -> {
            // UDP checks the frozen classification and exact projection, not the upstream proposal command.
            if(id.equals("open-mcp"))assertThatThrownBy(()->LotCompatibility.projection(b,model)).hasMessage("UDP_LOT_INVALID");
            else assertThatThrownBy(()->CsvColumnAccess.verifyPlan(b,model)).hasMessage("UDP_LOT_INVALID");
          }
          case "plan","binding" -> assertThatThrownBy(()->CsvLocalKey.model(model)).hasMessage(code);
          case "values" -> {
            if(id.equals("trim-duplicate") || id.equals("non-minimal")){
              var event=outcome(v,r);
              contract.envelope(event,false);
              LotContract.report(b,event);
              var items=new ArrayList<LotGraph.Contribution>();
              for(var h:r.get("handoffs"))
                items.add(new LotGraph.Contribution(UUID.randomUUID(),h.get("payload"),v.get("rawRows").get(items.size())));
              var graph=new LotGraph(b,event);
              graph.prepareIdentities(items);
              assertThatThrownBy(()->graph.build(items)).hasMessage(id.equals("trim-duplicate")?"MULTIPLE_MATCHES":code);
            }else assertThatThrownBy(()->CsvLocalKey.tuple(v.at("/rawRows/0"),b.at("/groups/0"))).hasMessage(code);
          }
          case "publication" -> assertThatThrownBy(()->CsvLocalKey.publication(b,r.get("configuration"))).hasMessage(code);
          case "install" -> assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate(r),contract))
              .isInstanceOfAny(IllegalArgumentException.class,FrozenContractValidator.ContractViolation.class);
          case "delivery" -> {
            if(id.equals("label-omitted")){
              refreshManifest(r.get("handoffs"),outcome(v,r));
              contract.envelope(r.at("/handoffs/0"),true);
              assertThatThrownBy(()->LotContract.payload(b,r.at("/handoffs/0/payload"))).hasMessage(code);
            }else assertThatThrownBy(()->delivery(contract,r)).hasMessage(code);
          }
          case "read" -> invisible(v,r,m);
          default -> throw new AssertionError(stage);
        }
      }));
    }
    assertThat(tests).hasSize(115);
    return tests;
  }

  static void delivery(LotContract contract,JsonNode r){
    var b=r.get("mapping");
    var h=r.at("/handoffs/0");
    var p=h.get("payload");
    var raw=r.get("firstRaw");
    check(CsvColumnAccess.rawAllowed(b,str(r,"rawAccessLabel")));
    LotOccurrence.verify(b,h.get("lot"),p,raw,null);
    LotGraph.verifyProjection(b,h.get("lot"),p,raw,r.at("/model/source/projection/columns"));
    LotOccurrence.rowPin(b,hash(raw).equals(r.at("/asset/rowHashes/0").asText()));
    LotContract.payload(b,p);
    contract.envelope(h,true);
  }

  private static void invisible(JsonNode v,JsonNode r,JsonNode mutation){
    var body=JSON.createObjectNode();
    body.set("properties",r.at("/handoffs/0/payload/canonicalPayload"));
    body.set("columnAccess",CsvColumnAccess.classification(r.get("mapping")));
    body.putObject("datatypes").put(CsvColumnAccessTest.TITLE,str(r.at("/configuration/extractionProfile/runtime/udp/materialization/properties/0"),"datatype"));
    String type=r.at("/mapping/scope/typeCode").asText();
    body.put("typeCode",type);
    var row=CsvColumnAccessTest.row(body);
    row.put("_policy_source",str(v,"sourceId"));
    var auth=new ServingAuthorizationContext("HUMAN","user",str(v,"tenant"),Set.of("urban.object.search","lineage.object.read"),
        Set.of(mutation.at("/context/allowedDataLabels/0").textValue()),"d","r");
    var service=new LotServing(CsvColumnAccessTest.planned(type,r.get("mapping")));
    assertThat(service.project(row,"urban.object.search",auth)).isNull();
    assertThatThrownBy(()->service.lineage(row,null,auth)).hasMessageContaining(str(mutation,"expectedCode"));
  }
}
