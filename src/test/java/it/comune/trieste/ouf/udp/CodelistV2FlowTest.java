package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistV2Test.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.util.*;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CodelistV2FlowTest {
  @TempDir Path directory;

  static ObjectNode candidate(ObjectNode v){
    var c=JSON.createObjectNode();
    var b=c.putObject("mapping");
    var receipt=v.get("receipt");
    var rule=v.at("/published/rule");
    var model=b.putObject("model");
    var scope=b.putObject("scope");
    for(var key:List.of("tenant","sourceId"))scope.set(key,receipt.get(key));
    for(var key:List.of("analysisId","revision"))model.set(key,receipt.get(key));
    b.set("generation",rule.get("generation"));
    model.putObject("catalog").put("hash",str(receipt,"catalogHash")).set("publicationSetId",rule.get("publicationSetId"));
    model.putObject("binding").set("profileHash",receipt.get("profileHash"));
    boolean csv="CSV_FILE".equals(str(receipt,"basis"));
    b.putObject("source").put("mode",csv?"CSV":"SCHEMA");
    var leaf=b.putArray("include").addObject().put("reader","VALUE_MAP_V2");
    var target=leaf.putObject("target").put("role","CONCEPT");
    for(var key:List.of("node","propertyIri"))target.set(key,rule.get("target").get(key));
    for(var key:List.of("field","dependsOn","valueMapRef"))leaf.set(key,rule.get(key));
    ObjectNode publication=v.get("published").deepCopy();
    var approval=model.putObject("approval").put("channel","THS");
    for(var key:List.of("receiptRef","basisHash","rulesHash"))approval.set(key,receipt.get("ruleHash"));
    publication.set("approval",approval);
    leaf.set("codelist",publication);
    var map=b.putArray("valueMaps").addObject();
    for(var key:List.of("valueMapRef","revisionId"))map.set(key,rule.get(key));
    map.put("targetVocabulary",str(rule.get("target"),"schemeIri")+"@"+str(rule,"publicationSetId"));
    var def=map.putObject("definition").put("kind","INDEX_REF");
    def.set("targetVocabulary",map.get("targetVocabulary"));
    for(var key:List.of("indexHash","indexRef"))def.set(key,rule.get(key));
    map.put("definitionSha256",hash(def).substring(7));
    var plan=c.putObject("evidence").putObject("model");
    plan.putObject("source").putObject("observed").set("rowCount",receipt.at("/rows/total"));
    var planned=plan.putObject("plan").putArray("leaves").addObject();
    planned.set("field",rule.get("field"));
    ObjectNode p=v.get("published").deepCopy();
    p.set("evidenceRef",receipt.get("evidenceRef"));
    planned.set("codelist",p);
    return c;
  }

  static final class Source implements CodelistArtifacts.Fetch {
    final ObjectNode vector;
    int pages,manifests,failAt=-1;
    Source(ObjectNode vector){this.vector=vector;}
    public JsonNode get(CodelistExchange route,JsonNode q,JsonNode pin){
      var reply=JSON.createObjectNode();
      assertTrue(CodelistV2.extension(q));
      assertEquals(JSON.createArrayNode().add(CodelistV2.third(vector.get("published"))?CodelistV2.V3:CodelistV2.V2),q.get("extensions"));
      if(!q.has("kind")){
        LotCompatibility.exact(q,"indexRef","indexHash","ordinal","extensions");
        CodelistValueVerifier.same(q,vector.get("manifest"),"indexRef","indexHash");
        assertEquals(pin==null?-1:pin.get("number").intValue(),q.get("ordinal").intValue());
      }
      if(q.has("kind")){
        LotCompatibility.exact(q,"tenant","sourceId","generation","kind","digest","extensions");
        CodelistValueVerifier.same(q,vector.get("receipt"),"tenant","sourceId","generation");
        assertEquals(hash(vector.get(str(q,"kind"))),str(q,"digest"));
        reply.set("kind",q.get("kind"));
        reply.set("digest",q.get("digest"));
        reply.set("content",vector.get(str(q,"kind")));
      }else if(pin==null){
        manifests++;
        return vector.get("manifest");
      }else{
        int number=pin.get("number").intValue();
        if(number==failAt)throw PublicationAccessFailure.network();
        pages++;
        return vector.get("pages").get(number);
      }
      return reply;
    }
  }

  static void resize(ObjectNode v,int count){
    ObjectNode m=(ObjectNode)v.get("manifest");
    var all=JSON.createArrayNode();
    for(var page:v.get("pages"))all.addAll((ArrayNode)page.get("concepts"));
    String prefix=str(all.get(all.size()-1),"iri");
    while(all.size()<count){
      ObjectNode concept=all.get(0).deepCopy();
      concept.put("iri",prefix+"-"+(100000+all.size()));
      for(var name:List.of("labels","intervals","identifiers","identities","notations"))concept.putArray(name);
      concept.withArray("notations").add(UUID.randomUUID().toString());
      all.add(concept);
    }
    var refs=m.putArray("pages");
    var pages=v.putArray("pages");
    for(int i=0;i<all.size();i+=256){
      var page=pages.addObject().put("contract",CodelistV2.third(m)?"ouf.codelist.page.v3":"ouf.codelist.page.v2").put("number",i/256);
      for(var k:List.of("indexRef","revisionId","generation"))page.set(k,m.get(k));
      var concepts=page.putArray("concepts");
      for(int j=i;j<Math.min(all.size(),i+256);j++)concepts.add(all.get(j));
      refs.addObject().put("number",i/256).put("conceptCount",concepts.size()).put("pageHash",hash(page));
    }
    var snapshot=JSON.createObjectNode();
    for(var k:List.of("schemeIri","edition","revisionId"))snapshot.set(k,m.get(k));
    snapshot.set("concepts",all);
    m.put("conceptCount",count).put("snapshotHash",hash(snapshot)).put("indexHash",unsigned(m,"indexHash"));
    ObjectNode published=(ObjectNode)v.get("published");
    ObjectNode rule=(ObjectNode)published.get("rule");
    for(var k:List.of("snapshotHash","indexHash","edition"))rule.set(k,m.get(k));
    published.put("ruleHash",hash(rule));
    var receipt=(ObjectNode)v.get("receipt");
    receipt.set("indexHash",m.get("indexHash"));
    receipt.set("ruleHash",published.get("ruleHash"));
    ((ObjectNode)published.get("verification")).put("receiptHash",hash(receipt));
  }

  CodelistIndexCache cache(long bytes){
    var files=new CodelistIndexCache(directory.toString(),false);
    files.configureV2(true,bytes);
    return files;
  }

  @Test void exactSemanticMessagesAndLimits()throws Exception{
    var v=vector("01-lexical");
    var b=candidate(v).get("mapping");
    var rule=v.at("/published/rule");
    var source=new Source(v);
    var headers=java.net.http.HttpHeaders.of(Map.of("Content-Type",List.of("application/json"),
        "Cache-Control",List.of("no-store")),(k,s)->true);
    for(var route:List.of(CodelistExchange.MANIFEST_U,CodelistExchange.PAGE_U,
        CodelistExchange.ARTIFACT_U_receipt,CodelistExchange.ARTIFACT_U_evidence)){
      boolean page=route==CodelistExchange.PAGE_U;
      boolean index=page || route==CodelistExchange.MANIFEST_U;
      String kind=route==CodelistExchange.ARTIFACT_U_receipt?"receipt":"evidence";
      var q=index?CodelistArtifacts.indexRequest(rule,page?0:-1):CodelistArtifacts.request(b,kind,hash(v.get(kind)));
      q.putArray("extensions").add(CodelistV2.V2);
      var wire=decode(route.request(q));
      var answer=source.get(route,wire,page?v.at("/manifest/pages/0"):null);
      var actual=route.receive(wire,200,headers,JSON.writeValueAsBytes(answer),java.time.Instant.EPOCH);
      if(index)assertTrue(actual.equals(page?v.at("/pages/0"):v.get("manifest")));
      else LotCompatibility.exact(actual,"kind","digest","content");
      ObjectNode wrapped=index?JSON.createObjectNode().set("content",answer):answer.deepCopy();
      wrapped.set("extensions",q.get("extensions"));
      assertThrows(IllegalArgumentException.class,()->route.response(q,wrapped));
      var oversized=Arrays.copyOf(JSON.writeValueAsBytes(answer),2097153);
      Arrays.fill(oversized,JSON.writeValueAsBytes(answer).length,oversized.length,(byte)' ');
      assertEquals("LIMIT",assertThrows(IllegalArgumentException.class,()->route.receive(q,200,headers,oversized,java.time.Instant.EPOCH)).getMessage());
      if(page){
        route.request(q.put("ordinal",65535));
        assertThrows(RuntimeException.class,()->route.request(q.put("ordinal",65536)));
      }
    }
  }

  @Test void resumesVerifiedPagesAfterRestartAndBoundsSharedBytes()throws Exception{
    var v=vector("01-lexical");
    resize(v,35700);
    var c=candidate(v);
    var source=new Source(v);
    source.failAt=93;
    var first=cache(134217728);
    assertThrows(PublicationAccessFailure.class,()->first.v2.prepare(c,source));
    assertEquals(0,first.v2.bytes());
    source.failAt=-1;
    var restart=cache(134217728);
    restart.v2.prepare(c,source);
    assertEquals(140,source.pages);
    assertEquals(1,source.manifests);
    long weight=restart.v2.bytes();
    assertTrue(weight>0);
    restart.readers(c.get("mapping"));
    assertEquals(weight,restart.v2.bytes());
    // Every check of the same list asks for its files, not for their content: a lost page is fetched again.
    long begun=System.nanoTime();
    for(int i=0;i<5;i++)restart.v2.prepare(c,source);
    long repeated=(System.nanoTime()-begun)/5_000_000;
    assertEquals(140,source.pages);
    assertTrue(repeated<1000,"a repeated check took "+repeated+" ms");
    var lost=directory.resolve(v.at("/manifest/pages/7/pageHash").asText().substring(7)+".json");
    Files.delete(lost);
    restart.v2.prepare(c,source);
    assertEquals(141,source.pages);
    assertTrue(Files.exists(lost));
    var small=cache(weight/2);
    assertThrows(CodelistV2.MemoryLimit.class,()->small.v2.prepare(c,source));
    assertThrows(CodelistWait.class,()->small.v2.prepare(c,null));
    assertEquals(0,small.v2.bytes());
  }

  @Test void originalNeedsBothLineageGrantsAndReadableInputs()throws Exception{
    var v=vector("01-lexical");
    var id=UUID.randomUUID();
    var scope=Map.of("sourceRef",v.at("/receipt/sourceId").asText(),
        "propertyIri",v.at("/published/rule/target/propertyIri").asText());
    var caps=Set.of("lineage.property.read","lineage.raw.read");
    for(String kind:List.of("HUMAN","SERVICE")){
      for(var grants:List.of(caps,Set.of("lineage.property.read"),Set.of("lineage.raw.read"))){
        var auth=new ServingAuthorizationContext(kind,id.toString(),v.at("/receipt/tenant").asText(),grants,
            Set.of("OPEN"),id.toString(),id.toString());
        String property=scope.get("propertyIri");
        assertEquals(kind.equals("HUMAN") && grants.equals(caps),
            ConceptLabels.readable(auth,id,property,"OPEN",scope,x->true));
        assertFalse(ConceptLabels.readable(auth,id,property,"OPEN",scope,x->false));
        assertFalse(ConceptLabels.readable(auth,id,property,"RESTRICTED",scope,x->true));
      }
    }
  }

  @Test void bothInstallationAttestationsMustAgree()throws Exception{
    var b=(ObjectNode)candidate(vector("01-lexical")).get("mapping");
    ObjectNode udp=CodelistExchangeTest.vectors().at("/CHECK_U/response/body").deepCopy();
    udp.putArray("extensions").add(CodelistV2.V2);
    for(var key:List.of("configurationHash","configRevision","bundleHash"))b.set(key,udp.get(key));
    var other=udp.deepCopy().put("consumer","INGESTION_RUNTIME")
        .put("attestationRef","ingestion:"+str(udp,"bundleHash").substring(7));
    var pair=JSON.createArrayNode().add(udp).add(other);
    assertEquals(2,LotCompatibility.receipts(b,pair,null).size());
    other.putArray("extensions").add(CodelistV2.V1);
    assertThrows(CodelistV2.Unsupported.class,()->LotCompatibility.receipts(b,pair,null));
  }

  @Test void disabledProfileKeepsInstalledBadRequest()throws Exception{
    var auth=org.mockito.Mockito.mock(RuntimeIntakeAuthorization.class);
    org.mockito.Mockito.when(auth.require(org.mockito.Mockito.any(),org.mockito.Mockito.anyString(),
        org.mockito.Mockito.eq("src"),org.mockito.Mockito.isNull())).thenReturn("tenant");
    var contract=new LotContract(new FrozenContractValidator(JSON));
    contract.codes=new CodelistIndexCache("",true);
    var gate=new LotCompatibility(auth,contract,null,null,null);
    gate.head=new LotHead(null,null,auth);
    gate.head.enabled=true;
    var request=new org.springframework.mock.web.MockHttpServletRequest();
    var body=JSON.createObjectNode().put("sourceId","src").put("tenant","tenant");
    body.putArray("extensions").add(CodelistV2.V2);
    request.setContent(JSON.writeValueAsBytes(body));
    assertEquals(400,gate.installed("ONBOARDING",request).getStatusCode().value());
  }

  @Test void inconsistentV1AttestationIsBadRequest()throws Exception{
    var vectors=CodelistExchangeTest.vectors();
    var b=vectors.at("/CHECK_U/request/body/mapping");
    ObjectNode udp=vectors.at("/CHECK_U/response/body").deepCopy();
    var other=udp.deepCopy().put("consumer","INGESTION_RUNTIME")
        .put("attestationRef","ingestion:"+str(udp,"bundleHash").substring(7));
    var pair=JSON.createArrayNode().add(udp).add(other);
    other.putArray("extensions").add(CodelistV2.V2);
    assertThrowsExactly(IllegalArgumentException.class,()->LotCompatibility.receipts(b,pair,null));
  }

  @Test void v2LabelsReadBundleOnceIncludingUncontrolledProperties()throws Exception{
    var v=vector("01-lexical");
    var c=candidate(v);
    var files=cache(1<<24);
    files.v2.prepare(c,new Source(v));
    var db=CsvColumnAccessTest.database();
    var query=org.mockito.Mockito.mock(org.springframework.jdbc.core.simple.JdbcClient.MappedQuerySpec.class);
    org.mockito.Mockito.when(db.sql("query").query(String.class)).thenReturn(query);
    org.mockito.Mockito.when(query.optional()).thenReturn(Optional.of(c.get("mapping").toString()));
    var labels=new ConceptLabels(db,files);
    var out=new HashMap<String,Object>();
    var row=Map.<String,Object>of("bundle_ref","b","_policy_source","s");
    var rule=v.at("/published/rule/target");
    String p=str(rule,"propertyIri");
    var r=files.readers(c.get("mapping")).get(str(v.at("/published/rule"),"field"));
    for(var concept:v.at("/pages/0/concepts")){
      String iri=str(concept,"iri");
      if(r.preferred(iri)==null)continue;
      for(var property:List.of(p,"plain",p))labels.add(out,row,"t",str(rule,"node"),property,iri);
      assertTrue(out.containsKey(p));
      break;
    }
    assertEquals(1,out.size());
    org.mockito.Mockito.verify(query).optional();
  }

  @Test void newEditionEvictsOnlyMemoryAndRetainsEarlierProof()throws Exception{
    var old=vector("01-lexical");
    var next=old.deepCopy();
    var m=(ObjectNode)next.get("manifest");
    m.put("edition",UUID.randomUUID().toString());
    String generation=str(m,"generation")+"-next";
    m.put("generation",generation);
    for(var path:List.of("/published/rule","/receipt","/evidence/context"))
      ((ObjectNode)next.at(path)).put("generation",generation);
    ((ObjectNode)next.get("receipt")).put("evidenceHash",hash(next.get("evidence")));
    resize(next,m.get("conceptCount").intValue());
    var initial=cache(1<<24);
    var a=candidate(old);
    var b=candidate(next);
    initial.v2.prepare(a,new Source(old));
    var files=cache(initial.v2.bytes()+512);
    files.memory=new CodelistMemory(files::limit,java.time.Duration.ZERO);
    files.v2.prepare(a,null);
    files.v2.prepare(b,new Source(next));
    assertFalse(files.compiled(a.get("mapping")));
    assertTrue(files.compiled(b.get("mapping")));
    var proof=old.at("/cases/0/expected");
    var original=files.readers(a.get("mapping")).get(str(old.at("/published/rule"),"field"));
    original.verify(old.at("/cases/0/input"),proof,proof.get("iri"));
    var newer=files.readers(b.get("mapping")).get(str(next.at("/published/rule"),"field"));
    assertThrows(IllegalArgumentException.class,()->newer.verify(old.at("/cases/0/input"),proof,proof.get("iri")));
    assertTrue(java.util.stream.StreamSupport.stream(old.at("/pages/0/concepts").spliterator(),false)
        .map(c->original.preferred(str(c,"iri"))).anyMatch(label->label!=null && "it".equals(label.get("language"))));
  }

  @Test void invalidRehashedManifestAndReorderedPagesAreRejected()throws Exception{
    var v=vector("01-lexical");
    resize(v,300);
    var pages=(ArrayNode)v.get("pages");
    var first=pages.get(0);
    pages.set(0,pages.get(1));
    pages.set(1,first);
    assertThrows(IllegalArgumentException.class,()->reader(v));
    var broken=vector("01-lexical");
    ((ObjectNode)broken.at("/manifest/anomalies")).put("invalidIntervals",999);
    resize(broken,broken.at("/manifest/conceptCount").intValue());
    assertThrows(IllegalArgumentException.class,()->reader(broken));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"false,false","true,false","false,true","true,true"})
  void checkThenColdInstallAndNoDowngrade(boolean third,boolean version)throws Exception{
    String profile=third?CodelistV2.V3:CodelistV2.V2;
    var v=third?CodelistV3Test.vector("01-lexical"):vector("01-lexical");
    ObjectNode c=CodelistExchangeTest.vectors().at("/CHECK_U/request/body").deepCopy();
    var b=(ObjectNode)c.get("mapping");
    var pub=(ObjectNode)c.get("publication");
    var evidence=(ObjectNode)c.get("evidence");
    var model=(ObjectNode)evidence.get("model");
    var mapped=(ObjectNode)b.at("/include/1");
    var planned=(ObjectNode)model.at("/plan/leaves/1");
    var descriptor=(ObjectNode)b.at("/valueMaps/0");
    var context=(ObjectNode)v.at("/evidence/context");
    var receipt=(ObjectNode)v.get("receipt");
    var rule=(ObjectNode)v.at("/published/rule");
    var target=(ObjectNode)rule.get("target");
    for(var key:List.of("node","propertyIri"))target.set(key,mapped.at("/target/"+key));
    for(var key:List.of("field","valueMapRef"))rule.set(key,mapped.get(key));
    for(var route:rule.get("routes"))((ObjectNode)route).set("field",mapped.get("field"));
    var manifest=(ObjectNode)v.get("manifest");
    manifest.set("generation",b.get("generation"));
    manifest.set("publicationSetId",model.at("/catalog/publicationSetId"));
    rule.set("generation",b.get("generation"));
    rule.set("publicationSetId",manifest.get("publicationSetId"));
    for(var k:List.of("tenant","sourceId"))context.set(k,b.get("scope").get(k));
    for(var k:List.of("analysisId","revision"))context.set(k,model.get(k));
    context.put("basis","CSV_FILE").set("generation",b.get("generation"));
    context.set("profileHash",model.at("/result/binding/profileHash"));
    context.set("catalogHash",model.at("/catalog/hash"));
    receipt.setAll(context);
    receipt.set("field",mapped.get("field"));
    int rows=model.at("/source/observed/rowCount").intValue();
    var observation=((ObjectNode)v.get("evidence")).putArray("observations").addObject().put("frequency",rows);
    observation.putArray("input").addObject().put("field",str(mapped,"field")).set("original",v.at("/cases/0/input/0/original"));
    for(String k:List.of("rows","distinct")){
      var counts=(ObjectNode)receipt.get(k);
      for(var name:new ArrayList<>(counts.properties()))counts.put(name.getKey(),0);
      counts.put(third?"positive":"matched",k.equals("rows")?rows:1).put("total",k.equals("rows")?rows:1);
    }
    receipt.put("status","VERIFIED").put("evidenceHash",hash(v.get("evidence")));
    resize(v,manifest.get("conceptCount").intValue());
    var map=candidate(v).at("/mapping/valueMaps/0");
    descriptor.setAll((ObjectNode)map);
    ((ObjectNode)model.at("/plan/valueMaps/0")).setAll(descriptor);
    ObjectNode planRule=v.get("published").deepCopy();
    planRule.set("evidenceRef",receipt.get("evidenceRef"));
    planned.set("codelist",planRule);
    var binding=(ObjectNode)model.at("/result/binding");
    binding.put("planHash",hash(model.get("plan"))).put("basisHash",unsigned(model,"result"));
    ((ObjectNode)model.at("/result/approval")).set("basisHash",binding.get("basisHash"));
    ((ObjectNode)b.get("model")).set("binding",binding);
    ((ObjectNode)b.get("model")).set("approval",model.at("/result/approval"));
    ObjectNode mappedRule=v.get("published").deepCopy();
    ObjectNode ths=mapped.at("/codelist/approval").deepCopy();
    ths.set("basisHash",binding.get("basisHash"));
    mappedRule.set("approval",ths);
    mapped.set("codelist",mappedRule);
    pub.putArray("extensions").add(profile);
    evidence.putArray("extensions").add(profile);
    pub.put("checksum",unsigned(pub,"checksum"));
    ((ObjectNode)b.get("scope")).put("bundleRef",str(pub,"bundleId")+":"+pub.get("bundleVersion").asText()+":"+str(pub,"checksum"));
    b.put("bundleHash",unsigned(b,"bundleHash"));
    evidence.set("scope",b.get("scope"));
    evidence.set("bundleHash",b.get("bundleHash"));
    var contract=new LotContract(new FrozenContractValidator(JSON));
    contract.codes=new CodelistIndexCache(directory.toString(),true);
    contract.pending=new CodelistPendingRepository(null,Base64.getEncoder().encodeToString(new byte[32]));
    var source=new Source(v);
    assertThrows(CodelistV2.Unsupported.class,()->LotCompatibility.verifyCandidate(c,contract,source));
    assertEquals(0,source.manifests);
    contract.codes=new CodelistIndexCache(directory.toString(),false);
    contract.codes.v3Enabled=third;
    contract.codes.configureV2(!third,1<<24);
    if(version)LotCsvVersionWireTest.vocabularyAsset(c);
    var wire=decode(CodelistExchange.CHECK_U.request(c));
    assertTrue(wire.equals(c));
    ObjectNode answer=CodelistExchangeTest.vectors().at("/CHECK_U/response/body").deepCopy();
    answer.putArray("extensions").add(profile);
    answer.set("bundleHash",b.get("bundleHash"));
    CodelistExchange.CHECK_U.response(c,answer);
    LotCompatibility.verifyCandidate(c,contract,source);
    contract.codes=new CodelistIndexCache(directory.toString(),false);
    contract.codes.v3Enabled=third;
    contract.codes.configureV2(!third,1<<24);
    var install=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString());
    for(var k:List.of("tenant","sourceId","bundleRef"))install.set(k,b.get("scope").get(k));
    install.set("asset",c.get("asset"));
    var archive=c.deepCopy();
    install.set("candidate",archive);
    var ingestion=answer.deepCopy().put("consumer","INGESTION_RUNTIME")
        .put("attestationRef","ingestion:"+hash(c).substring(7));
    ((ObjectNode)archive.get("evidence")).putArray("attestations").add(answer).add(ingestion);
    var replay=LotControl.installCandidate(install);
    var attestations=((ObjectNode)replay.get("evidence")).remove("attestations");
    assertEquals(2,LotCompatibility.receipts(b,attestations,null).size());
    assertTrue(replay.equals(c));
    LotCompatibility.verifyCandidate(replay,contract);
    install.putArray("extensions").add(profile);
    assertThrows(IllegalArgumentException.class,()->LotControl.installCandidate(install));
    assertEquals(1,source.manifests);
    evidence.putArray("extensions").add(CodelistV2.V1);
    assertThrows(CodelistV2.Unsupported.class,()->LotCompatibility.verifyCandidate(c,contract,source));
  }

  @Test void rawOccurrenceControlsProofAndPeriod()throws Exception{
    var v=vector("01-lexical");
    var c=candidate(v);
    var b=(ObjectNode)c.get("mapping");
    var files=cache(1<<24);
    files.v2.prepare(c,new Source(v));
    var readers=files.readers(b);
    var rule=v.at("/published/rule");
    String property=str(rule.get("target"),"propertyIri");
    ((ObjectNode)b.get("source")).put("mode","CSV");
    b.putArray("nodes");
    var input=v.at("/cases/0/input");
    var raw=JSON.createObjectNode();
    for(var cell:input)raw.set(str(cell,"field"),cell.get("original"));
    var p=JSON.createObjectNode().put("operation","UPSERT");
    p.putObject("lotOccurrence").put("node",str(rule.get("target"),"node")).put("group","g")
        .put("step",0).put("ordinal",0).putArray("indices");
    ObjectNode proof=v.at("/cases/0/expected").deepCopy();
    assertTrue(proof.has("iri"));
    p.putObject("codeResolutions").set(property,proof);
    var canonical=p.putObject("canonicalPayload");
    canonical.set(property,proof.get("iri"));
    CodelistPendingService.verify(b,p,raw,readers);
    canonical.put(property,UUID.randomUUID().toString());
    assertThrows(IllegalArgumentException.class,()->CodelistPendingService.verify(b,p,raw,readers));
    canonical.set(property,proof.get("iri"));
    raw.put(str(rule,"field"),UUID.randomUUID().toString());
    assertThrows(IllegalArgumentException.class,()->CodelistPendingService.verify(b,p,raw,readers));
  }

  @Test void unresolvedIsNeverPromotedAndGovernanceIsIndependent()throws Exception{
    var v=vector("01-lexical");
    var reader=reader(v);
    for(var c:v.get("cases"))if(!c.get("expected").has("iri")){
      ObjectNode proof=c.get("expected").deepCopy();
      proof.put("ruleVersion",123);
      assertThrows(IllegalArgumentException.class,()->reader.verify(c.get("input"),proof,null));
      assertThrows(IllegalArgumentException.class,()->reader.verify(c.get("input"),proof,proof.get("ruleId")));
    }
    var policy=vector("10-time");
    var files=cache(1<<24);
    assertEquals("CODELIST_IDENTITY_NOT_AUTHORIZED",assertThrows(IllegalArgumentException.class,
        ()->files.v2.prepare(candidate(policy),new Source(policy))).getMessage());
  }
}
