package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.mock.web.MockHttpServletRequest;

/** Synthetic owner archive built from the pinned CSV model. No precomputed publication or outcome. */
final class CsvLotFixture {
  final LotRuntimeTest runtime;
  final ObjectNode mapping;
  final ObjectNode candidate=LotContractTest.vector("onboarding");
  final JsonNode rows;
  final ObjectNode asset=JSON.createObjectNode();
  final ObjectNode query=JSON.createObjectNode();
  final ObjectNode install=JSON.createObjectNode();
  final ObjectNode proof=JSON.createObjectNode();
  final ObjectNode search=JSON.createObjectNode();
  final String ref;
  final String type;
  final boolean columns;
  // Many rows travel in groups: Ingestion then counts the values of a free column, and does not list them.
  private final boolean counted;
  final String practice;
  private String sourceId=SOURCE;
  final List<ObjectNode> deliveries=new ArrayList<>();
  final ObjectNode outcome=JSON.createObjectNode();
  final ObjectNode expected=JSON.createObjectNode();

  CsvLotFixture(LotRuntimeTest runtime,String partition) throws Exception {
    this(runtime,partition,false);
  }

  CsvLotFixture(LotRuntimeTest runtime,String partition,boolean threeRows) throws Exception {
    this(runtime,partition,threeRows,null);
  }

  CsvLotFixture(LotRuntimeTest runtime,String partition,boolean threeRows,Set<String> opened) throws Exception {
    this(runtime,partition,threeRows,opened,null);
  }

  static JsonNode samples() throws Exception {
    try(var in=CsvLotFixture.class.getResourceAsStream("/csv-readers-ingestion.json")){
      return decode(in.readAllBytes());
    }
  }

  static CsvLotFixture allReaders(LotRuntimeTest runtime,String partition) throws Exception {
    return new CsvLotFixture(runtime,partition,false,null,samples());
  }

  static CsvLotFixture localLists(LotRuntimeTest runtime,String partition,Set<String> opened) throws Exception {
    return new CsvLotFixture(runtime,partition,false,opened,samples());
  }

  private CsvLotFixture(LotRuntimeTest runtime,String partition,boolean threeRows,Set<String> opened,JsonNode samples) throws Exception {
    this(runtime,partition,threeRows?3:0,opened,samples);
  }

  static CsvLotFixture manyRows(LotRuntimeTest runtime,String partition,int count) throws Exception {
    return new CsvLotFixture(runtime,partition,count,null,null);
  }

  /** Every row is one root and a chain of as many objects. */
  static CsvLotFixture manyLinked(LotRuntimeTest runtime,String partition,int count,int linked) throws Exception {
    return new CsvLotFixture(runtime,partition,count,linkedFields(),null,true,linked,Integer.MAX_VALUE);
  }

  /** The same with a third column on the second object, that coded() turns into a value of a vocabulary. */
  static CsvLotFixture manyCoded(LotRuntimeTest runtime,String partition,int count,int linked) throws Exception {
    return manyCoded(runtime,partition,count,linked,Integer.MAX_VALUE);
  }
  /** @param distinct after as many rows the same ones come again: nothing names them, so their links cannot be open */
  static CsvLotFixture manyCoded(LotRuntimeTest runtime,String partition,int count,int linked,int distinct) throws Exception {
    return new CsvLotFixture(runtime,partition,count,Set.of("sigla","titolo",CODED),null,distinct>=count,linked,distinct);
  }
  private static final String CODED="collaudo";
  /** Rows whose cell is not in the vocabulary: one in 143, 0.7%. */
  private static String city(int row){return row%143==142?"Comune "+row:VocabularyMemory.name(row%215,"");}
  private ObjectNode vocabulary;
  private CodelistIndexCache codes;

  /** Rules, pages and proofs of a vocabulary of some thousand entries, compared with codes and names. */
  static ObjectNode vocabulary(int size) throws Exception {
    var vector=VocabularyMemory.rich(size,"",true);
    var rule=vector.withObject("/published/rule").put("field",CODED);
    for(var route:rule.get("routes"))((ObjectNode)route).put("field",CODED);
    ((ObjectNode)rule.get("target")).put("node","linked").put("propertyIri","urn:fixture:prisma:"+CODED);
    VocabularyMemory.reseal(vector);
    return vector;
  }
  static CodelistIndexCache codes(JsonNode vector) throws Exception {
    var codes=org.mockito.Mockito.mock(CodelistIndexCache.class,org.mockito.Mockito.withSettings().stubOnly());
    var readers=Map.of(CODED,new CodelistValueVerifier(VocabularyMemory.compile(vector)));
    when(codes.readers(org.mockito.ArgumentMatchers.any())).thenReturn(readers);
    when(codes.active(org.mockito.ArgumentMatchers.any())).thenReturn(true);
    when(codes.supportsV3()).thenReturn(true);
    return codes;
  }

  /**
   * The installed mapping with a vocabulary in place of the free column. The installation of a vocabulary has its own
   * tests: here the rows of the profile change after it, so that the real intake and preparation see a controlled column.
   */
  void coded(ObjectNode vector) throws Exception {
    vocabulary=vector;
    codes=codes(vector);
    var rule=vector.at("/published/rule");
    var leaf=(ObjectNode)index(mapping.get("include"),"field").get(CODED);
    leaf.put("reader","VALUE_MAP_V2").set("valueMapRef",rule.get("valueMapRef"));
    ((ObjectNode)leaf.get("target")).put("role","CONCEPT");
    ObjectNode published=vector.get("published").deepCopy();
    ObjectNode approval=((ObjectNode)mapping.at("/model/approval")).deepCopy();
    leaf.set("codelist",published.set("approval",approval.put("decision","APPROVE").put("decisionId",str(approval,"receiptRef").substring("ths:row-model:".length()))));
    var map=mapping.putArray("valueMaps").addObject();
    for(var key:List.of("valueMapRef","revisionId"))map.set(key,rule.get(key));
    map.put("targetVocabulary",str(rule.get("target"),"schemeIri")+"@"+str(rule,"publicationSetId"));
    var definition=map.putObject("definition").put("kind","INDEX_REF");
    definition.set("targetVocabulary",map.get("targetVocabulary"));
    for(var key:List.of("indexHash","indexRef"))definition.set(key,rule.get(key));
    map.put("definitionSha256",hash(definition).substring(7));
    mapping.put("bundleHash",unsigned(mapping,"bundleHash"));
    var publication=(ObjectNode)candidate.get("publication");
    for(var property:publication.at("/extractionProfile/runtime/udp/materialization/properties"))
      if(property.get("propertyIri").equals(leaf.at("/target/propertyIri")))
        ((ObjectNode)property).put("datatype","http://www.w3.org/2001/XMLSchema#anyURI");
    var profile=new PublishedRuntimeConfiguration.Profiles(LotIntake.map(publication),null,PublishedRuntimeConfiguration.materialization(
        JSON,LotIntake.map(publication.at("/extractionProfile/runtime/udp/materialization")),Map.of(),new PublishedValueTypes()),null);
    when(runtime.owner.lotPublication(mapping.deepCopy())).thenReturn(profile);
    when(runtime.owner.csvPublication(mapping.deepCopy())).thenReturn(profile);
    runtime.tx.executeWithoutResult(status->{
      runtime.db.sql("set local session_replication_role=replica").update();
      for(String sql:List.of("update ouf_udp.lot_profile set bundle=cast(:b as jsonb) where bundle_ref=:r",
          """
          update ouf_udp.lot_install_request set mapping=cast(:b as jsonb),attestations=(select jsonb_agg(x
            ||jsonb_build_object('bundleHash',cast(:b as jsonb)->>'bundleHash')) from jsonb_array_elements(attestations) x)
          where attestation_ref=(select attestation_ref from ouf_udp.lot_installation where bundle_ref=:r)
          """,
          "update ouf_udp.lot_attestation set bundle_hash=cast(:b as jsonb)->>'bundleHash' where bundle_ref=:r"))
        assertThat(runtime.db.sql(sql).param("b",mapping.toString()).param("r",ref).update()).isOne();
    });
    var recovery=org.mockito.Mockito.mock(CodelistLotRecovery.class);
    runtime.contract.codes=codes;
    runtime.contract.verifyStoredMapping(mapping);
    runtime.intake.codelistRecovery=recovery;
    runtime.worker.pending=new CodelistPendingRepository(runtime.db,CodelistDoubtFixture.KEY);
  }
  CodelistLotRecovery recovery(){return runtime.intake.codelistRecovery;}
  JsonNode vocabulary(){return vocabulary;}

  private CsvLotFixture(LotRuntimeTest runtime,String partition,int count,Set<String> opened,JsonNode samples) throws Exception {
    this(runtime,partition,count,opened,samples,null);
  }

  static CsvLotFixture linked(LotRuntimeTest runtime,String partition,boolean choice) throws Exception {
    return new CsvLotFixture(runtime,partition,0,Set.of("sigla","titolo"),null,choice);
  }

  private CsvLotFixture(LotRuntimeTest runtime,String partition,int count,Set<String> opened,JsonNode samples,Boolean links) throws Exception {
    this(runtime,partition,count,opened,samples,links,1,Integer.MAX_VALUE);
  }

  private CsvLotFixture(LotRuntimeTest runtime,String partition,int count,Set<String> opened,JsonNode samples,Boolean links,
                        int linked,int distinct) throws Exception {
    this(runtime,partition,count,opened,samples,links,linked,distinct,null);
  }

  private static Set<String> linkedFields(){return Set.of("sigla","titolo");}

  interface Example {void configure(ObjectNode mapping,ObjectNode plan,JsonNode rows);}
  CsvLotFixture(LotRuntimeTest runtime,String partition,int count,boolean links,Example example) throws Exception {
    this(runtime,partition,count,linkedFields(),null,links?Boolean.TRUE:null,1,Integer.MAX_VALUE,example);
  }

  private CsvLotFixture(LotRuntimeTest runtime,String partition,int count,Set<String> opened,JsonNode samples,Boolean links,
                        int linked,int distinct,Example example) throws Exception {
    this(runtime,partition,count,opened,samples,links,linked,distinct,example,SOURCE,1);
  }

  CsvLotFixture(LotRuntimeTest runtime,String partition,int count,String sourceId,int sequence,Example example) throws Exception {
    this(runtime,partition,count,linkedFields(),null,true,count>10000?2:1,Integer.MAX_VALUE,example,sourceId,sequence);
  }

  private CsvLotFixture(LotRuntimeTest runtime,String partition,int count,Set<String> opened,JsonNode samples,Boolean links,
                        int linked,int distinct,Example example,String sourceId,int sequence) throws Exception {
    this.sourceId=sourceId;
    this.runtime=runtime;
    counted=linked>1;
    practice=UUID.randomUUID().toString();
    columns=opened!=null;
    boolean exclusion=columns && samples==null;
    mapping=LotContractTest.vector(exclusion?"esempi/bundle-esclusione":"esempi/bundle-liste");
    type=str(mapping.get("scope"),"typeCode");
    ObjectNode model;
    if(exclusion){
      model=LotGiro25Test.verifiedExample("casi-riferimento/esclusione.json").get("model").deepCopy();
      rows=JSON.valueToTree(List.of(Map.of("sigla","M01","titolo","Luce"),Map.of("sigla","M02","titolo","Ombra")));
      if(opened.contains("collaudo")){
        ObjectNode third=model.at("/plan/leaves/1").deepCopy();
        third.put("field","collaudo");
        ((ObjectNode)third.get("target")).put("propertyIri","urn:fixture:prisma:collaudo");
        ((ObjectNode)model.get("plan")).withArray("leaves").set(2,third);
        for(var row:rows)((ObjectNode)row).put("collaudo",linked>1?city(0):"OK");
      }
      var includes=mapping.putArray("include");
      for(var leaf:model.at("/plan/leaves")){
        classify((ObjectNode)leaf,opened.contains(str(leaf,"field")));
        if("INCLUDE".equals(str(leaf,"action")))includes.add(leaf.deepCopy());
      }
      if(opened.equals(Set.of("titolo"))){
        assertThat(hash(model.get("plan"))).isEqualTo("sha256:ddb294e47ee81a9a54a39cb4840a2b60480ff48ef7f772976965a2d524871441");
        assertThat(unsigned(model,"result")).isEqualTo("sha256:48107e16a2c5287532fd2135b563a9767726f0be789483ad1f5f13a704c12124");
      }
      ((ObjectNode)model.at("/plan/roots")).put("dataset","http://www.w3.org/ns/dcat#Dataset");
      mapping.set("roots",model.at("/plan/roots"));
      // Equal rows are different objects only where no field tells them apart.
      if(distinct<count){
        for(var plan:List.of(mapping,model.get("plan")))((ObjectNode)plan.at("/groups/0")).putArray("key");
        for(var target:List.of(mapping.at("/include/0/target"),model.at("/plan/leaves/0/target")))((ObjectNode)target).put("role","PROPERTY");
      }
    }else{
      rows=LotGiro25Test.exchange("lot-control").get("csvInclude");
      model=LotGiro25Test.verifiedExample("esempi/liste.json").deepCopy();
      ((ObjectNode)mapping.at("/include/1/target")).put("propertyIri","http://purl.org/dc/terms/identifier");
      if(samples!=null)addReaders((ObjectNode)model.get("source"),samples);
      if(columns){
        ((ObjectNode)mapping.at("/include/0/target")).put("role","LOCAL_KEY").remove("propertyIri");
        for(var leaf:mapping.get("include"))classify((ObjectNode)leaf,opened.contains(str(leaf,"field")));
        ((ObjectNode)mapping.get("roots")).put("dataset","http://www.w3.org/ns/dcat#Dataset");
        ((ObjectNode)model.get("plan")).set("roots",mapping.get("roots"));
        var fileHash=model.at("/source/observed/fileHash");
        ((ObjectNode)index(model.get("evidence"),"id").get("file")).set("detail",fileHash);
        var runtimeProfile=(ObjectNode)candidate.at("/publication/extractionProfile/runtime");
        runtimeProfile.set("contentHash",fileHash);
        ((ObjectNode)runtimeProfile.at("/udp/resolution")).remove(List.of("canonicalKeyProperty","matchProperty"));
      }
      ((ObjectNode)model.get("plan")).set("leaves",mapping.get("include").deepCopy());
    }
    for(int n=0;links!=null && n<linked;n++){
      String id=n==0?"linked":"linked"+n;
      var node=mapping.withArray("nodes").addObject().put("id",id).put("parent",n==0?"record":n==1?"linked":"linked"+(n-1)).put("portion","")
          .put("reason","Object linked by occurrence.");
      node.putArray("evidenceRefs").add("file");
      node.putArray("path").addObject().put("propertyIri","urn:related").put("classIri","urn:linked")
          .put("direction","INVERSE").put("optionalKey",false).putArray("key");
      mapping.withArray("projections").addObject().put("typeCode",id.toUpperCase(Locale.ROOT)).put("node",id).put("step",1)
          .put("classIri","urn:linked").put("resolutionStrategy","OCCURRENCE").put("onNoMatch","NONE");
      ((ObjectNode)mapping.at("/include/1/target")).put("node",id);
      ((ObjectNode)model.at("/plan/leaves/1/target")).put("node",id);
      if(n==0 && opened.contains(CODED)){
        ((ObjectNode)mapping.at("/include/2/target")).put("node",id);
        ((ObjectNode)model.at("/plan/leaves/2/target")).put("node",id);
      }
      ((ObjectNode)model.get("plan")).set("nodes",mapping.get("nodes").deepCopy());
      if(links)mapping.put("openLinksV1",true);
    }
    ((ObjectNode)model.at("/result/binding")).put("planHash",hash(model.get("plan")));
    ObjectNode source=(ObjectNode)model.get("source");
    if(count>0){
      while(rows.size()<count){
        int n=rows.size()%distinct;
        var code=String.format(Locale.ROOT,"M%02d",n+1);
        var row=((com.fasterxml.jackson.databind.node.ArrayNode)rows).addObject().put("sigla",code);
        if(exclusion){
          row.put("titolo",linked>1?"Titolo "+(n+1):"Luce");
          if(opened.contains(CODED))row.put(CODED,city(n));
        }
        else row.put("lista","A").put("voce","X");
      }
      if(example!=null){
        example.configure(mapping,(ObjectNode)model.get("plan"),rows);
        ((ObjectNode)model.at("/result/binding")).put("planHash",hash(model.get("plan")));
      }
      // Without a key there is no property to look the rows up with.
      if(mapping.at("/groups/0/key").isEmpty())
        ((ObjectNode)candidate.at("/publication/extractionProfile/runtime/udp/resolution")).remove(List.of("canonicalKeyProperty","matchProperty"));
      ((ObjectNode)source.get("observed")).put("rowCount",count).put("fileHash",hash(rows));
    }
    source.put("sourceId",sourceId);
    ((ObjectNode)model.at("/result/binding")).put("profileHash",hash(source)).put("basisHash",unsigned(model,"result"));
    String decision=UUID.randomUUID().toString(),receipt="ths:row-model:"+decision;
    ((ObjectNode)model.at("/result/approval")).put("receiptRef",receipt)
        .set("basisHash",model.at("/result/binding/basisHash"));
    for(String field:List.of("binding","approval"))((ObjectNode)mapping.get("model")).set(field,model.get("result").get(field));
    mapping.put("onboardingVersionId",practice);
    ObjectNode publication=(ObjectNode)candidate.get("publication");
    publication.remove("checksum");
    if(!sourceId.equals(SOURCE)){
      publication.setAll((ObjectNode)read(publication.toString().replace(SOURCE,sourceId)));
      publication.put("bundleVersion",String.valueOf(sequence));
      ((ObjectNode)mapping.get("scope")).put("bundleVersion",String.valueOf(sequence));
    }
    publication.put("createdFromOnboardingVersion",practice).set("configurationHash",mapping.get("configurationHash"));
    var extraction=(ObjectNode)publication.get("extractionProfile");
    ((ObjectNode)extraction.get("selection")).set("unitProfileRef",source.get("unitProfileRef"));
    var fields=extraction.putObject("projection").putArray(type);
    var schema=mapping.at("/source/sourceSchemaRef");
    ((ObjectNode)extraction.at("/runtime/execution")).set("sourceSchemaRef",schema);
    ((ObjectNode)publication.at("/objectTypes/0")).set("schemaRef",schema);
    var materialization=(ObjectNode)extraction.at("/runtime/udp/materialization");
    if(samples==null)materialization.put("checkpointInterval",1).putArray("bitemporalProperties");
    var properties=materialization.putArray("properties");
    var policies=publication.putArray("dataAccessPolicies");
    var mappings=((ObjectNode)publication.get("semanticMapping")).putArray("propertyMappings");
    var types=decode(CsvLocalKeyTest.bytes("/contracts/ouf-value-types-v1.json"));
    var readers=index(types.get("readers"),"id");
    var base=index(types.get("baseTypes"),"id");
    var materialized=new HashSet<String>();
    for(var leaf:mapping.get("include")){
      String field=str(leaf,"field");
      fields.add(field);
      if(CsvLocalKey.technical(leaf))continue;
      String iri=str(leaf.get("target"),"propertyIri"),label=str(leaf,"dataAccessLabel");
      String output="CONCEPT".equals(leaf.at("/nativeList/kind").asText())?"concept":str(readers.get(str(leaf,"reader")),"output");
      String datatype=str(base.get(output),"datatype");
      // A row and a reference to it say the same property, which is materialized once.
      if(materialized.add(iri)){
        properties.addObject().put("sourceField",iri).put("propertyIri",iri).put("datatype",datatype)
            .put("accessLabel",label).putArray("authorityOrder").add(sourceId);
        policies.addObject().put("scope","PROPERTY").put("target",iri).put("label",label);
      }
      mappings.addObject().put("sourceField",field).put("targetPropertyIri",iri).set("transform",leaf.get("reader"));
    }
    if(links!=null)policies.addObject().put("scope","RELATIONSHIP").put("target","urn:related")
        .put("label",links?"OPEN":"RESTRICTED");
    String checksum=PublishedRuntimeConfiguration.canonicalPublicationHash(JSON,LotIntake.map(publication));
    publication.put("checksum",checksum);
    ref=str(publication,"bundleId")+":"+str(publication,"bundleVersion")+":"+checksum;
    ((ObjectNode)mapping.get("scope")).put("sourceId",sourceId).put("bundleRef",ref);
    mapping.put("bundleHash",unsigned(mapping,"bundleHash"));
    candidate.set("mapping",mapping);
    ObjectNode evidence=(ObjectNode)candidate.get("evidence");
    evidence.remove("attestations");
    evidence.set("model",model);
    for(String field:List.of("scope","bundleHash","onboardingVersionId","configurationHash","configRevision","generation",
        "authorityPolicyRef","changeRepresentationProfile"))evidence.set(field,mapping.get(field));
    evidence.set("sourceSchemaRef",schema);
    evidence.put("receiptRef",receipt);
    var nativeDecision=((ObjectNode)evidence.get("nativeDecision")).put("decisionId",decision);
    for(String field:List.of("onboardingVersionId","configurationHash","configRevision"))nativeDecision.set(field,mapping.get(field));
    evidence.putObject("thsApproval").put("channel","THS").put("decisionId",decision).put("receiptRef",receipt)
        .set("configurationHash",mapping.get("configurationHash"));
    if(Boolean.TRUE.equals(links))((ObjectNode)evidence.get("thsApproval")).put("openLinksV1",true);
    var profile=new PublishedRuntimeConfiguration.Profiles(LotIntake.map(publication),null,
        PublishedRuntimeConfiguration.materialization(JSON,LotIntake.map(materialization),Map.of(),new PublishedValueTypes()),null);
    // Exact equality for both inputs. Any extra property fails the stub.
    when(runtime.owner.lotCandidate(mapping.deepCopy(),publication.deepCopy())).thenReturn(profile);
    when(runtime.owner.lotPublication(mapping.deepCopy())).thenReturn(profile);
    asset.set("unitProfileRef",source.get("unitProfileRef"));
    asset.set("fileHash",source.at("/observed/fileHash"));
    var hashes=asset.putArray("rowHashes");
    var groups=asset.putArray("rowGroups");
    rows.forEach(row->{
      hashes.add(hash(row));
      groups.add(mapping.at("/groups/0/id"));
    });
    candidate.set("asset",asset.deepCopy());
    query.put("partitionKey",partition).set("scope",mapping.get("scope"));
    search.put("sourceId",sourceId).put("canonicalType",type).put("publicationRef",ref).put("practiceRef",practice).put("limit",1);
  }

  // Rebind the common publication to the existing PostgreSQL tenant and lake.
  CsvLotFixture(LotRuntimeTest runtime,String partition,int vector,int revision) throws Exception {
    this(runtime,partition,vector,revision,0);
  }

  CsvLotFixture(LotRuntimeTest runtime,String partition,int vector,int revision,int compositeRows) throws Exception {
    this.runtime=runtime;
    columns=true;
    counted=false;
    var doc=CsvLocalKeyTest.vector(vector);
    var r=read(doc.get("revision"+revision).toString().replace(str(doc,"tenant"),TENANT).replace(str(doc,"sourceId"),SOURCE));
    candidate.removeAll();
    candidate.setAll(CsvLocalKeyTest.candidate(r));
    mapping=(ObjectNode)candidate.get("mapping");
    practice=str(mapping,"onboardingVersionId");
    type=str(mapping.get("scope"),"typeCode");
    rows=doc.get("rawRows");
    asset.setAll((ObjectNode)r.get("asset"));
    var pub=(ObjectNode)candidate.get("publication");
    var model=(ObjectNode)candidate.at("/evidence/model");
    if(compositeRows!=0){
      var data=(com.fasterxml.jackson.databind.node.ArrayNode)rows;
      if(compositeRows==4)data.insert(1,data.get(1).<JsonNode>deepCopy());
      else data.remove(1);
      String file=hash(data);
      var observed=(ObjectNode)model.at("/source/observed");
      observed.put("fileHash",file).put("rowCount",data.size());
      observed.get("columns").properties().forEach(e->{
        var frequencies=new TreeMap<String,Integer>();
        data.forEach(row->frequencies.merge(str(row,e.getKey()),1,Integer::sum));
        ((ObjectNode)e.getValue()).put("distinctCount",frequencies.size()).put("frequenciesHash",hash(frequencies));
      });
      ((ObjectNode)index(model.get("evidence"),"id").get("file")).put("detail",file);
      ((ObjectNode)pub.at("/extractionProfile/runtime")).put("contentHash",file);
      var hashes=asset.put("fileHash",file).putArray("rowHashes");
      var groups=asset.putArray("rowGroups");
      data.forEach(row->{hashes.add(hash(row));groups.add(mapping.at("/groups/0/id"));});
      codes(compositeRows==4?Map.of(1,"!KEY_REPEATED",2,"!KEY_REPEATED"):Map.of());
    }
    var binding=(ObjectNode)model.at("/result/binding");
    binding.put("profileHash",hash(model.get("source"))).put("basisHash",unsigned(model,"result"));
    ((ObjectNode)model.at("/result/approval")).set("basisHash",binding.get("basisHash"));
    for(String k:List.of("binding","approval"))((ObjectNode)mapping.get("model")).set(k,model.get("result").get(k));
    var review=(ObjectNode)r.get("reviewInput");
    if(compositeRows!=0){
      review.set("model",model);
      ((ObjectNode)review.get("pin")).set("fileHash",asset.get("fileHash"));
    }
    ((ObjectNode)review.at("/model/result")).set("binding",binding);
    String config=hash(review);
    for(String path:List.of("/publication","/mapping","/evidence","/evidence/thsApproval","/evidence/nativeDecision"))
      ((ObjectNode)candidate.at(path)).put("configurationHash",config);
    pub.put("checksum",unsigned(pub,"checksum"));
    ref=str(pub,"bundleId")+":"+str(pub,"bundleVersion")+":"+str(pub,"checksum");
    ((ObjectNode)mapping.get("scope")).put("bundleRef",ref);
    mapping.put("bundleHash",unsigned(mapping,"bundleHash"));
    ((ObjectNode)candidate.get("evidence")).set("scope",mapping.get("scope"));
    ((ObjectNode)candidate.get("evidence")).set("bundleHash",mapping.get("bundleHash"));
    var resolver=CsvLocalKeyTest.resolver(pub,TENANT);
    resolver.lotContract=runtime.contract;
    var profile=resolver.lotCandidate(mapping,pub);
    when(runtime.owner.lotCandidate(mapping.deepCopy(),pub.deepCopy())).thenReturn(profile);
    when(runtime.owner.lotPublication(mapping.deepCopy())).thenReturn(profile);
    query.put("partitionKey",partition).set("scope",mapping.get("scope"));
    search.put("sourceId",SOURCE).put("canonicalType",type).put("publicationRef",ref).put("practiceRef",practice).put("limit",1);
  }

  private void addReaders(ObjectNode source,JsonNode samples) throws Exception {
    // contratto-v2/csv-130/128-03-property.json, revision1.configuration.
    try(var in=getClass().getResourceAsStream("/csv-130-property-configuration.json")){
      var publication=(ObjectNode)decode(in.readAllBytes());
      assertThat(unsigned(publication,"checksum")).isEqualTo(str(publication,"checksum"));
      ((ObjectNode)publication.get("source")).put("sourceId",SOURCE);
      ((ObjectNode)publication.at("/semanticMapping/sourceType")).put("sourceId",SOURCE).put("typeCode",type);
      ((ObjectNode)publication.at("/objectTypes/0")).put("typeCode",type);
      candidate.set("publication",publication);
    }
    for(var it=samples.fields();it.hasNext();){
      var entry=it.next();
      String reader=entry.getKey();
      if("IDENTITY".equals(reader))continue; // sigla
      String field=reader.toLowerCase(Locale.ROOT),iri="urn:fixture:"+field;
      var pair=entry.getValue().get(0);
      ObjectNode leaf=mapping.at("/include/0").deepCopy();
      leaf.put("reader",reader).put("field",field);
      ((ObjectNode)leaf.get("target")).put("propertyIri",iri).put("role","PROPERTY");
      mapping.withArray("include").add(leaf);
      ((ObjectNode)source.get("projection")).withArray("header").add(field);
      ((ObjectNode)source.at("/projection/columns")).putObject(field).put("type","string").put("description",field).put("nullable",false);
      ((ObjectNode)source.at("/observed/columns")).putObject(field).put("nullCount",0).put("distinctCount",1)
          .put("frequenciesHash",hash(Map.of(pair.get(0).asText(),rows.size())));
      rows.forEach(row->((ObjectNode)row).set(field,pair.get(0)));
      expected.set(iri,pair.get(1));
    }
    ((ObjectNode)source.get("observed")).put("fileHash",hash(rows));
    source.put("schemaHash",hash(Map.of("schemaVersion",source.get("schemaVersion"),"projection",source.get("projection"))));
    ((ObjectNode)mapping.get("source")).set("schemaHash",source.get("schemaHash"));
  }

  static void classify(ObjectNode leaf,boolean open){
    leaf.put("policyRef","urn:ouf:csv:access:v1").put("dataAccessLabel",open?"OPEN":"RESTRICTED")
        .put("accessReason",open?"Apertura esplicita in THS.":"Riservata per difetto.");
  }

  void checkAndGrant() throws Exception {
    String digest=hash(candidate);
    var response=runtime.gate.checkMapping(JSON.writeValueAsBytes(candidate),new MockHttpServletRequest());
    ObjectNode udp=JSON.valueToTree(response.getBody());
    LotCompatibility.exact(udp,"consumer","attestationRef","configurationHash","configRevision","bundleHash","compatible","expiresAt");
    // Match the wire representation of JDBC numeric and UUID columns.
    udp=(ObjectNode)decode(JSON.writeValueAsBytes(udp));
    var ingestion=udp.deepCopy().put("consumer","INGESTION_RUNTIME").put("attestationRef","ingestion:"+digest.substring(7));
    ((ObjectNode)candidate.get("evidence")).putArray("attestations").add(ingestion).add(udp);
    for(String producer:List.of("ONBOARDING","AUTHORIZATION"))assertThat(decide(producer,1,false)).isEqualTo(200);
    proof.put("tenant",TENANT).put("sourceId",sourceId).put("bundleRef",ref);
    install.setAll(proof);
    install.put("eventId",UUID.randomUUID().toString()).set("candidate",candidate);
    install.set("asset",asset);
    proof.put("candidateHash",digest).set("attestationRef",udp.get("attestationRef"));
  }

  int decide(String producer,long sequence,boolean denied){
    return decide(producer,sequence,denied,OffsetDateTime.now().minusMinutes(1));
  }
  int decide(String producer,long sequence,boolean denied,OffsetDateTime effective){
    var grant=runtime.grant(producer,sequence,denied,"UDP").put("effectiveAt",effective.toString());
    grant.put("sourceId",sourceId).put("bundleRef",ref).put("version",practice).put("scope",producer.equals("ONBOARDING")?"PUBLISH:"+ref:
        JSON.valueToTree(List.of("MAPPING_READ",ref,"UDP")).toString()).set("configRevision",mapping.get("configRevision"));
    return runtime.deliver(producer.toLowerCase(Locale.ROOT),"decisions",grant).getStatusCode().value();
  }

  void enqueue(){
    var response=runtime.deliver("ONBOARDING","install",install);
    assertThat(response.getStatusCode().value()).isEqualTo(200);
    JsonNode ack=JSON.valueToTree(response.getBody());
    assertThat(ack.has("state")).isFalse();
    assertThat(ack.path("bodyHash").asText()).isEqualTo(hash(install));
  }

  /** Set by a test that replaces the references: thousands of copies in the lake would only cost time. */
  LakeCatalogRepository.LakeObject commonRaw;

  void codes(Map<Integer,String> codes){
    codes.forEach((ordinal,reason)->asset.withArray("rowGroups").set(ordinal,JSON.getNodeFactory().textNode(reason)));
    candidate.set("asset",asset.deepCopy());
  }

  void prepare(int sequence,String base) throws Exception {
    prepare(sequence,base,asset.get("rowGroups"));
  }

  void prepare(int sequence,String base,JsonNode sentGroups) throws Exception {
    var lot=query.deepCopy().put("lotId",UUID.randomUUID().toString()).put("ingestionRunId",UUID.randomUUID().toString())
        .put("sequenceNo",sequence).put("baseVisibleHash",base);
    lot.set("bundleHash",mapping.get("bundleHash"));
    lot.set("revision",mapping.at("/model/revision"));
    var manifest=new ArrayList<JsonNode>();
    ObjectNode refs=candidate.at("/publication/extractionProfile/runtime/execution").deepCopy();
    refs.retain("sourceSchemaRef","adapterProfileRef","semanticPublicationSetRef","authorityPolicyRef","mappingRefs");
    refs.put("bundleRef",ref);
    var excluded=new TreeMap<String,Integer>();
    var included=new ArrayList<JsonNode>();
    var ordinals=new BitSet(rows.size());
    for(int n=0;n<rows.size();n++){
      String group=sentGroups.get(n).asText();
      if(group.startsWith("!"))excluded.merge(group,1,Integer::sum);
      else{
        included.add(rows.get(n));
        ordinals.set(n);
      }
    }
    for(int ordinal=ordinals.nextSetBit(0);ordinal>=0;ordinal=ordinals.nextSetBit(ordinal+1))for(var projection:mapping.get("projections")){
      var row=rows.get(ordinal);
      String node=str(projection,"node"),type=str(projection,"typeCode");
      int step=projection.get("step").intValue();
      // Ingestion sends nothing for an object whose cells are all empty.
      if(step>0 && index(mapping.get("include"),"field").values().stream().filter(l->node.equals(l.at("/target/node").textValue()))
          .map(l->row.get(str(l,"field"))).reduce((a,b)->a.isNull()?b:a).filter(JsonNode::isNull).isPresent())continue;
      var values=JSON.createObjectNode();
      for(var leaf:mapping.get("include")){
        if(CsvLocalKey.technical(leaf) || !node.equals(leaf.at("/target/node").textValue()))continue;
        String iri=str(leaf.get("target"),"propertyIri");
        var value=expected.has(iri)?expected.get(iri):row.get(str(leaf,"field"));
        if(value.isNull())continue;
        if(str(leaf,"reader").startsWith("DECIMAL_"))values.putObject(iri).set("decimal",value);
        else values.set(iri,value);
      }
      var resolutions=JSON.createObjectNode();
      if(vocabulary!=null && "linked".equals(node)){
        String iri="urn:fixture:prisma:"+CODED;
        var value=resolve(row.get(CODED).textValue());
        values.remove(iri);
        if(value.has("iri"))values.set(iri,value.get("iri"));
        resolutions.set(iri,value);
      }
      var payload=JSON.createObjectNode().put("operation","UPSERT").put("publicationRef",ref)
          .put("acquiredAt",OffsetDateTime.now().toInstant().toString());
      if(!resolutions.isEmpty())payload.set("codeResolutions",resolutions);
      payload.set("canonicalPayload",values);
      payload.put("contentHash",contentHash(payload));
      payload.set("ingestionRunId",lot.get("ingestionRunId"));
      payload.set("contractRefs",refs);
      payload.putObject("changeRepresentation").put("mode","FULL_SNAPSHOT").set("canonicalContentHash",payload.get("contentHash"));
      var labels=payload.putArray("dataAccessLabels");
      var seen=new HashSet<String>();
      for(var policy:candidate.at("/publication/dataAccessPolicies"))
        if(seen.add(str(policy,"label")))labels.addObject().set("labelId",policy.get("label"));
      if(CsvLocalKey.present(mapping) && seen.add("RESTRICTED"))labels.addObject().put("labelId","RESTRICTED");
      var pos=payload.putObject("lotOccurrence").put("ordinal",ordinal).put("node",node).put("step",step);
      pos.putArray("indices");
      pos.set("group",mapping.at("/groups/0/id"));
      String rowRef=hash(List.of(lot,asset.get("unitProfileRef"),pos.get("group"),pos.get("ordinal")));
      String key=hash(List.of(rowRef,node,step,List.of()));
      payload.putObject("sourceIdentity").put("sourceId",sourceId).put("typeCode",type).put("sourceObjectId",key);
      for(String kind:List.of("handoff","lineage","ingestion"))
        payload.put(kind+"Id",UUID.nameUUIDFromBytes(JSON.writeValueAsBytes(List.of(key,kind))).toString());
      var raw=commonRaw!=null?commonRaw:runtime.lake.store(JSON.writeValueAsBytes(new TreeMap<>(LotIntake.map(row))),TENANT,sourceId,type,"RAW",
          "application/json","AUDIT",columns?"RESTRICTED":"OPEN",OffsetDateTime.now().plusDays(365),str(payload,"lineageId"));
      payload.put("rawObjectRef","lake://"+raw.id());
      var envelope=JSON.createObjectNode().put("contract","ouf.lot-handoff.v1");
      envelope.set("lot",lot);
      envelope.set("payload",payload);
      var item=envelope.putObject("item").put("typeCode",type).put("sourceObjectId",key).put("payloadHash",hash(payload));
      for(String field:List.of("handoffId","lineageId"))item.set(field,payload.get(field));
      runtime.contract.envelope(envelope,true);
      manifest.add(item);
      deliveries.add(envelope);
    }
    manifest.sort(Comparator.comparing(i->str(i,"handoffId")));
    outcome.put("contract","ouf.lot-outcome.v1").put("status","COMPLETE").put("handoffCount",manifest.size())
        .put("handoffsHash",hash(manifest)).put("rows",rows.size()).put("represented",included.size()).put("duplicateRows",0);
    outcome.set("lot",lot);
    for(String field:List.of("excluded","blocks","anomalies","reviews","results"))outcome.putArray(field);
    excluded.forEach((reason,n)->outcome.withArray("excluded").addObject().put("reason",reason).put("count",n));
    var measures=outcome.putArray("measures");
    for(var leaf:mapping.get("include")){
      String field=str(leaf,"field");
      var counts=new TreeMap<String,Integer>();
      included.stream().filter(row->!row.get(field).isNull())
          .forEach(row->counts.merge(hash(ValueWhitespace.trim(row.get(field).textValue())),1,Integer::sum));
      int full=counts.values().stream().mapToInt(n->n).sum();
      var metric=measures.addObject().put("field",field).put("observations",full).put("missing",included.size()-full).put("distinct",counts.size());
      var buckets=metric.putArray("distribution");
      if(!counted)counts.forEach((key,count)->buckets.addObject().put("bucketHash",key).put("count",count.intValue()));
      metric.putObject("coverage").put("matched",counts.size()).put("matchedRows",full).put("unmatched",0)
          .put("unmatchedRows",0).put("ambiguous",0).put("ambiguousRows",0);
      if(vocabulary!=null && field.equals(CODED))summary(metric,counts);
    }
    if(vocabulary!=null)outcome.putObject("pendingSummary").put("codes",0).put("occurrences",0);
    outcome.put("outcomeHash",unsigned(outcome,"outcomeHash"));
    runtime.contract.envelope(outcome,false);
  }

  private final Map<String,JsonNode> resolved=new HashMap<>();
  private JsonNode resolve(String cell) throws Exception {
    var value=resolved.get(cell);
    if(value==null)resolved.put(cell,value=decode(JSON.writeValueAsBytes(codes.readers(mapping).get(CODED).resolveV2(VocabularyMemory.cell(vocabulary,cell)))));
    return value;
  }
  private void summary(ObjectNode metric,Map<String,Integer> counts){
    int[] distinct=new int[2],seen=new int[2];
    resolved.forEach((cell,value)->{
      int found=value.has("iri")?0:1;
      distinct[found]++;
      seen[found]+=counts.get(hash(ValueWhitespace.trim(cell)));
    });
    metric.putArray("distribution");
    ((ObjectNode)metric.get("coverage")).put("matched",distinct[0]).put("matchedRows",seen[0]).put("unmatched",distinct[1]).put("unmatchedRows",seen[1]);
    var summary=metric.putObject("summary").put("contract","ouf.codelist.summary.v3").put("status",seen[1]==0?"VERIFIED":"VERIFIED_PARTIAL")
        .put("route","route").put("meaning","meaning").put("explanation","explanation");
    for(var part:Map.of("distinct",distinct,"rows",seen).entrySet())
      summary.putObject(part.getKey()).put("total",part.getValue()[0]+part.getValue()[1]).put("positive",part.getValue()[0])
          .put("negative",part.getValue()[1]).put("doubt",0).put("missing",0);
  }

  LotIntake.Ack accept(ObjectNode delivery){
    return runtime.intake.accept(delivery,true,"handoff:"+delivery.at("/item/sourceObjectId").asText().substring(7),str(asset,"fileHash"));
  }

  RuntimeLakeApi.Write rawWrite(JsonNode payload) throws Exception {
    var row=rows.get(payload.at("/lotOccurrence/ordinal").asInt());
    var bytes=JSON.writeValueAsBytes(new TreeMap<>(LotIntake.map(row)));
    String key=str(payload.get("sourceIdentity"),"sourceObjectId");
    return new RuntimeLakeApi.Write(str(payload,"ingestionRunId"),SOURCE,type,key,"RAW",
        Base64.getEncoder().encodeToString(bytes),RuntimeLakeApi.hash(bytes),"raw:"+key.substring(7));
  }

  ObjectNode altered(int index){
    var changed=deliveries.get(index).deepCopy();
    ((ObjectNode)changed.get("payload")).put("acquiredAt","2026-01-02T00:00:00Z");
    ((ObjectNode)changed.get("item")).put("payloadHash",hash(changed.get("payload")));
    runtime.contract.envelope(changed,true);
    return changed;
  }

  ObjectNode firstRowOutcome(){
    var prefix=outcome.deepCopy().put("rows",1).put("represented",1).put("handoffCount",1)
        .put("handoffsHash",hash(List.of(deliveries.getFirst().get("item"))));
    for(var metric:prefix.withArray("measures")){
      var m=(ObjectNode)metric;
      m.put("observations",1).put("distinct",1);
      m.putArray("distribution").addObject().put("bucketHash",hash(rows.get(0).get(str(m,"field")))).put("count",1);
      ((ObjectNode)m.get("coverage")).put("matchedRows",1).put("matched",1);
    }
    return prefix.put("outcomeHash",unsigned(prefix,"outcomeHash"));
  }
}
