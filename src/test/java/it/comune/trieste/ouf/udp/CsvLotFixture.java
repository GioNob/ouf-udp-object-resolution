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
  final ObjectNode mapping=LotContractTest.vector("esempi/bundle-liste");
  final ObjectNode candidate=LotContractTest.vector("onboarding");
  final JsonNode rows=LotGiro25Test.exchange("lot-control").get("csvInclude");
  final ObjectNode asset=JSON.createObjectNode();
  final ObjectNode query=JSON.createObjectNode();
  final ObjectNode install=JSON.createObjectNode();
  final ObjectNode proof=JSON.createObjectNode();
  final ObjectNode search=JSON.createObjectNode();
  final String ref;
  final String type=str(mapping.get("scope"),"typeCode");
  final String practice=UUID.randomUUID().toString();
  final List<ObjectNode> deliveries=new ArrayList<>();
  final ObjectNode outcome=JSON.createObjectNode();
  final ObjectNode expected=JSON.createObjectNode();

  CsvLotFixture(LotRuntimeTest runtime,String partition) throws Exception {
    this(runtime,partition,false);
  }

  CsvLotFixture(LotRuntimeTest runtime,String partition,boolean threeRows) throws Exception {
    this(runtime,partition,threeRows,null);
  }

  static JsonNode samples() throws Exception {
    try(var in=CsvLotFixture.class.getResourceAsStream("/csv-readers-ingestion.json")){
      return decode(in.readAllBytes());
    }
  }

  static CsvLotFixture allReaders(LotRuntimeTest runtime,String partition) throws Exception {
    return new CsvLotFixture(runtime,partition,false,samples());
  }

  private CsvLotFixture(LotRuntimeTest runtime,String partition,boolean threeRows,JsonNode samples) throws Exception {
    this.runtime=runtime;
    ObjectNode model=LotGiro25Test.verifiedExample("esempi/liste.json").deepCopy();
    ObjectNode source=(ObjectNode)model.get("source");
    ((ObjectNode)mapping.at("/include/1/target")).put("propertyIri","http://purl.org/dc/terms/identifier");
    if(samples!=null)addReaders(source,samples);
    ((ObjectNode)model.get("plan")).set("leaves",mapping.get("include").deepCopy());
    ((ObjectNode)model.at("/result/binding")).put("planHash",hash(model.get("plan")));
    if(threeRows){
      ((com.fasterxml.jackson.databind.node.ArrayNode)rows).addObject().put("sigla","M03").put("lista","A").put("voce","X");
      ((ObjectNode)source.get("observed")).put("rowCount",3).put("fileHash",hash(rows));
    }
    source.put("sourceId",SOURCE);
    ((ObjectNode)model.at("/result/binding")).put("profileHash",hash(source)).put("basisHash",unsigned(model,"result"));
    String decision=UUID.randomUUID().toString(),receipt="ths:row-model:"+decision;
    ((ObjectNode)model.at("/result/approval")).put("receiptRef",receipt)
        .set("basisHash",model.at("/result/binding/basisHash"));
    for(String field:List.of("binding","approval"))((ObjectNode)mapping.get("model")).set(field,model.get("result").get(field));
    mapping.put("onboardingVersionId",practice);
    ObjectNode publication=(ObjectNode)candidate.get("publication");
    publication.remove("checksum");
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
    JsonNode types;
    try(var in=getClass().getResourceAsStream("/contracts/ouf-value-types-v1.json")){
      types=decode(in.readAllBytes());
    }
    var readers=index(types.get("readers"),"id");
    var base=index(types.get("baseTypes"),"id");
    for(var leaf:mapping.get("include")){
      String field=str(leaf,"field"),iri=str(leaf.get("target"),"propertyIri"),label=str(leaf,"dataAccessLabel");
      String output="CONCEPT".equals(leaf.at("/nativeList/kind").asText())?"concept":str(readers.get(str(leaf,"reader")),"output");
      String datatype=str(base.get(output),"datatype");
      fields.add(field);
      properties.addObject().put("sourceField",iri).put("propertyIri",iri).put("datatype",datatype)
          .put("accessLabel",label).putArray("authorityOrder").add(SOURCE);
      policies.addObject().put("scope","PROPERTY").put("target",iri).put("label",label);
      mappings.addObject().put("sourceField",field).put("targetPropertyIri",iri).set("transform",leaf.get("reader"));
    }
    String checksum=PublishedRuntimeConfiguration.canonicalPublicationHash(JSON,LotIntake.map(publication));
    publication.put("checksum",checksum);
    ref=str(publication,"bundleId")+":"+str(publication,"bundleVersion")+":"+checksum;
    ((ObjectNode)mapping.get("scope")).put("sourceId",SOURCE).put("bundleRef",ref);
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
      ((ObjectNode)source.at("/projection/columns")).putObject(field).put("type","string").put("nullable",false);
      ((ObjectNode)source.at("/observed/columns")).putObject(field).put("nullCount",0).put("distinctCount",1)
          .put("frequenciesHash",hash(Map.of(pair.get(0).asText(),rows.size())));
      rows.forEach(row->((ObjectNode)row).set(field,pair.get(0)));
      expected.set(iri,pair.get(1));
    }
    ((ObjectNode)source.get("observed")).put("fileHash",hash(rows));
    source.put("schemaHash",hash(Map.of("schemaVersion",source.get("schemaVersion"),"projection",source.get("projection"))));
    ((ObjectNode)mapping.get("source")).set("schemaHash",source.get("schemaHash"));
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
    proof.put("tenant",TENANT).put("sourceId",SOURCE).put("bundleRef",ref);
    install.setAll(proof);
    install.put("eventId",UUID.randomUUID().toString()).set("candidate",candidate);
    install.set("asset",asset);
    proof.put("candidateHash",digest).set("attestationRef",udp.get("attestationRef"));
  }

  int decide(String producer,long sequence,boolean denied){
    var grant=runtime.grant(producer,sequence,denied,runtime.control.udpReader);
    grant.put("bundleRef",ref).put("version",practice).put("scope",producer.equals("ONBOARDING")?"PUBLISH:"+ref:
        JSON.valueToTree(List.of("MAPPING_READ",ref,runtime.control.udpReader)).toString()).set("configRevision",mapping.get("configRevision"));
    return runtime.deliver(producer.toLowerCase(Locale.ROOT),"decisions",grant).getStatusCode().value();
  }

  void enqueue(){
    var response=runtime.deliver("ONBOARDING","install",install);
    assertThat(response.getStatusCode().value()).isEqualTo(200);
    JsonNode ack=JSON.valueToTree(response.getBody());
    assertThat(ack.has("state")).isFalse();
    assertThat(ack.path("bodyHash").asText()).isEqualTo(hash(install));
  }

  void prepare(int sequence,String base) throws Exception {
    var lot=query.deepCopy().put("lotId",UUID.randomUUID().toString()).put("ingestionRunId",UUID.randomUUID().toString())
        .put("sequenceNo",sequence).put("baseVisibleHash",base);
    lot.set("bundleHash",mapping.get("bundleHash"));
    lot.set("revision",mapping.at("/model/revision"));
    var manifest=new ArrayList<JsonNode>();
    ObjectNode refs=candidate.at("/publication/extractionProfile/runtime/execution").deepCopy();
    refs.retain("sourceSchemaRef","adapterProfileRef","semanticPublicationSetRef","authorityPolicyRef","mappingRefs");
    refs.put("bundleRef",ref);
    for(var row:rows){
      var values=JSON.createObjectNode();
      for(var leaf:mapping.get("include")){
        String iri=str(leaf.get("target"),"propertyIri");
        var value=expected.has(iri)?expected.get(iri):row.get(str(leaf,"field"));
        if(str(leaf,"reader").startsWith("DECIMAL_"))values.putObject(iri).set("decimal",value);
        else values.set(iri,value);
      }
      var payload=JSON.createObjectNode().put("operation","UPSERT").put("publicationRef",ref)
          .put("contentHash",hash(values)).put("acquiredAt",OffsetDateTime.now().toInstant().toString());
      payload.set("ingestionRunId",lot.get("ingestionRunId"));
      payload.set("contractRefs",refs);
      payload.set("canonicalPayload",values);
      payload.putObject("changeRepresentation").put("mode","FULL_SNAPSHOT").put("canonicalContentHash",hash(values));
      payload.putArray("dataAccessLabels").addObject().put("labelId","OPEN");
      var pos=payload.putObject("lotOccurrence").put("ordinal",manifest.size()).put("node","record").put("step",0);
      pos.putArray("indices");
      pos.set("group",mapping.at("/groups/0/id"));
      String rowRef=hash(List.of(lot,asset.get("unitProfileRef"),pos.get("group"),pos.get("ordinal")));
      String key=hash(List.of(rowRef,"record",0,List.of()));
      payload.putObject("sourceIdentity").put("sourceId",SOURCE).put("typeCode",type).put("sourceObjectId",key);
      for(String kind:List.of("handoff","lineage","ingestion"))
        payload.put(kind+"Id",UUID.nameUUIDFromBytes(JSON.writeValueAsBytes(List.of(key,kind))).toString());
      var raw=runtime.lake.store(JSON.writeValueAsBytes(new TreeMap<>(LotIntake.map(row))),TENANT,SOURCE,type,"RAW",
          "application/json","AUDIT","OPEN",OffsetDateTime.now().plusDays(365),str(payload,"lineageId"));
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
        .put("handoffsHash",hash(manifest)).put("rows",rows.size()).put("represented",rows.size()).put("duplicateRows",0);
    outcome.set("lot",lot);
    for(String field:List.of("excluded","blocks","anomalies","reviews","results"))outcome.putArray(field);
    var measures=outcome.putArray("measures");
    for(var leaf:mapping.get("include")){
      String field=str(leaf,"field");
      var counts=new TreeMap<String,Integer>();
      rows.forEach(row->counts.merge(hash(row.get(field)),1,Integer::sum));
      var metric=measures.addObject().put("field",field).put("observations",rows.size()).put("missing",0).put("distinct",counts.size());
      var buckets=metric.putArray("distribution");
      counts.forEach((key,count)->buckets.addObject().put("bucketHash",key).put("count",count.intValue()));
      metric.putObject("coverage").put("matched",counts.size()).put("matchedRows",rows.size()).put("unmatched",0)
          .put("unmatchedRows",0).put("ambiguous",0).put("ambiguousRows",0);
    }
    outcome.put("outcomeHash",unsigned(outcome,"outcomeHash"));
    runtime.contract.envelope(outcome,false);
  }

  LotIntake.Ack accept(ObjectNode delivery){
    return runtime.intake.accept(delivery,true,"handoff:"+delivery.at("/item/sourceObjectId").asText().substring(7),str(asset,"fileHash"));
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
