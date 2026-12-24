package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Candidates written by CsvAgreementV3Test in Onboarding and lots written by the test of the same name in
 * Ingestion, from synthetic data. Each one goes through CHECK, INSTALL and the checks of a promotion.
 */
class CsvAgreementV3Test {
  static final Path ROOT=Path.of("src/test/resources/csv-agreement-v3");
  @TempDir Path directory;

  static Stream<String> cases()throws Exception{
    try(var files=Files.list(ROOT)){
      return files.map(p->p.getFileName().toString()).filter(p->p.endsWith(".json") && !p.equals("index.json"))
          .map(p->p.substring(0,p.length()-5)).sorted().toList().stream();
    }
  }

  private static JsonNode read(String name)throws Exception{return decode(Files.readAllBytes(ROOT.resolve(name+".json")));}

  private static CodelistArtifacts.Fetch source(JsonNode index,JsonNode proofs){
    return (route,query,pin)->{
      if(pin==null && query.has("kind")){
        var reply=JSON.createObjectNode();
        for(String key:List.of("kind","digest"))reply.set(key,query.get(key));
        reply.set("content",proofs.required(str(query,"digest")));
        return reply;
      }
      return pin==null?index.get("manifest"):index.get("pages").get(pin.get("number").intValue());
    };
  }

  // Semantic answers with the type it published for each pinned term.
  private static PublishedRuntimeConfiguration resolver(JsonNode pub,JsonNode mapping){
    var classes=new HashSet<>(mapping.findValuesAsText("classIri"));
    for(var root:mapping.get("roots"))classes.add(root.textValue());
    var links=new HashSet<String>();
    for(var node:mapping.get("nodes"))for(var step:node.get("path"))links.add(str(step,"propertyIri"));
    return new PublishedRuntimeConfiguration(JSON,"https://offline.invalid","unused",str(mapping.get("scope"),"tenant"),
        new ReferenceBatchSettings(65536,100,100,1000000,1,1,1)){
      @Override HttpResponse<byte[]> exchange(String path,byte[] body){
        var page=JSON.createObjectNode().put("contract","ouf.semantic.reference-batch.v1").put("registryVersion","test");
        var results=page.putArray("results");
        for(var pin:pub.get("semanticReferenceBindings")){
          var result=results.addObject().put("index",results.size()-1).put("outcome","RESOLVED");
          result.setAll((ObjectNode)pin);
          String iri=str(pin,"semanticId");
          result.putObject("resolved").put("semantic_id",iri).put("semantic_version",str(pin,"semanticVersion"))
              .put("revision_id",str(pin,"revisionId")).put("publication_set_id",str(pin,"publicationSetId"))
              .put("status","ACTIVE").put("artifact_type",classes.contains(iri)?"CLASS":links.contains(iri)?"RELATIONSHIP":"PROPERTY");
        }
        HttpResponse<byte[]> response=mock();
        when(response.statusCode()).thenReturn(200);
        when(response.body()).thenReturn(page.toString().getBytes(StandardCharsets.UTF_8));
        return response;
      }
    };
  }

  private LotContract contract()throws Exception{
    var contract=new LotContract(new FrozenContractValidator(JSON),true);
    contract.linksChoice=true;
    contract.codes=new CodelistIndexCache(directory.toString(),false);
    contract.codes.v3Enabled=true;
    contract.codes.configureV2(false,1000000);
    contract.pending=new CodelistPendingRepository(null,Base64.getEncoder().encodeToString(new byte[32]));
    return contract;
  }

  @ParameterizedTest @MethodSource("cases")
  void everyLotCanBePromoted(String name)throws Exception{
    var fixture=read(name);
    var candidate=fixture.required("candidate");
    var pub=candidate.get("publication");
    var b=candidate.get("mapping");
    var contract=contract();
    CodelistExchange.CHECK_U.request(candidate);
    LotOccurrence.verifyProfile(candidate.at("/evidence/model/source"),10000);
    LotCompatibility.verifyCandidate(candidate,contract,source(read("index"),fixture.get("artifacts")));
    var publications=resolver(pub,b);
    publications.lotContract=contract;
    var profiles=publications.lotCandidate(b,pub);
    assertEquals(hash(pub),hash(profiles.bundle()));
    LotCompatibility.nativePins(b,profiles);

    // INSTALL replays the archive after a restart, without Semantic.
    contract=contract();
    LotCompatibility.verifyCandidate(candidate,contract);

    var run=read("lots/"+name);
    var lot=run.get("lot");
    var event=run.get("outcome");
    var raws=run.get("rows");
    var asset=candidate.get("asset");
    contract.binding(b,lot);
    contract.envelope(event,false);
    report(b,event);
    LotOccurrence.verifyOutcome(b,asset.get("rowGroups"),event);
    var access=CsvColumnAccess.classification(b);
    var labels=CsvColumnAccess.handoffLabels(pub.get("dataAccessPolicies"),b);
    var columns=candidate.at("/evidence/model/source/projection/columns");
    var readers=contract.readers(b);
    var items=new ArrayList<LotGraph.Contribution>();
    var manifest=new ArrayList<JsonNode>();
    for(var message:run.get("handoffs")){
      contract.envelope(message,true);
      var p=message.get("payload");
      manifest.add(message.get("item"));
      payload(b,p,expectedLabels(b,access));
      assertEquals(labels,p.get("dataAccessLabels"));
      PublishedRuntimeConfiguration.verifyExecutionRefs(profiles.bundle(),LotIntake.map(p.get("contractRefs")));
      int ordinal=(int)LotOccurrence.parse(p).ordinal();
      var raw=raws.get(ordinal);
      assertEquals(asset.at("/rowHashes/"+ordinal).textValue(),hash(raw));
      var proof=LotOccurrence.verify(b,lot,p,raw,null);
      assertEquals(proof.key(),str(p.get("sourceIdentity"),"sourceObjectId"));
      CodelistPendingService.verify(b,p,proof.properties(),readers);
      LotGraph.verifyProjection(b,lot,p,raw,columns,readers);
      items.add(new LotGraph.Contribution(UUID.nameUUIDFromBytes(proof.key().getBytes(StandardCharsets.UTF_8)),p,raw));
    }
    manifest.sort(Comparator.comparing(i->str(i,"handoffId")));
    assertEquals(hash(manifest),str(event,"handoffsHash"));
    items.sort(Comparator.comparing(LotGraph.Contribution::handoff));
    var graph=new LotGraph(b,event,JSON.createObjectNode(),columns);
    graph.prepareIdentities(items);
    var objects=graph.build(items,readers).get("objects");
    var rules=new HashMap<String,UdpPorts.PropertyRule>();
    for(var rule:profiles.materialization().properties())rules.put(rule.propertyIri(),rule);
    var promotion=new LotPromotion(null,null,contract,publications,null,new CanonicalMaterializer(null,JSON,null));
    var found=new HashSet<String>();
    for(var object:objects)for(var entry:object.get("properties").properties()){
      found.add(entry.getKey());
      promotion.validateProperty(true,rules.get(entry.getKey()),entry.getValue());
    }
    assertEquals(rules.keySet(),found);
  }

  /** The person confirmed day/month/year: the calendar date is stored, the cell of the file is kept. */
  @Test
  void italianDatesBecomeCalendarDates()throws Exception{
    var lot=read("lots/dated-dmy");
    var dates=new ArrayList<String>();
    for(var message:lot.required("handoffs"))for(var field:List.of("scadenza","chiusura"))
      if(message.at("/payload/canonicalPayload").has("urn:fixture:prisma:"+field))
        dates.add(message.at("/payload/canonicalPayload").get("urn:fixture:prisma:"+field).textValue());
    assertTrue(dates.containsAll(List.of("1999-10-22","2026-04-03","2024-02-29","2025-11-12")),dates::toString);
    assertTrue(dates.stream().allMatch(d->d.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}")),dates::toString);
    assertEquals("22/10/1999",lot.at("/rows/0/scadenza").textValue());
    assertEquals(" 12-11-2025 ",lot.at("/rows/4/chiusura").textValue());
  }

  @ParameterizedTest @ValueSource(strings={"/target/schemeIri","/target/level","/indexHash","/unmatchedPolicy"})
  void onePropertyKeepsOneVocabulary(String path)throws Exception{
    var b=read("shared-vocabulary").at("/candidate/mapping");
    CsvColumnAccess.classification(b);
    var second=index(b.get("include"),"field").get("categoria");
    int cut=path.lastIndexOf('/');
    ((ObjectNode)second.at("/codelist/rule"+path.substring(0,cut))).put(path.substring(cut+1),"urn:other");
    assertEquals("CSV_PROPERTY_MATERIALIZATION_CONFLICT",
        assertThrows(IllegalArgumentException.class,()->CsvColumnAccess.classification(b)).getMessage());
  }
}
