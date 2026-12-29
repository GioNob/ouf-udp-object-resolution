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

  // As written by Onboarding in dated-partial: the unreadable cells of each typed column, by row.
  private static final Map<String,Map<Integer,String>> UNREADABLE=Map.of(
      "posti",Map.of(20,"n.d.",150,"da verificare"),
      "giorno",Map.of(21,"2024-02-30",150,"n.d."),
      "scadenza",Map.of(22,"31/02/2026",150,"da definire"),
      "chiusura",Map.of(23,"00-00-0000",150,"-"),
      "avvio",Map.of(24,"00/00/0000",150,"n.d."));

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
    contract.codes.configureV2(false,1<<24);
    contract.pending=new CodelistPendingRepository(null,Base64.getEncoder().encodeToString(new byte[32]));
    return contract;
  }

  /** The same file with more rows, as Onboarding would describe it. Only the hashes that depend on them change. */
  private static JsonNode enlarged(JsonNode original,int rows)throws Exception{
    var fixture=(ObjectNode)original.deepCopy();
    var candidate=(ObjectNode)fixture.required("candidate");
    int before=candidate.at("/evidence/model/source/observed/rowCount").intValue();
    var asset=(ObjectNode)candidate.required("asset");
    String group=asset.at("/rowGroups/0").textValue();
    var hashes=asset.putArray("rowHashes");
    var groups=asset.putArray("rowGroups");
    for(int row=0;row<rows;row++){
      hashes.add("sha256:%064x".formatted(row));
      groups.add(group);
    }
    ((ObjectNode)candidate.at("/evidence/model/source/observed")).put("rowCount",rows);
    ((ObjectNode)candidate.at("/publication/extractionProfile/runtime/execution")).put("maxRows",Math.max(10_000,rows));
    // The added rows repeat the first value, which has a term.
    for(var proof:fixture.required("artifacts")){
      if(proof.has("observations")){
        var first=(ObjectNode)proof.at("/observations/0");
        first.put("frequency",first.required("frequency").intValue()+rows-before);
      }else{
        var counts=(ObjectNode)proof.required("rows");
        for(String count:List.of("positive","total"))counts.put(count,counts.required(count).intValue()+rows-before);
      }
    }
    JsonNode changed=fixture;
    var binding=candidate.at("/evidence/model/result/binding");
    changed=replaced(changed,str(binding,"profileHash"),hash(candidate.at("/evidence/model/source")));
    // Receipts are named by their content, which cites the profile.
    for(boolean moved=true;moved;){
      moved=false;
      for(var receipt:changed.required("artifacts").properties())if(!receipt.getKey().equals(hash(receipt.getValue()))){
        changed=replaced(changed,receipt.getKey(),hash(receipt.getValue()));
        moved=true;
        break;
      }
    }
    changed=replaced(changed,str(binding,"planHash"),hash(changed.at("/candidate/evidence/model/plan")));
    changed=replaced(changed,str(binding,"basisHash"),signature(changed.at("/candidate/evidence/model"),"result"));
    var publication=changed.at("/candidate/publication");
    changed=replaced(changed,str(publication,"checksum"),signature(publication,"checksum"));
    var mapping=changed.at("/candidate/mapping");
    return replaced(changed,str(mapping,"bundleHash"),signature(mapping,"bundleHash"));
  }
  private static String signature(JsonNode document,String without){
    ObjectNode signed=document.deepCopy();
    signed.remove(without);
    return hash(signed);
  }
  private static JsonNode replaced(JsonNode fixture,String before,String after)throws Exception{
    return decode(fixture.toString().replace(before,after).getBytes(StandardCharsets.UTF_8));
  }

  @ParameterizedTest @ValueSource(ints={10_000,10_001,100_000})
  void theCheckAcceptsAFileOfManyRows(int rows)throws Exception{
    for(String name:List.of("open-linked","dated-partial")){
      var fixture=enlarged(read(name),rows);
      var candidate=fixture.required("candidate");
      var contract=contract();
      CodelistExchange.CHECK_U.request(candidate);
      LotOccurrence.verifyProfile(candidate.at("/evidence/model/source"),rows);
      LotCompatibility.verifyCandidate(candidate,contract,source(read("index"),fixture.get("artifacts")));
      var publications=resolver(candidate.get("publication"),candidate.get("mapping"));
      publications.lotContract=contract;
      LotCompatibility.nativePins(candidate.get("mapping"),publications.lotCandidate(candidate.get("mapping"),candidate.get("publication")));
      LotCompatibility.verifyCandidate(candidate,contract());
      // The declared limit covers the rows of the file.
      ((ObjectNode)candidate.at("/publication/extractionProfile/runtime/execution")).put("maxRows",9_999);
      assertThrows(RuntimeException.class,()->CodelistExchange.CHECK_U.request(candidate));
    }
  }

  @ParameterizedTest @MethodSource("cases")
  void everyLotCanBePromoted(String name)throws Exception{promotable(name);}

  @ParameterizedTest @MethodSource("cases")
  void aQuarantinedRowStillContributesToTheSignedMeasures(String name)throws Exception{
    var fixture=read(name);
    var candidate=fixture.get("candidate");
    var mapping=candidate.get("mapping");
    var run=read("lots/"+name);
    var event=run.get("outcome");
    var columns=candidate.at("/evidence/model/source/projection/columns");
    var contract=contract();
    LotCompatibility.verifyCandidate(candidate,contract,source(read("index"),fixture.get("artifacts")));
    var readers=contract.readers(mapping);
    var index=new LotIndex(id->id,true);
    var whole=new LotGraph(mapping,event,JSON.createObjectNode(),columns,index);
    var good=new ArrayList<LotGraph.Contribution>();
    var held=JSON.createArrayNode();
    int ordinal=run.at("/handoffs/0/payload/lotOccurrence/ordinal").asInt();
    for(var message:run.get("handoffs")){
      var p=message.get("payload");
      int at=(int)LotOccurrence.parse(p).ordinal();
      if(at==ordinal)held.add(message.get("item"));
      else good.add(new LotGraph.Contribution(UUID.fromString(str(p,"handoffId")),p,run.get("rows").get(at)));
    }
    if(LotGraph.crossing(mapping))good.forEach(whole::identify);
    index.settle(key->null);
    good.replaceAll(c->c.resolved(index.urban(c.binding(),c.urban())));
    var part=new LotGraph(mapping,event,JSON.createObjectNode(),columns,index);
    part.part(good,readers);
    whole.absorb(part);
    assertThrows(IllegalArgumentException.class,()->whole.conclude(good.size(),readers,List.of()));
    whole.quarantine(ordinal,run.get("rows").get(ordinal),held,run.at("/handoffs/0/payload/acquiredAt").textValue(),readers);
    whole.conclude(good.size(),readers,List.of());
    assertEquals(event.path("represented").asLong()-1,whole.counts().getOrDefault(str(mapping.get("scope"),"typeCode"),0L));
    for(var item:held)assertFalse(part.objects().values().stream().anyMatch(o->o.path("handoffId").equals(item.get("handoffId"))));
  }

  @ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
      "IDENTITY,true,true","TEXT_NFC_TRIM_V1,true,true","VALUE_MAP_V1,true,true","VALUE_MAP_V2,true,true"})
  void keySpellings(String reader,boolean ordinary,boolean versioned)throws Exception{
    var mapping=read("keyed").at("/candidate/mapping");
    for(var leaf:mapping.get("include"))if("sede".equals(str(leaf,"field")))
      ((ObjectNode)leaf).put("reader",reader);
    var graph=new LotGraph(mapping,JSON.createObjectNode());
    var key=mapping.at("/nodes/0/path/0/key");
    var a=JSON.createObjectNode().put("sede","\u00e8");
    var b=JSON.createObjectNode().put("sede","e\u0300");
    assertEquals(ordinary,graph.names(key,a).equals(graph.names(key,b)));
    assertEquals(graph.names(mapping.at("/groups/0/key"),JSON.createObjectNode().put("id_sede","\u00e8")),graph.names(key,b));
    assertEquals("e\u0300",b.get("sede").textValue());
    assertEquals(versioned,LotValues.keyPart(reader,a.get("sede")).equals(LotValues.keyPart(reader,b.get("sede"))));
  }

  @Test void unversionedLotSharesOneObjectAndKeepsItsOriginalSpelling()throws Exception{
    checkLinkedObjects(false);
  }

  @Test void referenceTextPrecedesTrimmingOfTheSourceCell()throws Exception{
    checkLinkedObjects(true);
  }

  private void checkLinkedObjects(boolean pad)throws Exception{
    var fixture=read("keyed");
    var candidate=fixture.get("candidate");
    assertFalse(candidate.get("asset").has("version"));
    var contract=contract();
    LotCompatibility.verifyCandidate(candidate,contract,source(read("index"),fixture.get("artifacts")));
    var mapping=candidate.get("mapping");
    var run=read("lots/keyed");
    var items=new ArrayList<LotGraph.Contribution>();
    if(pad)for(var leaf:mapping.get("include"))if("sede".equals(str(leaf,"field")))
      ((ObjectNode)leaf).putArray("transformations").add("SPACES_V1");
    var names=Map.of("Nord 0","\u00e8","Sud 1","e\u0300");
    for(var metric:run.at("/outcome/measures"))if("sede".equals(str(metric,"field")))
      for(var bucket:metric.get("distribution"))names.forEach((from,to)->{
        if(hash(JSON.valueToTree(from)).equals(str(bucket,"bucketHash")))
          ((ObjectNode)bucket).put("bucketHash",hash(JSON.valueToTree(to)));
      });
    for(var row:run.get("rows")){
      var name=names.get(row.path("sede").asText());
      if(name!=null)((ObjectNode)row).put("sede",pad?" "+name+" ":name);
    }
    String property="urn:fixture:prisma:nome";
    for(var message:run.get("handoffs")){
      var p=message.get("payload");
      var row=run.get("rows").get((int)LotOccurrence.parse(p).ordinal());
      var values=(ObjectNode)p.get("canonicalPayload");
      if(values.has(property))values.set(property,pad?JSON.valueToTree(row.get("sede").asText().strip()):row.get("sede"));
      items.add(new LotGraph.Contribution(UUID.fromString(str(p,"handoffId")),p,row));
    }
    var document=LotParts.build(items,contract.readers(mapping),mapping,run.get("outcome"),JSON.createObjectNode(),
        candidate.at("/evidence/model/source/projection/columns"));
    var found=document.get("objects").findValuesAsText(property);
    assertEquals(1,found.stream().filter(names::containsValue).count());
    if(pad)assertEquals(1,found.stream().filter(s->names.containsValue(s.strip()) && !s.equals(s.strip())).count());
  }

  /** The generation a promotion would store. */
  private JsonNode promotable(String name)throws Exception{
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
    var document=graph.build(items,readers);
    var objects=document.get("objects");
    var rules=new HashMap<String,UdpPorts.PropertyRule>();
    for(var rule:profiles.materialization().properties())rules.put(rule.propertyIri(),rule);
    var promotion=new LotPromotion(null,null,contract,publications,null,new CanonicalMaterializer(null,JSON,null));
    var found=new HashSet<String>();
    for(var object:objects)for(var entry:object.get("properties").properties()){
      found.add(entry.getKey());
      promotion.validateProperty(true,rules.get(entry.getKey()),entry.getValue());
    }
    assertEquals(rules.keySet(),found);
    return document;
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

  /** D-191: an unreadable cell loses its value and nothing else. The row, its other values and the original stay. */
  @Test
  void unreadableCellsStayEmptyAndKeepTheirOriginal()throws Exception{
    var lot=read("lots/dated-partial");
    var outcome=lot.required("outcome");
    assertEquals("COMPLETE",str(outcome,"status"));
    assertEquals(300,outcome.required("rows").intValue());
    assertEquals(300,outcome.required("represented").intValue());
    for(String none:List.of("blocks","excluded","reviews"))assertTrue(outcome.required(none).isEmpty(),none);
    var warnings=new TreeMap<String,Integer>();
    for(var anomaly:outcome.required("anomalies"))if("FORMAT".equals(str(anomaly,"code")))
      warnings.put(str(anomaly,"field"),anomaly.required("count").intValue());
    // Two for each column, ten in all: a cell already empty in the file gives none.
    assertEquals(Map.of("posti",2,"giorno",2,"scadenza",2,"chiusura",2,"avvio",2),warnings);

    var records=new TreeMap<Integer,JsonNode>();
    var linked=new TreeMap<Integer,JsonNode>();
    for(var message:lot.required("handoffs")){
      var at=message.at("/payload/lotOccurrence");
      assertNull(("record".equals(str(at,"node"))?records:linked)
          .put(at.required("ordinal").intValue(),message.at("/payload/canonicalPayload")));
    }
    assertEquals(300,records.size());
    for(int n=0;n<300;n++){
      var row=lot.required("rows").get(n);
      for(var column:UNREADABLE.entrySet()){
        String field=column.getKey(),original=row.required(field).textValue();
        String unreadable=column.getValue().get(n);
        if(unreadable!=null)assertEquals(unreadable,original);
        boolean empty=original==null || original.isBlank();
        var values=("avvio".equals(field)?linked:records).get(n);
        // The date is the only property of the linked object: unreadable leaves it without values,
        // empty in the file means that it does not exist.
        if("avvio".equals(field))assertEquals(!empty,values!=null,"linked object of row "+n);
        if(values!=null)assertEquals(unreadable==null && !empty,values.has("urn:fixture:prisma:"+field),field+" of row "+n);
      }
      assertEquals(str(row,"id_sede"),str(records.get(n),"urn:fixture:prisma:sigla"));
    }
    assertEquals(297,linked.size());
    assertEquals(List.of(24,150),linked.entrySet().stream().filter(e->e.getValue().isEmpty()).map(Map.Entry::getKey).toList());
  }

  /** The graph rebuilt here from the original cells holds what Ingestion sent, without losing or adding an object. */
  @Test
  void theGraphOfUnreadableCellsAgreesWithIngestion()throws Exception{
    var sent=new HashMap<String,JsonNode>();
    for(var message:read("lots/dated-partial").required("handoffs"))
      sent.put(str(message.get("item"),"handoffId"),message.at("/payload/canonicalPayload"));
    var document=promotable("dated-partial");
    assertEquals(597,document.get("objects").size());
    assertEquals(297,document.get("edges").size());
    var classes=new TreeMap<String,Integer>();
    int empty=0;
    for(var object:document.get("objects")){
      classes.merge(str(object,"classIri"),1,Integer::sum);
      if(object.get("properties").isEmpty())empty++;
      assertEquals(sent.remove(str(object,"handoffId")),object.get("properties"));
    }
    assertTrue(sent.isEmpty());
    assertEquals(Map.of("urn:fixture:prisma:Modulo",300,"urn:fixture:prisma:Luogo",297),classes);
    assertEquals(2,empty);
  }

  /** A value for an unreadable cell, or a readable value left out, is not what the original says. */
  @Test
  void aLotThatDisagreesOnAnUnreadableCellIsRefused()throws Exception{
    var fixture=read("dated-partial");
    var b=fixture.at("/candidate/mapping");
    var contract=contract();
    LotCompatibility.verifyCandidate(fixture.get("candidate"),contract,source(read("index"),fixture.get("artifacts")));
    var readers=contract.readers(b);
    var columns=fixture.at("/candidate/evidence/model/source/projection/columns");
    var run=read("lots/dated-partial");
    int checked=0;
    for(var message:run.get("handoffs")){
      var payload=(ObjectNode)message.get("payload");
      int n=payload.at("/lotOccurrence/ordinal").intValue();
      String field="record".equals(payload.at("/lotOccurrence/node").textValue())?"scadenza":"avvio";
      if(!UNREADABLE.get(field).containsKey(n) && n!=0)continue;
      var raw=run.get("rows").get(n);
      LotGraph.verifyProjection(b,run.get("lot"),payload,raw,columns,readers);
      var values=(ObjectNode)payload.get("canonicalPayload");
      String iri="urn:fixture:prisma:"+field;
      if(n==0)assertNotNull(values.remove(iri));
      else values.put(iri,"2026-01-01");
      assertThrows(IllegalArgumentException.class,
          ()->LotGraph.verifyProjection(b,run.get("lot"),payload,raw,columns,readers),field+" of row "+n);
      checked++;
    }
    assertEquals(6,checked);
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
