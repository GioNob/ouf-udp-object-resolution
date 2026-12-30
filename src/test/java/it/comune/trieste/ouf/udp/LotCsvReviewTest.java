package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

class LotCsvReviewTest {
  private CsvLotFixture csv;
  private LotContract contract;
  private ObjectNode event;
  private final List<LotGraph.Contribution> items=new ArrayList<>();

  @BeforeEach void setup() throws Exception {
    var runtime=new LotRuntimeTest();
    runtime.contract=contract=new LotContract(new FrozenContractValidator(JSON));
    runtime.owner=mock(PublishedRuntimeConfiguration.class);
    runtime.lake=mock(LakeLifecycleService.class);
    load(new CsvLotFixture(runtime,"partition"));
  }

  private void load(CsvLotFixture fixture) throws Exception {
    csv=fixture;
    var raw=mock(LakeCatalogRepository.LakeObject.class);
    when(raw.id()).thenAnswer(call->UUID.randomUUID());
    when(csv.runtime.lake.store(any(),anyString(),anyString(),anyString(),eq("RAW"),eq("application/json"),
        eq("AUDIT"),eq(csv.columns?"RESTRICTED":"OPEN"),any(),anyString())).thenReturn(raw);
    csv.prepare(1,null);
    event=csv.outcome;
    items.clear();
    for(int i=0;i<csv.rows.size();i++)items.add(new LotGraph.Contribution(UUID.randomUUID(),
        csv.deliveries.get(i).get("payload"),csv.rows.get(i)));
  }

  @Test void everyScalarReaderMatchesTheApprovedCsvAndItsHandoffs() throws Exception {
    load(CsvLotFixture.allReaders(csv.runtime,"partition"));
    var readers=new HashSet<String>();
    csv.mapping.get("include").forEach(leaf->readers.add(str(leaf,"reader")));
    assertThat(readers).containsExactlyInAnyOrderElementsOf(LotValues.READERS.stream()
        .filter(reader->!reader.startsWith("VALUE_MAP_")).toList());
    var document=verifiedGraph();
    for(var object:document.get("objects")){
      var props=object.get("properties");
      assertThat(props.has("http://purl.org/dc/terms/identifier")).isFalse();
      csv.expected.fields().forEachRemaining(e->assertThat(props.get(e.getKey())).isEqualTo(e.getValue()));
    }
  }

  @Test void oversizedOutsideKeyReconcilesTheWholeLot() throws Exception {
    csv.runtime.contract.linksChoice=true;
    load(new CsvLotFixture(csv.runtime,"partition",3,true,(mapping,plan,rows)->
        ((ObjectNode)rows.get(1)).putNull("titolo")));
    var original=(ObjectNode)csv.rows.get(1).deepCopy();
    original.putObject("titolo").put("cellType","OVERSIZED_TEXT");
    String digest=hash(original);
    var index=new LotIndex(id->UUID.randomUUID(),true);
    index.settle(id->null);
    var graph=new LotGraph(csv.mapping,event,JSON.createObjectNode(),
        csv.candidate.at("/evidence/model/source/projection/columns"),index);
    var good=new ArrayList<LotGraph.Contribution>();
    var held=JSON.createArrayNode();
    for(var delivery:csv.deliveries){
      var p=delivery.get("payload");
      int n=p.at("/lotOccurrence/ordinal").asInt();
      if(n==1){
        assertThatThrownBy(()->LotOccurrence.verify(csv.mapping,event.get("lot"),p,original,null))
            .hasMessage("UDP_CSV_CELL_TOO_LARGE");
        held.add(delivery.get("item"));
      }
      else good.add(new LotGraph.Contribution(UUID.randomUUID(),p,csv.rows.get(n)));
    }
    graph.part(good,Map.of());
    var whole=new LotGraph(csv.mapping,event,JSON.createObjectNode(),
        csv.candidate.at("/evidence/model/source/projection/columns"),index);
    whole.absorb(graph);
    whole.quarantine(1,original,held,null,Map.of());
    whole.conclude(good.size(),Map.of(),List.of("evidence"));
    assertThat(hash(original)).isEqualTo(digest);
    assertThat(graph.objects()).hasSize(4);
  }

  private JsonNode verifiedGraph(){
    LotCompatibility.verifyCandidate(csv.candidate,contract);
    var source=csv.candidate.at("/evidence/model/source");
    LotOccurrence.verifyProfile(source,10000);
    LotCompatibility.nativePins(csv.mapping,csv.runtime.owner.lotPublication(csv.mapping));
    report(csv.mapping,event);
    for(var item:items){
      LotContract.payload(csv.mapping,item.payload());
      LotGraph.verifyProjection(csv.mapping,event.get("lot"),item.payload(),item.record(),source.at("/projection/columns"));
    }
    var graph=new LotGraph(csv.mapping,event,JSON.createObjectNode(),source.at("/projection/columns"));
    graph.prepareIdentities(items);
    var document=graph.build(items);
    assertThat(document.get("objects").size()).isEqualTo(csv.rows.size());
    return document;
  }

  private JsonNode localLists() throws Exception {
    csv.runtime.contract=contract=new LotContract(new FrozenContractValidator(JSON),true);
    load(CsvLotFixture.localLists(csv.runtime,"partition",Set.of("date_dmy_v1")));
    return verifiedGraph();
  }

  @Test void technicalKeyStaysPrivateAlongsideItalianReaders() throws Exception {
    var doc=localLists();
    assertThat(doc.get("stableKeys").size()).isZero();
    for(var object:doc.get("objects")){
      var props=object.get("properties");
      assertThat(props.has(CsvColumnAccessTest.CODE)).isFalse();
      assertThat(props.path("urn:fixture:decimal_group_dot_comma_v1").textValue()).isEqualTo("1234.5");
    }
    // The pinned schema only permits IDENTITY on LOCAL_KEY itself.
    ((ObjectNode)csv.mapping.at("/include/0")).put("reader","INTEGER_GROUP_DOT_V1");
    csv.mapping.put("bundleHash",unsigned(csv.mapping,"bundleHash"));
    assertThatThrownBy(()->contract.verifyStoredMapping(csv.mapping)).hasMessage(CsvLocalKey.INVALID);
  }

  @Test void columnAccessProjectsOnlyTheOpenItalianDate() throws Exception {
    var doc=localLists();
    var serving=new LotServing(CsvColumnAccessTest.database());
    var reader=new ServingAuthorizationContext("HUMAN","user","tenant",
        Set.of("urban.object.read"),Set.of("OPEN"),"d","r");
    var access=CsvColumnAccess.classification(csv.mapping);
    for(var object:doc.get("objects")){
      var body=(ObjectNode)object;
      body.set("columnAccess",access);
      var datatypes=body.putObject("datatypes");
      for(var rule:csv.runtime.owner.lotPublication(csv.mapping).materialization().properties())
        datatypes.put(rule.propertyIri(),rule.datatype());
      assertThat(body.at("/properties/urn:fixture:boolean_it_v1").booleanValue()).isTrue();
      var view=serving.project(CsvColumnAccessTest.row(body),"urban.object.read",reader);
      assertThat(view.get("properties")).isEqualTo(Map.of("urn:fixture:date_dmy_v1","2026-01-15"));
      assertThat(view.get("propertyDatatypes")).isEqualTo(Map.of("urn:fixture:date_dmy_v1",CanonicalValueType.XSD+"date"));
    }
  }

  @Test void localKeyKeepsConceptsInDistinctListsWithTheDublinCoreIdentifier() throws Exception {
    var doc=localLists();
    String identifier="http://purl.org/dc/terms/identifier";
    var lists=doc.get("nativeLists");
    var schemes=new HashSet<String>();
    for(var object:doc.get("objects")){
      assertThat(object.get("properties").has(identifier)).isFalse();
      var concept=lists.get(object.at("/properties/urn:fixture:prisma:voce/localConcept").textValue());
      assertThat(str(concept,"notation")).isEqualTo("X");
      schemes.add(str(lists.get(str(concept,"scheme")),"identifier"));
    }
    assertThat(schemes).containsExactlyInAnyOrder("A","B");
    ((ObjectNode)csv.mapping.at("/include/1/target")).put("propertyIri","urn:ns:dcterms:identifier");
    assertThatThrownBy(()->LotCompatibility.plan(csv.mapping)).hasMessage("UDP_LOT_INVALID");
  }

  private void build(){
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    contract.envelope(event,false);
    report(csv.mapping,event);
    LotParts.build(items,Map.of(),csv.mapping,event);
  }

  @Test void ownerCheckRequiresOneApprovedGroupPerFrozenRow(){
    ObjectNode legacy=csv.candidate.deepCopy();
    legacy.remove("asset");
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(legacy,contract)).hasMessage("UDP_LOT_INVALID");
    ObjectNode candidate=legacy.deepCopy();
    var asset=csv.asset.deepCopy();
    candidate.set("asset",asset);
    asset.remove("rowGroups");
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract)).hasMessage("UDP_LOT_INVALID");
    var groups=asset.putArray("rowGroups");
    csv.rows.forEach(row->groups.add(csv.mapping.at("/groups/0/id")));
    LotCompatibility.verifyCandidate(candidate,contract);
    groups.add("extra");
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract)).hasMessage("UDP_LOT_INVALID");
    groups.remove(0);
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract)).hasMessage("UDP_LOT_INVALID");
    groups.remove(1);
    assertThatThrownBy(()->LotCompatibility.verifyCandidate(candidate,contract)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void onlyBlockedMayStopEarlyAndExclusionsMustMatchTheInstalledPrefix(){
    var groups=csv.asset.withArray("rowGroups");
    var exclude=csv.mapping.withArray("groups").addObject().put("action","EXCLUDE").put("id","skip").put("reason","approved");
    exclude.putArray("when").addObject().put("field","sigla").putArray("in").add("M02");
    event.put("represented",1).put("handoffCount",1);
    event.withArray("excluded").addObject().put("reason","approved").put("count",1);
    assertThatThrownBy(()->LotOccurrence.verifyOutcome(csv.mapping,groups,event)).hasMessage("UDP_LOT_INVALID");
    groups.set(1,exclude.get("id"));
    LotOccurrence.verifyOutcome(csv.mapping,groups,event);
    event.put("rows",1).putArray("excluded");
    assertThatThrownBy(()->LotOccurrence.verifyOutcome(csv.mapping,groups,event)).hasMessage("UDP_LOT_INVALID");
    event.put("status","BLOCKED").putArray("blocks").addObject().put("code","QUALITY_FAILED").put("evidenceRef","trace");
    LotOccurrence.verifyOutcome(csv.mapping,groups,event);
    event.put("represented",0).putArray("excluded").addObject().put("reason","approved").put("count",1);
    assertThatThrownBy(()->LotOccurrence.verifyOutcome(csv.mapping,groups,event)).hasMessage("UDP_LOT_INVALID");
    event.put("rows",3);
    assertThatThrownBy(()->LotOccurrence.verifyOutcome(csv.mapping,groups,event)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void exclusionsMustMatchEachReasonEvenWhenTheTotalIsUnchanged(){
    var groups=csv.mapping.withArray("groups");
    groups.addObject().put("action","EXCLUDE").put("id","skipA").put("reason","duplicate");
    groups.addObject().put("action","EXCLUDE").put("id","skipB").put("reason","obsolete");
    var ordered=csv.asset.withArray("rowGroups").add("skipA").add("skipB").add("skipA");
    var excluded=event.put("rows",ordered.size()).withArray("excluded");
    var duplicate=excluded.addObject().put("reason","duplicate").put("count",2);
    var obsolete=excluded.addObject().put("reason","obsolete").put("count",1);
    LotOccurrence.verifyOutcome(csv.mapping,ordered,event);
    duplicate.put("count",1);
    obsolete.put("count",2);
    assertThatThrownBy(()->LotOccurrence.verifyOutcome(csv.mapping,ordered,event)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void paddedCellsUseOriginalForIdentityPayloadButComparisonForDistribution(){
    build();
    var leaf=csv.mapping.at("/include/0");
    String key=str(leaf,"field");
    var row=(ObjectNode)items.getFirst().record();
    var excluded=csv.mapping.withArray("groups").addObject().put("action","EXCLUDE").put("id","skip")
        .put("reason","only exact matches");
    excluded.putArray("when").addObject().put("field",key).putArray("in").add(row.get(key));
    String padded=" "+str(row,key)+" ";
    row.put(key,padded);
    ((ObjectNode)items.getFirst().payload().get("canonicalPayload")).put(str(leaf.get("target"),"propertyIri"),padded);
    assertThat(hash(row)).isNotEqualTo(csv.asset.at("/rowHashes/0").textValue());
    build();
  }

  @Test void rawEmptyIsNullOnlyAndWhitespaceIsStillAnOriginalValue(){
    var first=items.getFirst();
    ObjectNode raw=first.record().deepCopy();
    String field=str(csv.mapping.at("/include/2"),"field");
    var lot=event.get("lot");
    LotOccurrence.verify(csv.mapping,lot,first.payload(),raw.putNull(field),null);
    LotOccurrence.verify(csv.mapping,lot,first.payload(),raw.put(field,"   "),null);
    assertThatThrownBy(()->LotOccurrence.verify(csv.mapping,lot,first.payload(),raw.put(field,""),null))
        .hasMessage("UDP_LOT_INVALID");
  }

  @Test void csvTransportKeysAndLineageAreBoundToTheOrdinal(){
    var first=items.getFirst();
    ObjectNode p=first.payload().deepCopy();
    var proof=LotOccurrence.verify(csv.mapping,event.get("lot"),p,first.record(),null);
    payload(csv.mapping,p);
    ((ObjectNode)p.get("sourceIdentity")).put("sourceObjectId",str(first.record(),str(csv.mapping.at("/include/0"),"field")));
    assertThatThrownBy(()->LotOccurrence.verify(csv.mapping,event.get("lot"),p,first.record(),null)).hasMessage("UDP_LOT_INVALID");
    ((ObjectNode)p.get("sourceIdentity")).put("sourceObjectId",proof.key());
    p.set("lineageId",items.getLast().payload().get("lineageId"));
    assertThatThrownBy(()->payload(csv.mapping,p)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void csvEnumChecksTheTrimmedObservationAgainstThePinnedColumn(){
    var field=str(csv.mapping.at("/include/0"),"field");
    var columns=JSON.createObjectNode();
    columns.putObject(field).put("type","string").putObject("enumHashes").put(hash(str(items.getFirst().record(),field)),true);
    assertThatThrownBy(()->LotParts.build(items,Map.of(),csv.mapping,event,JSON.createObjectNode(),columns))
        .hasMessage("UDP_LOT_INVALID");
    event.withArray("anomalies").addObject().put("field",field).put("code","ENUM").put("count",1).put("evidenceRef","trace");
    LotParts.build(items,Map.of(),csv.mapping,event,JSON.createObjectNode(),columns);
  }

  @Test void canonicalContentIsVerifiedBeforeRawAccessEvenForSupplementaryCharacters() throws Exception {
    ObjectNode p=items.getFirst().payload().deepCopy();
    var values=p.putObject("canonicalPayload").put("Identità","X😀");
    String canonical="{\"Identità\":\"X😀\"}";
    var sha=MessageDigest.getInstance("SHA-256");
    String expected="sha256:"+HexFormat.of().formatHex(sha.digest(canonical.getBytes(StandardCharsets.UTF_8)));
    String escaped="sha256:"+HexFormat.of().formatHex(sha.digest(JSON.writeValueAsBytes(values)));
    assertThat(escaped).isNotEqualTo(expected);
    var change=(ObjectNode)p.get("changeRepresentation");
    change.put("canonicalContentHash",expected);
    p.put("contentHash",expected);
    payload(csv.mapping,p);
    change.put("canonicalContentHash",escaped);
    assertThatThrownBy(()->payload(csv.mapping,p)).hasMessage("UDP_LOT_INVALID");
    p.put("contentHash",escaped);
    assertThatThrownBy(()->payload(csv.mapping,p)).hasMessage("UDP_LOT_INVALID");
  }

  @Test void aCompleteKeyCannotProduceARequiredWarning(){
    build();
    event.withArray("anomalies").addObject().put("field",str(csv.mapping.at("/include/0"),"field"))
        .put("code","REQUIRED").put("count",1).put("evidenceRef","trace");
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  private ObjectNode review(String field,String reason){
    return event.withArray("reviews").addObject().put("field",field).put("reason",reason)
        .put("action","THS_REVIEW").put("distinctHash",hash(List.of("arbitrary")))
        .put("lineageId",str(items.getFirst().payload(),"lineageId")).put("originalRef","original").put("distinctRef","distinct");
  }

  @Test void existingLineageDoesNotJustifyAnUnrelatedReview(){
    build();
    review(str(csv.mapping.at("/include/0"),"field"),"LIST_MISSING");
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @Test void fabricatedListNoticeWithAnArbitraryDigestIsNotEvidence(){
    build();
    var review=review(str(csv.mapping.at("/include/1"),"field"),"LIST_CHANGED");
    String concept=str(csv.mapping.at("/include/2"),"field");
    review(concept,"LIST_CHANGED").put("distinctHash",hash(List.of(str(items.getFirst().record(),concept))));
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
    review.put("distinctHash",hash(List.of("A","B")));
    build();
    event.withArray("reviews").add(review.deepCopy().put("originalRef","another"));
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @Test void formatFailureIsRequiredOnlyForTheActualInvalidReaderInput(){
    var leaf=(ObjectNode)csv.mapping.at("/include/2");
    leaf.remove("nativeList");
    leaf.put("reader","DATE_ISO_V1");
    ((ObjectNode)leaf.get("target")).put("role","PROPERTY");
    for(var item:items)((ObjectNode)item.payload().get("canonicalPayload")).remove(str(leaf.get("target"),"propertyIri"));
    ((ObjectNode)event.at("/measures/2/coverage")).put("matchedRows",0).put("matched",0)
        .put("unmatched",1).put("unmatchedRows",2);
    var warning=event.withArray("anomalies").addObject().put("field",str(leaf,"field"))
        .put("code","FORMAT").put("count",2).put("evidenceRef","trace");
    build();
    warning.put("count",1);
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @Test void listReviewMustIdentifyTheAffectedRowAndExactDistinctValues(){
    var first=items.getFirst();
    var scheme=csv.mapping.at("/include/1");
    var concept=csv.mapping.at("/include/2");
    String field=str(concept,"field");
    ((ObjectNode)first.record()).putNull(str(scheme,"field"));
    var values=(ObjectNode)first.payload().get("canonicalPayload");
    for(var leaf:List.of(scheme,concept))values.remove(str(leaf.get("target"),"propertyIri"));
    var metric=(ObjectNode)event.at("/measures/1");
    metric.put("missing",1).put("observations",1).put("distinct",1);
    metric.putArray("distribution").addObject().put("count",1)
        .put("bucketHash",hash(items.getLast().record().get(str(scheme,"field"))));
    ((ObjectNode)metric.get("coverage")).put("matchedRows",1).put("matched",1);
    var coverage=(ObjectNode)event.at("/measures/2/coverage");
    coverage.put("matchedRows",1).put("matched",coverage.get("matched").asInt()-1).put("unmatched",1).put("unmatchedRows",1);
    var warning=event.withArray("anomalies").addObject().put("field",field)
        .put("code","UNRESOLVED_CODE").put("count",1).put("evidenceRef","trace");
    var review=review(field,"LIST_MISSING");
    String correct=hash(List.of(str(first.record(),field)));
    review.put("distinctHash",correct);
    build();
    review.put("distinctHash",hash(List.of("invented")));
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
    review.put("distinctHash",correct).put("lineageId",str(items.getLast().payload(),"lineageId"));
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
    review.put("lineageId",str(first.payload(),"lineageId"));
    warning.put("count",2);
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
    event.putArray("anomalies");
    assertThatThrownBy(this::build).hasMessage("UDP_LOT_INVALID");
  }

  @Test void invalidOutcomeHeaderCannotFenceAnExistingCandidate(){
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(sql);
    var query=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(query);
    when(query.listOfRows()).thenReturn(List.of(Map.of("lot",event.get("lot").toString(),"state","READY",
        "version","1","bundle",csv.mapping.toString())));
    var strings=mock(JdbcClient.MappedQuerySpec.class);
    when(sql.query(String.class)).thenReturn(strings);
    when(strings.optional()).thenReturn(Optional.empty());
    var tx=new TransactionTemplate(mock(org.springframework.transaction.PlatformTransactionManager.class));
    var intake=new LotIntake(db,tx,null,contract);
    ((ObjectNode)event.get("lot")).put("ingestionRunId",UUID.randomUUID().toString());
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    contract.envelope(event,false);
    assertThatThrownBy(()->intake.outcome(event,List.of(hash("different")))).hasMessage("UDP_LOT_INVALID");
    verify(sql,never()).update();
  }

  @Test void installedCsvStillAttestsOriginWhileFirstLotIsPending(){
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(sql);
    var rows=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(rows);
    when(rows.listOfRows()).thenReturn(List.of(Map.of("mapping",csv.mapping.toString(),"state","INSTALLED")),
        List.of(Map.of("seq",0L,"denied",false)));
    var bool=mock(JdbcClient.MappedQuerySpec.class);
    when(sql.query(Boolean.class)).thenReturn(bool);
    when(bool.single()).thenReturn(true);
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.periodicTenant(LotRuntimeTest.TENANT)).thenReturn(true);
    var tx=new TransactionTemplate(mock(org.springframework.transaction.PlatformTransactionManager.class));
    var head=new LotHead(db,tx,auth);
    var response=LotHeadApi.response(()->head.readHead(csv.query));
    assertThat(response.getStatusCode().value()).isEqualTo(200);
    assertThat(response.getBody()).isEqualTo(csv.query.deepCopy().put("sequenceNo",0)
        .putNull("lotId").putNull("ingestionRunId").putNull("outcomeHash").putNull("visibleHash"));
  }

  @Test void pendingInstallationOnlySignalsRetryToTheExactCsvScope(){
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    when(db.sql(anyString())).thenReturn(sql);
    var query=mock(JdbcClient.ResultQuerySpec.class);
    when(sql.query()).thenReturn(query);
    when(query.listOfRows()).thenReturn(List.of(Map.of("mapping",csv.mapping.toString(),"state","READY")));
    var bool=mock(JdbcClient.MappedQuerySpec.class);
    when(sql.query(Boolean.class)).thenReturn(bool);
    when(bool.single()).thenReturn(true);
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.periodicTenant(LotRuntimeTest.TENANT)).thenReturn(true);
    var tx=new TransactionTemplate(mock(org.springframework.transaction.PlatformTransactionManager.class));
    var head=new LotHead(db,tx,auth);
    var wrong=csv.query.deepCopy();
    ((ObjectNode)wrong.get("scope")).put("typeCode","other");
    assertThat(LotHeadApi.response(()->head.readHead(wrong)).getStatusCode().value()).isEqualTo(403);
    var pending=LotHeadApi.response(()->head.readHead(csv.query));
    assertThat(pending.getStatusCode().value()).isEqualTo(503);
    assertThat(pending.getHeaders().getFirst("Retry-After")).isEqualTo("1");
  }
}
