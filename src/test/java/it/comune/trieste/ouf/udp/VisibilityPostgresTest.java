package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Supplier;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/** Closing and opening what is published, through the same message, tables and readings as in service. */
class VisibilityPostgresTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lakes;
  @Autowired AcquisitionEvidenceService evidence;
  private static final String TITLE="urn:fixture:prisma:titolo",LINK="urn:related",WORD="Luce";
  private static final Set<String> CAPABILITIES=Set.of(("urban.object.search urban.object.read urban.object.history.read lineage.object.read "
      +"lineage.property.read lineage.raw.read urban.relationship.read urban.object.related_search urban.geometry.read").split(" "));
  private static final ServingAuthorizationContext PUBLIC=reader("OPEN"),INNER=reader("OPEN","RESTRICTED");
  private static ServingAuthorizationContext reader(String... labels){
    return new ServingAuthorizationContext("HUMAN","reader",TENANT,CAPABILITIES,Set.of(labels),"d","r");
  }
  private LotHeadPostgresTest base;
  LotRuntimeTest runtime;
  private LotGroupApi groups;
  private LotClosure closure;

  @BeforeEach void setup() throws Exception {
    base=new LotHeadPostgresTest();
    beans.autowireBean(base);
    base.setup();
    runtime=base.fixture;
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    runtime.contract.linksChoice=true;
    runtime.intake.grouped=true;
    runtime.control.visibility=true;
    runtime.worker.visibility=true;
    closure=new LotClosure(db,tx);
  }

  // --- A file and its versions ---

  /** Two columns, both open: one on the row and one on the object linked to it. */
  int rowCount=9;
  private CsvLotFixture installed() throws Exception {
    return installed(null,Map.of());
  }
  private CsvLotFixture installed(CsvLotFixture.Example example,Map<Integer,String> held) throws Exception {
    var csv=example==null?CsvLotFixture.manyLinked(runtime,base.head.partitionKey,rowCount,1):
        new CsvLotFixture(runtime,base.head.partitionKey,9,true,example);
    csv.commonRaw=runtime.lake.store("{\"many\":true}".getBytes(),TENANT,SOURCE,"row","RAW","application/json","AUDIT","RESTRICTED",
        OffsetDateTime.now().plusDays(365),"many");
    if(!held.isEmpty())csv.codes(held);
    base.installOwner(csv,base.configureOwner());
    groups=new LotGroupApi(runtime.authorization,new LotGroupIntake(db,tx,runtime.intake,runtime.contract,runtime.nativeIntake,
        lakes,BulkLot.originals(runtime),runtime.validator),8);
    return csv;
  }
  private BulkLot received(CsvLotFixture csv,int sequence,String visible) throws Exception {
    csv.deliveries.clear();
    csv.prepare(sequence,visible);
    owned(csv);
    var lot=BulkLot.csv(csv);
    if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
    runtime.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var parts=lot.groups(1_000);
    assertThat(lot.announce(groups,lot.manifest(true,parts)).status()).isEqualTo(200);
    for(var part:parts)assertThat(lot.send(groups,part).status()).isEqualTo(200);
    closure.run();
    return lot;
  }
  private void owned(CsvLotFixture csv) throws Exception {
    when(runtime.owner.ownerRead(eq("lot-runs"),any())).thenAnswer(base.ownerRun(csv));
  }
  private String promoted(BulkLot lot){
    var claim=runtime.worker.claim();
    var prepared=runtime.worker.prepare(claim);
    tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(candidate(lot)).isEqualTo("PROMOTED");
    return visible();
  }
  private String candidate(BulkLot lot){
    return db.sql("select state||coalesce(' '||reason,'') from ouf_udp.lot_candidate where id=:id").param("id",lot.id()).query(String.class).single();
  }
  private String visible(){
    return db.sql("select visible_hash from ouf_udp.lot_partition where visible_hash is not null").query(String.class).single();
  }
  CsvLotFixture published() throws Exception {
    var csv=installed();
    promoted(received(csv,1,null));
    return csv;
  }
  CsvLotFixture next(int sequence) throws Exception {
    var csv=installed();
    promoted(received(csv,sequence,visible()));
    return csv;
  }
  CsvLotFixture next(int sequence,CsvLotFixture.Example example) throws Exception {
    return next(sequence,example,Map.of());
  }
  /** @param held the rows that Ingestion set aside, with the reason */
  CsvLotFixture next(int sequence,CsvLotFixture.Example example,Map<Integer,String> held) throws Exception {
    var csv=installed(example,held);
    promoted(received(csv,sequence,visible()));
    return csv;
  }

  // --- The messages of the owner ---

  private ResponseEntityOf send(JsonNode body){return call(body,"",str(body,"eventId"));}
  private JsonNode lookup(JsonNode body){
    var query=JSON.createObjectNode().put("bodyHash",hash(body));
    for(String field:List.of("eventId","tenant","sourceId","bundleRef"))query.set(field,body.get(field));
    return call(query,"/lookup",str(body,"eventId")).body();
  }
  private record ResponseEntityOf(int status,JsonNode body){}
  private ResponseEntityOf call(JsonNode body,String path,String key){
    try{
      var response=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(runtime.control).build()
          .perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post("/api/internal/v1/udp/row-model/onboarding/visibility"+path)
              .contentType("application/json").header("Idempotency-Key",key).content(JSON.writeValueAsBytes(body))).andReturn().getResponse();
      return new ResponseEntityOf(response.getStatus(),response.getContentAsByteArray().length==0?null
          :decode(response.getContentAsByteArray()));
    }catch(RuntimeException | Error failure){throw failure;
    }catch(Exception failure){throw new AssertionError(failure);}
  }
  private static JsonNode lists(Collection<String> columns,Collection<String> links){return VisibilityTest.open(columns,links).json();}

  JsonNode state(CsvLotFixture csv){
    var empty=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT).put("sourceId",SOURCE).put("bundleRef",csv.ref);
    var answer=lookup(empty);
    assertThat(str(answer,"status")).isEqualTo("ABSENT");
    return answer.get("state");
  }
  private ObjectNode event(CsvLotFixture csv,JsonNode from,String action,JsonNode open,JsonNode opened){
    var body=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT).put("sourceId",SOURCE)
        .put("bundleRef",csv.ref).put("number",from.get("number").longValue()+1).put("baseNumber",from.get("number").longValue())
        .put("baseHash",str(from,"stateHash")).put("action",action);
    body.set("open",open);
    body.set("opened",opened);
    return body.put("decisionRef",UUID.randomUUID().toString()).put("effectiveAt",Instant.now().toString());
  }
  private static List<String> texts(JsonNode list){
    var out=new ArrayList<String>();
    list.forEach(item->out.add(item.textValue()));
    return out;
  }
  /** Closes the title, and with it the link to its object. */
  ObjectNode closing(CsvLotFixture csv,JsonNode from){
    var columns=texts(from.at("/open/columns"));
    columns.remove(TITLE);
    return event(csv,from,"CLOSE",lists(columns,List.of()),lists(List.of(),List.of()));
  }
  ObjectNode opening(CsvLotFixture csv,JsonNode from,boolean link){return opening(csv,from,TITLE,link);}
  ObjectNode opening(CsvLotFixture csv,JsonNode from,String column,boolean link){
    var columns=new TreeSet<>(texts(from.at("/open/columns")));
    columns.add(column);
    return event(csv,from,"OPEN",lists(columns,link?List.of(LINK):List.of()),lists(List.of(column),link?List.of(LINK):List.of()));
  }
  JsonNode applied(JsonNode body){
    var answer=send(body);
    assertThat(answer.status()).as(String.valueOf(answer.body())).isEqualTo(200);
    assertThat(answer.body().get("applied").booleanValue()).isTrue();
    return answer.body().get("state");
  }

  // --- The readings ---

  LotServing lots(){return lots(db);}
  private static LotServing lots(JdbcClient db){
    var lots=LotHeadPostgresTest.serving(db);
    lots.linksChoice=true;
    lots.csvMaxRows=1_000_000;
    return lots;
  }
  private static JsonNode answer(Supplier<Object> reading){
    try{return JSON.valueToTree(reading.get());}
    catch(ResponseStatusException e){return JSON.createObjectNode().put("refused",e.getStatusCode().value()+" "+e.getReason());}
    catch(SecurityException e){return JSON.createObjectNode().put("refused",e.getMessage());}
  }
  private static ObjectNode request(CsvLotFixture csv,String contract){
    ObjectNode request=((ObjectNode)csv.search.deepCopy()).put("contract",contract).put("pageSize",2);
    request.remove("limit");
    return request;
  }
  private JsonNode page(LotServing lots,JsonNode request,ServingAuthorizationContext auth){
    return answer(()->CsvLinks.CONTRACT.equals(str(request,"contract"))?lots.publishedV2(request,auth):lots.published(request,auth));
  }
  private static final List<String> PAGES=List.of("ouf.published-data.v1",CsvLinks.CONTRACT);

  private Map<String,JsonNode> readings(CsvLotFixture csv,ServingAuthorizationContext auth){
    var lots=lots();
    var out=new LinkedHashMap<String,JsonNode>();
    out.put("receipt",answer(()->lots.csvReceipt(csv.search,auth)));
    for(String contract:PAGES)out.put(contract,page(lots,request(csv,contract),auth));
    out.put("links",answer(()->lots.relatedCount(csv.search,auth)));
    var serving=new GovernedServingService(db,JSON,evidence);
    org.springframework.test.util.ReflectionTestUtils.setField(serving,"lots",lots);
    for(String type:db.sql("select distinct canonical_type from ouf_udp.lot_object order by 1").query(String.class).list())
      out.put("search "+type,answer(()->serving.search(type,50,null,auth)));
    int n=0;
    for(var id:db.sql("select urban_object_id from ouf_udp.lot_object where visible_hash=:h order by canonical_type,1").param("h",visible())
        .query(UUID.class).list()){
      if(++n%9>2)continue;
      var row=lots.current(id,auth);
      if(row.isEmpty())continue;
      out.put("object "+n,answer(()->lots.project(row.get(),"urban.object.read",auth)));
      out.put("history "+n,answer(()->lots.history(row.get(),Long.MAX_VALUE,null,5,auth)));
      out.put("lineage "+n,answer(()->lots.lineage(row.get(),null,auth)));
      for(boolean inbound:List.of(false,true))
        out.put((inbound?"in ":"out ")+n,answer(()->lots.relationships(row.get(),inbound,null,50,auth)));
    }
    return out;
  }
  private void closed(CsvLotFixture csv){
    readings(csv,PUBLIC).forEach((name,answer)->assertThat(String.valueOf(answer)).as(name).doesNotContain(TITLE,WORD,LINK));
  }
  private void shown(CsvLotFixture csv){
    assertThat(readings(csv,PUBLIC).get(PAGES.getFirst()).toString()+readings(csv,PUBLIC).get(CsvLinks.CONTRACT)).contains(TITLE,WORD);
  }

  // --- What a closure hides ---

  @Test void aClosedColumnLeavesEveryReading() throws Exception {
    var csv=published();
    var before=readings(csv,PUBLIC);
    assertThat(before.get("links").path("count").asInt()).isEqualTo(9);
    // The same readings show it before, or their silence afterwards would prove nothing.
    for(String kind:List.of(CsvLinks.CONTRACT,"search urn:linked","object","history","lineage","out","in"))
      assertThat(before.entrySet().stream().filter(e->e.getKey().startsWith(kind)).map(e->e.getValue().toString()).toList())
          .as(kind).anyMatch(text->text.contains(TITLE) || text.contains(LINK));
    var inner=readings(csv,INNER);
    var first=state(csv);
    assertThat(first.get("number").longValue()).isZero();
    var now=applied(closing(csv,first));
    assertThat(now.get("number").longValue()).isOne();
    assertThat(texts(now.at("/open/columns"))).isNotEmpty().doesNotContain(TITLE);
    closed(csv);
    var after=readings(csv,PUBLIC);
    assertThat(after.get("receipt").size()).isEqualTo(7);
    assertThat(after.get(CsvLinks.CONTRACT).size()).isEqualTo(8);
    for(String kind:List.of("receipt",PAGES.getFirst(),CsvLinks.CONTRACT))
      assertThat(after.get(kind).path("heldRows").asInt(-1)).isZero();
    assertThat(after.get("links").path("count").asInt(0)).isZero();
    // Who may read reserved data still finds everything, and with the label it has now.
    var still=readings(csv,INNER);
    assertThat(still.keySet()).isEqualTo(inner.keySet());
    assertThat(still.get(CsvLinks.CONTRACT).toString()).contains(TITLE,WORD);
    assertThat(readings(csv,reader("RESTRICTED")).toString()).contains(TITLE);
    // The counts of the classes and the reading object by object tell the same.
    LotReadings.same(db,tx,csv.search,"closed");
    // Back again, with the link only when a person named it.
    var opened=applied(opening(csv,now,false));
    assertThat(texts(opened.at("/open/columns"))).contains(TITLE);
    assertThat(opened.at("/open/links")).isEmpty();
    assertThat(readings(csv,PUBLIC).get("links").path("count").asInt(0)).isZero();
    var whole=applied(event(csv,opened,"OPEN",first.get("open"),lists(List.of(),List.of(LINK))));
    assertThat(str(whole,"stateHash")).isEqualTo(str(first,"stateHash"));
    assertThat(readings(csv,PUBLIC).get("links")).isEqualTo(before.get("links"));
    LotReadings.same(db,tx,csv.search,"opened");
  }

  /** The labels of the coded values not recognised yet, as the queue of the doubts and the provenance read them. */
  @Test void aDoubtFollowsAClosureAndNeverAnOpening() throws Exception {
    for(String approved:List.of("OPEN","RESTRICTED")){
      var source=new CodelistDoubtFixture(db,tx,new CodelistPendingRepository(db,CodelistDoubtFixture.KEY),UUID.randomUUID().toString(),approved,approved);
      var object=UUID.randomUUID();
      source.load(List.of(new CodelistDoubtFixture.Row(object,"ORIGINAL","x","2024-01-01",CodelistDoubtFixture.AB)));
      db.sql("""
          update ouf_udp.codelist_pending_occurrence o set latest_proof=s.proof||'{"contract":"ouf.codelist.value.v2"}'
          from ouf_udp.codelist_property_state s where s.id=o.property_id and s.source_id=:s
          """).param("s",source.source).update();
      var everything=lists(List.of(source.iri(),"urn:fixture:title"),List.of()).get("columns");
      for(var columns:Arrays.asList(null,JSON.createArrayNode(),everything)){
        if(columns!=null)db.sql("""
            insert into ouf_udp.publication_visibility(partition_id,number,origin,bundle_ref,columns,links,state_hash)
            select :p,1+count(*),'VERSION',:r,cast(:c as jsonb),'[]','x' from ouf_udp.publication_visibility where partition_id=:p
            """).param("p",source.partition).param("r",source.ref).param("c",columns.toString()).update();
        boolean open=approved.equals("OPEN") && (columns==null || !columns.isEmpty());
        for(var labels:List.of(Set.of("OPEN"),Set.of("RESTRICTED"))){
          boolean expected=labels.contains(open?"OPEN":"RESTRICTED");
          String as=approved+" "+columns+" "+labels;
          var contract=mock(LotContract.class);
          contract.codes=mock(CodelistIndexCache.class);
          when(contract.codes.load(any(),any(),any())).thenReturn(new CodelistValueVerifier(CodelistV3Test.reader(CodelistV3Test.vector("08-intersection"))));
          var page=new CodelistDoubts(db,tx,contract,"Europe/Rome").read(new ServingAuthorizationContext("HUMAN",UUID.randomUUID().toString(),source.tenant,
              Set.of(CodelistDoubts.READ,CodelistDoubts.DECIDE),labels,"d","r"),null,null);
          assertThat(page.toString().contains("ORIGINAL")).as("doubts "+as).isEqualTo(expected);
          var cache=mock(CodelistIndexCache.class);
          when(cache.supportsV2()).thenReturn(true);
          var originals=new ArrayList<Map<String,Object>>();
          new ConceptLabels(db,cache).pending(originals,object,null,new ServingAuthorizationContext("HUMAN","reader",source.tenant,CAPABILITIES,labels,"d","r"),
              source.visible,iri->true);
          assertThat(originals.toString().contains("ORIGINAL")).as("originals "+as).isEqualTo(expected);
        }
      }
    }
  }

  // --- One reading, one state ---

  @Test void aChangeDuringAReadingOrBetweenTwoPagesStartsItAgain() throws Exception {
    var csv=published();
    var cursors=new HashMap<String,JsonNode>();
    for(String contract:PAGES)cursors.put(contract,request(csv,contract).set("cursor",page(lots(),request(csv,contract),PUBLIC).get("nextCursor")));
    String before=lots().csvReceipt(csv.search,PUBLIC).visibleHash();
    for(String contract:PAGES)assertThat(page(lots(),cursors.get(contract),PUBLIC).path("items")).hasSize(2);
    var closing=new AtomicReference<JsonNode>();
    for(String contract:List.of(PAGES.get(0),PAGES.get(1),"receipt")){
      // At every statement of the reading in turn: before the first one it is simply a new reading.
      int stopped=0;
      for(int at=2;;at++){
        var now=state(csv);
        boolean open=texts(now.at("/open/columns")).contains(TITLE);
        closing.set(open?closing(csv,now):opening(csv,now,true));
        var count=new AtomicInteger();
        int moment=at;
        var lots=lots(BulkLot.tapped(db,sql->{if(count.incrementAndGet()==moment)applied(closing.get());}));
        var answer=contract.equals("receipt")?answer(()->lots.csvReceipt(csv.search,PUBLIC)):page(lots,request(csv,contract),PUBLIC);
        if(count.get()<moment)break;
        assertThat(answer.path("refused").asText()).as(contract+" at "+at)
            .isEqualTo(contract.equals("receipt")?"404 UDP_OBJECT_NOT_VISIBLE":"409 PUBLISHED_DATA_CHANGED");
        stopped++;
      }
      assertThat(stopped).as(contract).isGreaterThan(2);
    }
    assertThat(lots().csvReceipt(csv.search,PUBLIC).visibleHash()).matches("sha256:[0-9a-f]{64}").isNotEqualTo(before).isNotEqualTo(visible());
    for(String contract:PAGES)assertThat(page(lots(),cursors.get(contract),PUBLIC).path("refused").asText()).isEqualTo("409 PUBLISHED_DATA_CHANGED");
  }

  @Test void theNumberOfTheReadingsOnlyGrowsWithWhatCanBeRead() throws Exception {
    var csv=published();
    Supplier<Long> number=()->db.sql("select read_number from ouf_udp.lot_partition where visible_hash is not null").query(Long.class).single();
    assertThat(number.get()).isOne();
    var first=state(csv);
    var close=closing(csv,first);
    applied(close);
    assertThat(number.get()).isEqualTo(2);
    // Repeated, refused or only asked for: nothing has changed.
    send(close);
    send(event(csv,first,"OPEN",first.get("open"),lists(List.of(TITLE),List.of(LINK))));
    state(csv);
    assertThat(number.get()).isEqualTo(2);
    // The same version brings its data again: what a person decided stays, with its number.
    promoted(received(csv,2,visible()));
    assertThat(number.get()).isEqualTo(3);
    assertThat(state(csv).get("number").longValue()).isOne();
    closed(csv);
  }

  // --- The messages ---

  /** The example of the contract, on a publication that has its columns and its name. */
  @Test void theSharedExampleIsAnsweredAsWritten() throws Exception {
    var example=VisibilityTest.example();
    var body=example.at("/cases/0/body");
    String tenant=str(body,"tenant"),source=str(body,"sourceId"),ref=str(body,"bundleRef");
    when(runtime.authorization.require(any(),anyString(),eq(source),nullable(String.class))).thenReturn(tenant);
    var all=example.at("/cases/1/body/open");
    var mapping=JSON.createObjectNode().put("contract","ouf.mapping-bundle.v1").put("bundleHash","x");
    mapping.setAll(VisibilityTest.mapping());
    // The columns of the example: the name on the row, the date on the object linked to it. The others are never open.
    ((ObjectNode)mapping.at("/include/0/target")).put("role","LOCAL_KEY").remove("propertyIri");
    ((ObjectNode)mapping.at("/groups/0")).putArray("key").add("name");
    ((ObjectNode)mapping.at("/nodes/0/path/0")).put("propertyIri",all.at("/links/0").textValue()).putArray("key").add("name");
    ((ObjectNode)mapping.at("/include/1/target")).put("propertyIri",all.at("/columns/1").textValue());
    ((ObjectNode)mapping.at("/include/4/target")).put("propertyIri",all.at("/columns/0").textValue());
    var leaves=mapping.withArray("include");
    leaves.remove(3);
    leaves.remove(2);
    CsvColumnAccess.label((ObjectNode)leaves.get(0),false);
    mapping.putObject("model").put("contract","ouf.row-model.v2");
    mapping.putObject("scope").put("tenant",tenant).put("sourceId",source).put("bundleRef",ref);
    tx.executeWithoutResult(status->{
      db.sql("insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,enabled,outcome_contract) values(:r,:t,:s,cast(:b as jsonb),true,'ouf.lot-outcome.v1')")
          .param("r",ref).param("t",tenant).param("s",source).param("b",mapping.toString()).update();
      db.sql("insert into ouf_udp.lot_partition(id,seq) values('example',1)").update();
      db.sql("insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot,state) values('example','example',:r,'{\"sequenceNo\":1}','PROMOTED')").param("r",ref).update();
      db.sql("insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document) values('example','example','example',1,'{}')").update();
      db.sql("update ouf_udp.lot_partition set visible_hash='example' where id='example'").update();
    });
    when(runtime.authorization.ownerBound(any())).thenReturn(false);
    var start=example.get("start");
    assertThat(call(start.get("lookup"),"/lookup",str(start.get("lookup"),"eventId")).body()).isEqualTo(start.get("absent"));
    // The third case was prepared before the second one: both start from the first.
    for(int at:new int[]{0,2,1}){
      var one=example.at("/cases/"+at);
      var ack=send(one.get("body")).body();
      same(ack,one.get("ack"));
      if(!one.has("replay"))continue;
      for(var again:List.of(send(one.get("body")).body(),call(one.get("lookup"),"/lookup",str(one.get("lookup"),"eventId")).body())){
        same(again,one.get("replay"));
        assertThat(again.get("receiptRef")).isEqualTo(ack.get("receiptRef"));
      }
    }
    tx.executeWithoutResult(status->new Visibility(db).withdraw(tenant,source,ref));
    var last=example.at("/cases/3");
    same(send(last.get("body")).body(),last.get("ack"));
    // Also for what had been applied: the receipt is the old one, the state is that of now.
    var replay=send(example.at("/cases/0/body")).body();
    assertThat(replay.get("applied").booleanValue() && replay.at("/state/withdrawn").booleanValue()).isTrue();
  }
  private static void same(JsonNode answer,JsonNode expected){
    var wanted=(ObjectNode)expected.deepCopy();
    assertThat(answer.get("receiptRef").isNull()).isEqualTo(wanted.get("receiptRef").isNull());
    wanted.set("receiptRef",answer.get("receiptRef"));
    assertThat(answer).isEqualTo(wanted);
  }

  @Test void whatIsNotAnEventIsRefusedAndWhatIsUnknownHasNoState() throws Exception {
    var csv=published();
    var first=state(csv);
    var good=closing(csv,first);
    var wrong=new ArrayList<ObjectNode>();
    wrong.add(good.deepCopy().put("more",1));
    for(String field:List.of("decisionRef","opened","number"))wrong.add((ObjectNode)good.deepCopy().without(field));
    wrong.add(good.deepCopy().put("number",0));
    wrong.add(good.deepCopy().put("baseNumber",-1));
    wrong.add(good.deepCopy().put("baseHash","x"));
    wrong.add(good.deepCopy().put("action","DELETE"));
    wrong.add(good.deepCopy().put("effectiveAt","yesterday"));
    // Closing names nothing to open, and only what is asked for can be named.
    wrong.add(good.deepCopy().set("opened",lists(List.of(TITLE),List.of())));
    wrong.add(good.deepCopy().put("action","OPEN").set("opened",lists(List.of(TITLE),List.of())));
    var twice=good.deepCopy();
    ((ObjectNode)twice.get("open")).putArray("columns").add("urn:b").add("urn:a");
    wrong.add(twice);
    for(var body:wrong)assertThat(send(body).status()).as(body.toString()).isEqualTo(422);
    assertThat(call(good,"",UUID.randomUUID().toString()).status()).isEqualTo(422);
    assertThat(state(csv)).isEqualTo(first);
    var unknown=good.deepCopy().put("bundleRef","unknown");
    assertThat(lookup(unknown).get("state").isNull()).isTrue();
    when(runtime.authorization.ownerBound(any())).thenReturn(false);
    assertThat(send(unknown).status()).isEqualTo(409);
    assertThat(lookup(unknown).get("state").isNull()).isTrue();
    when(runtime.authorization.ownerBound(any())).thenReturn(true);
    assertThat(send(unknown).status()).isEqualTo(403);
    // The same name for another message.
    applied(good);
    assertThat(send(good.deepCopy().put("decisionRef",UUID.randomUUID().toString())).status()).isEqualTo(409);
    // Two hundred columns are far below the limit, a body over it is not read.
    var large=good.deepCopy();
    var columns=((ObjectNode)large.get("open")).putArray("columns");
    for(int n=0;n<200;n++)columns.add("urn:%0200d".formatted(n));
    assertThat(send(large).status()).isEqualTo(409);
    for(int n=200;n<1_500;n++)columns.add("urn:%0200d".formatted(n));
    assertThat(send(large).status()).isEqualTo(413);
    runtime.control.visibility=false;
    assertThat(send(good).status()).isEqualTo(503);
    closed(csv);
  }

  @Test void lateMessagesNeverOpenAndClosuresNeverWait() throws Exception {
    var csv=published();
    var first=state(csv);
    var close=closing(csv,first);
    var later=closing(csv,first).put("number",3);
    var stale=event(csv,first,"OPEN",first.get("open"),lists(List.of(TITLE),List.of(LINK))).put("number",5);
    var now=applied(close);
    var refused=send(stale);
    assertThat(refused.body().get("applied").booleanValue()).isFalse();
    assertThat(refused.body().get("receiptRef").isNull()).isTrue();
    assertThat(refused.body().get("state")).isEqualTo(now);
    // Closed on another state: whatever is closed on either side stays closed.
    var other=event(csv,first,"CLOSE",lists(List.of(TITLE),List.of(LINK)),lists(List.of(),List.of())).put("number",2);
    assertThat(applied(other).at("/open/columns")).isEmpty();
    applied(later);
    assertThat(send(other).body().get("duplicate").booleanValue()).isTrue();
    assertThat(send(closing(csv,first).put("number",2)).body().get("applied").booleanValue()).isFalse();
    closed(csv);
  }

  @Test void aStopBeforeOrAfterTheCommitChangesNothingInTheResult() throws Exception {
    var csv=published();
    var close=closing(csv,state(csv));
    // Before: the whole transaction is lost, number of the readings included.
    var control=runtime.control;
    runtime.control=new LotControl(runtime.authorization,runtime.contract,BulkLot.tapped(db,sql->{
      if(sql.contains("set read_number"))throw new IllegalStateException("stopped");}),tx);
    runtime.control.visibility=true;
    assertThatThrownBy(()->send(close)).hasStackTraceContaining("stopped");
    runtime.control=control;
    assertThat(str(lookup(close),"status")).isEqualTo("ABSENT");
    assertThat(state(csv).get("number").longValue()).isZero();
    // After: the answer is lost, and the same message finds it.
    var ack=send(close).body();
    assertThat(lookup(close).get("receiptRef")).isEqualTo(ack.get("receiptRef"));
    assertThat(((ObjectNode)send(close).body()).put("duplicate",false)).isEqualTo(ack);
  }

  @Test void twoMessagesTogetherAreOneAfterTheOther() throws Exception {
    var csv=published();
    for(boolean twins:List.of(true,false)){
      var from=state(csv);
      var one=closing(csv,from);
      var other=twins?one:closing(csv,from);
      try(var pool=Executors.newFixedThreadPool(2)){
        var start=new CountDownLatch(1);
        var answers=new ArrayList<Future<ResponseEntityOf>>();
        for(var body:List.of(one,other))answers.add(pool.submit(()->{start.await();return send(body);}));
        start.countDown();
        var bodies=new ArrayList<JsonNode>();
        for(var answer:answers)bodies.add(answer.get(20,TimeUnit.SECONDS).body());
        if(twins){
          assertThat(bodies.get(0).get("receiptRef")).isEqualTo(bodies.get(1).get("receiptRef"));
          assertThat(bodies.stream().filter(b->b.get("duplicate").booleanValue())).hasSize(1);
        }else assertThat(bodies.stream().filter(b->b.get("applied").booleanValue())).hasSize(1);
      }
      assertThat(state(csv).get("number").longValue()).isEqualTo(from.get("number").longValue()+1);
    }
  }

  // --- The versions of the data ---

  @Test void aClosureHoldsForTheVersionsPreparedBeforeItAndForTheOneInPlace() throws Exception {
    var first=published();
    var second=installed();
    var waiting=received(second,2,visible());
    var claim=runtime.worker.claim();
    var prepared=runtime.worker.prepare(claim);
    applied(closing(first,state(first)));
    tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(candidate(waiting)).isEqualTo("PROMOTED");
    closed(second);
    var now=state(second);
    assertThat(now.get("number").longValue()).isEqualTo(2);
    assertThat(str(now,"bundleRef")).isEqualTo(second.ref);
    assertThat(texts(now.at("/open/columns"))).isNotEmpty().doesNotContain(TITLE);
    // The person opens it for the new version, and a colleague closes it from a page that shows the old one.
    var opened=applied(opening(second,now,true));
    shown(second);
    assertThat(str(applied(closing(first,opened)),"bundleRef")).isEqualTo(second.ref);
    closed(second);
  }

  @Test void theLabelsOfANewVersionCountOnlyFromTheStateInForce() throws Exception {
    var csv=published();
    String partition=db.sql("select id from ouf_udp.lot_partition where visible_hash is not null").query(String.class).single();
    var other=CsvLotFixture.manyCoded(runtime,base.head.partitionKey,9,1);
    db.sql("""
        insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
        select :n,tenant_id,source_id,cast(:bundle as jsonb),outcome_contract
        from ouf_udp.lot_profile where bundle_ref=:r
        """).param("n",other.ref).param("bundle",other.mapping.toString()).param("r",csv.ref).update();
    var approved=Visibility.approved(csv.mapping);
    var now=applied(closing(csv,state(csv)));
    String added="urn:fixture:prisma:collaudo";
    assertThat(approved.columns()).doesNotContain(added);
    var labels=Visibility.approved(other.mapping);
    assertThat(labels.columns()).contains(TITLE,added);
    assertThat(labels.links()).contains(LINK);
    var current=new Visibility.Base(1,str(now,"stateHash"));
    var older=new Visibility.Base(0,approved.hash(false));
    for(var from:Arrays.asList(current,older,null))for(boolean enabled:List.of(true,false))
      tx.executeWithoutResult(status->{
        status.setRollbackOnly();
        new Visibility(db).follow(partition,csv.ref,other.ref,other.mapping,from,enabled);
        var after=state(csv);
        var columns=new TreeSet<>(texts(now.at("/open/columns")));
        if(from!=null)columns.add(added);
        assertThat(after.get("number").longValue()).isEqualTo(2);
        assertThat(after.get("open")).as("base=%s enabled=%s",from,enabled).isEqualTo(lists(columns,List.of()));
      });
    for(var mismatched:List.of(new Visibility.Base(0,current.stateHash()),new Visibility.Base(1,older.stateHash())))
      assertThatThrownBy(()->tx.executeWithoutResult(status->
          new Visibility(db).follow(partition,csv.ref,other.ref,other.mapping,mismatched,true)))
          .isInstanceOf(CsvComparison.Refusal.class).hasMessage("CSV_VISIBILITY");
  }

  /** Nobody can change the visibility yet: the versions follow each other as before. */
  @Test void switchedOffAVersionKeepsItsOwnLabels() throws Exception {
    runtime.worker.visibility=false;
    published();
    var second=next(2);
    assertThat(db.sql("select count(*) from ouf_udp.publication_visibility").query(Integer.class).single()).isZero();
    shown(second);
  }

  // --- Withdrawals ---

  private int sequence;
  void withdraw(CsvLotFixture csv){
    assertThat(runtime.deliver("onboarding","withdrawals",JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT)
        .put("sourceId",SOURCE).put("bundleRef",csv.ref).put("sequence",++sequence).put("version",csv.practice)
        .put("effectiveAt",Instant.now().toString())).getStatusCode().value()).isEqualTo(200);
  }
  private void hidden(CsvLotFixture csv){
    readings(csv,INNER).forEach((name,answer)->{
      if(!name.startsWith("search"))assertThat(answer.path("refused").asText()).as(name).startsWith("404");
      else assertThat(answer.path("items")).as(name).isEmpty();
    });
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void withdrawingAVersionThatIsNotVisibleLeavesTheOthers(boolean old) throws Exception {
    var first=published();
    var second=old?next(2):null;
    var waiting=old?null:installed();
    var lot=old?null:received(waiting,2,visible());
    var current=old?second:first;
    var now=applied(closing(current,state(current)));
    withdraw(old?first:waiting);
    assertThat(state(current)).isEqualTo(now);
    assertThat(now.get("withdrawn").booleanValue()).isFalse();
    assertThat(readings(current,INNER).get("receipt").path("count").asInt()).isEqualTo(9);
    if(!old){
      assertThat(runtime.worker.claim()).isNull();
      assertThat(candidate(lot)).isEqualTo("HELD REVOKED");
    }
    applied(opening(current,now,true));
    shown(current);
  }

  static List<Arguments> orders(){
    var out=new ArrayList<Arguments>();
    for(var order:List.of("012","021","102","120","201","210"))for(int enters=0;enters<4;enters++)out.add(Arguments.of(order,enters));
    return out;
  }
  /** An old version, the visible one and one that waits. It tries to enter after some of the withdrawals, prepared before all. */
  @ParameterizedTest @MethodSource("orders")
  void aSourceWithdrawnInAnyOrderIsHiddenForEver(String order,int enters) throws Exception {
    var versions=new ArrayList<CsvLotFixture>(List.of(published()));
    versions.add(next(2));
    versions.add(installed());
    var lot=received(versions.get(2),3,visible());
    var claim=runtime.worker.claim();
    var prepared=runtime.worker.prepare(claim);
    for(int n=0;n<4;n++){
      if(n==enters)try{tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));}
      catch(RuntimeException refused){}
      if(n<3)withdraw(versions.get(order.charAt(n)-'0'));
    }
    assertThat(candidate(lot).equals("PROMOTED")).isEqualTo(enters<=Math.min(order.indexOf('1'),order.indexOf('2')));
    for(var one:versions){
      hidden(one);
      var last=state(one);
      assertThat(last.get("withdrawn").booleanValue()).isTrue();
      assertThat(last.at("/open/columns")).isEmpty();
      var late=send(event(one,last,"OPEN",lists(List.of(TITLE),List.of()),lists(List.of(TITLE),List.of()))).body();
      assertThat(late.get("applied").booleanValue()).isFalse();
      assertThat(late.get("state")).isEqualTo(last);
    }
    // The history stays, and nothing can be added to it.
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Integer.class).single()).isGreaterThanOrEqualTo(2);
    assertThatThrownBy(()->db.sql("""
        insert into ouf_udp.publication_visibility(partition_id,number,origin,bundle_ref,columns,links,state_hash)
        select partition_id,number+1,'VERSION',bundle_ref,'[]','[]','x' from ouf_udp.publication_visibility_current
        """).update()).hasMessageContaining("UDP_VISIBILITY_ORDER");
    assertThatThrownBy(()->db.sql("delete from ouf_udp.publication_visibility").update()).isInstanceOf(RuntimeException.class);
  }

  /** Not withdrawn itself, but its data set is: the permission of the version that waits is still good. */
  @Test void nothingEntersADataSetAlreadyWithdrawn() throws Exception {
    var first=published();
    var second=installed();
    var lot=received(second,2,visible());
    var claim=runtime.worker.claim();
    var prepared=runtime.worker.prepare(claim);
    withdraw(first);
    tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(candidate(lot)).isEqualTo("HELD RETIRED_OR_REVOKED");
    hidden(second);
  }

  // --- After a restored database ---

  @Test void aRestoredCopyIsClosedAgainBeforeAnybodyReadsIt() throws Exception {
    var csv=published();
    var first=state(csv);
    var last=applied(closing(csv,first));
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("delete from ouf_udp.publication_visibility").update();
      db.sql("update ouf_udp.lot_partition set read_number=read_number-1 where visible_hash is not null").update();
    });
    // The copy does not know the closure: open again, unless the configuration says from when the permissions count.
    shown(csv);
    String now=db.sql("select clock_timestamp()::text").query(String.class).single();
    tx.executeWithoutResult(status->{
      db.sql("select set_config('ouf.permits_not_before',:at,true)").param("at",now).query().singleRow();
      hidden(csv);
      var found=state(csv);
      assertThat(found).isEqualTo(first);
      assertThat(applied(closing(csv,found).put("number",2))).isEqualTo(((ObjectNode)last.deepCopy()).put("number",2));
      hidden(csv);
      // New permissions, given after the comparison: readable, and closed.
      assertThat(csv.decide("ONBOARDING",2,false,OffsetDateTime.now())).isEqualTo(200);
      hidden(csv);
      assertThat(csv.decide("AUTHORIZATION",2,false,OffsetDateTime.now())).isEqualTo(200);
      assertThat(readings(csv,PUBLIC).get("receipt").path("count").asInt()).isEqualTo(9);
      closed(csv);
    });
  }

  @Test void theDateOfThePermissionsComesFromTheConfigurationOfEveryConnection(){
    assertThat(db.sql("select current_setting('ouf.permits_not_before',true)").query(String.class).single()).isEmpty();
    assertThat(db.sql("select current_setting('jit')").query(String.class).single()).isEqualTo("off");
    runtime.control.permitsNotBefore="2026-01-02T00:00:00Z";
    runtime.control.afterSingletonsInstantiated();
    runtime.control.permitsNotBefore="yesterday";
    assertThatThrownBy(runtime.control::afterSingletonsInstantiated).hasMessage("UDP_PERMITS_NOT_BEFORE_INVALID");
  }

  // --- The readings to come ---

  /** The views are the only way to the bodies: one that forgets the state in force would ignore every closure. */
  @Test void everyViewWithLabelsAppliesTheStateInForce(){
    var views=new TreeMap<String,String>();
    db.sql("select viewname,definition from pg_views where schemaname='ouf_udp'").query(rs->{views.put(rs.getString(1),rs.getString(2));});
    var stored=views.entrySet().stream().filter(e->java.util.regex.Pattern.compile("\\b(lot_object|lot_build|lot_profile|lot_authorized)\\b")
        .matcher(e.getValue()).find()).filter(e->e.getValue().contains("dataAccessLabel") || e.getValue().contains("columnAccess")
        || e.getValue().contains("b.shared") || e.getValue().matches("(?s).*\\bo\\.body\\b.*")).toList();
    // codelist_target only compares the labels of two versions. The exclusion
    // joins lot_authorized for scope, but reads its body through history.
    assertThat(stored).extracting(Map.Entry::getKey).containsExactlyInAnyOrder("lot_visible_object","codelist_object_history",
        "lot_model_object","codelist_question_access","codelist_target","open_data_excluded_history");
    for(var view:stored){
      if(view.getKey().equals("codelist_target"))continue;
      String source=view.getKey();
      if(source.equals("open_data_excluded_history")){
        assertThat(bodyInputs(source)).containsExactly("codelist_object_history.body");
        source="codelist_object_history";
      }
      assertThat(views.get(source)).as("%s via %s",view.getKey(),source)
          .containsAnyOf("visible_body","original_label").contains("publication_visibility_current");
    }
  }

  // Column dependencies distinguish a masked body from a raw one even if
  // both relations occur in the same view, irrespective of SQL aliases.
  private List<String> bodyInputs(String view){
    return db.sql("""
        select table_name||'.'||column_name from information_schema.view_column_usage
        where view_schema='ouf_udp' and view_name=:view and table_schema='ouf_udp'
          and column_name in ('body','shared','bundle','reference_input')
        """).param("view",view).query(String.class).list();
  }

  @Test void referenceInputsStayPrivateAndCopiesKeepOnlySurvivingOriginals(){
    // No view can reach the builder input, even through an intermediate view.
    assertThat(db.sql("""
        select view_name from information_schema.view_table_usage
        where table_schema='ouf_udp' and table_name='lot_reference_input'
        """).query(String.class).list()).isEmpty();
    // Projected keys must still exist in the latest authorized revision.
    // Its membership comes from lot_visible_object and its body from the
    // same governed history checked by everyViewWithLabelsAppliesTheStateInForce.
    assertThat(db.sql("""
        select table_name from information_schema.view_table_usage
        where view_schema='ouf_udp' and view_name='codelist_visible_object' and table_schema='ouf_udp'
        """).query(String.class).list()).containsExactlyInAnyOrder("lot_visible_object","codelist_object_history");
    assertThat(bodyInputs("codelist_visible_object")).containsExactly("codelist_object_history.body");
    assertThat(bodyInputs("lot_reference_posting")).containsExactlyInAnyOrder(
        "lot_visible_object.body","codelist_visible_object.body");
    assertThat(db.sql("""
        select table_name from information_schema.view_table_usage
        where view_schema='ouf_udp' and view_name='lot_reference_posting' and table_schema='ouf_udp'
        """).query(String.class).list()).containsExactlyInAnyOrder("lot_reference_publication",
            "lot_reference_staged","lot_open_link","lot_visible_object","codelist_visible_object");
    String input="""
        {"properties":{"keep":1,"closed":2},"datatypes":{"keep":"number","closed":"number"},
         "decimalLexemes":{"closed":"2.00"},"conceptStatus":{"closed":"pending"},
         "referenceOriginals":{"keep":" 001 ","closed":"002","orphan":"003"}}
        """;
    for(String allowed:List.of("[\"keep\"]","{\"keep\":\"number\"}")){
      var row=db.sql("""
          select ouf_udp.model_body(b,null)::text unrestricted,ouf_udp.model_body(b,a)::text shown,
                 ouf_udp.retained_body(b,a)::text kept
          from (select cast(:input as jsonb) b,cast(:allowed as jsonb) a) x
          """).param("input",input).param("allowed",allowed).query().singleRow();
      assertThat((String)row.get("unrestricted")).doesNotContain("referenceOriginals");
      assertThat((String)row.get("shown")).contains("keep").doesNotContain("referenceOriginals","closed","orphan");
      assertThat((String)row.get("kept")).contains("referenceOriginals"," 001 ").doesNotContain("closed","orphan","002","003");
    }
  }

  @Test void csvRowsAndTheirTextStayIdenticalBeforeAndAfterAClosure() throws Exception {
    var csv=published();
    assertThat(db.sql("select count(*) from ouf_udp.lot_model where bundle_ref=:r")
        .param("r",csv.ref).query(Integer.class).single()).isZero();
    compareCsvViews();
    applied(closing(csv,state(csv)));
    compareCsvViews();
  }

  private void compareCsvViews() throws Exception {
    // Run the previous SELECTs against the very same rows, including shared metadata and revisions.
    for(var entry:Map.of("lot_visible_object","V85__lot_hidden","codelist_object_history","V77__publication_visibility").entrySet()){
      String name=entry.getKey();
      String sql=java.nio.file.Files.readString(java.nio.file.Path.of("src/main/resources/db/lot/"+entry.getValue()+".sql"));
      String marker="view ouf_udp."+name+" with (security_barrier=true) as";
      int start=sql.indexOf(marker);
      assertThat(start).isNotNegative();
      String previous=sql.substring(start+marker.length(),sql.indexOf(';',start));
      var expected=db.sql("select row_to_json(x)::text from ("+previous+") x").query(String.class).list();
      assertThat(expected).isNotEmpty();
      assertThat(db.sql("select row_to_json(x)::text from ouf_udp."+name+" x").query(String.class).list())
          .as(name).containsExactlyInAnyOrderElementsOf(expected);
    }
    assertThat(db.sql("select * from ouf_udp.lot_model_object").query().listOfRows())
        .containsExactlyInAnyOrderElementsOf(db.sql("select visible_hash,urban_object_id from ouf_udp.lot_object").query().listOfRows());
  }
}
