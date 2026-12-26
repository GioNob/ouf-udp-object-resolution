package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.TENANT;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.SOURCE;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.jena.rdf.model.Model;
import org.apache.jena.riot.Lang;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.*;
import org.springframework.transaction.support.TransactionTemplate;

class OpenDataPostgresTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository catalog;
  final VisibilityPostgresTest base=new VisibilityPostgresTest();
  final Map<String,byte[]> files=new ConcurrentHashMap<>();
  final AtomicBoolean unavailable=new AtomicBoolean();
  final AtomicReference<Runnable> duringPut=new AtomicReference<>();
  final AtomicReference<Runnable> duringGet=new AtomicReference<>();
  final LakeObjectStoragePort lake=mock(LakeObjectStoragePort.class);
  @SuppressWarnings("unchecked")
  final ObjectProvider<LakeObjectStoragePort> store=mock(ObjectProvider.class);
  OpenDataRows rows;
  OpenDataState state;
  OpenDataWorker worker;
  OpenDataPublic api;
  CsvLotFixture csv;
  String file;

  @BeforeEach void setup() throws Exception {
    beans.autowireBean(base);
    base.setup();
    csv=base.published();
    var config=OpenDataFixture.config(Map.of("tenant",TENANT,"min-interval","0s","max-downloads","1"));
    state=new OpenDataState(base.lots(),config);
    base.runtime.control.openData=state;
    rows=new OpenDataRows(tx,state,base.runtime.contract,catalog,base.runtime.nativeIntake);
    when(store.getObject()).thenReturn(lake);
    doAnswer(call->{
      var bytes=call.<InputStream>getArgument(1).readAllBytes();
      assertThat(RuntimeLakeApi.hash(bytes)).isEqualTo(call.<String>getArgument(4));
      files.putIfAbsent(call.getArgument(0),bytes);
      var close=duringPut.getAndSet(null);
      if(close!=null)close.run();
      if(unavailable.get())throw PublicationAccessFailure.network();
      return null;
    }).when(lake).putOriginal(anyString(),any(),anyLong(),anyString(),anyString());
    when(lake.open(anyString(),nullable(LakeObjectStoragePort.Range.class))).thenAnswer(call->{
      byte[] bytes=files.get(call.<String>getArgument(0));
      var range=call.<LakeObjectStoragePort.Range>getArgument(1);
      var hook=duringGet.getAndSet(null);
      if(hook!=null)hook.run();
      return range==null?new ByteArrayInputStream(bytes):
          new ByteArrayInputStream(bytes,(int)range.first(),(int)(range.last()-range.first()+1));
    });
    doAnswer(call->{
      if(unavailable.get())throw PublicationAccessFailure.network();
      files.remove(call.<String>getArgument(0));
      return null;
    }).when(lake).delete(anyString());
    worker=restart();
    api=new OpenDataPublic(rows,store);
    file=config.fileStem()+".csv";
  }

  private OpenDataWorker restart(){return new OpenDataWorker(rows,tx,store);}
  private ObjectNode rule(){
    var rule=OpenDataFixture.draft();
    var columns=rule.withArray("columns");
    for(var leaf:csv.mapping.get("include")){
      var target=leaf.get("target");
      columns.addObject().put("node",str(target,"node")).put("iri",str(target,"propertyIri"))
          .put("header","record".equals(str(target,"node"))?"first":"second");
    }
    return rule;
  }
  private ObjectNode identity(){
    return JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT)
        .put("sourceId",SOURCE).put("bundleRef",csv.ref);
  }
  private JsonNode lookup(ObjectNode body){
    var query=identity().put("eventId",str(body,"eventId")).put("bodyHash",hash(body));
    var req=new MockHttpServletRequest();
    req.setContent(query.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    req.addHeader("Idempotency-Key",str(body,"eventId"));
    return (JsonNode)base.runtime.control.lookup("onboarding","open-data",req).getBody();
  }
  private JsonNode current(){return lookup(identity()).get("state");}
  private ObjectNode event(String action){
    var now=current();
    long number=now.get("number").asLong();
    var body=identity().put("action",action).put("baseNumber",number).put("baseHash",str(now,"stateHash"))
        .put("number",number+1).put("decisionRef",UUID.randomUUID().toString()).put("effectiveAt",Instant.now().toString())
        .putNull("rule").putNull("draftHash");
    if(action.equals("PREPARE"))body.set("rule",rule());
    if(action.equals("APPROVE"))body.set("draftHash",now.at("/draft/draftHash"));
    return body;
  }
  private JsonNode send(ObjectNode body){
    var reply=base.runtime.deliver("onboarding","open-data",body);
    assertThat(reply.getStatusCode().value()).isEqualTo(200);
    return (JsonNode)reply.getBody();
  }
  private void run(){
    var job=worker.claim();
    assertThat(job).isNotNull();
    worker.execute(job);
  }
  private void draft(){
    assertThat(send(event("PREPARE")).at("/state/draft/status").asText()).isEqualTo("COMPUTING");
    run();
    assertThat(current().at("/draft/status").asText()).as(current().toString()).isEqualTo("READY");
  }
  private void approve(){
    draft();
    assertThat(send(event("APPROVE")).at("/state/status").asText()).isEqualTo("ACTIVE");
  }
  private MockHttpServletResponse get(String name,String path,String... headers) throws IOException {
    var req=new MockHttpServletRequest("GET","/");
    for(int i=0;i<headers.length;i+=2)req.addHeader(headers[i],headers[i+1]);
    var reply=new MockHttpServletResponse();
    api.get(name,path,req,reply);
    return reply;
  }
  private MockHttpServletResponse readFile() throws IOException {return get("items",file);}
  private void closeColumn(){base.applied(base.closing(csv,base.state(csv)));}
  private void cleanup(){
    worker=restart();
    while(worker.clean()){}
  }

  @Test void simultaneousDeliveryApprovalReplayStaleStopAndWithdrawal() throws Exception {
    var request=event("PREPARE");
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      var one=pool.submit(()->send(request));
      var two=pool.submit(()->send(request));
      var a=one.get(30,TimeUnit.SECONDS);
      var b=two.get(30,TimeUnit.SECONDS);
      assertThat(a.get("duplicate")).isNotEqualTo(b.get("duplicate"));
      assertThat(a.get("receiptRef")).isEqualTo(b.get("receiptRef")).isEqualTo(lookup(request).get("receiptRef"));
    }
    assertThat(readFile().getStatus()).isEqualTo(404);
    run();
    assertThat(readFile().getStatus()).isEqualTo(404);
    var approval=event("APPROVE");
    assertThat(send(event("APPROVE").put("draftHash",hash("different"))).get("applied").asBoolean()).isFalse();
    var staleStop=event("STOP");
    var other=event("APPROVE");
    assertThat(send(approval).get("applied").asBoolean()).isTrue();
    assertThat(send(other).get("applied").asBoolean()).isFalse();
    assertThat(readFile().getStatus()).isEqualTo(200);
    assertThat(send(staleStop).at("/state/status").asText()).isEqualTo("STOPPED");
    assertThat(send(approval).at("/state/status").asText()).isEqualTo("STOPPED");
    assertThat(readFile().getStatus()).isEqualTo(410);
    assertThat(get("items",null).getContentAsString()).doesNotContain(file);
    cleanup();
    assertThat(files).isEmpty();
    approve();
    base.withdraw(csv);
    assertThat(readFile().getStatus()).isEqualTo(410);
    var after=send(event("STOP"));
    assertThat(after.at("/state/withdrawn").asBoolean()).isTrue();
    assertThat(after.get("applied").asBoolean()).isFalse();
    cleanup();
    assertThat(files).isEmpty();
  }

  @Test void downloadCanFinishButClosureWinsAndAnOpeningNeverReintroducesAColumn() throws Exception {
    approve();
    var before=readFile();
    assertThat(before.getContentAsString()).contains("first,second","Luce");
    var tag=before.getHeader("ETag");
    assertThat(get("items",file,"If-None-Match",tag).getStatus()).isEqualTo(304);
    var part=get("items",file,"Range","bytes=0-4","If-Range",tag);
    assertThat(part.getStatus()).isEqualTo(206);
    assertThat(part.getContentAsByteArray()).hasSize(5);
    duringGet.set(()->{
      try{assertThat(readFile().getStatus()).isEqualTo(503);}
      catch(IOException e){throw new AssertionError(e);}
      closeColumn();
    });
    assertThat(readFile().getContentAsByteArray()).isEqualTo(before.getContentAsByteArray());
    assertThat(get("items",file,"If-None-Match",tag).getStatus()).isEqualTo(503);
    run();
    var fresh=get("items",file,"Range","bytes=5-","If-Range",tag);
    assertThat(fresh.getStatus()).isEqualTo(200);
    assertThat(fresh.getContentAsString()).startsWith("id,first").doesNotContain("second","Luce");
    var edition=current().get("published");
    base.applied(base.opening(csv,base.state(csv),true));
    run();
    assertThat(current().get("published")).isEqualTo(edition);
    assertThat(readFile().getContentAsString()).doesNotContain("Luce");
    cleanup();
    assertThat(files).hasSize(3);
    verify(lake,never()).read(anyString());
  }

  @Test void closeDuringUploadThenStopAfterReadyFencesLatePublication() throws Exception {
    approve();
    csv=base.next(2,(mapping,plan,data)->((ObjectNode)data.get(0)).put("titolo","Stella"));
    duringPut.set(this::closeColumn);
    run();
    assertThat(readFile().getStatus()).isEqualTo(503);
    var job=worker.claim();
    worker.prepare(job);
    assertThat(readFile().getStatus()).isEqualTo(503);
    send(event("STOP"));
    restart().execute(job);
    assertThat(readFile().getStatus()).isEqualTo(410);
    cleanup();
    assertThat(files).isEmpty();
  }

  @Test void sameKeyAfterAmbiguousPutReadyRestartAndDurableDelete() throws Exception {
    approve();
    var old=readFile().getContentAsByteArray();
    csv=base.next(2,(mapping,plan,data)->((ObjectNode)data.get(0)).put("titolo","Stella"));
    unavailable.set(true);
    run();
    assertThat(worker.claim()).isNull();
    assertThat(readFile().getContentAsByteArray()).isEqualTo(old);
    db.sql("update ouf_udp.open_data_job set attempts=127,renew_at=clock_timestamp()").update();
    worker=restart();
    run();
    assertThat(db.sql("select count(*) from ouf_udp.open_data_issue where resolved_at is null")
        .query(Integer.class).single()).isOne();
    unavailable.set(false);
    db.sql("update ouf_udp.open_data_job set renew_at=clock_timestamp()").update();
    worker.prepare(worker.claim());
    db.sql("update ouf_udp.open_data_job set renew_at=clock_timestamp()").update();
    worker=restart();
    run();
    assertThat(readFile().getStatus()).isEqualTo(200);
    send(event("STOP"));
    unavailable.set(true);
    assertThat(worker.clean()).isTrue();
    assertThat(readFile().getStatus()).isEqualTo(410);
    unavailable.set(false);
    db.sql("update ouf_udp.open_data_file set renew_at=clock_timestamp()").update();
    cleanup();
    assertThat(files).isEmpty();
    assertThat(db.sql("select count(*) from ouf_udp.open_data_issue where resolved_at is null")
        .query(Integer.class).single()).isZero();
  }

  @Test void permitRequiredEvenForCachedFilesAndCatalogue() throws Exception {
    approve();
    var tag=readFile().getHeader("ETag");
    assertThat(get("catalogo.ttl",null).getContentAsString()).contains(file);
    var req=new MockHttpServletRequest("HEAD","/");
    var response=new MockHttpServletResponse();
    api.get("items",file,req,response);
    assertThat(response.getContentAsByteArray()).isEmpty();
    assertThat(response.getHeader("ETag")).isEqualTo(tag);
    // A restore fence on the connection used for every public read.
    var fenced=new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager()));
    fenced.setIsolationLevel(org.springframework.transaction.TransactionDefinition.ISOLATION_REPEATABLE_READ);
    fenced.setReadOnly(true);
    rows.snapshot.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRED);
    fenced.executeWithoutResult(status->{
      // The refused reads join this transaction and mark it: it only carries the fence.
      status.setRollbackOnly();
      db.sql("select set_config('ouf.permits_not_before',(clock_timestamp()+interval '1 day')::text,true)")
          .query(String.class).single();
      try{
        assertThat(get("items",file,"If-None-Match",tag).getStatus()).isEqualTo(503);
        assertThat(get("catalogo.ttl",null).getStatus()).isEqualTo(503);
      }catch(IOException failure){throw new AssertionError(failure);}
    });
    assertThat(readFile().getStatus()).isEqualTo(200);
    clearInvocations(lake);
    var reader=state.lots.reader;
    state.lots.reader="";
    assertThat(readFile().getStatus()).isEqualTo(503);
    verify(lake,never()).open(anyString(),nullable(LakeObjectStoragePort.Range.class));
    state.lots.reader=reader;
    assertThat(get("absent",file).getStatus()).isEqualTo(404);
    assertThat(get("items","old").getStatus()).isEqualTo(404);
  }

  @Test void sameBytesLeaveCatalogueAndStoredObjectsUntouched() throws Exception {
    approve();
    var previous=current().get("published");
    clearInvocations(lake);
    db.sql("update ouf_udp.lot_partition set read_number=read_number+1 where visible_hash is not null").update();
    run();
    assertThat(current().get("published")).isEqualTo(previous);
    verifyNoInteractions(lake);
    assertThat(worker.claim()).isNull();
  }

  @Test void closeBetweenReadyAndPublicationCancelsTheVerifiedFiles() throws Exception {
    approve();
    csv=base.next(2,(mapping,plan,data)->((ObjectNode)data.get(0)).put("titolo","Stella"));
    var job=worker.claim();
    worker.prepare(job);
    assertThat(files).hasSize(6);
    closeColumn();
    restart().execute(job);
    assertThat(readFile().getStatus()).isEqualTo(503);
    run();
    assertThat(readFile().getContentAsString()).doesNotContain("second","Stella","Luce");
    cleanup();
    assertThat(files).hasSize(3);
  }

  @Test void dataOnlyAdvanceDoesNotCancelTheReadyEditionAndLeavesMoreWork() throws Exception {
    approve();
    csv=base.next(2,(mapping,plan,data)->((ObjectNode)data.get(0)).put("titolo","Stella"));
    var job=worker.claim();
    worker.prepare(job);
    db.sql("update ouf_udp.lot_partition set read_number=read_number+1 where visible_hash is not null").update();
    worker.publish(job);
    assertThat(readFile().getContentAsString()).contains("Stella");
    run();
    assertThat(worker.claim()).isNull();
  }

  @Test void aNewDraftCannotUseAClosedColumn() throws Exception {
    closeColumn();
    send(event("PREPARE"));
    run();
    assertThat(current().at("/draft/status").asText()).isEqualTo("REFUSED");
    assertThat(current().at("/draft/code").asText()).isEqualTo("COLUMN_NOT_OPEN");
    assertThat(files).isEmpty();
  }

  @Test void previewUsesTheDraftThenExpiryPreventsApproval() throws Exception {
    draft();
    var auth=new ServingAuthorizationContext("HUMAN","reader",TENANT,
        Set.of("urban.object.search","urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","r");
    var selector=JSON.createObjectNode().put("sourceId",SOURCE).put("canonicalType",csv.type).put("publicationRef",csv.ref)
        .put("practiceRef",csv.practice).put("part","FILE").put("contract",OpenDataState.CONTRACT)
        .put("draftHash",current().at("/draft/draftHash").asText());
    var preview=new OpenDataPreview(rows);
    var page=rows.snapshot.execute(status->preview.page(selector,JSON.nullNode(),OpenDataSelection.Part.FILE,auth));
    assertThat(page.get("items").toString()).contains("Luce");
    assertThat(page.get("items").size()).isEqualTo(9);
    var approval=event("APPROVE");
    db.sql("update ouf_udp.open_data_edition set expires_at=clock_timestamp()").update();
    restart().expire();
    assertThat(send(approval).get("applied").asBoolean()).isFalse();
    assertThat(readFile().getStatus()).isEqualTo(404);
    cleanup();
    assertThat(files).isEmpty();
  }

  @Test void doubtfulRowsAreWithheldAndTheRuleResumesOnTheNextGoodVersion() throws Exception {
    approve();
    csv=base.next(2,(mapping,plan,data)->((ObjectNode)data.get(0)).put("titolo",OpenDataFixture.TAX));
    run();
    var safe=current();
    assertThat(safe.at("/waiting/code").asText()).isEqualTo("ROWS_TO_DECIDE");
    assertThat(safe.at("/published/rows").asLong()).isEqualTo(8);
    assertThat(readFile().getContentAsString()).doesNotContain(OpenDataFixture.TAX);
    csv=base.next(3,(mapping,plan,data)->{
      for(int i=0;i<2;i++)((ObjectNode)data.get(i)).put("titolo",OpenDataFixture.TAX);
    });
    run();
    assertThat(current().path("status").asText()).isEqualTo("HELD");
    assertThat(current().at("/waiting/code").asText()).isEqualTo("TOO_MANY_HELD");
    assertThat(current().get("published")).isEqualTo(safe.get("published"));
    csv=base.next(4);
    run();
    assertThat(current().path("status").asText()).isEqualTo("ACTIVE");
    assertThat(current().get("waiting").isNull()).isTrue();
    cleanup();
    assertThat(files).hasSize(3);
  }

  @Test void newRuleReplacesEveryFormatAndDraftCannotOutliveItsGeneration() throws Exception {
    approve();
    var old=Set.copyOf(files.keySet());
    draft();
    var stale=event("APPROVE");
    csv=base.next(2);
    assertThat(send(stale).get("applied").asBoolean()).isFalse();
    var request=event("PREPARE");
    ((com.fasterxml.jackson.databind.node.ArrayNode)request.at("/rule/columns")).remove(1);
    send(request);
    run();
    assertThat(send(event("APPROVE")).get("applied").asBoolean()).isTrue();
    for(var f:OpenDataFiles.Format.values()){
      var response=get("items",state.config.fileStem()+"."+f);
      assertThat(response.getStatus()).isEqualTo(200);
      assertThat(response.getContentAsString()).doesNotContain("Luce","Ombra");
    }
    cleanup();
    assertThat(files).hasSize(3);
    assertThat(Collections.disjoint(old,files.keySet())).isTrue();
  }

  private Model graph(OpenDataFiles.Format format) throws Exception {
    return OpenDataFilesTest.graph(get("items",state.config.fileStem()+"."+format).getContentAsString(),
        format==OpenDataFiles.Format.ttl?Lang.TURTLE:Lang.JSONLD);
  }
  private JsonNode preview(OpenDataSelection.Part part){
    var auth=new ServingAuthorizationContext("HUMAN","reader",TENANT,
        Set.of("urban.object.search","urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","r");
    var selector=JSON.createObjectNode().put("sourceId",SOURCE).put("canonicalType",csv.type).put("publicationRef",csv.ref)
        .put("practiceRef",csv.practice).put("part",part.name()).put("contract",OpenDataState.CONTRACT)
        .put("draftHash",current().at("/draft/draftHash").asText());
    return rows.snapshot.execute(status->new OpenDataPreview(rows).page(selector,JSON.nullNode(),part,auth)).get("items");
  }

  /** The names are read from the linked objects, never from the row: there they would be false. */
  @Test void everyFormatGivesAValueToTheObjectItComesFrom() throws Exception {
    approve();
    var turtle=graph(OpenDataFiles.Format.ttl);
    assertThat(turtle.isIsomorphicWith(graph(OpenDataFiles.Format.jsonld))).isTrue();
    var type=turtle.createProperty(OpenDataRdf.TYPE);
    var title=turtle.createProperty(str(csv.mapping.at("/include/1/target"),"propertyIri"));
    var link=turtle.createProperty(str(csv.mapping.at("/nodes/0/path/0"),"propertyIri"));
    int seen=0;
    try(var lines=org.apache.commons.csv.CSVFormat.RFC4180.builder().setHeader().setSkipHeaderRecord(true).get()
        .parse(new StringReader(readFile().getContentAsString()))){
      for(var line:lines){
        var row=turtle.getResource(OpenDataFixture.BASE+"/items#"+line.get("id"));
        assertThat(row.hasProperty(type,turtle.getResource(str(csv.mapping.at("/projections/0"),"classIri")))).isTrue();
        assertThat(row.hasProperty(title)).isFalse();
        // The approved link goes from the object to the row.
        var object=turtle.listSubjectsWithProperty(link,row).toList();
        assertThat(object).hasSize(1);
        assertThat(object.getFirst().getURI()).startsWith(OpenDataFixture.BASE+"/items#").isNotEqualTo(row.getURI());
        assertThat(object.getFirst().getProperty(title).getString()).isEqualTo(line.get("second"));
        assertThat(object.getFirst().getProperty(type).getResource().getURI()).isEqualTo("urn:linked");
        seen++;
      }
    }
    assertThat(seen).isEqualTo(9);
    // Class and value for the row. Class, value and link for the object.
    assertThat(turtle.size()).isEqualTo(9*5);
  }

  /** The first row refers to the second, all the others to the first: what they read there goes through that row. */
  private static void references(ObjectNode mapping,ObjectNode plan,JsonNode data){
    LotCsvHeldRowsTest.further(mapping,plan,data);
    String key=str(mapping.at("/include/0"),"field"),ref=str(mapping.at("/include/1"),"field");
    for(int i=0;i<data.size();i++)((ObjectNode)data.get(i)).put(key,"M0"+(i+1)).put(ref,i==0?"M02":"M01");
  }

  @Test void aLinkToARowThatStaysOutIsNowhere() throws Exception {
    csv=base.next(2,OpenDataPostgresTest::references);
    draft();
    var all=preview(OpenDataSelection.Part.FILE);
    assertThat(all).hasSize(9);
    JsonNode first=null;
    for(var item:all){
      if("M01".equals(item.at("/values/0").asText()))first=item;
      assertThat(item.at("/values/1").asText()).isEqualTo("M01".equals(item.at("/values/0").asText())?"M02":"M01");
    }
    assertThat(send(event("APPROVE")).at("/state/status").asText()).isEqualTo("ACTIVE");
    String id=str(first,"id"),iri=OpenDataFixture.BASE+"/items#"+id;
    var before=graph(OpenDataFiles.Format.ttl);
    assertThat(before.isIsomorphicWith(graph(OpenDataFiles.Format.jsonld))).isTrue();
    var link=before.createProperty(str(csv.mapping.at("/nodes/0/path/0"),"propertyIri"));
    assertThat(before.listSubjectsWithProperty(link,before.getResource(iri)).toList()).isNotEmpty();
    // A person leaves that row out.
    var request=event("PREPARE");
    ((ObjectNode)request.get("rule")).withArray("rows").addObject().put("id",id).put("valueHash",str(first,"valueHash")).put("publish",false);
    send(request);
    run();
    assertThat(preview(OpenDataSelection.Part.OUT)).hasSize(1);
    var others=preview(OpenDataSelection.Part.FILE);
    assertThat(others).hasSize(8);
    for(var item:others)assertThat(item.at("/values/1").asText()).isEmpty();
    assertThat(others.toString()).doesNotContain(id,"M01");
    assertThat(send(event("APPROVE")).get("applied").asBoolean()).isTrue();
    nowhere(8,id,"M01");
    assertThat(graph(OpenDataFiles.Format.ttl).size()).isEqualTo(2*8);
  }

  @Test void aLinkToAQuarantinedRowIsNowhere() throws Exception {
    csv=base.next(2,OpenDataPostgresTest::references,Map.of(0,"!COLUMN_COUNT"));
    approve();
    nowhere(8,"M01");
    assertThat(graph(OpenDataFiles.Format.ttl).size()).isEqualTo(2*8);
  }

  /** The last row says the same key as the others, with a space that tells its own object apart. */
  private static final String SAID="  M01";
  private static void several(ObjectNode mapping,ObjectNode plan,JsonNode data){
    references(mapping,plan,data);
    ((ObjectNode)data.get(8)).put(str(mapping.at("/include/1"),"field"),SAID);
  }
  /** The same without other rows: one object with a key for all, and below it one for each row. */
  private static void shared(ObjectNode mapping,ObjectNode plan,JsonNode data){
    several(mapping,plan,data);
    ((ObjectNode)data.get(0)).put(str(mapping.at("/include/1"),"field"),"M01");
    for(var hop:List.of(mapping.at("/nodes/0/path/0"),plan.at("/nodes/0/path/0")))
      ((ObjectNode)hop).put("classIri","urn:linked").remove("recordGroup");
    ((ObjectNode)mapping.at("/projections/1")).put("classIri","urn:linked");
  }

  /** Rows meet at one object and each attaches its own to it. The last row stays out: what it alone says stays out too. */
  @ParameterizedTest @CsvSource({"false,OUT","false,HELD","true,OUT","true,HELD"})
  void whatOnlyAnExcludedRowSaysIsNowhere(boolean direct,OpenDataSelection.Part part) throws Exception {
    csv=base.next(2,(mapping,plan,data)->{
      if(direct)shared(mapping,plan,data);
      else several(mapping,plan,data);
      if(part==OpenDataSelection.Part.HELD)((ObjectNode)data.get(8)).put(str(mapping.at("/include/0"),"field"),"M09 persona@ente.example");
    });
    String below=db.sql("""
        select o.urban_object_id::text from ouf_udp.lot_object o join ouf_udp.lot_partition s using(visible_hash)
        where o.body->>'typeCode'='BELOW' and o.body->>'properties' like '%"  M01"%'
        """).query(String.class).single();
    if(part==OpenDataSelection.Part.OUT){
      approve();
      for(var format:OpenDataFiles.Format.values())
        assertThat(get("items",state.config.fileStem()+"."+format).getContentAsString()).contains(SAID);
      assertThat(graph(OpenDataFiles.Format.ttl).toString()).contains(below);
      draft();
      JsonNode last=null;
      for(var item:preview(OpenDataSelection.Part.FILE)){
        // Every row shows its own cell, not those of the rows it meets.
        boolean own=item.at("/values/0").asText().equals("M09");
        assertThat(item.at("/values/1").asText()).isEqualTo(own?SAID:!direct && item.at("/values/0").asText().equals("M01")?"M02":"M01");
        if(own)last=item;
      }
      var request=event("PREPARE");
      ((ObjectNode)request.get("rule")).withArray("rows").addObject().put("id",str(last,"id"))
          .put("valueHash",str(last,"valueHash")).put("publish",false);
      send(request);
      run();
    }else draft();
    assertThat(preview(part)).hasSize(1);
    var others=preview(OpenDataSelection.Part.FILE);
    assertThat(others).hasSize(8);
    assertThat(others.toString()).doesNotContain(SAID,below);
    var draft=current().get("draft");
    assertThat(draft.get("rows").asInt()).isEqualTo(8);
    assertThat(draft.get("unread")).isEmpty();
    // The one that says M02, when there is one, is still alone.
    assertThat(draft.at("/unique/1/rows").asInt()).isEqualTo(direct?0:1);
    assertThat(send(event("APPROVE")).get("applied").asBoolean()).isTrue();
    nowhere(8,SAID,below,"persona@");
    var graph=graph(OpenDataFiles.Format.ttl);
    // Each of the others keeps its own object, reached through the common one.
    assertThat(graph.listSubjectsWithProperty(graph.createProperty(str(csv.mapping.at("/include/1/target"),"propertyIri"))).toList()).hasSize(8);
  }

  private static final String NAME="urn:fixture:prisma:collaudo";
  /** Every row gives the code of the same object. Only the first one says its name. */
  private static void named(ObjectNode mapping,ObjectNode plan,JsonNode data){
    String ref=str(mapping.at("/include/1"),"field"),name="collaudo";
    var third=(ObjectNode)mapping.at("/include/1").deepCopy();
    third.put("field",name);
    ((ObjectNode)third.get("target")).put("propertyIri",NAME);
    mapping.withArray("include").add(third);
    plan.withArray("leaves").set(2,third.deepCopy());
    for(var target:List.of(mapping.at("/include/1/target"),plan.at("/leaves/1/target")))((ObjectNode)target).put("node","record");
    for(var hop:List.of(mapping.at("/nodes/0/path/0"),plan.at("/nodes/0/path/0")))((ObjectNode)hop).putArray("key").add(ref);
    ((ObjectNode)mapping.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    for(int i=0;i<data.size();i++)((ObjectNode)data.get(i)).put(str(mapping.at("/include/0"),"field"),"M0"+(i+1)).put(ref,"C1")
        .put(name,i==0?"Costa nord":null);
  }

  @Test void aNameThatOnlyAnExcludedRowGivesIsNowhere() throws Exception {
    csv=base.next(2,OpenDataPostgresTest::named);
    // A column that was not there before is closed until a person opens it.
    base.applied(base.opening(csv,base.state(csv),NAME,true));
    int column=0;
    for(var leaf:csv.mapping.get("include"))if("record".equals(str(leaf.get("target"),"node")))column++;
    assertThat(column).isEqualTo(2);
    var request=event("PREPARE");
    ((ObjectNode)request.at("/rule/columns/1")).put("header","code");
    send(request);
    run();
    JsonNode first=null;
    for(var item:preview(OpenDataSelection.Part.FILE)){
      assertThat(item.at("/values/2").asText()).isEqualTo("Costa nord");
      if("M01".equals(item.at("/values/0").asText()))first=item;
    }
    request=event("PREPARE");
    ((ObjectNode)request.at("/rule/columns/1")).put("header","code");
    ((ObjectNode)request.get("rule")).withArray("rows").addObject().put("id",str(first,"id")).put("valueHash",str(first,"valueHash")).put("publish",false);
    send(request);
    run();
    assertThat(preview(OpenDataSelection.Part.FILE)).hasSize(8);
    assertThat(preview(OpenDataSelection.Part.FILE).toString()).contains("C1").doesNotContain("Costa nord");
    assertThat(send(event("APPROVE")).get("applied").asBoolean()).isTrue();
    nowhere(8,"Costa nord","M01");
  }

  private OpenDataWorker tapped(java.util.function.Consumer<String> before){
    var lots=LotHeadPostgresTest.serving(BulkLot.tapped(db,before));
    lots.linksChoice=true;
    lots.csvMaxRows=1_000_000;
    return new OpenDataWorker(new OpenDataRows(tx,new OpenDataState(lots,state.config),base.runtime.contract,catalog,
        base.runtime.nativeIntake),tx,store);
  }
  /** The next automatic edition of the same rows has everything to write again. */
  private void changed(){
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("update ouf_udp.open_data_edition set report=jsonb_set(report,'{contentHash}','\"before\"') where state='PUBLISHED'").update();
      db.sql("update ouf_udp.lot_partition set read_number=read_number+1 where visible_hash is not null").update();
    });
  }
  private void stopped() throws Exception {stopped(410);}
  private void stopped(int answer) throws Exception {
    assertThat(current().get("status").asText()).isEqualTo("STOPPED");
    assertThat(readFile().getStatus()).isEqualTo(answer);
    assertThat(get("catalogo.ttl",null).getContentAsString()).doesNotContain(file);
    assertThat(db.sql("select count(*) from ouf_udp.open_data_edition where state in ('PUBLISHED','READY','COMPUTING')")
        .query(Integer.class).single()).isZero();
    assertThat(restart().claim()).isNull();
    db.sql("update ouf_udp.open_data_file set renew_at=clock_timestamp()").update();
    cleanup();
    assertThat(files).isEmpty();
  }

  /** From another connection, before every statement of the worker in turn. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void theStopWinsAtEveryMoment(boolean draft) throws Exception {
    int stops=0;
    for(int at=1;;at++){
      if(draft)send(event("PREPARE"));
      else{
        approve();
        changed();
      }
      var stop=event("STOP");
      var count=new java.util.concurrent.atomic.AtomicInteger();
      var sent=new AtomicReference<Thread>();
      int moment=at;
      var other=tapped(sql->{
        if(count.incrementAndGet()!=moment)return;
        var thread=Thread.ofVirtual().start(()->send(stop));
        sent.set(thread);
        // Inside a transaction that holds the partition it waits for the end of that one.
        try{thread.join(150);}catch(InterruptedException e){throw new AssertionError(e);}
      });
      var job=other.claim();
      if(job!=null)other.execute(job);
      if(sent.get()==null){
        assertThat(job).isNotNull();
        break;
      }
      sent.get().join();
      stops++;
      // A draft that nobody has approved has never been there.
      stopped(draft?404:410);
    }
    System.out.printf("Open data stop draft=%s moments=%d%n",draft,stops);
    assertThat(stops).isGreaterThan(20);
  }

  @Test void theStopWinsOverAnApprovalOfTheSameMoment() throws Exception {
    boolean shown=false;
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      for(int i=0;i<10;i++){
        draft();
        var approval=event("APPROVE");
        var stop=event("STOP");
        var one=pool.submit(()->send(approval));
        var two=pool.submit(()->send(stop));
        shown|=one.get(30,TimeUnit.SECONDS).get("applied").asBoolean();
        assertThat(two.get(30,TimeUnit.SECONDS).get("applied").asBoolean()).isTrue();
        stopped(shown?410:404);
      }
    }
  }

  /** The database goes back to before the order, the files do not. The owner sends the same order again. */
  @Test void theSameStopClosesARestoredDatabase() throws Exception {
    approve();
    var tables=List.of("open_data","open_data_revision","open_data_receipt","open_data_edition","open_data_job","open_data_file");
    for(var t:tables)db.sql("create table ouf_udp.saved_"+t+" as table ouf_udp."+t).update();
    try{
      var stop=event("STOP");
      send(stop);
      assertThat(readFile().getStatus()).isEqualTo(410);
      tx.executeWithoutResult(status->{
        db.sql("set local session_replication_role=replica").update();
        for(var t:tables){
          db.sql("delete from ouf_udp."+t).update();
          db.sql("insert into ouf_udp."+t+" table ouf_udp.saved_"+t).update();
        }
      });
      assertThat(readFile().getStatus()).isEqualTo(200);
      assertThat(send(stop).get("applied").asBoolean()).isTrue();
      stopped();
    }finally{for(var t:tables)db.sql("drop table ouf_udp.saved_"+t).update();}
  }

  /** What the person approves, what is stored and what anyone downloads are the same bytes. */
  @Test void theApprovedBytesAreThePublicOnes() throws Exception {
    draft();
    var before=new TreeMap<String,byte[]>(files);
    var said=current().at("/draft/files");
    clearInvocations(lake);
    assertThat(send(event("APPROVE")).at("/state/status").asText()).isEqualTo("ACTIVE");
    verify(lake,never()).putOriginal(anyString(),any(),anyLong(),anyString(),anyString());
    var digests=new TreeSet<String>();
    for(var bytes:before.values())digests.add(RuntimeLakeApi.hash(bytes));
    var read=new TreeSet<String>();
    for(var format:OpenDataFiles.Format.values()){
      var bytes=get("items",state.config.fileStem()+"."+format).getContentAsByteArray();
      read.add(RuntimeLakeApi.hash(bytes));
      boolean found=false;
      for(var info:said)found|=info.get("format").asText().equals(format.name()) && info.get("bytes").asLong()==bytes.length;
      assertThat(found).as(format.name()).isTrue();
    }
    assertThat(read).isEqualTo(digests);
  }

  /** Where a table was, only its name, its description and the day remain: no column, no number, no address of a file. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aRemovedTableSaysOnlyThatItWasThere(boolean withdrawn) throws Exception {
    approve();
    if(withdrawn)base.withdraw(csv);
    else send(event("STOP"));
    var page=get("items",null);
    assertThat(page.getStatus()).isEqualTo(410);
    assertThat(page.getContentAsString()).isEqualTo("<!doctype html><html lang=\"it\"><head><meta charset=\"utf-8\"><title>Titolo</title></head>"
        +"<body><h1>Titolo</h1><section><p>Descrizione</p><p>Ritirata il "+LocalDate.now(ZoneOffset.UTC)+"</p></section></body></html>");
    assertThat(page.getHeader("Cache-Control")).isEqualTo("no-store");
    assertThat(page.getHeader("ETag")).isNull();
    for(String path:Arrays.asList(null,"catalogo.ttl","catalogo.jsonld","catalogo.rdf"))
      assertThat(get(path,null).getContentAsString()).contains("Descrizione").doesNotContain("first","second","righe","byteSize","Luce",state.config.fileStem()+".csv");
  }

  private void nowhere(int count,String... secrets) throws Exception {
    assertThat(current().at("/published/rows").asInt()).isEqualTo(count);
    for(var format:OpenDataFiles.Format.values())
      assertThat(get("items",state.config.fileStem()+"."+format).getContentAsString()).doesNotContain(secrets);
    assertThat(graph(OpenDataFiles.Format.ttl).isIsomorphicWith(graph(OpenDataFiles.Format.jsonld))).isTrue();
    for(String page:Arrays.asList("items",null))
      assertThat(get(page,null).getContentAsString()).contains("second").doesNotContain("non riconosciut").doesNotContain(secrets);
  }

  @Test void privateDraftAnonymousPreviewAndDisabledRoutes() throws Exception {
    draft();
    var preview=new OpenDataPreview(rows);
    preview.published=true;
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(api,preview).build();
    var get=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get("/api/public/v1/open-data/items/"+file);
    assertThat(mvc.perform(get).andReturn().getResponse().getStatus()).isEqualTo(404);
    var selector=JSON.createObjectNode().put("sourceId",SOURCE).put("canonicalType",csv.type).put("publicationRef",csv.ref)
        .put("practiceRef",csv.practice).put("part","FILE").put("contract",OpenDataState.CONTRACT)
        .put("draftHash",current().at("/draft/draftHash").asText()).putNull("cursor");
    var post=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(OpenDataPreview.PATH)
        .contentType("application/json").content(selector.toString());
    assertThat(mvc.perform(post).andReturn().getResponse().getStatus()).isIn(401,403,503);
    var off=new OpenDataState(base.lots(),OpenDataFixture.config(Map.of("enabled","false","tenant",TENANT)));
    var disabled=new OpenDataRows(tx,off,base.runtime.contract,catalog,base.runtime.nativeIntake);
    api=new OpenDataPublic(disabled,store);
    assertThat(get(null,null).getStatus()).isEqualTo(404);
    assertThat(new OpenDataPreview(disabled).preview(new MockHttpServletRequest()).getStatusCode().value()).isEqualTo(404);
    base.runtime.control.openData=off;
    assertThatThrownBy(()->send(identity())).isInstanceOf(org.springframework.web.server.ResponseStatusException.class)
        .hasMessageContaining("404");
  }

  @Test void anonymousReaderCannotStartAnotherOldDownloadAfterTheReceipt() throws Exception {
    approve();
    var phase=new AtomicInteger();
    var started=new CountDownLatch(1);
    var closed=new CountDownLatch(1);
    var stopped=new CountDownLatch(1);
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      var reader=pool.submit(()->{
        while(phase.get()<3 && !Thread.currentThread().isInterrupted()){
          int before=phase.get();
          var reply=readFile();
          if(before==0)started.countDown();
          if(before==1){
            assertThat(reply.getContentAsString()).doesNotContain("second","Luce","Ombra");
            closed.countDown();
          }
          if(before==2){
            assertThat(reply.getStatus()).isEqualTo(410);
            stopped.countDown();
          }
        }
        return true;
      });
      try{
        assertThat(started.await(10,TimeUnit.SECONDS)).isTrue();
        closeColumn();
        phase.set(1);
        assertThat(closed.await(10,TimeUnit.SECONDS)).isTrue();
        run();
        send(event("STOP"));
        phase.set(2);
        assertThat(stopped.await(10,TimeUnit.SECONDS)).isTrue();
      }finally{
        phase.set(3);
        reader.get(10,TimeUnit.SECONDS);
      }
    }
  }
}
