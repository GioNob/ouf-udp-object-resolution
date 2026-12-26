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
