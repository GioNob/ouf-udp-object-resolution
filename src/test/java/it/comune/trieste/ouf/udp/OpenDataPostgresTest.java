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
    // Issue history has no FK to the partitions truncated by the shared fixture.
    db.sql("truncate ouf_udp.open_data_issue").update();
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
      if(!"OPEN".equals(str(leaf,"dataAccessLabel")))continue;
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

  private ObjectNode measuredDraft() throws Exception {
    csv=base.next(2,(mapping,plan,data)->{
      for(var leaf:List.of(mapping.at("/include/1"),plan.at("/leaves/1")))
        ((ObjectNode)leaf).put("reader","DECIMAL_DOT_V1");
      for(var row:data)((ObjectNode)row).put(str(mapping.at("/include/1"),"field"),"12.5");
    });
    var prepare=event("PREPARE");
    OpenDataTermTest.term((ObjectNode)prepare.get("rule"),1)
        .put("publicationSetId",str(csv.mapping.at("/model/catalog"),"publicationSetId"))
        .put("datatype",CanonicalValueType.XSD+"decimal").putObject("unit").put("label","metri");
    return prepare;
  }

  @Test void measuredEditionCannotBeReusedAfterAChangeOfReader() throws Exception {
    var prepare=measuredDraft();
    send(prepare);
    run();
    assertThat(current().at("/draft/status").asText()).isEqualTo("READY");
    assertThat(preview(OpenDataSelection.Part.FILE).get(0).at("/values/1").asText()).isEqualTo("12.5");
    confirmed();
    assertThat(get("items",null).getContentAsString()).contains("metri","Numero decimale");
    assertThat(get("catalogo.ttl",null).getContentAsString()).contains("metri");
    var response=readFile();
    assertThat(response.getContentAsString()).contains(",12.5").doesNotContain("metri");
    assertThat(response.getHeader("Cache-Control")).isEqualTo("no-store");
    csv=base.next(3);
    assertThat(current().at("/waiting/code").asText()).isEqualTo("COLUMNS_CHANGED");
    assertThat(get("items",null).getStatus()).isEqualTo(410);
    assertThat(get("catalogo.ttl",null).getContentAsString()).doesNotContain("metri","downloadURL");
    clearInvocations(lake);
    for(var f:OpenDataFiles.Format.values())
      assertThat(get("items",state.config.fileStem()+"."+f,"If-None-Match","*","Range","bytes=0-8").getStatus()).isEqualTo(410);
    verifyNoInteractions(lake);
    assertThat(restart().claim()).isNull();
  }

  @Test void anotherPublicationIsRefusedBeforeStorage() throws Exception {
    var prepare=measuredDraft();
    prepare.withObject("/rule/columns/1/term").put("publicationSetId",UUID.randomUUID().toString());
    send(prepare);
    run();
    assertThat(current().at("/draft/code").asText()).isEqualTo("INVALID_OPEN_DATA_RULE");
    assertThat(files).isEmpty();
  }

  @Test void onlyOneReplicaCanClaimAndAnExpiredOwnerCannotPublish() throws Exception {
    approve();
    changed();
    var before=current().get("published");
    var start=new CyclicBarrier(2);
    OpenDataWorker.Job old;
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      Callable<OpenDataWorker.Job> contender=()->{
        var replica=restart();
        start.await(10,TimeUnit.SECONDS);
        return replica.claim();
      };
      var first=pool.submit(contender);
      var second=pool.submit(contender);
      var winners=java.util.stream.Stream.of(first.get(15,TimeUnit.SECONDS),second.get(15,TimeUnit.SECONDS))
          .filter(Objects::nonNull).toList();
      assertThat(winners).hasSize(1);
      old=winners.getFirst();
    }
    worker.prepare(old);
    db.sql("update ouf_udp.open_data_job set renew_at=clock_timestamp()").update();
    var replica=restart();
    var fresh=replica.claim();
    assertThat(fresh.id()).isEqualTo(old.id());
    assertThat(fresh.fence()).isGreaterThan(old.fence());
    clearInvocations(lake);
    worker.execute(old);
    verifyNoInteractions(lake);
    assertThat(current().get("published")).isEqualTo(before);
    replica.execute(fresh);
    assertThat(current().get("published")).isNotEqualTo(before);
    assertThat(restart().claim()).isNull();
  }

  @Test void newWorkOvertakesThreeThousandDueRetries(){
    db.sql("insert into ouf_udp.lot_partition(id) select 'retry-'||i from generate_series(1,3000) i").update();
    db.sql("""
        insert into ouf_udp.open_data(partition_id,tenant_id,status)
        select id,:t,'ACTIVE' from ouf_udp.lot_partition where id like 'retry-%'
        """).param("t",TENANT).update();
    db.sql("""
        insert into ouf_udp.open_data_name(tenant_id,name,partition_id)
        select tenant_id,partition_id,partition_id from ouf_udp.open_data where partition_id like 'retry-%'
        """).update();
    db.sql("""
        with editions as (
          insert into ouf_udp.open_data_edition(id,partition_id,number,name,rule,draft,state)
          select gen_random_uuid(),partition_id,1,name,'{}',false,'COMPUTING'
          from ouf_udp.open_data_name where partition_id like 'retry-%' returning id,partition_id)
        insert into ouf_udp.open_data_job(edition_id,partition_id,attempts,renew_at)
        select id,partition_id,128,statement_timestamp()-interval '1 hour' from editions
        """).update();
    draft();
    assertThat(worker.claim().attempts()).isEqualTo(128);
  }

  @Test void aRevokedPermitStopsEvenWhileAsleep() throws Exception {
    approve();
    changed();
    unavailable.set(true);
    run();
    db.sql("update ouf_udp.open_data_job set renew_at=clock_timestamp()+interval '2 days'").update();
    db.sql("update ouf_udp.lot_profile set revoked=true where tenant_id=:t and source_id=:s")
        .param("t",TENANT).param("s",SOURCE).update();
    restart().expire();
    assertThat(current().at("/waiting/code").asText()).isEqualTo("PERMISSION_REVOKED");
    assertThat(restart().claim()).isNull();
    assertThat(current().get("published").isNull()).isTrue();
  }

  private void assertEditionIssue(String edition,boolean resolved){
    var issue=db.sql("select scope,reason,resolved_at is not null as resolved from ouf_udp.open_data_issue")
        .query().singleRow();
    assertThat(issue).containsEntry("scope",edition).containsEntry("reason","PUBLICATION_UNAVAILABLE")
        .containsEntry("resolved",resolved);
  }

  @Test void twoDaysOfLostStorageCannotExpireAnUnfinishedDraft() throws Exception {
    send(event("PREPARE"));
    unavailable.set(true);
    run();
    var edition=db.sql("select edition_id::text from ouf_udp.open_data_job").query(String.class).single();
    db.sql("update ouf_udp.open_data_edition set expires_at=clock_timestamp()-interval '40 hours' where draft").update();
    db.sql("""
        update ouf_udp.open_data_job set retry_since=clock_timestamp()-interval '48 hours',renew_at=clock_timestamp()
        """).update();
    worker=restart();
    worker.expire();
    assertEditionIssue(edition,false);
    assertThat(current().at("/draft/status").asText()).isEqualTo("COMPUTING");
    run();
    assertThat(db.sql("""
        update ouf_udp.open_data_job set renew_at=clock_timestamp() where edition_id::text=:id
          and renew_at between clock_timestamp()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
        """).param("id",edition).update()).isOne();
    unavailable.set(false);
    worker=restart();
    run();
    assertEditionIssue(edition,true);
    assertThat(current().at("/draft/status").asText()).isEqualTo("READY");
    assertThat(readFile().getStatus()).isEqualTo(404);
    assertThat(send(event("APPROVE")).at("/state/status").asText()).isEqualTo("ACTIVE");
  }

  @Test void aDayOpensOnceEvenBeforeTheServerAllowsAnotherAttempt() throws Exception {
    approve();
    changed();
    unavailable.set(true);
    run();
    db.sql("""
        update ouf_udp.open_data_job set retry_since=clock_timestamp()-interval '24 hours',
          renew_at=clock_timestamp()+interval '2 days'
        """).update();
    var edition=db.sql("select edition_id::text from ouf_udp.open_data_job").query(String.class).single();
    restart().expire();
    restart().expire();
    assertThat(restart().claim()).isNull();
    assertEditionIssue(edition,false);
    db.sql("update ouf_udp.open_data_job set renew_at=clock_timestamp()").update();
    duringPut.set(()->{throw PublicationAccessFailure.clock();});
    run();
    assertThat(db.sql("select reason from ouf_udp.open_data_job").query(String.class).single())
        .isEqualTo("UDP_PUBLICATION_CLOCK_SKEW");
    assertEditionIssue(edition,false);
    assertThat(db.sql("select renew_at>clock_timestamp()+interval '14 minutes' from ouf_udp.open_data_job")
        .query(Boolean.class).single()).isTrue();
    unavailable.set(false);
    db.sql("update ouf_udp.open_data_job set renew_at=clock_timestamp()").update();
    worker=restart();
    run();
    assertEditionIssue(edition,true);
    assertThat(current().get("waiting").isNull()).isTrue();
    assertThat(readFile().getStatus()).isEqualTo(200);
  }

  @ParameterizedTest @ValueSource(booleans={true,false})
  void closureOvertakesALongPauseAndFencesTheOldWorker(boolean withdraw) throws Exception {
    approve();
    changed();
    var old=worker.claim();
    assertThat(restart().claim()).isNull();
    unavailable.set(true);
    worker.execute(old);
    db.sql("update ouf_udp.open_data_job set renew_at=clock_timestamp()+interval '2 days'").update();
    if(withdraw)base.withdraw(csv);else closeColumn();
    unavailable.set(false);
    worker.execute(old);
    worker=restart();
    if(withdraw)stopped();
    else{
      run();
      assertThat(readFile().getContentAsString()).startsWith("id,first").doesNotContain("second","Luce");
    }
  }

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

  @Test @org.junit.jupiter.api.extension.ExtendWith(org.springframework.boot.test.system.OutputCaptureExtension.class)
  void sameKeyAfterAmbiguousPutReadyRestartAndDurableDelete(org.springframework.boot.test.system.CapturedOutput log) throws Exception {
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
    db.sql("update ouf_udp.open_data_job set renew_at=clock_timestamp()").update();
    worker=restart();
    run();
    assertThat(db.sql("select attempts from ouf_udp.open_data_job").query(Integer.class).single()).isEqualTo(129);
    assertThat(db.sql("select count(*) from ouf_udp.open_data_issue where resolved_at is null")
        .query(Integer.class).single()).isOne();
    assertThat(log.getAll()).containsOnlyOnce("UDP_OPEN_DATA_WAITING edition=");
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
    var page=preview.page(selector,JSON.nullNode(),OpenDataSelection.Part.FILE,auth);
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

  @Test void warningsSurvivePreviewAndAutomaticPublicationAfterRestart() throws Exception {
    csv=base.next(2,(mapping,plan,data)->{
      for(int i=0;i<2;i++)((ObjectNode)data.get(i)).put("titolo",OpenDataFixture.TAX);
    });
    draft();
    var report=current().get("draft");
    assertThat(report.path("toDecide").asInt(-1)).isZero();
    assertThat(report.at("/signals/0/signal").asText()).isEqualTo("TAX_CODE");
    assertThat(report.at("/signals/0/rows").asInt()).isEqualTo(2);
    assertThat(preview(OpenDataSelection.Part.HELD)).isEmpty();
    assertThat(preview(OpenDataSelection.Part.FILE)).hasSize(9)
        .filteredOn(item->item.path("signals").toString().contains("TAX_CODE")).hasSize(2);
    confirmed();
    assertThat(readFile().getContentAsString()).contains(OpenDataFixture.TAX);
    csv=base.next(3,(mapping,plan,data)->{
      for(int i=0;i<3;i++)((ObjectNode)data.get(i)).put("titolo","person@example.invalid");
    });
    var job=worker.claim();
    worker.prepare(job);
    worker=restart();
    worker.execute(job);
    assertThat(current().path("status").asText()).isEqualTo("ACTIVE");
    assertThat(current().get("waiting").isNull()).isTrue();
    assertThat(current().at("/published/rows").asLong()).isEqualTo(9);
    assertThat(readFile().getContentAsString()).contains("person@example.invalid");
    cleanup();
    assertThat(files).hasSize(3);
  }

  @Test void oldDraftRequiresFreshPreparation() throws Exception {
    draft();
    var stale=event("APPROVE");
    try(var sql=getClass().getResourceAsStream("/db/lot/V100__open_data_warnings.sql")){
      db.sql(new String(sql.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8)).update();
    }
    assertThat(current().at("/draft/code").asText()).isEqualTo("OPEN_DATA_DRAFT_CHANGED");
    assertThat(send(stale).path("applied").asBoolean()).isFalse();
    approve();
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
    assertThat(get("catalogo.ttl",null).getContentAsString()).contains("downloadURL").doesNotContain("WITHDRAWN");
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
  private JsonNode preview(OpenDataSelection.Part part){return page(part,JSON.nullNode()).get("items");}
  private JsonNode page(OpenDataSelection.Part part,JsonNode cursor){
    return page(part,cursor,previewReader());
  }
  private ServingAuthorizationContext previewReader(){
    return new ServingAuthorizationContext("HUMAN","reader",TENANT,
        Set.of("urban.object.search","urban.object.read","urban.relationship.read","urban.object.history.read"),Set.of("OPEN"),"d","r");
  }

  @Test void restrictedSignalDoesNotDiscloseItsColumn() throws Exception {
    csv=base.next(2,(mapping,plan,data)->((ObjectNode)data.get(0)).put("titolo","person@example.invalid"));
    closeColumn();
    var request=event("PREPARE");
    ((com.fasterxml.jackson.databind.node.ArrayNode)request.at("/rule/columns")).remove(1);
    send(request);
    run();
    var held=page(OpenDataSelection.Part.HELD,JSON.nullNode());
    assertThat(held.get("items")).isEmpty();
    var leaves=preview(OpenDataSelection.Part.FILE);
    assertThat(leaves).hasSize(9);
    assertThat(leaves.toString()).doesNotContain("EMAIL","person@",str(csv.mapping.at("/include/1/target"),"propertyIri"));
    assertThat(held.toString()).doesNotContain("EMAIL","person@",str(csv.mapping.at("/include/1/target"),"propertyIri"));
    assertThat(current().path("draft").toString()).doesNotContain("EMAIL",str(csv.mapping.at("/include/1/target"),"propertyIri"));
    assertThat(current().at("/draft/toDecide").asInt(-1)).isZero();
    assertThat(current().at("/draft/rows").isIntegralNumber()).isTrue();
  }

  private JsonNode page(OpenDataSelection.Part part,JsonNode cursor,ServingAuthorizationContext auth){
    var selector=JSON.createObjectNode().put("sourceId",SOURCE).put("canonicalType",csv.type).put("publicationRef",csv.ref)
        .put("practiceRef",csv.practice).put("part",part.name()).put("contract",OpenDataState.CONTRACT)
        .put("draftHash",current().at("/draft/draftHash").asText());
    return new OpenDataPreview(rows).page(selector,cursor,part,auth);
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

  @Test void theNumberOfARowIsInNoFile() throws Exception {
    db.sql("truncate ouf_udp.csv_source cascade").update();
    LotCsvRowNumberTest.taken(db,tx);
    base.runtime.gate.rowNumbers=true;
    csv=base.next(2,LotCsvRowNumberTest::keyless);
    assertThat(db.sql("select count(*) from ouf_udp.csv_row_number").query(Integer.class).single()).isEqualTo(9);
    draft();
    var shown=preview(OpenDataSelection.Part.FILE);
    assertThat(shown).hasSize(9);
    assertThat(shown.toString()).doesNotContain(LotCsvRowNumberTest.TRACE);
    assertThat(send(event("APPROVE")).at("/state/status").asText()).isEqualTo("ACTIVE");
    assertThat(current().toString()).doesNotContain(LotCsvRowNumberTest.TRACE);
    assertThat(files).isNotEmpty();
    for(var bytes:files.values())assertThat(new String(bytes,java.nio.charset.StandardCharsets.UTF_8)).doesNotContain(LotCsvRowNumberTest.TRACE);
    // Equal rows are all there, each with its own identifier.
    var ids=new HashSet<String>();
    try(var lines=org.apache.commons.csv.CSVFormat.RFC4180.builder().setHeader().setSkipHeaderRecord(true).get()
        .parse(new StringReader(readFile().getContentAsString()))){
      for(var line:lines)ids.add(UUID.fromString(line.get("id")).toString());
    }
    assertThat(ids).hasSize(9);
  }

  /** The rows whose own column is empty leave with the others, and the person sees them before. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aRowWithEmptyCellsIsInThePreviewAndInEveryFile(boolean code) throws Exception {
    db.sql("truncate ouf_udp.csv_source cascade").update();
    base.runtime.gate.rowNumbers=true;
    csv=base.next(2,code?LotCsvEmptyCellsTest::coded:LotCsvEmptyCellsTest::numbered);
    // A column that the version before did not have is opened by a person.
    if(code)base.applied(base.opening(csv,base.state(csv),LotCsvEmptyCellsTest.THIRD,true));
    String own=str(csv.mapping.at(code?"/include/2":"/include/0"),"field"),other=str(csv.mapping.at("/include/1"),"field");
    var expected=new ArrayList<String>();
    for(var row:csv.rows)expected.add(row.get(own).asText("")+"|"+row.get(other).asText(""));
    Collections.sort(expected);
    assertThat(expected).hasSize(9).contains("|","|T0");
    draft();
    var shown=new ArrayList<String>();
    // The unselected reserved code does not hide what leaves from the person who approves it.
    for(var item:preview(OpenDataSelection.Part.FILE))
      shown.add(item.at(code?"/values/1":"/values/0").asText()+"|"+item.at(code?"/values/0":"/values/1").asText());
    Collections.sort(shown);
    assertThat(shown).isEqualTo(expected);
    assertThat(send(event("APPROVE")).at("/state/status").asText()).isEqualTo("ACTIVE");
    var lines=new ArrayList<String>();
    var ids=new HashSet<String>();
    try(var file=org.apache.commons.csv.CSVFormat.RFC4180.builder().setHeader().setSkipHeaderRecord(true).get()
        .parse(new StringReader(readFile().getContentAsString()))){
      for(var line:file){
        lines.add(line.get("first")+"|"+line.get("second"));
        ids.add(line.get("id"));
      }
    }
    Collections.sort(lines);
    assertThat(lines).isEqualTo(expected);
    var turtle=graph(OpenDataFiles.Format.ttl);
    assertThat(turtle.isIsomorphicWith(graph(OpenDataFiles.Format.jsonld))).isTrue();
    for(var id:ids)assertThat(turtle.getResource(OpenDataFixture.BASE+"/items#"+id).listProperties().toList()).isNotEmpty();
    assertThat(ids).hasSize(9);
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
  @ParameterizedTest @ValueSource(booleans={false,true})
  void whatOnlyAnExcludedRowSaysIsNowhere(boolean direct) throws Exception {
    csv=base.next(2,(mapping,plan,data)->{
      if(direct)shared(mapping,plan,data);
      else several(mapping,plan,data);
    });
    String below=db.sql("""
        select o.urban_object_id::text from ouf_udp.lot_object o join ouf_udp.lot_partition s using(visible_hash)
        where o.body->>'typeCode'='BELOW' and o.body->>'properties' like '%"  M01"%'
        """).query(String.class).single();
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
    assertThat(preview(OpenDataSelection.Part.OUT)).hasSize(1);
    var others=preview(OpenDataSelection.Part.FILE);
    assertThat(others).hasSize(8);
    assertThat(others.toString()).doesNotContain(SAID,below);
    var draft=db.sql("select report::text from ouf_udp.open_data_edition where draft and state='READY'")
        .query(String.class).optional().map(LotContract::read).orElseThrow();
    assertThat(draft.get("rows").asInt()).isEqualTo(8);
    assertThat(draft.get("unread")).isEmpty();
    // The one that says M02, when there is one, is still alone.
    assertThat(draft.at("/unique/1/rows").asInt()).isEqualTo(direct?0:1);
    assertThat(send(event("APPROVE")).get("applied").asBoolean()).isTrue();
    nowhere(8,SAID,below);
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

  @Test void aSharedNameCannotRevealTheClassificationOfItsTeller() throws Exception {
    csv=base.next(2,OpenDataPostgresTest::named);
    base.applied(base.opening(csv,base.state(csv),NAME,true));
    var request=event("PREPARE");
    ((ObjectNode)request.at("/rule/columns/1")).put("header","code");
    send(request);
    run();
    var all=preview(OpenDataSelection.Part.FILE);
    assertThat(all).hasSize(9);
    var hidden=spy(previewReader());
    var iri=str(csv.mapping.at("/include/0/target"),"propertyIri");
    for(var row:all)if("M01".equals(row.at("/values/0").asText()))
      doReturn(false).when(hidden).permits(eq("urban.object.search"),eq("object"),eq(UUID.fromString(str(row,"id"))),
          anyString(),argThat(scope->iri.equals(scope.get("propertyIri"))));
    assertThat(page(OpenDataSelection.Part.FILE,JSON.nullNode(),hidden).get("items")).isEmpty();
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

  private void leaveOut(ObjectNode request,JsonNode... items){
    for(var item:items)((ObjectNode)request.get("rule")).withArray("rows").addObject().put("id",str(item,"id"))
        .put("valueHash",item.get("valueHash").asText().startsWith("sha256:")?str(item,"valueHash"):hash("before")).put("publish",false);
  }
  private void prepared(JsonNode... out){
    var request=event("PREPARE");
    leaveOut(request,out);
    send(request);
    run();
    assertThat(current().at("/draft/status").asText()).as(current().toString()).isEqualTo("READY");
  }
  private void confirmed(){
    var state=send(event("APPROVE")).get("state");
    assertThat(state.get("status").asText()).as(state.toString()).isEqualTo("ACTIVE");
    assertThat(state.get("waiting").isNull()).isTrue();
  }

  /** No automatic edition has said anything yet, or can: the draft itself says that a row left out is not among these. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aDraftSaysThatARowLeftOutCannotBeFound(boolean stopped) throws Exception {
    draft();
    var first=preview(OpenDataSelection.Part.FILE).get(0);
    prepared(first);
    confirmed();
    if(stopped)send(event("STOP"));
    csv=base.next(2);
    prepared(first);
    // The same row is in the file under another name.
    assertThat(preview(OpenDataSelection.Part.FILE)).hasSize(9).anyMatch(item->item.get("values").equals(first.get("values")));
    assertThat(current().at("/waiting/code").asText()).isEqualTo("EXCLUDED_ROWS_UNKNOWN");
    assertThat(current().at("/waiting/rows").isNull()).isTrue();
    confirmed();
    // The person has seen it.
    prepared(first);
    assertThat(current().get("waiting").isNull()).isTrue();
  }

  /** The row is no longer at the source, and the person has seen it: its values do not stay here for ever. */
  @Test void whatALostRowSaidIsNotKeptAfterThePersonHasSeenIt() throws Exception {
    draft();
    var first=preview(OpenDataSelection.Part.FILE).get(0);
    prepared(first);
    confirmed();
    csv=base.next(2);
    prepared(first);
    assertThat(preview(OpenDataSelection.Part.OUT).get(0).get("values")).isEqualTo(first.get("values"));
    confirmed();
    assertThat(db.sql("select cells::text from ouf_udp.open_data_excluded").query(String.class).list()).containsExactly("[]");
    prepared(first);
    assertThat(preview(OpenDataSelection.Part.OUT).get(0).get("id")).isEqualTo(first.get("id"));
  }

  @Test void withdrawalAfterSnapshotInvalidatesOnlyTheOldEvidence() throws Exception {
    draft();
    var first=preview(OpenDataSelection.Part.FILE).get(0);
    prepared(first);
    confirmed();
    var old=csv;
    csv=base.next(2);
    prepared(first);
    var part=OpenDataSelection.Part.OUT;
    var selector=JSON.createObjectNode().put("sourceId",SOURCE).put("canonicalType",csv.type).put("publicationRef",csv.ref)
        .put("practiceRef",csv.practice).put("part",part.name()).put("contract",OpenDataState.CONTRACT)
        .put("draftHash",current().at("/draft/draftHash").asText());
    var reader=previewReader();
    var preview=spy(new OpenDataPreview(rows));
    var calls=new AtomicInteger();
    doAnswer(invocation->{
      if(calls.incrementAndGet()==2){
        // The final check has left the snapshot of the page: it must see what another connection just committed.
        assertThat(org.springframework.transaction.support.TransactionSynchronizationManager.getCurrentTransactionIsolationLevel())
            .isEqualTo(org.springframework.transaction.TransactionDefinition.ISOLATION_READ_COMMITTED);
        java.util.concurrent.CompletableFuture.runAsync(()->base.withdraw(old)).get(30,java.util.concurrent.TimeUnit.SECONDS);
      }
      return invocation.callRealMethod();
    }).when(preview).current(selector,reader);
    assertThat(page(part,JSON.nullNode()).get("items")).hasSize(1);
    assertThatThrownBy(()->preview.page(selector,JSON.nullNode(),part,reader)).hasMessageContaining("409");
    assertThat(calls.get()).isEqualTo(2);
    assertThat(page(part,JSON.nullNode()).get("items")).isEmpty();
    assertThat(preview(OpenDataSelection.Part.FILE)).hasSize(9);
  }

  @Test void cancelledAutomaticEditionsReleaseObjectDocuments() throws Exception {
    var config=OpenDataFixture.config(Map.of("tenant",TENANT,"min-interval","0s","object-url-enabled","true",
        "public-base-url",OpenDataObjectTest.ORIGIN));
    state=new OpenDataState(base.lots(),config);
    base.runtime.control.openData=state;
    rows=new OpenDataRows(tx,state,base.runtime.contract,catalog,base.runtime.nativeIntake);
    worker=restart();
    draft();
    prepared(preview(OpenDataSelection.Part.FILE).get(0));
    confirmed();
    csv=base.next(2);
    run();
    assertThat(current().at("/waiting/code").asText()).isEqualTo("EXCLUDED_ROWS_UNKNOWN");
    assertThat(db.sql("""
        select count(*) from ouf_udp.open_data_object o join ouf_udp.open_data_edition e on e.id=o.edition_id
        where e.state='PUBLISHED'
        """).query(Integer.class).single()).isEqualTo(8);
    assertThat(db.sql("""
        select count(o.object_id) from ouf_udp.open_data_edition e left join ouf_udp.open_data_object o on o.edition_id=e.id
        where not e.draft and e.state='CANCELLED' and e.projection_hash is not null group by e.id
        """).query(Integer.class).list()).containsExactly(0);
  }

  /** The objects of another file have other names. No row that a person left out comes back without that person. */
  @Test void theRowsLeftOutThatCannotBeFoundGoBackToThePerson() throws Exception {
    draft();
    var first=preview(OpenDataSelection.Part.FILE).get(0);
    prepared(first);
    assertThat(preview(OpenDataSelection.Part.OUT)).singleElement().isEqualTo(first);
    confirmed();
    nowhere(8,str(first,"id"));
    var published=current().get("published");
    var bytes=readFile().getContentAsByteArray();

    csv=base.next(2);
    run();
    assertThat(current().get("status").asText()).isEqualTo("HELD");
    assertThat(current().get("waiting")).isEqualTo(JSON.createObjectNode().put("code","EXCLUDED_ROWS_UNKNOWN").putNull("rows"));
    assertThat(current().get("published")).isEqualTo(published);
    assertThat(readFile().getContentAsByteArray()).isEqualTo(bytes);
    assertThat(worker.claim()).isNull();

    // What was left out, as it was then, before the rows of today.
    prepared(first);
    var lost=preview(OpenDataSelection.Part.OUT);
    assertThat(lost).hasSize(1);
    assertThat(lost.get(0).get("id")).isEqualTo(first.get("id"));
    assertThat(lost.get(0).get("valueHash").isNull()).isTrue();
    assertThat(lost.get(0).get("values")).isEqualTo(first.get("values"));
    var blocked=spy(previewReader());
    doReturn(false).when(blocked).permits(anyString(),eq("object"),eq(UUID.fromString(str(first,"id"))),anyString(),anyMap());
    var denied=page(OpenDataSelection.Part.OUT,JSON.nullNode(),blocked);
    assertThat(denied.get("items")).isEmpty();
    assertThat(denied.toString()).doesNotContain(str(first,"id"));
    var restricted=spy(previewReader());
    doReturn(false).when(restricted).permits(eq("urban.object.history.read"),eq("object"),any(),anyString(),
        argThat(scope->str(csv.mapping.at("/include/1/target"),"propertyIri").equals(scope.get("propertyIri"))));
    assertThat(page(OpenDataSelection.Part.OUT,JSON.nullNode(),restricted).toString())
        .doesNotContain(first.at("/values/1").asText());
    assertThat(preview(OpenDataSelection.Part.FILE)).hasSize(9);
    JsonNode second=null;
    for(var item:preview(OpenDataSelection.Part.FILE))if(item.get("values").equals(first.get("values")))second=item;
    assertThat(second).isNotNull();
    prepared(first,second);
    lost=preview(OpenDataSelection.Part.OUT);
    assertThat(lost).hasSize(2);
    assertThat(lost.get(0).get("id")).isEqualTo(first.get("id"));
    assertThat(lost.get(1)).isEqualTo(second);
    confirmed();
    nowhere(8,str(second,"id"));

    // The person has already seen that the first one is not there.
    csv=base.next(3);
    run();
    assertThat(current().at("/waiting/code").asText()).isEqualTo("EXCLUDED_ROWS_UNKNOWN");
    assertThat(current().at("/waiting/rows").isNull()).isTrue();
    prepared(first,second);
    assertThat(preview(OpenDataSelection.Part.OUT)).hasSize(2);
    confirmed();
    assertThat(current().at("/published/rows").asInt()).isEqualTo(9);
    db.sql("update ouf_udp.lot_partition set read_number=read_number+1 where visible_hash is not null").update();
    run();
    assertThat(current().get("status").asText()).isEqualTo("ACTIVE");
    assertThat(current().get("waiting").isNull()).isTrue();
  }

  /** What is kept to show them again follows the closures and ends with the publication. A stop alone is not the end. */
  @Test void whatTheRowsLeftOutSaidIsClosedAndWithdrawnWithTheRest() throws Exception {
    draft();
    var first=preview(OpenDataSelection.Part.FILE).get(0);
    prepared(first);
    confirmed();
    assertThat(db.sql("select count(*) from ouf_udp.open_data_part").query(Integer.class).single()).isZero();
    send(event("STOP"));
    csv=base.next(2);
    prepared(first);
    assertThat(preview(OpenDataSelection.Part.OUT).get(0).get("values")).isEqualTo(first.get("values"));
    send(event("STOP"));
    closeColumn();
    var kept=db.sql("select cells::text from ouf_udp.open_data_excluded").query(String.class).list();
    assertThat(kept).singleElement().asString().contains(str(csv.mapping.at("/include/0/target"),"propertyIri"))
        .doesNotContain(str(csv.mapping.at("/include/1/target"),"propertyIri"));
    var request=event("PREPARE");
    ((com.fasterxml.jackson.databind.node.ArrayNode)request.at("/rule/columns")).remove(1);
    leaveOut(request,first);
    send(request);
    run();
    var lost=preview(OpenDataSelection.Part.OUT).get(0);
    assertThat(lost.get("values")).hasSize(1);
    assertThat(lost.at("/values/0")).isEqualTo(first.at("/values/0"));
    base.withdraw(csv);
    assertThat(db.sql("select count(*) from ouf_udp.open_data_excluded").query(Integer.class).single()).isZero();
  }

  /** A changed draft is asked for again. A table that is not there, or another one, is not. */
  @Test void aPageSaysWhetherTheDraftOrTheTableIsMissing() throws Exception {
    draft();
    var auth=new ServingAuthorizationContext("HUMAN","reader",TENANT,
        Set.of("urban.object.search","urban.object.read","urban.relationship.read"),Set.of("OPEN"),"d","r");
    var good=JSON.createObjectNode().put("sourceId",SOURCE).put("canonicalType",csv.type).put("publicationRef",csv.ref)
        .put("practiceRef",csv.practice).put("draftHash",current().at("/draft/draftHash").asText());
    var preview=new OpenDataPreview(rows);
    assertThat(preview.current(good,auth).edition().digest()).isEqualTo(str(good,"draftHash"));
    java.util.function.BiConsumer<JsonNode,Integer> refused=(selector,status)->assertThatThrownBy(()->preview.current(selector,auth))
        .isInstanceOfSatisfying(org.springframework.web.server.ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(status));
    refused.accept(good.deepCopy().put("draftHash",hash("another")),409);
    for(String field:List.of("sourceId","canonicalType","publicationRef","practiceRef"))
      refused.accept(good.deepCopy().put(field,"another"),404);
    var service=new ServingAuthorizationContext("SERVICE","reader",TENANT,Set.of("urban.object.search"),Set.of("OPEN"),"d","r");
    assertThatThrownBy(()->preview.current(good,service)).hasMessageContaining("403");
    csv=base.next(2);
    refused.accept(good,409);
    base.withdraw(csv);
    refused.accept(good,404);
  }

  @Test void neutralPreviewWindowsCrossStoredBlockBoundariesInSourceOrder(){
    draft();
    var edition=db.sql("select id from ouf_udp.open_data_edition where draft and state='READY'").query(UUID.class).single();
    var rule=OpenDataFixture.rule(OpenDataFixture.draft(OpenDataFixture.TEXT));
    var table=OpenDataFixture.table(Map.of(OpenDataFixture.TEXT,OpenDataFixture.STRING));
    var parts=new OpenDataParts(rule,table,true);
    var ids=new ArrayList<UUID>();
    for(int i=0;i<10000;i++){
      var id=OpenDataFixture.id(i+1);
      ids.add(id);
      parts.add(id,new OpenDataSelection.Result(OpenDataSelection.Part.values()[i%3],null,Set.of(),Map.of(),Set.of(),Set.of()));
    }
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      parts.save(db,"fixture",edition);
      for(int start:List.of(0,949,999,1000,8999,9901,10000))
        assertThat(OpenDataParts.page(db,edition,start,101)).isEqualTo(ids.subList(start,Math.min(start+101,ids.size())));
    });
  }

  /** Two pages, and in each part first what is not there any more. */
  @Test void theLostRowsComeBeforeTheOthersOverSeveralPages() throws Exception {
    base.rowCount=80;
    csv=base.next(2);
    draft();
    var excluded=new ArrayList<JsonNode>();
    var first=page(OpenDataSelection.Part.FILE,JSON.nullNode());
    first.get("items").forEach(excluded::add);
    page(OpenDataSelection.Part.FILE,first.get("nextCursor")).get("items").forEach(excluded::add);
    var past=excluded.subList(0,70).toArray(JsonNode[]::new);
    prepared(past);
    confirmed();
    base.rowCount=9;
    csv=base.next(3);
    var ids=new ArrayList<UUID>();
    for(var row:past)ids.add(UUID.fromString(str(row,"id")));
    var request=event("PREPARE");
    leaveOut(request,past);
    // An arbitrary UUID with no historical evidence must not appear or consume a slot.
    ((ObjectNode)request.get("rule")).withArray("rows").addObject().put("id",UUID.randomUUID().toString())
        .put("valueHash",hash("x")).put("publish",false);
    var today=db.sql("""
        select o.urban_object_id from ouf_udp.open_data_root o join ouf_udp.lot_partition using(visible_hash) where type_code=:t order by 1 limit 2
        """).param("t",csv.type).query(UUID.class).list();
    for(var id:today)((ObjectNode)request.get("rule")).withArray("rows").addObject().put("id",id.toString()).put("valueHash",hash("x")).put("publish",false);
    send(request);
    run();
    ids.sort(Comparator.comparing(UUID::toString));
    ids.addAll(today);
    var seen=new ArrayList<UUID>();
    JsonNode cursor=JSON.nullNode();
    int pages=0;
    do{
      var page=page(OpenDataSelection.Part.OUT,cursor);
      for(var item:page.get("items")){
        seen.add(UUID.fromString(str(item,"id")));
        assertThat(item.get("valueHash").isNull()).isEqualTo(!today.contains(seen.getLast()));
      }
      cursor=page.get("nextCursor");
      pages++;
    }while(!cursor.isNull());
    assertThat(pages).isEqualTo(2);
    assertThat(seen).isEqualTo(ids);
    assertThat(preview(OpenDataSelection.Part.FILE)).hasSize(7);
  }

  /** The rows of another file again in the place of these, with the identifiers they had. */
  private void back(String visible){
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("update ouf_udp.lot_partition set visible_hash=:h,read_number=read_number+1 where visible_hash is not null")
          .param("h",visible).update();
    });
  }
  private String visible(){
    return db.sql("select visible_hash from ouf_udp.lot_partition where visible_hash is not null").query(String.class).single();
  }

  /** Gone, back, gone again, and a new process every time: only the person can take the no back. */
  @Test void aRowLeftOutThatGoesAndComesBackIsStillOutUntilThePersonSaysOtherwise() throws Exception {
    draft();
    var first=preview(OpenDataSelection.Part.FILE).get(0);
    prepared(first);
    confirmed();
    var original=csv;
    String one=visible();
    csv=base.next(2);
    var second=csv;
    String two=visible();
    worker=restart();
    run();
    assertThat(current().at("/waiting/code").asText()).isEqualTo("EXCLUDED_ROWS_UNKNOWN");
    nowhere(8,str(first,"id"));

    // Back before the person has looked.
    back(one);
    csv=original;
    worker=restart();
    run();
    assertThat(current().get("status").asText()).isEqualTo("ACTIVE");
    assertThat(current().get("waiting").isNull()).isTrue();
    nowhere(8,str(first,"id"));

    // Back after the person has approved the file without it.
    back(two);
    csv=second;
    run();
    assertThat(current().at("/waiting/code").asText()).isEqualTo("EXCLUDED_ROWS_UNKNOWN");
    prepared(first);
    confirmed();
    assertThat(current().at("/published/rows").asInt()).isEqualTo(9);
    back(one);
    csv=original;
    var job=worker.claim();
    worker.prepare(job);
    worker=restart();
    worker.execute(job);
    assertThat(current().get("status").asText()).isEqualTo("ACTIVE");
    nowhere(8,str(first,"id"));
    // Found again: the next time it is missing is news.
    back(two);
    csv=second;
    worker=restart();
    run();
    assertThat(current().at("/waiting/code").asText()).isEqualTo("EXCLUDED_ROWS_UNKNOWN");
    back(one);
    csv=original;
    run();
    nowhere(8,str(first,"id"));

    // Asking for a draft with it changes nothing outside. Approving that draft does.
    prepared();
    db.sql("update ouf_udp.lot_partition set read_number=read_number+1 where visible_hash is not null").update();
    run();
    nowhere(8,str(first,"id"));
    prepared();
    assertThat(preview(OpenDataSelection.Part.OUT)).isEmpty();
    confirmed();
    assertThat(current().at("/published/rows").asInt()).isEqualTo(9);
    assertThat(readFile().getContentAsString()).contains(str(first,"id"));
    assertThat(db.sql("select count(*) from ouf_udp.open_data_excluded").query(Integer.class).single()).isZero();
  }

  @Test void aRowLeftOutWithOtherValuesStaysOut() throws Exception {
    draft();
    var first=preview(OpenDataSelection.Part.FILE).get(0);
    prepared(((ObjectNode)first.deepCopy()).put("valueHash",hash("other values")));
    assertThat(preview(OpenDataSelection.Part.OUT)).singleElement().isEqualTo(first);
    confirmed();
    nowhere(8,str(first,"id"));
  }

  /** The stored bytes are not those that were sent: nothing to do with the columns, and a new attempt is enough. */
  @Test void aFailedEditionSaysWhyAndThePersonCanTryAgain() throws Exception {
    approve();
    var published=current().get("published");
    var kept=Set.copyOf(files.keySet());
    csv=base.next(2,(mapping,plan,data)->((ObjectNode)data.get(0)).put("titolo","Stella"));
    duringPut.set(()->files.replaceAll((key,bytes)->kept.contains(key)?bytes:new byte[]{1}));
    run();
    assertThat(current().get("status").asText()).isEqualTo("HELD");
    assertThat(current().get("waiting")).isEqualTo(JSON.createObjectNode().put("code","EDITION_FAILED").put("rows",0));
    assertThat(current().get("published")).isEqualTo(published);
    assertThat(readFile().getContentAsString()).doesNotContain("Stella");
    assertThat(worker.claim()).isNull();
    // The same version of the data.
    draft();
    confirmed();
    assertThat(readFile().getContentAsString()).contains("Stella");
    // An upload that did not end well is deleted some minutes later.
    db.sql("update ouf_udp.open_data_file set renew_at=clock_timestamp() where obsolete").update();
    cleanup();
    assertThat(files.keySet()).hasSize(3);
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
    assertThat(current().at("/draft/files")).isEmpty();
    var said=db.sql("select report::text from ouf_udp.open_data_edition where draft and state='READY'")
        .query(String.class).optional().map(LotContract::read).orElseThrow().path("files");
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
    var tags=new LinkedHashMap<String,String>();
    for(String path:List.of("catalogo.ttl","catalogo.jsonld","catalogo.rdf"))
      tags.put(path,get(path,null).getHeader("ETag"));
    if(withdrawn)base.withdraw(csv);
    else send(event("STOP"));
    var page=get("items",null);
    assertThat(page.getStatus()).isEqualTo(410);
    assertThat(page.getContentAsString()).isEqualTo("<!doctype html><html lang=\"it\"><head><meta charset=\"utf-8\"><title>Titolo</title></head>"
        +"<body><h1>Titolo</h1><section><p>Descrizione</p><p>Non pi\u00f9 pubblica dal "+LocalDate.now(ZoneOffset.UTC)+"</p></section></body></html>");
    assertThat(page.getHeader("Cache-Control")).isEqualTo("no-store");
    assertThat(page.getHeader("ETag")).isNull();
    for(String path:Arrays.asList(null,"catalogo.ttl","catalogo.jsonld","catalogo.rdf"))
      assertThat(get(path,null).getContentAsString()).contains("Descrizione").doesNotContain("first","second","righe","byteSize","Luce",state.config.fileStem()+".csv");
    for(var entry:tags.entrySet()){
      assertThat(entry.getValue()).isNotBlank();
      var response=get(entry.getKey(),null,"If-None-Match",entry.getValue());
      assertThat(response.getStatus()).isEqualTo(200);
      assertThat(response.getContentAsString()).contains("dataset-status/WITHDRAWN").doesNotContain("downloadURL","distribution");
      var tag=response.getHeader("ETag");
      assertThat(tag).isNotBlank().isNotEqualTo(entry.getValue());
      assertThat(get(entry.getKey(),null,"If-None-Match",tag).getStatus()).isEqualTo(304);
    }
    if(!withdrawn){
      approve();
      for(String path:tags.keySet())
        assertThat(get(path,null).getContentAsString()).contains("downloadURL").doesNotContain("WITHDRAWN");
    }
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
