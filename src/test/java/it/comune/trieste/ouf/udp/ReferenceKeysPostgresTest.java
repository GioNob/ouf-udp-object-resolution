package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotVisible.READER;
import static it.comune.trieste.ouf.udp.ReferenceIngressTest.fixture;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

class ReferenceKeysPostgresTest extends LotPostgresContext {
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;
  @Autowired FrozenContractValidator validator;
  @Autowired org.springframework.beans.factory.config.AutowireCapableBeanFactory beans;
  final LotHeadPostgresTest owner=new LotHeadPostgresTest();
  final String source=LotCsvVersionWireTest.SOURCE,target="csv-"+new UUID(2,2);
  CsvComparison comparison;
  CsvOwnerClient client;
  ReferenceRules rules;
  LotServing lots;
  ObjectNode event,definition,query;
  String type,field;

  @BeforeEach void setup() throws Exception {
    db.execute(LotCsvVersionTest.CLEAR);
    clear();
    beans.autowireBean(owner);
    owner.setup();
    client=owner.configureOwner();
    var runtime=owner.fixture;
    runtime.contract.linksChoice=true;
    runtime.gate.csvMaxRows=146800;
    comparison=new CsvComparison(db,tx,validator,Instant::now,UUID::randomUUID,146800);
    runtime.gate.versions=runtime.control.versions=runtime.worker.versions=comparison;
    lots=LotHeadPostgresTest.serving(owner.db);
    lots.linksChoice=true;
    rules=new ReferenceRules(owner.db,tx);
    var first=publish(source,null);
    var csv=first.csv();
    type=csv.mapping.at("/projections/0/classIri").asText();
    field=csv.mapping.at("/include/0/target/propertyIri").asText();
    definition=fixture("definition").put("domain",type).put("range",type);
    event=fixture("install");
    var b=event.withObject("/binding").put("tenant",READER.tenantId()).put("sourceId",source)
        .put("practiceRef",csv.practice).put("revision",csv.mapping.at("/model/revision").asInt());
    b.set("configurationHash",csv.mapping.get("configurationHash"));
    var spec=b.withObject("/spec").put("definitionHash",hash(definition)).putNull("separator");
    spec.withObject("/target").put("sourceId",target).put("type",type);
    spec.withObject("/components/0").put("from",field).put("to",field).put("ordinal",0);
    query=fixture("keys").put("recordType",type).put("targetType",type).put("targetSourceId",target);
    query.set("binding",b.deepCopy().without(List.of("spec","contract","expectedVersion")));
    base=first;
  }
  LotCsvVersionWireTest.Base base;

  @AfterEach void clear(){
    db.execute("""
        truncate ouf_udp.reference_list,ouf_udp.reference_group,ouf_udp.reference_event,ouf_udp.reference_plan,
          ouf_udp.reference_command,ouf_udp.reference_evidence,ouf_udp.lot_reference_install,ouf_udp.lot_reference_decision
        """);
  }

  LotCsvVersionWireTest.Base publish(String id,LotCsvVersionWireTest.Base previous) throws Exception {
    var runtime=owner.fixture;
    int sequence=previous==null?1:2;
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,3,id,sequence,null);
    var labels=csv.asset.get("rowGroups");
    when(runtime.authorization.require(any(),anyString(),eq(id),nullable(String.class))).thenReturn(READER.tenantId());
    var api=new CsvVersionApi(runtime.authorization,comparison,owner.db);
    var start=LotCsvVersionWireTest.compact(csv,previous,(op,body)->{
      var request=new org.springframework.mock.web.MockHttpServletRequest();
      request.setContent(body.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
      var response=api.receive(op,request);
      assertEquals(200,response.getStatusCode().value());
      return (com.fasterxml.jackson.databind.JsonNode)response.getBody();
    });
    csv.checkAndGrant();
    var profile=runtime.owner.lotPublication(csv.mapping);
    when(runtime.owner.csvPublication(csv.mapping)).thenReturn(profile);
    csv.enqueue();
    runtime.gate.installNext();
    csv.prepare(sequence,previous==null?null:LotBuild.visible(previous.event()),labels);
    doAnswer(owner.ownerRun(csv)).when(runtime.owner).ownerRead(eq("lot-runs"),any());
    runtime.intake.runs=runtime.worker.runs=new CsvRunAuthority(owner.db,tx,owner.head,client);
    owner.completeOwner(csv);
    var claim=Objects.requireNonNull(runtime.worker.claim());
    var prepared=runtime.worker.prepare(claim);
    runtime.worker.publish(claim,prepared);
    var result=read(db.queryForObject("select result::text from ouf_udp.csv_comparison where publication=?",String.class,csv.ref));
    return new LotCsvVersionWireTest.Base(csv,start,result,claim.event());
  }

  ObjectNode page(ServingAuthorizationContext viewer){
    return new ReferenceKeys(rules,lots,viewer,PageCursor.LOCAL).read(query);
  }
  String status(){return rules.receipt(event,"reader",true).at("/state/status").asText();}
  void accept(){
    if("REVOKE".equals(str(event,"action")))rules.accept(event,null,READER,"policy",()->{});
    else{
      var evidence=new ReferenceKeys(rules,lots,READER,PageCursor.LOCAL).authorizedTargets(event.get("binding"),definition);
      rules.accept(event,definition,READER,"policy",()->{},evidence);
    }
  }
  void advance(){rules.resume();new LotReferenceInstallation(owner.db,tx).advance();}
  void show(String id,boolean yes){
    assertEquals(1,db.update("""
        update ouf_udp.lot_partition set denied=? where id in
        (select g.partition_id from ouf_udp.lot_generation g join ouf_udp.lot_candidate c on c.id=g.candidate_id
         join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref where p.source_id=?)
        """,!yes,id));
  }
  Set<UUID> graph(boolean inbound){
    var result=new HashSet<UUID>();
    for(var row:lots.linkRows(" and source_id=:id and canonical_type=:t",READER,
        q->q.param("id",inbound?target:source).param("t",type))){
      new LotReferenceReader(lots,READER,"urban.relationship.read").matches(row,inbound,
          m->{if(m.relation().equals(str(definition,"iri")))result.add(m.id());},ignored->{});
    }
    return result;
  }

  @Test void visibleHiddenAbsentAndCompatibleReplacement() throws Exception {
    var hidden=spy(READER);
    doReturn(false).when(hidden).permits(anyString(),anyString(),any(),nullable(String.class),anyMap());
    var absent=page(hidden);
    assertTrue(absent.get("items").isEmpty());
    accept();
    assertEquals("WAITING_TARGET",status());
    publish(target,null);
    assertEquals(absent,page(hidden));
    assertEquals(1,page(READER).get("items").size());
    var first=db.queryForObject("""
        select urban_object_id from ouf_udp.codelist_visible_object
        where source_id=? and canonical_type=? order by urban_object_id limit 1
        """,UUID.class,target,type);
    var partial=spy(READER);
    doReturn(false).when(partial).permits(anyString(),anyString(),eq(first),nullable(String.class),anyMap());
    assertEquals(page(READER),page(partial));
    query.put("relationIri",str(definition,"iri"));
    var noRelation=spy(READER);
    doReturn(false).when(noRelation).permits(eq("urban.relationship.read"),anyString(),any(),nullable(String.class),anyMap());
    assertTrue(page(noRelation).get("items").isEmpty());
    rules.resume();
    new LotReferenceInstallation(owner.db,tx).advance(1);
    publish(source,base);
    advance();
    assertEquals("ACTIVE",status());
    assertEquals(3,graph(false).size());
    assertEquals(graph(false),graph(true));
    show(target,false);
    assertTrue(graph(false).isEmpty());
    advance();
    assertEquals("WAITING_TARGET",status());
    show(target,true);
    advance();
    assertEquals(3,graph(false).size());
  }

  @Test void lateSecondListAndRevocation() throws Exception {
    event.withObject("/binding/spec/target").putNull("sourceId");
    accept();
    advance();
    assertEquals("ACTIVE",status());
    publish(target,null);
    assertTrue(graph(false).isEmpty());
    advance();
    assertEquals("NEEDS_REVIEW",status());
    show(target,false);
    advance();
    assertEquals("ACTIVE",status());
    event.put("action","REVOKE").put("eventId",UUID.randomUUID().toString());
    event.withObject("/binding").put("expectedVersion",1);
    accept();
    advance();
    assertEquals("REVOKED",status());
    assertTrue(graph(false).isEmpty());
  }

  @Test void oneHundredOrdersConverge() throws Exception {
    publish(target,null);
    Set<UUID> expected=null;
    var seen=new HashSet<List<String>>();
    var random=new Random(1271);
    for(int trial=0;trial<100;trial++){
      var order=new ArrayList<>(List.of("source","target","install","tick","restart","tick"));
      do{Collections.shuffle(order,random);}while(!seen.add(List.copyOf(order)));
      var actual=tx.execute(status->{
        status.setRollbackOnly();
        show(source,false);
        show(target,false);
        for(var step:order){
          switch(step){
            case "source" -> show(source,true);
            case "target" -> show(target,true);
            case "install" -> accept();
            case "restart" -> rules=new ReferenceRules(owner.db,tx);
            default -> advance();
          }
        }
        advance();
        assertEquals("ACTIVE",status(),order.toString());
        var edges=graph(false);
        assertEquals(3,edges.size());
        assertEquals(edges,graph(true));
        return edges;
      });
      if(expected==null)expected=actual;
      assertEquals(expected,actual,"seed 1271, trial "+trial);
    }
  }

  @Test void withdrawnSemanticRevisionSuspendsBothDirections() throws Exception {
    publish(target,null);
    accept();
    advance();
    assertEquals(3,graph(false).size());
    db.update("update ouf_udp.reference_plan set due=clock_timestamp()");
    rules.resume();
    new LotReferenceInstallation(owner.db,tx,p->{throw new ReferenceWire.Error(422,"DEFINITION_INVALID");}).advance();
    assertEquals("NEEDS_REVIEW",status());
    assertTrue(graph(false).isEmpty());
    assertTrue(graph(true).isEmpty());
  }

  @Test void expirationAndRevokeFenceLateCalls() throws Exception {
    publish(target,null);
    accept();
    new LotReferenceInstallation(owner.db,tx).advance(2);
    var calls=new java.util.concurrent.atomic.AtomicInteger();
    new LotReferenceInstallation(owner.db,tx,plan->{
      calls.incrementAndGet();
      db.update("update ouf_udp.lot_reference_install set deadline=clock_timestamp()-interval '1 second'");
    }).advance();
    advance();
    assertEquals(1,calls.get());
    assertEquals("PAUSED_EXHAUSTED",status());
    assertTrue(graph(false).isEmpty());
    String id="reference-"+str(event,"eventId");
    event.put("action","REVOKE").put("eventId",UUID.randomUUID().toString());
    event.withObject("/binding").put("expectedVersion",1);
    accept();
    var actor=new TrustedHumanContext("HUMAN","operator",READER.tenantId(),Set.of(MaterializationRecoveryService.CAPABILITY),"audit","request");
    var recovery=new LotRecovery(owner.db,tx,mock(HumanReviewBrowserGuard.class));
    var cmd=new LotRecovery.Renewal(UUID.randomUUID(),1,"Dependency restored",3,3600);
    assertThrows(org.springframework.web.server.ResponseStatusException.class,()->recovery.apply(id,cmd,actor,scope->{}));
    advance();
    assertEquals("REVOKED",status());
  }

  @Test void interruptedIndexAndHumanRenewal() throws Exception {
    publish(target,null);
    accept();
    new LotReferenceInstallation(owner.db,tx).advance(2);
    var checkpoint=db.queryForObject("select progress::text from ouf_udp.lot_reference_install",String.class);
    assertNotEquals("{}",checkpoint);
    db.update("update ouf_udp.lot_reference_install set attempts=127,retry_since=clock_timestamp()-interval '6 hours'");
    new LotReferenceInstallation(owner.db,tx,p->{throw PublicationAccessFailure.network();}).advance();
    assertEquals("PAUSED_EXHAUSTED",status());
    db.update("update ouf_udp.lot_reference_install set due=clock_timestamp()");
    advance();
    assertEquals("PAUSED_EXHAUSTED",status());
    var recovery=new LotRecovery(owner.db,tx,mock(HumanReviewBrowserGuard.class));
    var cmd=new LotRecovery.Renewal(UUID.randomUUID(),1,"Dependency restored",3,3600);
    var actor=new TrustedHumanContext("HUMAN","operator",READER.tenantId(),Set.of(MaterializationRecoveryService.CAPABILITY),"audit","request");
    String id="reference-"+str(event,"eventId");
    var service=new TrustedHumanContext("SERVICE","worker",READER.tenantId(),actor.capabilities(),"audit","request");
    assertThrows(SecurityException.class,()->recovery.apply(id,cmd,service,scope->{}));
    assertThrows(SecurityException.class,()->recovery.apply(id,cmd,actor,scope->{throw new SecurityException();}));
    recovery.apply(id,cmd,actor,scope->{});
    assertEquals(128,db.queryForObject("select (session_history#>>'{0,exhaustedAttempts}')::int from ouf_udp.lot_reference_install",Integer.class));
    assertThrows(org.springframework.web.server.ResponseStatusException.class,()->recovery.apply(id,cmd,actor,scope->{}));
    assertEquals(checkpoint,db.queryForObject("select progress::text from ouf_udp.lot_reference_install",String.class));
    advance();
    assertEquals("ACTIVE",status());
    assertEquals(3,graph(false).size());
  }
}
