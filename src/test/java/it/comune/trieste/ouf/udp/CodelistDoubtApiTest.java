package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.CodelistDoubtFixture.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** Records of a vertical API: a full lot, then single changes through the real intake, resolution and materialization. */
@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
class CodelistDoubtApiTest extends LotPostgresContext {
  private static final String A="urn:fixture:a",B="urn:fixture:b";
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired HandoffIntakeService intake;
  @Autowired ResolutionRepository jobs;
  @Autowired ObjectResolutionService resolver;
  @Autowired CanonicalMaterializer materializer;
  @Autowired SpatialMaterializer spatial;
  @Autowired RelationshipReconciliation relationships;
  private CodelistDoubtFixture source;
  private CodelistDoubts doubts;
  private ServingAuthorizationContext who;

  @BeforeEach void setup()throws Exception{
    source=new CodelistDoubtFixture(db,tx,new CodelistPendingRepository(db,KEY),LotRuntimeTest.TENANT,"OPEN","OPEN",true);
    source.grouped=grouped();
    var contract=mock(LotContract.class);
    contract.codes=mock(CodelistIndexCache.class);
    when(contract.codes.load(any(),any(),any()))
        .thenReturn(new CodelistValueVerifier(CodelistV3Test.reader(CodelistV3Test.vector("08-intersection"))));
    doubts=new CodelistDoubts(db,tx,contract,"Europe/Rome");
    who=new ServingAuthorizationContext("HUMAN",UUID.randomUUID().toString(),source.tenant,
        Set.of(CodelistDoubts.READ,CodelistDoubts.DECIDE),Set.of("OPEN"),"decision","correlation");
  }
  boolean grouped(){return false;}
  // The tenant is shared: doubts left open would keep a place in the lists of the next test.
  @AfterEach void revoke(){source.revoke();}
  private static Row row(UUID object,String code,String title){return new Row(object,code,title,"2024-01-01",AB);}

  /** The doubts of this source on the current page. */
  private List<JsonNode> asked(){
    return doubts.read(who,null,null).get("items").valueStream().filter(item->db.sql("""
        select exists(select from ouf_udp.codelist_question where doubt_id=cast(:d as uuid) and source_id=:s and asking)
        """).param("d",str(item,"doubtId")).param("s",source.source).query(Boolean.class).single()).toList();
  }
  private void choose(String iri){
    var page=doubts.read(who,null,null);
    var choices=asked().stream().map(item->new CodelistDoubts.Choice(UUID.fromString(str(item,"doubtId")),iri)).toList();
    assertEquals(choices.size(),doubts.approve(who,UUID.fromString(str(page,"listId")),page.get("page").longValue(),
        UUID.randomUUID(),choices,hash(choices.toString())).get("saved").intValue());
  }
  private void applyAll(){while(new CodelistDoubtWorker(db,tx,materializer).step(100));}
  private void nothingLeft(){
    assertEquals(0,db.sql("""
        select count(*) from ouf_udp.codelist_decision_work w join ouf_udp.codelist_decision d on d.id=w.decision_id where d.source_id=:s
        """).param("s",source.source).query(Integer.class).single());
  }

  @Test void aRecordOfAFullLotKeepsItsChoiceAndANewOneAsksAgain()throws Exception{
    UUID one=UUID.randomUUID(),two=UUID.randomUUID();
    source.load(List.of(row(one,"007","x"),row(two,"007","x")));
    var item=asked().getFirst();
    assertEquals(1,asked().size());
    assertEquals(2,item.get("rows").intValue());
    // A person reads the names of the columns, not the pointers of the API.
    assertEquals("code",str(item,"column"));
    assertEquals("title",str(item.at("/context/0"),"column"));
    choose(A);
    applyAll();
    assertEquals(2,linked());
    // Same records in another order: nothing is asked. A new record with the same value asks.
    source.load(List.of(row(two,"007","x"),row(one,"007","x")));
    assertTrue(asked().isEmpty());
    applyAll();
    assertEquals(2,linked());
    source.load(List.of(row(one,"007","x"),row(two,"007","y"),row(UUID.randomUUID(),"007","x")));
    assertEquals(2,asked().size());
    applyAll();
    assertEquals(1,linked());
  }
  @Test void anUnchangedRecordSentAgainKeepsItsLinkAndIsNotAskedAgain()throws Exception{
    source.sameRevision=true;
    var record=row(UUID.randomUUID(),"007","x");
    source.load(List.of(record));
    choose(A);
    applyAll();
    for(int again=0;again<2;again++){
      source.load(List.of(record));
      assertTrue(asked().isEmpty());
      applyAll();
      assertEquals(1,linked());
    }
    nothingLeft();
  }
  @Test void aChoiceNotYetAppliedReachesTheUnchangedRecordSentAgain()throws Exception{
    source.sameRevision=true;
    var record=row(UUID.randomUUID(),"007","x");
    source.load(List.of(record));
    choose(A);
    source.load(List.of(record));
    assertTrue(asked().isEmpty());
    applyAll();
    assertEquals(1,linked());
    nothingLeft();
  }
  @Test void anUnchangedRecordWithoutAChoiceIsStillAskedOnce()throws Exception{
    source.sameRevision=true;
    var record=row(UUID.randomUUID(),"007","x");
    for(int load=0;load<3;load++){
      source.load(List.of(record));
      assertEquals(1,asked().size());
      assertEquals(1,asked().getFirst().get("rows").intValue());
    }
  }
  /** The process stops after the publication; two others complete the questions and add the links together. */
  @Test void unchangedRecordsKeepTheirLinksAfterARestartWithTwoProcesses()throws Exception{
    source.sameRevision=true;
    var records=new ArrayList<Row>();
    for(int i=0;i<15;i++)records.add(row(UUID.randomUUID(),"007","x"));
    source.load(records);
    choose(A);
    new CodelistDoubtWorker(db,tx,materializer).step(4);
    String visible=source.publish(records);
    var start=new java.util.concurrent.CyclicBarrier(2);
    try(var pool=java.util.concurrent.Executors.newFixedThreadPool(2)){
      var processes=new ArrayList<java.util.concurrent.Future<?>>();
      for(int i=0;i<2;i++)processes.add(pool.submit(()->{
        var pending=new CodelistPendingRepository(db,KEY);
        pending.batch=2;
        start.await();
        while(Boolean.TRUE.equals(tx.execute(status->pending.step(visible))))applyAll();
        applyAll();
        return null;
      }));
      for(var process:processes)process.get(1,java.util.concurrent.TimeUnit.MINUTES);
    }
    // Advance the short retry after source lock contention, once both processes have stopped.
    db.sql("""
        update ouf_udp.codelist_decision_work w set due=clock_timestamp() from ouf_udp.codelist_decision d
        where d.id=w.decision_id and d.source_id=:s and d.tenant_id=:t
          and w.due<=clock_timestamp()+interval '6 seconds'
        """).param("s",source.source).param("t",source.tenant).update();
    applyAll();
    assertTrue(asked().isEmpty());
    assertEquals(15,linked());
    nothingLeft();
  }
  private long linked(){
    return db.sql("select count(*) from ouf_udp.codelist_visible_object where source_id=:s and body->'properties'->>:p=:iri")
        .param("s",source.source).param("p",source.iri()).param("iri",A).query(Long.class).single();
  }

  @Test void aChangedRecordIsLinkedWithoutTouchingItsOtherValuesAndKeepsItsChoice()throws Exception{
    UUID first=UUID.randomUUID(),second=UUID.randomUUID();
    var object=event(row(first,"007","x"),1);
    var other=event(row(second,"007","x"),1);
    assertNotEquals(object,other);
    assertEquals(1,asked().size());
    assertEquals(2,asked().getFirst().get("rows").intValue());
    assertNull(value(object,source.iri()));
    choose(A);
    applyAll();
    for(var linked:List.of(object,other))assertEquals(A,value(linked,source.iri()));
    assertEquals("x",value(object,"title"));
    nothingLeft();
    applyAll();
    assertEquals(1,contributions(object));
    // The same record arrives again with the same question: the link returns by itself.
    assertEquals(object,event(row(first,"007","x"),2));
    assertTrue(asked().isEmpty());
    applyAll();
    assertEquals(A,value(object,source.iri()));
    // A changed value is a new question, and its old link is not kept.
    assertEquals(object,event(row(first,"008","x"),3));
    assertEquals(1,asked().size());
    applyAll();
    assertNull(value(object,source.iri()));
    choose(B);
    applyAll();
    assertEquals(B,value(object,source.iri()));
    assertEquals(A,value(other,source.iri()));
    nothingLeft();
  }

  @Test void aRecordChangedBetweenChoiceAndApplicationNeverGetsTheOldLink()throws Exception{
    var record=UUID.randomUUID();
    var object=event(row(record,"007","x"),1);
    choose(A);
    event(row(record,"008","x"),2);
    applyAll();
    assertNull(value(object,source.iri()));
    nothingLeft();
    assertEquals(1,asked().size());
  }

  private String value(UUID object,String property){
    return db.sql("""
        select canonical_payload->>:p from ouf_udp.urban_object_current_state where urban_object_id=:u
        """).param("p",property).param("u",object).query(String.class).optional().orElse(null);
  }
  private int contributions(UUID object){
    return db.sql("select count(*) from ouf_udp.property_contribution_record where urban_object_id=:u and property_iri=:p")
        .param("u",object).param("p",source.iri()).query(Integer.class).single();
  }

  /** Only the reading of the publication and of the original bytes is replaced: both need other services. */
  private UUID event(Row row,int revision){
    var row0=JSON.<ObjectNode>valueToTree(CanonicalMaterializerRuntimeTest.handoff(UUID.randomUUID().toString(),source.source,
        row.object().toString(),row.object().toString(),row.title(),1));
    observation(row0,row.object(),revision);
    ((ObjectNode)row0.get("sourceIdentity")).put("sourceId",source.source)
        .put("observedAt","2026-10-%02dT00:00:00Z".formatted(revision));
    ((ObjectNode)row0.get("apiObservation")).put("schema","ouf.api-observation.v1");
    ((ObjectNode)row0.get("contractRefs")).put("bundleRef",source.ref);
    row0.putObject("canonicalPayload").put("code",row.object().toString()).put("title",row.title());
    var payload=LotIntake.map(row0);
    String handoff=str(row0,"handoffId");
    // V47 refuses single records of a publication delivered in lots. This covers what follows once they are admitted.
    tx.executeWithoutResult(status->{
      db.sql("alter table ouf_udp.handoff_intake disable trigger lot_route").update();
      assertTrue(intake.accept(payload).durable());
      db.sql("alter table ouf_udp.handoff_intake enable trigger lot_route").update();
    });
    db.sql("update ouf_udp.handoff_intake set raw_lake_object_id=:r where handoff_id=:h")
        .param("r",source.raw()).param("h",handoff).update();
    var order=List.of(source.source);
    var profile=new UdpPorts.MaterializationProfile("policy://fixture",List.of(
        new UdpPorts.PropertyRule("title","title","string","OPEN",order),
        new UdpPorts.PropertyRule(source.iri(),source.iri(),"string","OPEN",order)));
    var config=mock(PublishedRuntimeConfiguration.class);
    when(config.resolveForSource(any(),any(),any())).thenReturn(new PublishedRuntimeConfiguration.Profiles(
        Map.of("activatedAt","2026-10-01T00:00:00Z"),
        new UdpPorts.ResolutionProfile("CANONICAL_KEY","1","policy://fixture","record","code","code"),profile,null));
    var gate=mock(MaterializationReferenceGate.class);
    // The database is shared: work left by other tests may be claimed first and must stay untouched.
    var reached=new java.util.concurrent.atomic.AtomicBoolean();
    when(gate.verify(any())).thenAnswer(call->{
      boolean own=handoff.equals(call.<ResolutionRepository.Claim>getArgument(0).handoffId());
      if(own)reached.set(true);
      return own;
    });
    var proven=row0.deepCopy();
    proven.putObject("codeResolutions").set(source.iri(),source.proof(row));
    var delta=mock(CodelistDelta.class);
    var verified=new CodelistDelta.Verified(source.bundle.deepCopy(),proven,
        CodelistDelta.contexts(source.bundle,proven,record(row)),source.pending);
    when(delta.verify(any(),any(),any(),any())).thenReturn(verified);
    var loop=new PublishedResolutionLoop(jobs,config,gate,resolver,materializer,spatial,db,tx,relationships);
    org.springframework.test.util.ReflectionTestUtils.setField(loop,"tenant",source.tenant);
    loop.codelists=delta;
    for(int i=0;i<500 && !reached.get();i++)loop.tick();
    return db.sql("select urban_object_id from ouf_udp.api_source_object where source_id=:s and source_object_id=:o")
        .param("s",source.source).param("o",row.object().toString()).query(UUID.class).single();
  }
}
