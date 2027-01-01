package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.CodelistDoubtFixture.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.*;
import it.comune.trieste.ouf.authorization.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
class CodelistDoubtPostgresTest extends LotPostgresContext {
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;

  private static Row row(String code,String title,String when,String... offered){
    return new Row(UUID.randomUUID(),code,title,when,offered.length==0?AB:List.of(offered));
  }
  private CodelistDoubtFixture source()throws Exception{return source("OPEN","OPEN");}
  private CodelistDoubtFixture source(String label,String context)throws Exception{
    var source=new CodelistDoubtFixture(db,tx,new CodelistPendingRepository(db,KEY),UUID.randomUUID().toString(),label,context);
    source.grouped=grouped();
    return source;
  }
  boolean grouped(){return false;}

  @Autowired CanonicalMaterializer materializer;
  private static final String A="urn:fixture:a",B="urn:fixture:b";
  private static ServingAuthorizationContext person(String tenant,String name,String... capabilities){
    return new ServingAuthorizationContext("HUMAN",name,tenant,capabilities.length==0?
        Set.of(CodelistDoubts.READ,CodelistDoubts.DECIDE):Set.of(capabilities),Set.of("OPEN"),"decision","correlation");
  }
  private CodelistDoubts doubts()throws Exception{
    var contract=mock(LotContract.class);
    contract.codes=mock(CodelistIndexCache.class);
    when(contract.codes.load(any(),any(),any()))
        .thenReturn(new CodelistValueVerifier(CodelistV3Test.reader(CodelistV3Test.vector("08-intersection"))));
    return new CodelistDoubts(db,tx,contract,"Europe/Rome");
  }
  private CodelistDoubtWorker worker()throws Exception{return new CodelistDoubtWorker(db,tx,materializer);}
  private void applyAll()throws Exception{while(worker().step(100));}
  private static JsonNode open(CodelistDoubts doubts,ServingAuthorizationContext who){return doubts.read(who,null,null);}
  private static JsonNode approve(CodelistDoubts doubts,ServingAuthorizationContext who,JsonNode page,UUID command,Map<String,String> choices){
    var chosen=choices.entrySet().stream().map(e->new CodelistDoubts.Choice(UUID.fromString(e.getKey()),e.getValue())).toList();
    return doubts.approve(who,UUID.fromString(str(page,"listId")),page.get("page").longValue(),command,chosen,hash(choices.toString()));
  }
  private static Map<String,String> all(JsonNode page,String iri){
    var out=new TreeMap<String,String>();
    for(var item:page.get("items"))out.put(str(item,"doubtId"),iri);
    return out;
  }
  private long links(CodelistDoubtFixture source,String iri){
    return db.sql("""
        select count(*) from ouf_udp.codelist_visible_object where source_id=:s and body->'properties'->>:p=:iri
        """).param("s",source.source).param("p",source.iri()).param("iri",iri).query(Long.class).single();
  }
  private static int status(org.junit.jupiter.api.function.Executable action){
    return assertThrows(ResponseStatusException.class,action).getStatusCode().value();
  }

  @Test void aDateNeverAsksAnotherQuestionButContextAndOfferedEntriesDo()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01"),row("007","x","2024-01-02"),row("007","x","2024-01-03")));
    assertEquals(1,db.sql("select count(*) from ouf_udp.lot_authorized where bundle_ref=:r")
        .param("r",source.ref).query(Integer.class).single());
    assertEquals(3,db.sql("select count(*) from ouf_udp.codelist_current where source_id=:s")
        .param("s",source.source).query(Integer.class).single());
    assertEquals(1,source.groups());
    source.load(List.of(row("007","x","2024-01-01"),row("007","y","2024-01-01"),
        row("007","x","2024-01-02","urn:fixture:a","urn:fixture:c")));
    assertEquals(3,source.groups());
  }

  @Test void savedRowsJoinTheCurrentQuestionInBlocksWithoutLosingAny()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01"),row("007","x","2024-01-02"),row("008","x","2024-01-03"),
        row("007","x","2024-01-04","urn:fixture:a","urn:fixture:c")));
    // As written by the earlier version: one group per value and date, blind to the entries offered.
    db.sql("""
        insert into ouf_udp.codelist_pending(code_key) select 'legacy:'||o.id from ouf_udp.codelist_pending_occurrence o
        join ouf_udp.codelist_property_state s on s.id=o.property_id where s.source_id=:s
        """).param("s",source.source).update();
    db.sql("""
        update ouf_udp.codelist_pending_occurrence o set question_version=1,pending_id=g.id
        from ouf_udp.codelist_pending g where g.code_key='legacy:'||o.id
        """).update();
    assertEquals(4,source.groups());
    assertTrue(new CodelistRegroup(db,tx,source.pending).step(1));
    assertEquals(4,source.groups());
    while(new CodelistRegroup(db,tx,source.pending).step(2));
    assertEquals(3,source.groups());
    // The same group a new lot would choose, and every row is still there.
    assertEquals(4,db.sql("""
        select count(*) from ouf_udp.codelist_current c join ouf_udp.codelist_pending p on p.id=c.pending_id
        where c.source_id=:s and c.code_key=p.code_key
        """).param("s",source.source).query(Integer.class).single());
  }

  @Test void listIsAPhotographOrderedByRowsAndResumedWhereThePersonLeft()throws Exception{
    var source=source();
    var doubts=doubts();
    var who=person(source.tenant,"p");
    assertEquals(0,open(doubts,who).get("values").intValue());
    assertEquals(str(open(doubts,who),"listId"),str(open(doubts,who),"listId"));
    var rows=new ArrayList<Row>();
    for(int i=0;i<60;i++)rows.add(row("v%02d".formatted(i),"x","2024-01-01"));
    for(int i=0;i<3;i++)rows.add(row("v59","x","2024-02-0"+(i+1)));
    source.load(rows);
    var first=open(doubts,who);
    assertEquals(60,first.get("values").intValue());
    assertEquals(50,first.get("items").size());
    var top=first.at("/items/0");
    assertEquals("v59",str(top,"value"));
    assertEquals(4,top.get("rows").intValue());
    assertEquals(10,top.size());
    assertEquals("[{\"column\":\"title\",\"value\":\"x\"}]",top.get("context").toString());
    assertEquals(List.of(A,B),top.get("options").valueStream().map(o->str(o,"iri")).toList());
    // More rows of a doubt already listed: positions stay, the number grows.
    rows.add(row("v59","x","2024-02-04"));
    source.load(rows);
    var again=open(doubts,who);
    assertEquals(first.get("listId"),again.get("listId"));
    assertEquals(first.get("items").valueStream().map(o->str(o,"doubtId")).toList(),
        again.get("items").valueStream().map(o->str(o,"doubtId")).toList());
    assertEquals(5,again.at("/items/0/rows").intValue());
    assertEquals(0,again.get("arrivedLater").intValue());
    // One value is left open on the first page: the second page still comes first, then the open one, then a new list.
    var choices=all(first,A);
    choices.remove(str(first.at("/items/3"),"doubtId"));
    assertEquals(49,approve(doubts,who,first,UUID.randomUUID(),choices).get("saved").intValue());
    var second=open(doubts,who);
    assertEquals(2,second.get("page").intValue());
    assertEquals(10,second.get("items").size());
    approve(doubts,who,second,UUID.randomUUID(),all(second,null));
    var left=open(doubts,who);
    assertEquals(1,left.get("page").intValue());
    assertEquals(1,left.get("items").valueStream().filter(o->"OPEN".equals(str(o,"state"))).count());
    // A new load adds a doubt. The open tab keeps its list, the link shows all that is waiting and nothing decided.
    rows.add(row("late","x","2024-01-01"));
    rows.add(row("late","x","2024-01-02"));
    source.load(rows);
    var tab=doubts.read(who,UUID.fromString(str(left,"listId")),1L);
    assertEquals(1,tab.get("arrivedLater").intValue());
    assertEquals(left.get("items").size(),tab.get("items").size());
    var next=open(doubts,who);
    assertNotEquals(first.get("listId"),next.get("listId"));
    assertEquals(0,next.get("arrivedLater").intValue());
    assertEquals(List.of("late",str(first.at("/items/3"),"value")),next.get("items").valueStream().map(o->str(o,"value")).toList());
    approve(doubts,who,left,UUID.randomUUID(),Map.of(str(first.at("/items/3"),"doubtId"),B));
    assertEquals(next.get("listId"),open(doubts,who).get("listId"));
    approve(doubts,who,next,UUID.randomUUID(),Map.of(str(next.at("/items/0"),"doubtId"),A));
    assertEquals(0,open(doubts,who).get("values").intValue());
    assertEquals(404,status(()->doubts.read(person(source.tenant,"other"),UUID.fromString(str(next,"listId")),1L)));
    applyAll();
    assertEquals(55,links(source,A));
    assertEquals(1,links(source,B));
  }

  @Test void twoPeopleTogetherOneDecisionIsKept()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01"),row("007","x","2024-01-02")));
    var doubts=doubts();
    var pages=Map.of("one",open(doubts,person(source.tenant,"one")),"two",open(doubts,person(source.tenant,"two")));
    var start=new CyclicBarrier(2);
    int saved=0,closed=0;
    try(var pool=Executors.newFixedThreadPool(2)){
      var jobs=pages.entrySet().stream().map(e->pool.submit(()->{
        start.await();
        return approve(doubts,person(source.tenant,e.getKey()),e.getValue(),UUID.randomUUID(),
            all(e.getValue(),"one".equals(e.getKey())?A:B));
      })).toList();
      for(var job:jobs){
        saved+=job.get().get("saved").intValue();
        closed+=job.get().get("closedBefore").intValue();
      }
    }
    assertEquals(1,saved);
    assertEquals(1,closed);
    applyAll();
    assertEquals(2,Math.max(links(source,A),links(source,B)));
    assertEquals(0,Math.min(links(source,A),links(source,B)));
  }

  @Test void restartInTheMiddleAddsEveryLinkOnce()throws Exception{
    applyAll();
    var source=source();
    source.load(IntStream.range(0,5).mapToObj(i->row("007","x","2024-01-0"+(i+1))).toList());
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var page=open(doubts,who);
    var doubt=UUID.fromString(str(page.at("/items/0"),"doubtId"));
    assertEquals(CodelistDoubts.State.OPEN,doubts.state(who,doubt));
    approve(doubts,who,page,UUID.randomUUID(),all(page,A));
    assertEquals(CodelistDoubts.State.DECIDED,doubts.state(who,doubt));
    while(links(source,A)==0)assertTrue(worker().step(2));
    assertEquals(2,links(source,A));
    // The process stops inside a block: nothing of that block remains.
    var broken=mock(CanonicalMaterializer.class);
    tx.executeWithoutResult(status->{
      assertTrue(new CodelistDoubtWorker(db,tx,broken).step(2));
      status.setRollbackOnly();
    });
    assertEquals(2,links(source,A));
    assertEquals(CodelistDoubts.State.DECIDED,doubts.state(who,doubt));
    applyAll();
    assertEquals(5,links(source,A));
    assertEquals(CodelistDoubts.State.APPLIED,doubts.state(who,doubt));
    assertEquals(5,db.sql("select count(*) from ouf_udp.codelist_projection p join ouf_udp.codelist_decision d on d.id=p.decision_id where d.source_id=:s")
        .param("s",source.source).query(Integer.class).single());
    assertEquals(0,db.sql("select count(*) from ouf_udp.codelist_decision_work w join ouf_udp.codelist_decision d on d.id=w.decision_id where d.source_id=:s")
        .param("s",source.source).query(Integer.class).single());
  }

  @Test void aBlockCostsTheSameNumberOfReadingsWhateverItsRows()throws Exception{
    applyAll();
    var readings=new TreeSet<Integer>();
    for(int size:List.of(3,60)){
      var source=source();
      source.load(IntStream.range(0,size).mapToObj(i->row("007","x","2024-01-01")).toList());
      var doubts=doubts();
      var who=person(source.tenant,"p");
      var page=open(doubts,who);
      approve(doubts,who,page,UUID.randomUUID(),all(page,A));
      var counted=spy(db);
      assertTrue(new CodelistDoubtWorker(counted,tx,materializer).step(100));
      assertEquals(size,links(source,A));
      readings.add(mockingDetails(counted).getInvocations().size());
      applyAll();
    }
    assertEquals(1,readings.size(),readings.toString());
  }

  @Test void aRowThatBreaksTheBlockIsFoundAndPutOffAlone()throws Exception{
    applyAll();
    var source=source();
    var rows=IntStream.range(0,7).mapToObj(i->row("007","x","2024-01-01")).toList();
    source.load(rows);
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var page=open(doubts,who);
    approve(doubts,who,page,UUID.randomUUID(),all(page,A));
    db.sql("""
        create function ouf_udp.fixture_fault() returns trigger language plpgsql as $f$ begin
          if new.urban_object_id='%s' then raise exception 'FIXTURE'; end if; return new; end $f$
        """.formatted(rows.get(4).object())).update();
    db.sql("create trigger fixture_fault before insert on ouf_udp.codelist_projection for each row execute function ouf_udp.fixture_fault()").update();
    try{assertTrue(worker().step(100));}
    finally{db.sql("drop function ouf_udp.fixture_fault() cascade").update();}
    assertEquals(6,links(source,A));
    // The work is kept, so the row is tried again by itself.
    assertEquals(1,db.sql("""
        select count(*) from ouf_udp.codelist_question where source_id=:s and status='OPEN' and apply_after>clock_timestamp()
        """).param("s",source.source).query(Integer.class).single());
    db.sql("""
        update ouf_udp.codelist_pending_occurrence o set apply_after=null from ouf_udp.codelist_property_state s
        where s.id=o.property_id and s.source_id=:s
        """).param("s",source.source).update();
    db.sql("update ouf_udp.codelist_decision_work set due=clock_timestamp()").update();
    applyAll();
    assertEquals(7,links(source,A));
  }

  @Test void oneUnusableRowIsDeferredWithoutHoldingTheOthers()throws Exception{
    var source=source();
    var rows=List.of(row("007","x","2024-01-01"),row("007","x","2024-01-02"),row("007","x","2024-01-03"));
    source.occupied.add(rows.get(1).object());
    source.load(rows);
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var page=open(doubts,who);
    approve(doubts,who,page,UUID.randomUUID(),all(page,A));
    applyAll();
    assertEquals(2,links(source,A));
    assertEquals(CodelistDoubts.State.DECIDED,doubts.state(who,UUID.fromString(str(page.at("/items/0"),"doubtId"))));
    assertEquals(1,db.sql("select count(*) from ouf_udp.codelist_decision_work w join ouf_udp.codelist_decision d on d.id=w.decision_id "
        +"where d.source_id=:s and w.due>clock_timestamp()").param("s",source.source).query(Integer.class).single());
  }

  @Test void repeatedCommandAnswersTheSameAndSavesOnce()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01"),row("008","x","2024-01-01")));
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var page=open(doubts,who);
    var command=UUID.randomUUID();
    try(var pool=Executors.newFixedThreadPool(4)){
      Callable<JsonNode> same=()->approve(doubts,who,page,command,all(page,A));
      for(var job:pool.invokeAll(Collections.nCopies(4,same)))assertEquals(2,job.get().get("saved").intValue());
    }
    assertEquals(2,db.sql("select count(*) from ouf_udp.codelist_decision where source_id=:s")
        .param("s",source.source).query(Integer.class).single());
    assertEquals(409,status(()->approve(doubts,who,page,command,all(page,B))));
    assertEquals(2,approve(doubts,who,page,UUID.randomUUID(),all(page,B)).get("closedBefore").intValue());
    source.load(List.of(row("009","x","2024-01-01")));
    var fresh=open(doubts,who);
    assertEquals(422,status(()->approve(doubts,who,fresh,UUID.randomUUID(),all(fresh,"urn:fixture:c"))));
    assertEquals(422,status(()->approve(doubts,who,fresh,UUID.randomUUID(),all(page,A))));
  }

  @Test void loadDuringTheDecisionIsAnsweredOnlyIfItWasAlreadyAsking()throws Exception{
    var source=source();
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var seen=row("007","x","2024-01-01");
    source.load(List.of(seen));
    var page=open(doubts,who);
    var locked=new CountDownLatch(1);
    var release=new CountDownLatch(1);
    try(var pool=Executors.newFixedThreadPool(2)){
      // A promotion in progress holds the source. The approval waits and then answers what is asking at that moment.
      var load=pool.submit(()->tx.executeWithoutResult(status->{
        ApiQuarantineService.lockSource(db,source.tenant,source.source);
        locked.countDown();
        try{release.await();}catch(InterruptedException stop){throw new IllegalStateException(stop);}
        source.load(List.of(seen,row("007","x","2024-01-02")));
      }));
      locked.await();
      var approval=pool.submit(()->approve(doubts,who,page,UUID.randomUUID(),all(page,A)));
      assertThrows(TimeoutException.class,()->approval.get(500,TimeUnit.MILLISECONDS));
      release.countDown();
      load.get();
      assertEquals(1,approval.get().get("saved").intValue());
    }
    // Before any link is added another load arrives: the same row keeps the choice, a new one asks again.
    source.load(List.of(seen,row("007","x","2024-01-03")));
    applyAll();
    assertEquals(1,links(source,A));
    var next=open(doubts,who);
    assertEquals(1,next.at("/items/0/rows").intValue());
  }

  @Test void busySourceMakesThePageWaitAndTheSameCommandSucceedsLater()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01")));
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var page=open(doubts,who);
    var command=UUID.randomUUID();
    var locked=new CountDownLatch(1);
    var release=new CountDownLatch(1);
    try(var pool=Executors.newSingleThreadExecutor()){
      var load=pool.submit(()->tx.executeWithoutResult(status->{
        ApiQuarantineService.lockSource(db,source.tenant,source.source);
        locked.countDown();
        try{release.await();}catch(InterruptedException stop){throw new IllegalStateException(stop);}
      }));
      locked.await();
      assertThrows(org.springframework.dao.DataAccessException.class,()->approve(doubts,who,page,command,all(page,A)));
      release.countDown();
      load.get();
    }
    assertEquals(1,approve(doubts,who,page,command,all(page,A)).get("saved").intValue());
  }

  @Test void busySourceDoesNotDelayAnotherDecision()throws Exception{
    applyAll();
    var busy=source();
    var free=source();
    for(var item:List.of(busy,free)){
      item.load(List.of(row("007","x","2024-01-01")));
      var doubts=doubts();
      var who=person(item.tenant,"p");
      var page=open(doubts,who);
      assertEquals(1,approve(doubts,who,page,UUID.randomUUID(),all(page,A)).get("saved").intValue());
    }
    var worker=worker();
    try(var pool=Executors.newSingleThreadExecutor()){
      tx.executeWithoutResult(status->{
        ApiQuarantineService.lockSource(db,busy.tenant,busy.source);
        assertDoesNotThrow(()->{
          pool.submit(()->{while(worker.step(100));}).get(4,TimeUnit.SECONDS);
        });
        assertEquals(1,links(free,A));
        assertEquals(0,links(busy,A));
      });
    }
    db.sql("""
        update ouf_udp.codelist_decision_work w set due=now() from ouf_udp.codelist_decision d
        where d.id=w.decision_id and d.source_id=:s
        """).param("s",busy.source).update();
    applyAll();
    assertEquals(1,links(busy,A));
  }

  @Test void revokedSourceShowsNothingAndReceivesNoLink()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01"),row("008","x","2024-01-01")));
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var page=open(doubts,who);
    var one=str(page.at("/items/0"),"doubtId");
    var two=str(page.at("/items/1"),"doubtId");
    approve(doubts,who,page,UUID.randomUUID(),Map.of(one,A));
    source.revoke();
    applyAll();
    assertEquals(0,db.sql("select count(*) from ouf_udp.codelist_projection p join ouf_udp.codelist_decision d on d.id=p.decision_id where d.source_id=:s")
        .param("s",source.source).query(Integer.class).single());
    assertEquals(0,db.sql("select count(*) from ouf_udp.codelist_decision_work w join ouf_udp.codelist_decision d on d.id=w.decision_id where d.source_id=:s")
        .param("s",source.source).query(Integer.class).single());
    var after=doubts.read(who,UUID.fromString(str(page,"listId")),1L);
    for(var item:after.get("items"))assertEquals("{\"doubtId\":\"%s\",\"state\":\"WITHDRAWN\"}".formatted(str(item,"doubtId")),item.toString());
    assertEquals(1,approve(doubts,who,page,UUID.randomUUID(),Map.of(two,A)).get("closedBefore").intValue());
    assertEquals(0,open(doubts,who).get("values").intValue());
  }

  /** The rule was checked against a publication withdrawn since. The question comes back with the next check. */
  @Test void aDoubtWhoseRuleIsWithdrawnLeavesTheOthersOnThePage()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01"),row("008","x","2024-01-01"),row("009","x","2024-01-01")));
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var before=open(doubts,who);
    assertEquals(3,before.get("items").size());
    String gone=str(before.at("/items/1"),"doubtId");
    String rule=db.sql("select distinct checked_hash from ouf_udp.codelist_pending_occurrence where pending_id=cast(:id as uuid)")
        .param("id",gone).query(String.class).single();
    java.util.function.Consumer<String> checked=hash->assertEquals(1,db.sql(
        "update ouf_udp.codelist_pending_occurrence set checked_hash=:h where pending_id=cast(:id as uuid)")
        .param("h",hash).param("id",gone).update());
    checked.accept(hash("withdrawn"));
    var after=doubts.read(who,UUID.fromString(str(before,"listId")),1L);
    assertEquals("{\"doubtId\":\"%s\",\"state\":\"WITHDRAWN\"}".formatted(gone),after.at("/items/1").toString());
    for(int other:List.of(0,2))assertEquals(before.at("/items/"+other),after.at("/items/"+other));
    // What asks nothing is not announced, nor listed again, and a choice made on an old page changes nothing.
    assertEquals(2,doubts.summary(person(source.tenant,"p",CodelistDoubts.COUNT)).get("values").intValue());
    assertEquals(2,open(doubts,person(source.tenant,"q")).get("values").intValue());
    var approved=approve(doubts,who,before,UUID.randomUUID(),all(before,A));
    assertEquals(2,approved.get("saved").intValue());
    assertEquals(1,approved.get("closedBefore").intValue());
    // Nothing was lost.
    checked.accept(rule);
    assertEquals("OPEN",str(doubts.read(who,UUID.fromString(str(before,"listId")),1L).at("/items/1"),"state"));
    assertEquals(1,open(doubts,person(source.tenant,"r")).get("values").intValue());
  }

  @Test void reservedColumnOrContextIsNeverListed()throws Exception{
    for(var labels:List.of(List.of("RESTRICTED","OPEN"),List.of("OPEN","RESTRICTED"))){
      var source=source(labels.get(0),labels.get(1));
      source.load(List.of(row("007","x","2024-01-01")));
      var doubts=doubts();
      assertEquals(0,open(doubts,person(source.tenant,"p")).get("values").intValue());
      assertEquals(0,doubts.summary(person(source.tenant,"p",CodelistDoubts.COUNT)).get("values").intValue());
      var cleared=new ServingAuthorizationContext("HUMAN","q",source.tenant,Set.of(CodelistDoubts.READ,CodelistDoubts.DECIDE),
          Set.of("OPEN","RESTRICTED"),"decision","correlation");
      var page=open(doubts,cleared);
      assertEquals(1,page.get("values").intValue());
      // The label is checked again for every page and every approval.
      var reduced=person(source.tenant,"q");
      assertEquals("WITHDRAWN",str(doubts.read(reduced,UUID.fromString(str(page,"listId")),1L).at("/items/0"),"state"));
      assertEquals(0,approve(doubts,reduced,page,UUID.randomUUID(),all(page,A)).get("saved").intValue());
    }
  }

  @Test void readingDecidingAndCountingAreSeparatePermissions()throws Exception{
    var source=source();
    source.load(List.of(row("zz7","x","2024-01-01")));
    var doubts=doubts();
    var reader=person(source.tenant,"p",CodelistDoubts.READ);
    var page=open(doubts,reader);
    assertEquals(1,page.get("values").intValue());
    assertThrows(SecurityException.class,()->approve(doubts,reader,page,UUID.randomUUID(),all(page,A)));
    assertThrows(SecurityException.class,()->open(doubts,person(source.tenant,"p",CodelistDoubts.DECIDE)));
    var counter=person(source.tenant,"p",CodelistDoubts.COUNT);
    assertThrows(SecurityException.class,()->open(doubts,counter));
    assertThrows(SecurityException.class,()->doubts.summary(reader));
    assertThrows(SecurityException.class,()->open(doubts,new ServingAuthorizationContext("AI_AGENT","p",source.tenant,
        Set.of(CodelistDoubts.READ,CodelistDoubts.DECIDE),Set.of("OPEN"),"decision","correlation")));
    var summary=doubts.summary(counter);
    assertEquals(1,summary.get("rows").intValue());
    assertEquals("code",str(summary.at("/columns/0"),"column"));
    assertFalse(summary.toString().contains("zz7") || summary.toString().contains(A));
  }

  @Test void eachPersonIsToldOnceADayAndOnlyWhileSomethingWaitsForThem()throws Exception{
    var source=source();
    var doubts=doubts();
    var counter=person(source.tenant,"p",CodelistDoubts.COUNT);
    var day=java.time.LocalDate.of(2099,1,1);
    assertEquals("{\"contract\":\"ouf.codelist-doubts.v1\",\"notice\":false}",doubts.notice(counter,day).toString());
    source.load(List.of(row("zz7","x","2024-01-01")));
    // A person who can see none of it is not told, and does not use up the notice of the others.
    var blind=new ServingAuthorizationContext("HUMAN","blind",source.tenant,Set.of(CodelistDoubts.COUNT),Set.of("RESTRICTED"),"d","c");
    assertFalse(doubts.notice(blind,day).get("notice").booleanValue());
    var told=doubts.notice(counter,day);
    assertTrue(told.get("notice").booleanValue());
    assertEquals(1,told.get("values").intValue());
    assertFalse(told.toString().contains("zz7") || told.toString().contains(A));
    assertEquals(2,doubts.notice(counter,day).size());
    assertFalse(doubts.notice(counter,day.minusDays(1)).get("notice").booleanValue());
    assertTrue(doubts.notice(person(source.tenant,"q",CodelistDoubts.COUNT),day).get("notice").booleanValue());
    assertTrue(doubts.notice(counter,day.plusDays(1)).get("notice").booleanValue());
    // Asking on purpose always answers and never uses up a notice.
    assertEquals(1,doubts.summary(counter).get("values").intValue());
    var who=person(source.tenant,"p");
    var page=open(doubts,who);
    approve(doubts,who,page,UUID.randomUUID(),all(page,null));
    assertFalse(doubts.notice(counter,day.plusDays(2)).get("notice").booleanValue());
    assertThrows(SecurityException.class,()->doubts.notice(who,day));
  }

  @Test void savedChoiceReachesARetainedRowWithoutRedelivery()throws Exception{
    var source=source();
    var kept=row("007","x","2024-01-01");
    source.load(List.of(kept));
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var page=open(doubts,who);
    assertEquals(1,approve(doubts,who,page,UUID.randomUUID(),all(page,A)).get("saved").intValue());
    assertEquals(0,links(source,A));
    var next=source.publish(List.of(row("008","y","2024-01-02")),kept.object());
    if(grouped())while(Boolean.TRUE.equals(tx.execute(status->source.pending.step(next))));
    applyAll();
    assertEquals(1,links(source,A));
  }

  @Test void sameRowKeepsTheChoiceChangedOrNewRowsAskAgain()throws Exception{
    var source=source();
    var doubts=doubts();
    var who=person(source.tenant,"p");
    var same=row("007","x","2024-01-01");
    var none=row("008","x","2024-01-01");
    var changed=row("007","y","2024-01-01");
    source.load(List.of(same,none,changed));
    var page=open(doubts,who);
    var choices=all(page,A);
    for(var item:page.get("items"))if("008".equals(str(item,"value")))choices.put(str(item,"doubtId"),null);
    assertEquals(3,approve(doubts,who,page,UUID.randomUUID(),choices).get("saved").intValue());
    applyAll();
    assertEquals(2,links(source,A));
    // Reloaded identical, with new object identifiers and in another order: nothing to ask, links added again.
    Row again=new Row(UUID.randomUUID(),"007","x","2024-01-01",AB),noneAgain=new Row(UUID.randomUUID(),"008","x","2024-01-01",AB);
    source.load(List.of(noneAgain,again));
    assertEquals(0,links(source,A));
    applyAll();
    assertEquals(1,links(source,A));
    assertEquals(0,open(doubts,who).get("values").intValue());
    // Twice in a row the chain holds. A changed context, other entries, a new row and an exact duplicate ask again.
    source.load(List.of(again,noneAgain,row("007","z","2024-01-01"),row("008","x","2024-01-01","urn:fixture:a","urn:fixture:c"),
        row("007","x","2024-05-05"),row("007","x","2024-01-01")));
    applyAll();
    assertEquals(1,links(source,A));
    var next=open(doubts,who);
    assertEquals(3,next.get("values").intValue());
    assertEquals(4,next.get("items").valueStream().mapToInt(i->i.get("rows").intValue()).sum());
  }

  @Test void declaredKeyRecognizesTheRowEvenIfAnotherColumnChanges()throws Exception{
    var source=source();
    var groups=source.bundle.putArray("groups").addObject().put("id","g").put("action","INCLUDE");
    groups.putArray("when");
    groups.putArray("key").add("when");
    source.install();
    var doubts=doubts();
    var who=person(source.tenant,"p");
    source.load(List.of(row("007","x","K1"),row("008","x","K2")));
    var page=open(doubts,who);
    approve(doubts,who,page,UUID.randomUUID(),all(page,A));
    applyAll();
    source.install();
    source.load(List.of(row("007","x","K1"),row("007","x","K2"),row("007","x","K3")));
    applyAll();
    assertEquals(1,links(source,A));
    // The same doubt asks a second time, in the list where the person already met it.
    var second=open(doubts,who);
    assertEquals(page.get("listId"),second.get("listId"));
    assertEquals(List.of(2),second.get("items").valueStream().filter(i->"OPEN".equals(str(i,"state"))).map(i->i.get("rows").intValue()).toList());
    // Back to the earlier value after a change: the preceding load does not match, so it asks.
    source.load(List.of(row("008","x","K1")));
    source.load(List.of(row("007","x","K1")));
    applyAll();
    assertEquals(0,links(source,A));
  }

  private static org.springframework.mock.web.MockHttpServletRequest http(String tenant,Set<String> capabilities,
      Set<String> labels,String body)throws Exception{
    var request=new org.springframework.mock.web.MockHttpServletRequest();
    TestAuthorization.bind(request,"p","HUMAN",capabilities);
    var runtime=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    var now=java.time.Instant.now();
    var known=capabilities.stream().map(c->new AuthorizationPolicy.CapabilityDescriptor(c,"READ",c,
        Set.of(PrincipalContext.ActorType.HUMAN))).toList();
    var grants=capabilities.stream().map(c->new AuthorizationPolicy.Grant("allow:"+c,c,tenant,"p",null,null,
        now.minusSeconds(60),now.plusSeconds(3600),
        new AuthorizationPolicy.GrantConstraints("ALLOW",null,null,null,Map.of(),labels,null,null,Set.of(),null))).toList();
    TestAuthorization.install(runtime,new AuthorizationPolicy.PolicyBundle("fixture",2,now,known,grants));
    request.setContent(body.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    return request;
  }

  private static jakarta.servlet.http.HttpServletRequest received(jakarta.servlet.http.HttpServletRequest request){
    request.setAttribute(ObjectSearchReceiptFilter.class.getName()+".verifiedReceipt",ObjectSearchReceiptFilter.DOUBTS_PATH);
    return request;
  }

  @Test void requestsAndRepliesFollowTheContractUnderRealGrants()throws Exception{
    var source=new CodelistDoubtFixture(db,tx,new CodelistPendingRepository(db,KEY),"tenant-a","OPEN","OPEN");
    source.load(List.of(row("007 "+"x".repeat(600),"x","2024-01-01")));
    var api=new CodelistDoubtsApi(doubts());
    var both=Set.of(CodelistDoubts.READ,CodelistDoubts.DECIDE);
    var schema=LotContract.read(new String(getClass().getResourceAsStream(
        "/codelist-doubts/ouf.codelist-doubts.v1.schema.json").readAllBytes(),java.nio.charset.StandardCharsets.UTF_8));
    var validator=new FrozenContractValidator(JSON);
    String ask="{\"contract\":\"ouf.codelist-doubts.v1\"}";
    var reply=api.read(http("tenant-a",both,Set.of("OPEN"),ask));
    assertEquals(200,reply.getStatusCode().value());
    var page=(JsonNode)reply.getBody();
    validator.validateFragment(schema,"page",page);
    assertEquals(1,page.get("values").intValue());
    assertEquals(512,str(page.at("/items/0"),"value").length());
    var command=JSON.createObjectNode().put("contract","ouf.codelist-doubts.v1").put("listId",str(page,"listId")).put("page",1)
        .put("commandKey",UUID.randomUUID().toString());
    command.putArray("choices").addObject().put("doubtId",str(page.at("/items/0"),"doubtId")).put("iri",A);
    assertEquals(403,api.approve(http("tenant-a",Set.of(CodelistDoubts.READ),Set.of("OPEN"),command.toString())).getStatusCode().value());
    for(int i=0;i<2;i++){
      var approved=(JsonNode)api.approve(http("tenant-a",both,Set.of("OPEN"),command.toString())).getBody();
      validator.validateFragment(schema,"approved",approved);
      assertEquals(1,approved.get("saved").intValue());
    }
    source.revoke();
    command.remove(List.of("commandKey","choices"));
    var after=(JsonNode)api.read(http("tenant-a",both,Set.of("OPEN"),command.toString())).getBody();
    validator.validateFragment(schema,"page",after);
    assertEquals("WITHDRAWN",str(after.at("/items/0"),"state"));
    for(String bad:List.of("","[]","{}","{\"contract\":\"ouf.codelist-doubts.v1\",\"page\":1}","{\"contract\":\"ouf.codelist-doubts.v1\",\"all\":true}"))
      assertEquals(422,api.read(http("tenant-a",both,Set.of("OPEN"),bad)).getStatusCode().value(),bad);
    var forged=http("tenant-a",both,Set.of("OPEN"),ask);
    forged.addHeader("X-Principal-Type","HUMAN");
    assertEquals(400,api.read(forged).getStatusCode().value());
    // The chat's answer needs the receipt of the Gateway, also for a person with the permission.
    var count=Set.of(CodelistDoubts.COUNT);
    assertEquals(403,api.summary(http("tenant-a",count,Set.of("OPEN"),"{\"view\":\"SUMMARY\"}")).getStatusCode().value());
    for(String bad:List.of("{}","{\"view\":\"ALL\"}","{\"view\":\"NOTICE\",\"page\":1}","{\"view\":null}"))
      assertEquals(422,api.summary(received(http("tenant-a",count,Set.of("OPEN"),bad))).getStatusCode().value(),bad);
    assertEquals(200,api.summary(received(http("tenant-a",count,Set.of("OPEN"),"{\"view\":\"NOTICE\"}"))).getStatusCode().value());
    var broken=mock(CodelistDoubts.class);
    when(broken.read(any(),any(),any())).thenThrow(new org.springframework.dao.QueryTimeoutException("x"));
    var wait=new CodelistDoubtsApi(broken).read(http("tenant-a",both,Set.of("OPEN"),ask));
    assertEquals(503,wait.getStatusCode().value());
    assertEquals("5",wait.getHeaders().getFirst("Retry-After"));
  }

  @Test void doubtsOfAnEarlierEngineStayReadableAndNeverClaimToBeComplete()throws Exception{
    var doubts=doubts();
    for(boolean earlier:new boolean[]{false,true}){
      var source=source();
      if(earlier){
        var codelist=(ObjectNode)source.bundle.at("/include/0/codelist");
        ((ObjectNode)codelist.get("rule")).set("engineHash",CodelistV3Test.vector("13-earlier-engine").at("/published/rule/engineHash"));
        codelist.put("ruleHash",hash(codelist.get("rule")));
        source.install();
      }
      source.load(List.of(row("x","y","2024-01-01")));
      var item=open(doubts,person(source.tenant,"p")).at("/items/0");
      assertEquals("OPEN",str(item,"state"));
      assertEquals(List.of(A,B),item.get("options").valueStream().map(o->str(o,"iri")).toList());
      assertEquals(!earlier,item.get("complete").booleanValue());
    }
  }

  @Test void switchedOffNothingExists(){
    var runner=new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        .withUserConfiguration(CodelistDoubts.class,CodelistDoubtsApi.class,CodelistDoubtWorker.class);
    runner.withPropertyValues("ouf.udp.codelist-v3-enabled=true","ouf.udp.deferred-visibility.enabled=true")
        .run(context->assertTrue(context.getBeansOfType(CodelistDoubtsApi.class).isEmpty()
            && context.getBeansOfType(CodelistDoubtWorker.class).isEmpty()));
  }
}
