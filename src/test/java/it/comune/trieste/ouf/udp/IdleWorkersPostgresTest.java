package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static it.comune.trieste.ouf.udp.LotContract.JSON;
import java.lang.reflect.*;
import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.*;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

/** A steady-state minute at the declared default cadences. No sleeps, startup
 * probes, driver transaction control, or external dependencies in the sample. */
class IdleWorkersPostgresTest extends LotPostgresContext {
  @Autowired JdbcClient admin;
  @Autowired Flyway flyway;
  private JdbcClient db;
  private TransactionTemplate tx;
  private final AtomicInteger statements=new AtomicInteger();

  // Count executions, including updates and unsuccessful claims. A worker that
  // catches a SQL failure must not make the measurement look cheaper.
  private <T> T count(Class<T> type,T target){
    return type.cast(Proxy.newProxyInstance(getClass().getClassLoader(),new Class<?>[]{type},(proxy,method,args)->{
      try{
        if(target instanceof Statement && method.getName().startsWith("execute"))statements.incrementAndGet();
        var result=method.invoke(target,args);
        if(result instanceof PreparedStatement p && target instanceof Connection)return count(PreparedStatement.class,p);
        if(result instanceof Statement s && target instanceof Connection)return count(Statement.class,s);
        return result;
      }catch(InvocationTargetException error){
        if(error.getCause() instanceof SQLException sql)throw new AssertionError(sql);
        throw error.getCause();
      }
    }));
  }

  @Test void queriesPerIdleMinuteDoNotGrowWithCompletedWork() throws Exception {
    try(var isolated=new IsolatedPostgres(admin,flyway)){
      isolated.migrate(true);
      try(var connection=isolated.source.getConnection()){
        var source=new SingleConnectionDataSource(count(Connection.class,connection),true);
        db=JdbcClient.create(source);
        tx=new TransactionTemplate(new DataSourceTransactionManager(source));
        db.sql("set jit=off").update();
        db.sql("update ouf_udp.lake_maintenance_schedule set next_run_at=now()+interval '1 day'").update();
        var pending=new CodelistPendingRepository(db,CodelistDoubtFixture.KEY);
        var fixture=new CodelistDoubtFixture(db,tx,pending,"tenant-a","OPEN","OPEN");
        var empty=minute(pending);
        seed(fixture,1,1);
        var one=minute(pending);
        seed(fixture,2,5000);
        db.sql("analyze").update();
        var many=minute(pending);
        // V91: three queue checks and one claim, each with its local plan settings.
        assertThat(empty).containsEntry("CodelistRecoveryOutbox",8*60)
            .containsEntry("PublishedResolutionLoop",60);
        assertThat(one).isEqualTo(empty);
        assertThat(many).isEqualTo(empty);
        assertThat(db.sql("select count(*) from ouf_udp.materialization_job where state='SUCCEEDED'")
            .query(Integer.class).single()).isEqualTo(5000);
      }
    }
  }

  private void seed(CodelistDoubtFixture fixture,int first,int last){
    db.sql("""
        with h as (
          insert into ouf_udp.handoff_intake(handoff_id,ingestion_run_id,ingestion_id,source_id,type_code,
            source_object_id,content_hash,payload_json,receipt_ref,state)
          select 'done-'||i,'run','ingestion','source','record',i::text,'hash-'||i,'{}','receipt-'||i,'PROCESSED'
          from generate_series(:first,:last) i returning handoff_id)
        insert into ouf_udp.materialization_job(job_id,handoff_id,state,attempts)
          select gen_random_uuid(),handoff_id,'SUCCEEDED',1 from h
        """).param("first",first).param("last",last).update();
    db.sql("""
        insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot,state)
        select gen_random_uuid()::text,:p,:r,jsonb_build_object('sequenceNo',i),'PROMOTED'
        from generate_series(:first,:last) i
        """).param("first",first).param("last",last).param("p",fixture.partition).param("r",fixture.ref).update();
    db.sql("""
        insert into ouf_udp.codelist_fetch(id,route,request,state)
        select 'done-'||i,'READ','{}','INSTALLED' from generate_series(:first,:last) i
        """).param("first",first).param("last",last).update();
    db.sql("""
        insert into ouf_udp.codelist_recheck(id,tenant_id,source_id,bundle_ref,field,iri,checked_hash,signalled,target_ref)
        select gen_random_uuid(),:t,:s,:r,'field-'||i,'urn:fixture:code','hash',false,:r
        from generate_series(:first,:last) i
        """).param("first",first).param("last",last).param("t",fixture.tenant)
        .param("s",fixture.source).param("r",fixture.ref).update();
  }

  private record Poll(int turns,Runnable work){}
  private static void poll(Map<String,Poll> polls,Class<?> type,Runnable work){
    var schedule=Arrays.stream(type.getDeclaredMethods()).map(m->m.getAnnotation(Scheduled.class))
        .filter(Objects::nonNull).findFirst().orElseThrow();
    long delay=schedule.fixedDelay();
    if(delay<0)delay=Long.parseLong(new MockEnvironment().resolveRequiredPlaceholders(schedule.fixedDelayString()));
    assertThat(60_000%delay).isZero();
    polls.put(type.getSimpleName(),new Poll((int)(60_000/delay),work));
  }

  private Map<String,Integer> minute(CodelistPendingRepository pending) throws Exception {
    var polls=new LinkedHashMap<String,Poll>();
    var contract=new LotContract(new FrozenContractValidator(JSON));
    var promotion=new LotPromotion(db,tx,contract,null,null,null);
    promotion.closure=new LotClosure(db,tx);
    promotion.pending=pending;
    var ahead=new LotAhead(db,tx,promotion);
    ahead.enabled=true;
    poll(polls,LotPromotion.class,promotion::tick);
    poll(polls,LotAhead.class,ahead::cycle);
    poll(polls,LotCompatibility.class,new LotCompatibility(null,contract,null,db,tx)::installNext);
    poll(polls,LotReferenceFeed.class,new LotReferenceFeed(db,tx,new MockEnvironment()
        .withProperty("ouf.udp.deferred-visibility.enabled","true"))::tick);
    var outbox=new CodelistRecoveryOutbox(db,tx,null,contract,null,CodelistExchange.RECHECK.path());
    outbox.v2Enabled=outbox.v3Enabled=true;
    poll(polls,CodelistRecoveryOutbox.class,outbox::tick);
    var fetch=new CodelistFetch(db,tx,null);
    fetch.v2Enabled=fetch.v3Enabled=true;
    poll(polls,CodelistFetch.class,fetch::tick);
    poll(polls,CodelistLotRecovery.class,new CodelistLotRecovery(db,tx,contract)::tick);
    poll(polls,CodelistRegroup.class,new CodelistRegroup(db,tx,pending)::tick);
    // tick dispatches asynchronously. Count the single idle step on the measured connection.
    var doubts=new CodelistDoubtWorker(db,tx,null);
    poll(polls,CodelistDoubtWorker.class,()->assertThat(doubts.step(200)).isFalse());
    var jobs=new ResolutionRepository(db,JSON,null);
    var resolution=new PublishedResolutionLoop(jobs,null,null,null,null,null,db,tx);
    poll(polls,PublishedResolutionLoop.class,resolution::tick);
    var dependencies=new PublicationDependencyRecovery(db,128,86_400_000);
    poll(polls,PublicationDependencyRecovery.class,dependencies::reportOverdue);
    var relations=new RelationshipReconciliation(db,JSON,null);
    poll(polls,RelationshipReconciliationLoop.class,()->tx.executeWithoutResult(status->relations.tick()));
    var schedules=new LakeMaintenanceRepository(db);
    poll(polls,LakeMaintenanceWorker.class,()->assertThat(schedules.claim("idle",Duration.ofMinutes(15))).isEmpty());
    var shadow=new LakeShadowRebuildService(db,new org.springframework.beans.factory.support.DefaultListableBeanFactory()
        .getBeanProvider(LakeObjectStoragePort.class),JSON);
    poll(polls,LakeShadowRebuildWorker.class,()->{
      shadow.reportOverdue();
      assertThat(shadow.claim("idle",900)).isEmpty();
    });
    poll(polls,LakeOriginals.class,new LakeOriginals(db,tx,null,null,365,"AUDIT",60)::poll);
    var state=new OpenDataState(new LotServing(db),OpenDataFixture.config(Map.of("tenant","tenant-a")));
    var open=new OpenDataWorker(new OpenDataRows(tx,state,contract,null,null),tx,null);
    poll(polls,OpenDataWorker.class,()->{
      open.expire();
      assertThat(open.claim()).isNull();
      assertThat(open.clean()).isFalse();
    });

    var result=new LinkedHashMap<String,Integer>();
    polls.forEach((name,poll)->{
      int total=0;
      for(int turn=0;turn<poll.turns();turn++){
        statements.set(0);
        poll.work().run();
        assertThat(statements.get()).as("%s turn %s",name,turn).isPositive();
        total+=statements.get();
      }
      result.put(name,total);
    });
    // V92 also indexes the HUMAN list. This is on demand, never a timer.
    var review=new MaterializationRecoveryService(db,JSON,null,tx,"");
    var human=new TrustedHumanContext("HUMAN","operator","tenant-a",Set.of(MaterializationRecoveryService.CAPABILITY),"d","c");
    statements.set(0);
    assertThat(review.list(10,null,human,r->true).items()).isEmpty();
    assertThat(statements.get()).isOne();
    System.out.printf("UDP idle SQL/min %s total=%d, V92 list SQL/request=%d%n",result,
        result.values().stream().mapToInt(Integer::intValue).sum(),statements.get());
    return result;
  }
}
