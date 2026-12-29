package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.CodelistDoubtFixture.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.concurrent.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
class CodelistRecheckPostgresTest extends LotPostgresContext {
  private static final String ACTIVE="('READY','RUNNING','PROBE','PROBING')";
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired CanonicalMaterializer materializer;
  @Autowired Flyway flyway;

  private CodelistDoubtFixture source()throws Exception{
    var source=new CodelistDoubtFixture(db,tx,new CodelistPendingRepository(db,KEY),UUID.randomUUID().toString(),"OPEN","OPEN");
    // The first publication compares with an earlier rule. The one of the vector arrives with publish().
    rule(source,"prior");
    source.install();
    return source;
  }

  private static void rule(CodelistDoubtFixture source,String name){
    var leaf=(ObjectNode)source.bundle.at("/include/0/codelist");
    leaf.put("ruleHash",name==null?hash(leaf.get("rule")):hash(name));
  }
  private static void publish(CodelistDoubtFixture source,String name){
    rule(source,name);
    source.install();
  }

  private static void publishThird(CodelistDoubtFixture source){
    ((ObjectNode)source.bundle.at("/include/0/codelist/rule")).put("edition","8");
    publish(source,null);
  }

  /**
   * The database is shared and the waits of an operation run in real time: on a slow machine the work left by an
   * earlier test falls due again and takes the cycles of this one.
   */
  @BeforeEach void nothingLeftFromOtherTests(){
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("update ouf_udp.codelist_recovery_operation set state='STALE_TARGET' where state in "+ACTIVE).update();
      db.sql("update ouf_udp.codelist_recheck set state='SETTLED',signalled=false").update();
    });
  }

  private void load(CodelistDoubtFixture source,int doubts){
    var rows=new ArrayList<Row>();
    for(int i=0;i<doubts;i++)rows.add(new Row(UUID.randomUUID(),"%03d".formatted(i%500),"x","2024-01-01",AB));
    source.load(rows);
    db.sql("""
        insert into ouf_udp.lot_delivery(handoff_id,candidate_id,receipt,item,payload,raw_id,idempotency_key,key_digest,row_ref,occurrence_key,root_id)
        select s.handoff_id,s.visible_hash,gen_random_uuid(),'{}',jsonb_build_object('rawObjectRef','sha256:'||repeat('a',64)),:raw,
          s.handoff_id,s.handoff_id,s.handoff_id,s.handoff_id,s.handoff_id
        from ouf_udp.codelist_property_state s where s.visible_hash=:h
        """).param("raw",source.raw()).param("h",source.visible).update();
  }

  /** The rule of a source cannot be read when it is not in the list: its operations stay READY and wait. */
  private CodelistRecoveryOutbox worker(CodelistDoubtFixture... readable)throws Exception{
    var contract=mock(LotContract.class);
    contract.codes=mock(CodelistIndexCache.class);
    contract.pending=new CodelistPendingRepository(db,KEY);
    when(contract.codes.load(any(),any(),any())).thenThrow(PublicationAccessFailure.network());
    for(var source:readable){
      var rule=source.vector.at("/published/rule");
      var reader=mock(CodelistValueVerifier.class);
      when(reader.resolveV2(any())).thenAnswer(call->{
        ObjectNode proof=CodelistV3Test.vector("08-intersection").at("/cases/0/expected").deepCopy();
        for(var k:List.of("ruleId","ruleVersion","indexHash","revisionId","target","dependsOn"))proof.set(k,rule.get(k));
        proof.set("originals",call.getArgument(0));
        return proof.put("ruleHash",hash(rule));
      });
      doReturn(reader).when(contract.codes).load(argThat(b->b!=null && source.source.equals(b.at("/scope/sourceId").asText())),any(),any());
    }
    var outbox=new CodelistRecoveryOutbox(db,tx,null,contract,materializer,CodelistExchange.RECHECK.path());
    outbox.v1Enabled=false;
    outbox.v3Enabled=true;
    return outbox;
  }

  private long operations(CodelistDoubtFixture source,String which){
    return db.sql("""
        select count(*) from ouf_udp.codelist_recovery_operation r join ouf_udp.codelist_pending_occurrence o on o.id=r.occurrence_id
        join ouf_udp.codelist_property_state s on s.id=o.property_id where s.source_id=:s and (%s)
        """.formatted(which)).param("s",source.source).query(Long.class).single();
  }
  private long active(CodelistDoubtFixture source){return operations(source,"r.state in "+ACTIVE+" and r.target_ref='"+source.ref+"'");}
  private long answered(CodelistDoubtFixture source){
    return operations(source,"exists(select from ouf_udp.codelist_recovery_effect e where e.effect_key=r.effect_key)");
  }
  private String states(CodelistDoubtFixture source){
    return db.sql("select coalesce(string_agg(distinct state,',' order by state),'') from ouf_udp.codelist_recheck where source_id=:s")
        .param("s",source.source).query(String.class).single();
  }
  private boolean busy(){
    return db.sql("select exists(select from ouf_udp.codelist_recheck where signalled or state='COMPARING')").query(Boolean.class).single();
  }
  private void settle(CodelistRecoveryOutbox worker){
    for(int i=0;i<500 && busy();i++)worker.tick();
    assertThat(busy()).isFalse();
  }
  private void due(CodelistDoubtFixture source,String when){
    db.sql("""
        update ouf_udp.codelist_recovery_operation r set due=clock_timestamp()+cast(:w as interval) from ouf_udp.codelist_recheck g
        where g.id=r.recheck_id and g.source_id=:s and r.state='READY'
        """).param("w",when).param("s",source.source).update();
  }

  /** Rows of the module read by one cycle. */
  private long read(CodelistRecoveryOutbox worker){
    return tx.execute(status->{
      long before=counted();
      worker.tick();
      return counted()-before;
    });
  }
  private String where(CodelistRecoveryOutbox worker){
    String tables="""
        select coalesce(string_agg(relname||'='||(seq_tup_read+coalesce(idx_tup_fetch,0)),', ' order by relname),'')
        from pg_stat_xact_user_tables where schemaname='ouf_udp' and seq_tup_read+coalesce(idx_tup_fetch,0)>0
        """;
    return tx.execute(status->{
      worker.tick();
      return db.sql(tables).query(String.class).single();
    });
  }
  private long counted(){
    return db.sql("select sum(seq_tup_read+coalesce(idx_tup_fetch,0))::bigint from pg_stat_xact_user_tables where schemaname='ouf_udp'")
        .query(Long.class).single();
  }

  @Test void anIdleCycleReadsTheSameRowsWhateverIsOpen()throws Exception{
    var worker=worker();
    var few=source();
    load(few,20);
    for(int i=0;i<10;i++)worker.tick();
    long small=idle(worker);
    var many=source();
    load(many,1500);
    for(int i=0;i<10;i++)source();
    for(int i=0;i<10;i++)worker.tick();
    for(var statistics:List.of("as they are","fresh")){
      if("fresh".equals(statistics))db.sql("analyze").update();
      long large=idle(worker);
      assertThat(large).as("rows read with 1520 open doubts, %s with 20, statistics %s: %s",small,statistics,where(worker))
          .isLessThan(small+100);
    }
    // A suspended group is looked at in turn, one window for each cycle, however long it is.
    db.sql("update ouf_udp.codelist_recheck set state='WAITING' where source_id=:s").param("s",many.source).update();
    long suspended=0;
    for(int i=0;i<4;i++)suspended=Math.max(suspended,read(worker));
    assertThat(suspended).as("rows read looking at a suspended group").isLessThan(small+10L*CodelistRecheck.WINDOW);
  }
  /** The fixed part of a cycle. Groups suspended by anyone on the same database take turns in the others. */
  private long idle(CodelistRecoveryOutbox worker){
    long least=Long.MAX_VALUE;
    for(int i=0;i<4;i++)least=Math.min(least,read(worker));
    return least;
  }

  /** Start with real, empty catalog statistics regardless of which test used the shared database last. */
  @Test void unrelatedInstallationsAndFutureWorkWithAbsentStaleAndFreshStatistics()throws Exception{
    String url=System.getenv("OUF_UDP_DB_URL"),name="recheck_"+UUID.randomUUID().toString().replace("-","");
    db.sql("create database "+name).update();
    try{
      var source=new DriverManagerDataSource(url.substring(0,url.lastIndexOf('/')+1)+name,
          System.getenv("OUF_UDP_DB_USER"),System.getenv("OUF_UDP_DB_PASSWORD"));
      var isolated=new CodelistRecheckPostgresTest();
      isolated.db=JdbcClient.create(source);
      isolated.tx=new TransactionTemplate(new DataSourceTransactionManager(source));
      Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("90").load().migrate();
      var existing=isolated.source();
      isolated.load(existing,1);
      Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).load().migrate();
      isolated.measureInstallations(existing);
    }finally{
      db.sql("drop database "+name+" with (force)").update();
    }
  }

  private void measureInstallations(CodelistDoubtFixture existing)throws Exception{
    assertThat(latest(existing)).isEqualTo(existing.ref);
    var pending=source();
    load(pending,1);
    publish(pending,null);
    var waiting=source();
    load(waiting,1);
    publish(waiting,null);
    db.sql("update ouf_udp.lot_partition set denied=true where id=:p").param("p",waiting.partition).update();
    var worker=worker();
    settle(worker);
    due(pending,"1 day");
    assertThat(active(pending)).isOne();
    assertThat(states(waiting)).isEqualTo("WAITING");
    var other=source();
    // Keep autoanalyze out until both populations have been measured.
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      long small=read(worker);
      long oneClaim=claimCost(worker,pending,status);
      for(String statistics:List.of("absent","stale","fresh")){
        if("absent".equals(statistics)){
          unrelated(existing,false);
          load(other,1200);
          assertThat(db.sql("""
              insert into ouf_udp.codelist_recovery_operation(id,occurrence_id,expected_version,target_ref,effect_key,incident_key,due)
              select gen_random_uuid(),o.id,o.version,s.bundle_ref,o.id::text,'future',clock_timestamp()+interval '1 day'
              from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
              where s.source_id=:s
              """).param("s",other.source).update()).isEqualTo(1200);
          assertThat(db.sql("""
              select count(*) from pg_stats where schemaname='ouf_udp'
                and tablename in ('lot_installation','lot_profile','lot_delivery')
              """).query(Integer.class).single()).isZero();
        }else{
          db.sql("analyze ouf_udp.lot_installation,ouf_udp.lot_profile,ouf_udp.lot_attestation,ouf_udp.lot_delivery,"
              +"ouf_udp.codelist_pending_occurrence,ouf_udp.codelist_property_state,ouf_udp.codelist_recovery_operation,"
              +"ouf_udp.codelist_recheck").update();
          if("stale".equals(statistics))unrelated(existing,true);
        }
        settle(worker);
        assertThat(latest(existing)).isEqualTo(existing.ref);
        // Every position of verify, including the unit with a long installation history.
        for(int i=0;i<5;i++){
          long rows=read(worker);
          assertThat(rows).as("idle with WAITING, statistics %s, baseline %s",statistics,small).isLessThan(small+100);
          assertThat(states(waiting)).isEqualTo("WAITING");
          assertThat(busy()).isFalse();
        }
        assertThat(claimCost(worker,pending,status)).as("claim, statistics %s",statistics).isLessThan(oneClaim+100);
      }
    });
  }

  private String latest(CodelistDoubtFixture source){
    return db.sql("select target_ref from ouf_udp.codelist_latest where bundle_ref=:r")
        .param("r",source.ref).query(String.class).single();
  }

  private long claimCost(CodelistRecoveryOutbox worker,CodelistDoubtFixture pending,org.springframework.transaction.TransactionStatus status){
    var beforeClaim=status.createSavepoint();
    due(pending,"-1 hour");
    long before=counted();
    var next=worker.claim();
    long reads=counted()-before;
    assertThat(next.work()).isNotNull();
    assertThat(next.work().request().path("sourceId").asText()).isEqualTo(pending.source);
    status.rollbackToSavepoint(beforeClaim);
    status.releaseSavepoint(beforeClaim);
    return reads;
  }

  private void unrelated(CodelistDoubtFixture existing,boolean sameUnit){
    // Older revisions of the same unit, or installations of entirely different sources.
    String prefix=sameUnit?"earlier-":"foreign-";
    assertThat(db.sql("""
        insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,enabled,outcome_contract)
        select ref,p.tenant_id,src,
          jsonb_set(jsonb_set(jsonb_set(p.bundle,'{scope,bundleRef}',to_jsonb(ref)),
            '{scope,sourceId}',to_jsonb(src)),'{configRevision}','1'),true,p.outcome_contract
        from ouf_udp.lot_profile p cross join lateral (
          select :prefix||n ref,case when :same then p.source_id else 'other-'||n end src from generate_series(1,1200) n
        ) copies where p.bundle_ref=:r
        """).param("r",existing.ref).param("same",sameUnit).param("prefix",prefix).update()).isEqualTo(1200);
    db.sql("""
        insert into ouf_udp.lot_attestation(tenant_id,source_id,bundle_ref,candidate_hash,publication_hash,
          bundle_hash,configuration_hash,config_revision,capabilities,expires_at)
        select tenant_id,source_id,bundle_ref,'candidate','publication',bundle->>'bundleHash',bundle->>'configurationHash',
          1,'{}',clock_timestamp()+interval '1 day' from ouf_udp.lot_profile where bundle_ref like :pattern
        """).param("pattern",prefix+"%").update();
    assertThat(db.sql("""
        insert into ouf_udp.lot_installation(bundle_ref,attestation_ref,ingestion_attestation)
        select bundle_ref,attestation_ref,'synthetic' from ouf_udp.lot_attestation where bundle_ref like :pattern
        """).param("pattern",prefix+"%").update()).isEqualTo(1200);
  }

  @Test void probeFollowsOnlyTheExactDurableRequest()throws Exception{
    var source=source();
    load(source,1);
    publish(source,null);
    settle(worker());
    var request=LotContract.read(db.sql("""
        select b.request::text from ouf_udp.codelist_recovery_outbox b
        join ouf_udp.codelist_recovery_operation r on r.id=b.operation_id where r.target_ref=:ref
        """).param("ref",source.ref).query(String.class).single());
    var body=JSON.createObjectNode().put("action","PROBE").put("operation","READ").put("dependency","UDP").put("fence",73);
    body.putObject("pin");
    body.set("request",request);
    var route=CodelistExchange.PROBE_READ;
    route.request(body);
    var api=new CodelistReadApi(null,db,tx);
    for(String state:List.of("REVOKED","DELETED","SUPERSEDED","STALE_TARGET")){
      tx.executeWithoutResult(status->{
        status.setRollbackOnly();
        if("STALE_TARGET".equals(state))
          db.sql("update ouf_udp.codelist_recovery_operation set state='STALE_TARGET',fence=fence+1 where target_ref=:r")
              .param("r",source.ref).update();
        else if("REVOKED".equals(state))
          db.sql("update ouf_udp.lot_profile set revoked=true where bundle_ref=:r").param("r",source.ref).update();
        else
          db.sql("update ouf_udp.codelist_pending_occurrence set status=:state,version=version+1 where id=:id")
              .param("state",state).param("id",UUID.fromString(str(request,"occurrenceId"))).update();
        var reply=api.lookup(route,body);
        route.response(body,reply);
        assertThat(reply.path("status").asText()).isEqualTo(state);
        assertThat(reply.path("healthy").booleanValue()).isFalse();
        assertThat(reply.path("fence").asLong()).isEqualTo(73);
        var different=body.deepCopy();
        ((ObjectNode)different.at("/request/target")).put("generation",hash("other"));
        route.request(different);
        assertThatThrownBy(()->api.lookup(route,different))
            .isInstanceOfSatisfying(org.springframework.web.server.ResponseStatusException.class,
                error->assertThat(error.getStatusCode().value()).isEqualTo(409));
      });
    }
  }

  @Test void anotherRuleAnswersEveryDoubtOnce()throws Exception{
    var source=source();
    var other=source();
    load(source,40);
    load(other,3);
    var worker=worker(source);
    settle(worker);
    assertThat(states(source)).isEqualTo("SETTLED");
    assertThat(operations(source,"true")).isZero();
    // The same rule in another publication changes nothing.
    publish(source,"prior");
    settle(worker);
    assertThat(operations(source,"true")).isZero();
    publish(source,null);
    for(int i=0;i<60;i++)worker(source).tick();
    settle(worker);
    assertThat(operations(source,"true")).isEqualTo(40);
    assertThat(answered(source)).isEqualTo(40);
    assertThat(operations(other,"true")).isZero();
    // Doubts still open have now been compared with the new rule: their next change is found again.
    long open=source.groups()==0?0:db.sql("""
        select count(*) from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
        where s.source_id=:s and o.status='OPEN'
        """).param("s",source.source).query(Long.class).single();
    publishThird(source);
    settle(worker());
    assertThat(active(source)).isEqualTo(open);
  }

  @Test void aRestartAndTwoInstancesNeitherLoseNorRepeat()throws Exception{
    var source=source();
    load(source,300);
    settle(worker());
    publish(source,null);
    worker().tick();
    assertThat(active(source)).isBetween(1L,20L);
    assertThat(states(source)).isEqualTo("COMPARING");
    try(var pool=Executors.newFixedThreadPool(2)){
      var both=new ArrayList<Future<?>>();
      for(int n=0;n<2;n++)both.add(pool.submit(()->{
        // Every cycle is a new process.
        for(int i=0;i<200 && busy();i++)worker().tick();
        return null;
      }));
      for(var one:both)one.get();
    }
    settle(worker());
    assertThat(active(source)).isEqualTo(300);
    assertThat(operations(source,"true")).isEqualTo(300);
  }

  @Test void aLaterPublicationReplacesWorkThatStillWaits()throws Exception{
    var source=source();
    load(source,30);
    publish(source,null);
    settle(worker());
    due(source,"1 day");
    publishThird(source);
    settle(worker());
    assertThat(operations(source,"r.state='STALE_TARGET'")).isEqualTo(30);
    assertThat(active(source)).isEqualTo(30);
  }

  @Test void revocationClosesWorkEvenWhenItsDateIsFar()throws Exception{
    var source=source();
    load(source,30);
    publish(source,null);
    settle(worker());
    due(source,"1 day");
    db.sql("update ouf_udp.lot_profile set revoked=true where bundle_ref=:r").param("r",source.ref).update();
    settle(worker());
    assertThat(operations(source,"r.state='STALE_TARGET'")).isEqualTo(30);
    assertThat(operations(source,"r.state in "+ACTIVE)).isZero();
    var after=worker(source);
    for(int i=0;i<5;i++)after.tick();
    assertThat(answered(source)).isZero();
  }

  @Test void withdrawalStopsEffects()throws Exception{
    var source=source();
    load(source,5);
    settle(worker());
    publish(source,null);
    source.revoke();
    var worker=worker(source);
    for(int i=0;i<10;i++)worker.tick();
    assertThat(answered(source)).isZero();
    assertThat(states(source)).isEqualTo("WAITING");
  }

  @Test void aBlockedSourceWaitsWithoutHoldingTheOthersAndResumes()throws Exception{
    var blocked=source();
    var free=source();
    load(blocked,60);
    load(free,4);
    publish(blocked,null);
    settle(worker());
    due(blocked,"-1 hour");
    // Without its evidence, which only the conflict of a vertical API can write.
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("insert into ouf_udp.api_source_block(tenant_id,source_id,evidence_handoff) values(:t,:s,'synthetic')")
          .param("t",blocked.tenant).param("s",blocked.source).update();
    });
    publish(free,null);
    var worker=worker(blocked,free);
    for(int i=0;i<30;i++)worker.tick();
    assertThat(answered(blocked)).isZero();
    assertThat(answered(free)).isEqualTo(4);
    assertThat(operations(blocked,"r.suspended")).isEqualTo(60);
    assertThat(states(blocked)).isEqualTo("WAITING");
    db.sql("delete from ouf_udp.api_source_block where source_id=:s").param("s",blocked.source).update();
    for(int i=0;i<150 && answered(blocked)<60;i++)worker.tick();
    assertThat(answered(blocked)).isEqualTo(60);
    assertThat(operations(blocked,"true")).isEqualTo(60);
  }

  @Test void whatReturnsWithoutASignalIsFoundInTurn()throws Exception{
    var source=source();
    load(source,3);
    settle(worker());
    db.sql("update ouf_udp.lot_partition set denied=true where id=:p").param("p",source.partition).update();
    publish(source,null);
    var worker=worker(source);
    settle(worker);
    assertThat(states(source)).isEqualTo("WAITING");
    assertThat(operations(source,"true")).isZero();
    db.sql("update ouf_udp.lot_partition set denied=false where id=:p").param("p",source.partition).update();
    for(int i=0;i<400 && answered(source)<3;i++)worker.tick();
    assertThat(answered(source)).isEqualTo(3);
  }

  @Test void aLostSignalIsRecoveredByTheRound()throws Exception{
    var source=source();
    load(source,3);
    settle(worker());
    publish(source,null);
    db.sql("update ouf_udp.codelist_recheck set signalled=false where source_id=:s").param("s",source.source).update();
    var worker=worker();
    for(int i=0;i<1000 && active(source)<3;i++)worker.tick();
    assertThat(active(source)).isEqualTo(3);
  }

  @Test void anotherVersionOfTheDoubtReplacesItsOperation()throws Exception{
    var source=source();
    load(source,3);
    publish(source,null);
    settle(worker());
    due(source,"1 day");
    db.sql("""
        update ouf_udp.codelist_pending_occurrence o set version=version+1 from ouf_udp.codelist_property_state s
        where s.id=o.property_id and s.source_id=:s
        """).param("s",source.source).update();
    settle(worker());
    assertThat(operations(source,"r.state='STALE_TARGET' and r.expected_version=1")).isEqualTo(3);
    // A later load closes the doubts and their operations. Its own have already been compared with the new rule.
    load(source,2);
    settle(worker());
    assertThat(operations(source,"r.state in "+ACTIVE)).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.codelist_recheck where source_id=:s").param("s",source.source)
        .query(Long.class).single()).isOne();
  }

  /** The same rows as the definition of V62, whatever the state of the source. */
  @Test void theTargetsAreThoseOfTheEarlierDefinition()throws Exception{
    String sql;
    try(var resource=getClass().getResourceAsStream("/db/lot/V62__codelist_v3_recheck.sql")){
      sql=new String(Objects.requireNonNull(resource).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8);
    }
    var before=sql.substring(sql.indexOf("create or replace view ouf_udp.codelist_target")).replace("ouf_udp.codelist_target ","ouf_udp.codelist_target_v62 ");
    var source=source();
    load(source,6);
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      db.sql(before).update();
      same(source,0);
      publish(source,null);
      same(source,6);
      db.sql("update ouf_udp.lot_partition set denied=true where id=:p").param("p",source.partition).update();
      same(source,0);
      db.sql("update ouf_udp.lot_partition set denied=false where id=:p").param("p",source.partition).update();
      db.sql("update ouf_udp.codelist_pending_occurrence set status='SUPERSEDED' where id=(select min(occurrence_id::text)::uuid from ouf_udp.codelist_target where source_id=:s)")
          .param("s",source.source).update();
      same(source,5);
      ((ObjectNode)source.bundle.at("/include/0")).put("dataAccessLabel","RESTRICTED");
      source.install();
      same(source,0);
      ((ObjectNode)source.bundle.at("/include/0")).put("dataAccessLabel","OPEN");
      source.install();
      same(source,5);
      source.revoke();
      same(source,0);
    });
  }
  private void same(CodelistDoubtFixture source,int rows){
    assertThat(db.sql("select count(*) from ouf_udp.codelist_target where source_id=:s").param("s",source.source).query(Integer.class).single()).isEqualTo(rows);
    for(var pair:List.of(List.of("codelist_target","codelist_target_v62"),List.of("codelist_target_v62","codelist_target")))
      assertThat(db.sql("select count(*) from (select * from ouf_udp.%s except select * from ouf_udp.%s) x".formatted(pair.toArray()))
          .query(Integer.class).single()).isZero();
  }
}
