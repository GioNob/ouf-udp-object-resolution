package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import java.util.*;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Adds the chosen links to the rows already published, one block for each transaction and without calling other services.
 * A crash loses only the block in progress. The remaining rows are always found again from their answers.
 */
@Component
@ConditionalOnProperty(name={"ouf.udp.codelist-doubts.enabled","ouf.udp.codelist-v3-enabled",
    "ouf.udp.deferred-visibility.enabled"},havingValue="true")
final class CodelistDoubtWorker {
  private static final org.slf4j.Logger log=org.slf4j.LoggerFactory.getLogger(CodelistDoubtWorker.class);
  private final JdbcClient db;
  private final TransactionTemplate tx,row;
  private final CanonicalMaterializer materializer;
  CodelistDoubtWorker(JdbcClient db,TransactionTemplate tx,CanonicalMaterializer materializer){
    this.db=db;this.tx=tx;this.materializer=materializer;
    row=new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager()));
    row.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
  }

  private final java.util.concurrent.ExecutorService thread=java.util.concurrent.Executors.newSingleThreadExecutor(
      Thread.ofPlatform().name("codelist-doubts").daemon().factory());
  private final java.util.concurrent.atomic.AtomicBoolean busy=new java.util.concurrent.atomic.AtomicBoolean();

  @jakarta.annotation.PreDestroy void close() throws InterruptedException {
    thread.shutdown();
    thread.awaitTermination(10,java.util.concurrent.TimeUnit.SECONDS);
  }

  @Scheduled(fixedDelayString="${ouf.udp.codelist-poll-ms:1000}")
  void tick(){
    if(thread.isShutdown() || !busy.compareAndSet(false,true))return;
    thread.execute(()->{
      try{for(int i=0;i<20 && step(200);i++);}
      catch(RuntimeException unavailable){log.warn("UDP_DOUBT_APPLICATION_INCOMPLETE");}
      finally{busy.set(false);}
    });
  }

  boolean step(int limit){
    return Boolean.TRUE.equals(tx.execute(status->{
      var next=db.sql("""
          select d.id,d.doubt_id,d.iri concept,d.tenant_id,d.source_id from ouf_udp.codelist_decision_work w
          join ouf_udp.codelist_decision d on d.id=w.decision_id where w.due<=clock_timestamp() order by w.due,d.id limit 1
          """).query().listOfRows();
      if(next.isEmpty())return false;
      var decision=next.getFirst();
      var id=(UUID)decision.get("id");
      boolean acquired=db.sql("""
          select pg_try_advisory_xact_lock(hashtextextended('api-source:'||jsonb_build_array(cast(:t as text),cast(:s as text))::text,0))
          """).param("t",decision.get("tenant_id")).param("s",decision.get("source_id")).query(Boolean.class).single();
      if(db.sql("select 1 from ouf_udp.codelist_decision_work where decision_id=:d and due<=clock_timestamp() for update skip locked")
          .param("d",id).query(Integer.class).optional().isEmpty())return true;
      if(!acquired){
        db.sql("update ouf_udp.codelist_decision_work set due=:due where decision_id=:d")
            .param("due",LotRetry.next(1,null)).param("d",id).update();
        return true;
      }
      var rows=db.sql("""
          select occurrence_id,version,tenant_id,source_id,field,iri,checked_hash,visible_hash,urban_id,handoff_id,source_revision
          from ouf_udp.codelist_question where doubt_id=:doubt and decision_id=:d and status='OPEN'
            and (apply_after is null or apply_after<=clock_timestamp()) limit :n
          """).param("doubt",decision.get("doubt_id")).param("d",id).param("n",limit).query().listOfRows();
      // Rows of one published lot are linked together. A record of a vertical API is a publication of its own.
      var groups=new LinkedHashMap<List<Object>,List<Map<String,Object>>>();
      for(var item:rows)groups.computeIfAbsent(Arrays.asList(item.get("field"),item.get("iri"),item.get("checked_hash"),
          item.get("visible_hash"),item.get("visible_hash")==null?item.get("occurrence_id"):null),k->new ArrayList<>()).add(item);
      for(var group:groups.values())attempt(id,(String)decision.get("concept"),group);
      schedule(id,decision.get("doubt_id"),rows.isEmpty());
      return true;
    }));
  }

  // One unusable row never holds back the others: a failing group is halved until only that row is put off.
  private void attempt(UUID decision,String concept,List<Map<String,Object>> rows){
    try{row.executeWithoutResult(savepoint->apply(decision,concept,rows));}
    catch(RuntimeException failure){
      if(rows.size()==1){
        log.warn("UDP_DOUBT_ROW_DEFERRED {}",failure.getClass().getSimpleName());
        defer(rows);
        return;
      }
      attempt(decision,concept,rows.subList(0,rows.size()/2));
      attempt(decision,concept,rows.subList(rows.size()/2,rows.size()));
    }
  }

  private void apply(UUID decision,String concept,List<Map<String,Object>> rows){
    var first=rows.getFirst();
    var origin=new CodelistRecoveryProjection.Origin(null,decision,
        read((String)CodelistDoubts.target(db,first).get("bundle")),(String)first.get("source_revision"));
    var linked=rows;
    if(first.get("visible_hash")==null)CodelistRecoveryProjection.publish(db,materializer,origin,first,concept);
    else{
      var objects=CodelistRecoveryProjection.publish(db,origin,rows,concept);
      linked=rows.stream().filter(item->objects.contains(item.get("urban_id"))).toList();
      var left=rows.stream().filter(item->!objects.contains(item.get("urban_id"))).toList();
      if(!left.isEmpty()){
        log.warn("UDP_DOUBT_ROW_DEFERRED count={}",left.size());
        defer(left);
      }
    }
    check(db.sql("""
        update ouf_udp.codelist_pending_occurrence o set status='RESOLVED',version=o.version+1,decision_id=:d
        from jsonb_to_recordset(cast(:rows as jsonb)) x(id uuid,version bigint)
        where o.id=x.id and o.version=x.version and o.status='OPEN'
        """).param("d",decision).param("rows",list(linked)).update()==linked.size());
  }

  private void defer(List<Map<String,Object>> rows){
    db.sql("""
        update ouf_udp.codelist_pending_occurrence o set apply_after=clock_timestamp()+interval '15 minutes'
        from jsonb_to_recordset(cast(:rows as jsonb)) x(id uuid) where o.id=x.id
        """).param("rows",list(rows)).update();
  }

  private static String list(List<Map<String,Object>> rows){
    var out=JSON.createArrayNode();
    for(var item:rows)out.addObject().put("id",item.get("occurrence_id").toString()).put("version",((Number)item.get("version")).longValue());
    return out.toString();
  }

  // Rows whose authority is only suspended keep the work. A revoked publication ends it.
  private void schedule(UUID id,Object doubt,boolean idle){
    if(idle && !db.sql("""
        select exists(select from ouf_udp.codelist_pending_occurrence o
          join ouf_udp.codelist_answer a on a.occurrence_id=o.id join ouf_udp.codelist_property_state s on s.id=o.property_id
          join ouf_udp.lot_profile p on p.bundle_ref=s.bundle_ref
          where o.pending_id=:doubt and o.status='OPEN' and a.decision_id=:d and not (p.revoked or %s))
        """.formatted(LotRetry.REVOKED.formatted("p"))).param("doubt",doubt).param("d",id).query(Boolean.class).single())
      db.sql("delete from ouf_udp.codelist_decision_work where decision_id=:d").param("d",id).update();
    else db.sql("update ouf_udp.codelist_decision_work set due=clock_timestamp()+cast(:wait as interval) where decision_id=:d")
        .param("wait",idle?"5 minutes":"0 seconds").param("d",id).update();
  }
}
