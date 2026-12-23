package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import java.util.*;

import org.springframework.beans.factory.annotation.Value;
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
  private final CodelistDoubts doubts;
  private final java.time.ZoneId zone;
  CodelistDoubtWorker(JdbcClient db,TransactionTemplate tx,CanonicalMaterializer materializer,CodelistDoubts doubts,
      @Value("${ouf.udp.codelist-doubts.zone:Europe/Rome}") String zone){
    this.db=db;this.tx=tx;this.materializer=materializer;this.doubts=doubts;this.zone=java.time.ZoneId.of(zone);
    row=new TransactionTemplate(Objects.requireNonNull(tx.getTransactionManager()));
    row.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
  }

  @Scheduled(fixedDelayString="${ouf.udp.codelist-poll-ms:1000}")
  void tick(){
    try{for(int i=0;i<20 && step(200);i++);}
    catch(RuntimeException unavailable){log.warn("UDP_DOUBT_APPLICATION_INCOMPLETE");}
  }

  @Scheduled(fixedDelayString="${ouf.udp.codelist-doubts.notice-poll-ms:600000}")
  void notice(){
    try{doubts.announce(java.time.LocalDate.now(zone));}
    catch(RuntimeException unavailable){log.warn("UDP_DOUBT_NOTICE_INCOMPLETE");}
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
      ApiQuarantineService.lockSource(db,(String)decision.get("tenant_id"),(String)decision.get("source_id"));
      if(db.sql("select 1 from ouf_udp.codelist_decision_work where decision_id=:d for update skip locked")
          .param("d",id).query(Integer.class).optional().isEmpty())return true;
      var rows=db.sql("""
          select occurrence_id,version,tenant_id,source_id,field,iri,checked_hash,visible_hash,urban_id,handoff_id,source_revision
          from ouf_udp.codelist_question where doubt_id=:doubt and decision_id=:d and status='OPEN'
            and (apply_after is null or apply_after<=clock_timestamp()) limit :n
          """).param("doubt",decision.get("doubt_id")).param("d",id).param("n",limit).query().listOfRows();
      var targets=new HashMap<List<Object>,Map<String,Object>>();
      for(var item:rows)try{
        row.executeWithoutResult(savepoint->apply(id,(String)decision.get("concept"),item,targets));
      }catch(RuntimeException failure){
        // One unusable row never holds back the others.
        log.warn("UDP_DOUBT_ROW_DEFERRED {}",failure.getClass().getSimpleName());
        db.sql("update ouf_udp.codelist_pending_occurrence set apply_after=clock_timestamp()+interval '15 minutes' where id=:o")
            .param("o",item.get("occurrence_id")).update();
      }
      schedule(id,decision.get("doubt_id"),rows.isEmpty());
      return true;
    }));
  }

  private void apply(UUID decision,String concept,Map<String,Object> item,Map<List<Object>,Map<String,Object>> targets){
    var target=targets.computeIfAbsent(List.of(item.get("field"),item.get("iri"),item.get("checked_hash")),
        k->CodelistDoubts.target(db,item));
    CodelistRecoveryProjection.publish(db,materializer,new CodelistRecoveryProjection.Origin(null,decision,
        read((String)target.get("bundle")),(String)item.get("source_revision")),item,concept);
    check(db.sql("""
        update ouf_udp.codelist_pending_occurrence set status='RESOLVED',version=version+1,decision_id=:d
        where id=:o and version=:v and status='OPEN'
        """).param("d",decision).param("o",item.get("occurrence_id")).param("v",item.get("version")).update()==1);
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
