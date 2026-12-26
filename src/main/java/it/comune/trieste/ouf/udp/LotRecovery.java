package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.MaterializationRecoveryService.CAPABILITY;
import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequest;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.http.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

/** New bounded session on the same candidate. No replacement of input, owner or checkpoint. */
@RestController
@ConditionalOnExpression("${ouf.udp.deferred-visibility.enabled:false} && ${ouf.udp.materialization-recovery.enabled:false}")
final class LotRecovery {
  @org.springframework.beans.factory.annotation.Autowired LotContract contract;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final HumanReviewBrowserGuard browser;
  LotRecovery(JdbcClient db,TransactionTemplate tx,HumanReviewBrowserGuard browser){
    this.db=db;
    this.tx=tx;
    this.browser=browser;
  }
  record Renewal(UUID operationId,long expectedSession,String reason,int maxAttempts,int maxSeconds){}

  @PostMapping("/api/udp/v1/governance/materialization/lots/{id}/retry")
  ResponseEntity<Void> renew(@PathVariable String id,@RequestBody Renewal command,HttpServletRequest request){
    browser.require(request,CAPABILITY);
    if(Collections.list(request.getHeaders("X-OUF-CSRF")).size()!=1)throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    var actor=TrustedHumanApi.trusted(request);
    var owner=OwnerAuthorization.bind(request);
    apply(id,command,actor,resource->owner.require(CAPABILITY,resource));
    return ResponseEntity.noContent().build();
  }

  void apply(String id,Renewal command,TrustedHumanContext actor,java.util.function.Consumer<ResourceContext> grant){
    actor.require(CAPABILITY);
    if(command==null || command.operationId()==null || command.expectedSession()<1 || command.reason()==null
        || command.reason().isBlank() || command.reason().length()>512 || command.reason().chars().anyMatch(Character::isISOControl)
        || command.maxAttempts()<1 || command.maxAttempts()>128 || command.maxSeconds()<1 || command.maxSeconds()>86400)
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    tx.executeWithoutResult(status->{
      var rows=db.sql("""
          select c.lot::text,c.bundle_ref,p.source_id,p.bundle::text from ouf_udp.lot_candidate c
          join ouf_udp.lot_authorized p using(bundle_ref) where c.id=:id and p.tenant_id=:t
          """).param("id",id).param("t",actor.tenantId()).query().listOfRows();
      if(rows.isEmpty())throw new ResponseStatusException(HttpStatus.FORBIDDEN);
      var row=rows.getFirst();
      String source=(String)row.get("source_id");
      var lot=LotContract.read((String)row.get("lot"));
      var bundle=LotContract.read((String)row.get("bundle"));
      if(CsvLocalKey.present(bundle))contract.binding(bundle,lot);
      ApiQuarantineService.lockSource(db,actor.tenantId(),source);
      var labels=new HashSet<String>();
      for(var leaf:bundle.get("include"))labels.add(LotContract.str(leaf,"dataAccessLabel"));
      for(String label:labels)grant.accept(new ResourceContext("materialization-job",id,actor.tenantId(),null,
          Map.of("module","UDP","sourceRef",source,"jobRef",LotContract.str(lot,"ingestionRunId"),
              "typeRef",LotContract.str(lot.get("scope"),"typeCode"),"dataAccessLabel",label)));
      int renewed=db.sql("""
          with eligible as (
            select c.* from ouf_udp.lot_candidate c join ouf_udp.lot_partition s on s.id=c.partition_id
            where c.id=:id and c.session_no=:session and c.state='HELD' and c.reason='EXHAUSTED'
              and c.refused_hash is null and not s.denied and not\s"""+LotPlace.TAKEN+"""
              and (c.lot->>'sequenceNo')::bigint=s.seq+1
              and s.visible_hash is not distinct from (c.lot->>'baseVisibleHash')
              and (c.outcome is null or c.outcome->>'status'='COMPLETE')
              and coalesce(c.retry_after,clock_timestamp())<clock_timestamp()+make_interval(secs => :seconds)
              and exists(select from ouf_udp.lot_authorized a where a.bundle_ref=c.bundle_ref)
              and not exists(select from ouf_udp.lot_conflict f where f.candidate_id=c.id)
              and not exists(select from ouf_udp.lot_delivery d join ouf_udp.lake_object l on l.lake_object_id=d.raw_id
                where d.candidate_id=c.id and (d.occurrence_key is null or l.state not in ('VERIFIED','COMPACTED')))
            for update of c,s
          ), audit as (
            insert into ouf_udp.lot_renewal(candidate_id,session_no,operation_id,actor,decision_ref,reason,
              exhausted_attempts,exhausted_deadline,cumulative_attempts,attempt_limit,deadline)
            select id,session_no+1,:op,:actor,:decision,:reason,attempts,deadline,total_attempts,:limit,
              clock_timestamp()+make_interval(secs => :seconds) from eligible on conflict do nothing returning *
          )
          update ouf_udp.lot_candidate c set session_no=a.session_no,fence=fence+1,
            attempts=0,attempt_limit=a.attempt_limit,deadline=a.deadline,due=greatest(clock_timestamp(),retry_after),
            state=case when accepted=(outcome->>'handoffCount')::bigint then 'READY' else 'WAITING' end,reason=null
          from audit a where c.id=a.candidate_id
          """).param("id",id).param("session",command.expectedSession()).param("seconds",command.maxSeconds())
          .param("op",command.operationId()).param("actor",actor.subject()).param("decision",actor.authorizationDecisionRef())
          .param("reason",command.reason()).param("limit",command.maxAttempts()).update();
      if(renewed!=1)throw new ResponseStatusException(HttpStatus.CONFLICT);
    });
  }
}
