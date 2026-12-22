package it.comune.trieste.ouf.udp;

import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import it.comune.trieste.ouf.udp.CodelistRetry.Cause;
import it.comune.trieste.ouf.udp.CodelistRecoveryStore.Ticket;
import it.comune.trieste.ouf.udp.ResolutionRepository.Claim;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.HandoffIntakeService.object;
import static it.comune.trieste.ouf.udp.HandoffIntakeService.text;

/** The API dispatcher keeps its lease. The retry budget belongs to the logical handoff. */
@Component
@ConditionalOnProperty(name={"ouf.udp.execution.enabled","ouf.udp.deferred-visibility.enabled"},havingValue="true")
final class CodelistJobRecovery {
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final ResolutionRepository jobs;
  private final HistoricalContractCatalog catalog;
  private final PublishedRuntimeConfiguration owner;
  private final CodelistDelta delta;
  private final CodelistRecoveryStore store;

  CodelistJobRecovery(JdbcClient db,TransactionTemplate tx,ResolutionRepository jobs,
      HistoricalContractCatalog catalog,PublishedRuntimeConfiguration owner,CodelistDelta delta){
    this.db=db;this.tx=tx;this.jobs=jobs;this.catalog=catalog;this.owner=owner;this.delta=delta;
    this.store=new CodelistRecoveryStore(db);
  }

  Work forClaim(Claim claim,String tenant){
    if(!claim.payload().containsKey("apiObservation"))return null;
    var refs=object(claim.payload(),"contractRefs");
    var ref=text(refs,"bundleRef");
    var source=text(object(claim.payload(),"sourceIdentity"),"sourceId");
    if(!claim.payload().containsKey("codeResolutions") && !db.sql("""
        select exists(select from ouf_udp.lot_profile where tenant_id=:t and source_id=:s and bundle_ref=:r
          and jsonb_path_exists(bundle,'$.include[*].codelist.rule'))
        """).param("t",tenant).param("s",source).param("r",ref).query(Boolean.class).single())return null;
    return new Work(claim,tenant,source,ref,refs);
  }

  final class Work {
    final Claim claim;
    final String tenant,source,ref;
    final Map<String,Object> refs;
    private Ticket ticket;
    private Cause stage;
    CodelistProgress progress;

    GatewayReadPacing.Window window(){
      return GatewayReadPacing.recovery(store::now,()->{
        if(ticket.probe())confirmProbe();
        else progress.before(stage);
      });
    }

    private void confirmProbe(){
      tx.executeWithoutResult(status->{
        guard();
        store.confirmProbe(ticket);
      });
    }

    private void guard(){
      jobs.lockClaim(claim);
      if(revoked())throw invalid();
    }

    private void authority(Cause expected){
      var bundle=read(db.sql("""
          select bundle::text from ouf_udp.lot_profile
          where bundle_ref=:r and tenant_id=:t and source_id=:s and not revoked
          """).param("r",ref).param("t",tenant).param("s",source).query(String.class).optional()
          .orElseThrow(LotContract::invalid));
      check(CodelistPendingRepository.authority(bundle).equals(expected));
      CodelistPendingRepository.authorize(db,bundle);
    }

    Work(Claim claim,String tenant,String source,String ref,Map<String,Object> refs){
      this.claim=claim;this.tenant=tenant;this.source=source;this.ref=ref;this.refs=refs;
      stage("RESOLVE_PUBLICATION");
    }

    void stage(String operation){
      String dependency=switch(operation){
        case "RESOLVE_PUBLICATION" -> owner.routeId(ref);
        case "READ_JOB" -> hash(claim.handoffId());
        default -> hash(ref);
      };
      stage=new Cause(dependency,operation);
      if(progress!=null)progress.before(stage);
    }

    boolean begin(){
      ticket=tx.execute(status->{
        jobs.lockClaim(claim);
        var id=db.sql("""
            select id from ouf_udp.codelist_recovery_operation where kind='DELTA' and handoff_id=:h
              and state in ('READY','RUNNING','PROBE','PROBING')
            """).param("h",claim.handoffId()).query(UUID.class).optional().orElseGet(()->{
          var created=store.create("DELTA",ref,hash(List.of(claim.handoffId(),claim.stateVersion())));
          db.sql("update ouf_udp.codelist_recovery_operation set handoff_id=:h where id=:id")
              .param("id",created).param("h",claim.handoffId()).update();
          return created;
        });
        var next=store.reserve(id,stage);
        if(next==null || !next.dispatch()){
          pause(next==null?store.lock(id,stage):next);
          return null;
        }
        if(!next.probe())db.sql("""
            update ouf_udp.materialization_job set dependency_cumulative_attempts=dependency_cumulative_attempts+1
            where job_id=:j
            """).param("j",claim.jobId()).update();
        return next;
      });
      if(ticket==null)return false;
      if(revoked())throw invalid();
      if(ticket.probe()){
        if(!Boolean.TRUE.equals(tx.execute(status->{
          guard();
          return store.dispatchProbe(ticket);
        })))return false;
        probe(ticket.retry().cause());
        finish(null);
        return false;
      }
      progress=new CodelistProgress(tx,store,ticket,this::guard,until->{
        jobs.renewClaim(claim,until);
        GatewayReadPacing.renewed(until);
      });
      progress.before(stage);
      var result=catalog.resolve(refs);
      if(!result.ready()){
        throw PublicationAccessFailure.network().at(new Cause(hash(refs),"RESOLVE_REFERENCES"));
      }
      if(claim.integrityBaselineHash()!=null && !claim.integrityBaselineHash().equals(result.baselineHash()))
        throw new IllegalArgumentException("UDP_REFERENCE_INTEGRITY_DRIFT");
      jobs.integrityPassed(claim,result.baselineHash());
      return true;
    }

    private boolean revoked(){
      return db.sql("""
          select p.revoked or %s from ouf_udp.lot_profile p where bundle_ref=:r and tenant_id=:t and source_id=:s
          """.formatted(LotRetry.REVOKED.formatted("p"))).param("r",ref).param("t",tenant).param("s",source).query(Boolean.class).optional().orElse(true);
    }

    private void probe(Cause cause){
      stage=cause;
      switch(cause.operation()){
        case "READ_CREDENTIAL" -> owner.probeCredential(cause);
        case "READ_ARTIFACT" -> delta.probeArtifact(cause.dependency());
        case "READ_RAW" -> delta.probeRaw(claim.payload(),cause,this::confirmProbe);
        case "RESOLVE_PUBLICATION" -> {
          check(owner.routeId(ref).equals(cause.dependency()));
          owner.probePublication(ref,claim.typeCode(),source);
        }
        case "RESOLVE_REFERENCES" -> {
          check(hash(refs).equals(cause.dependency()));
          var result=catalog.resolve(refs);
          if(!result.ready())throw PublicationAccessFailure.network();
          check(claim.integrityBaselineHash()==null || claim.integrityBaselineHash().equals(result.baselineHash()));
        }
        case "SEMANTIC_BATCH","SEMANTIC_GET" -> owner.probeReference(cause);
        case "CHECK_CAPACITY" -> {
          check(hash(ref).equals(cause.dependency()));
          delta.probeCapacity(tenant,source);
        }
        case "READ_JOB" -> {
          check(hash(claim.handoffId()).equals(cause.dependency()));
          tx.executeWithoutResult(status->jobs.lockClaim(claim));
        }
        case "CHECK_AUTHORITY" -> authority(cause);
        default -> throw invalid();
      }
    }

    void complete(){store.complete(ticket,"VERIFIED");}

    void fail(RuntimeException failure){
      if(failure instanceof CodelistRecoveryStore.LeaseLost
          || "UDP_RESOLUTION_LEASE_LOST".equals(failure.getMessage()))return;
      if(ticket==null)throw failure;
      if(progress!=null)stage=progress.stage();
      if(failure instanceof org.springframework.web.server.ResponseStatusException status
          && "UDP_CODELIST_CAPACITY".equals(status.getReason()))stage=new Cause(hash(ref),"CHECK_CAPACITY");
      finish(failure);
    }
    private void finish(RuntimeException failure){
      tx.executeWithoutResult(status->{
        jobs.lockClaim(claim);
        if(revoked()){
          if(store.finish(ticket,stage,invalid())!=null)jobs.quarantine(claim,"UDP_CODELIST_REVOKED");
          return;
        }
        var outcome=failure;
        if(outcome==null && "CHECK_AUTHORITY".equals(stage.operation())){
          try{authority(stage);}
          catch(RuntimeException lost){outcome=lost;}
        }
        var result=store.finish(ticket,CodelistRetry.cause(stage,outcome),outcome);
        if(result==null)return;
        if(result.retry().state()==CodelistRetry.State.INVALID){
          if(outcome instanceof SemanticReferenceFailure semantic)
            jobs.quarantine(claim,semantic.getMessage(),semantic.detail);
          else jobs.quarantine(claim,LotRetry.of(outcome).reason());
        }else pause(result);
      });
    }

    private void pause(Ticket next){
      db.sql("""
          update ouf_udp.materialization_job set state='PAUSED',state_version=state_version+1,claimed_by=null,
            lease_until=null,next_integrity_check_at=:due,safe_failure_code='UDP_PUBLICATION_UNAVAILABLE',
            updated_at=transaction_timestamp() where job_id=:j
          """).param("due",CodelistRecoveryStore.utc(next.retry().due())).param("j",claim.jobId()).update();
    }
  }
}
