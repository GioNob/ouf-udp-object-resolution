package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import it.comune.trieste.ouf.udp.CodelistRetry.Cause;
import it.comune.trieste.ouf.udp.CodelistRecoveryStore.Ticket;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
@ConditionalOnProperty(name={"ouf.udp.codelist-recovery-enabled","ouf.udp.deferred-visibility.enabled",
    "ouf.udp.execution.enabled"},havingValue="true")
final class CodelistRecoveryOutbox {
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final PublishedRuntimeConfiguration owner;
  private final LotContract contract;
  private final CodelistRecoveryApplication application;
  private final String path;
  private final Clock clock;
  private final CodelistRecoveryStore store;
  @org.springframework.beans.factory.annotation.Autowired HandoffIntakeService intake;
  record Claim(UUID id,long fence,JsonNode request,JsonNode target,JsonNode leaf,JsonNode context,
               Ticket ticket){}

  @org.springframework.beans.factory.annotation.Autowired
  CodelistRecoveryOutbox(JdbcClient db,TransactionTemplate tx,PublishedRuntimeConfiguration owner,
      LotContract contract,CanonicalMaterializer materializer,@Value("${ouf.udp.codelist-recheck-path}") String path){
    this(db,tx,owner,contract,materializer,path,Clock.systemUTC());
  }
  CodelistRecoveryOutbox(JdbcClient db,TransactionTemplate tx,PublishedRuntimeConfiguration owner,
      LotContract contract,CanonicalMaterializer materializer,String path,Clock clock){
    this.db=db;this.tx=tx;this.owner=owner;this.contract=contract;this.path=path;this.clock=clock;
    this.store=new CodelistRecoveryStore(db);
    this.application=new CodelistRecoveryApplication(db,materializer);
    check(path.matches("/[a-zA-Z0-9_-]+(?:/[a-zA-Z0-9_-]+)*"));
  }

  @Scheduled(fixedDelayString="${ouf.udp.codelist-poll-ms:1000}")
  void tick(){
    try{
      tx.executeWithoutResult(status->schedule());
      var work=tx.execute(status->claim());
      if(work==null)return;
      if(work.ticket.probe())probe(work);
      else recover(work);
    }catch(RuntimeException unavailable){
      org.slf4j.LoggerFactory.getLogger(getClass()).warn("UDP_CODELIST_RECOVERY_CYCLE_INCOMPLETE");
    }
  }

  private Cause recheck(){
    return new Cause(owner.routeId(path),"RECHECK");
  }
  private Cause raw(Claim work){
    return new Cause(hash(work.request.get("originalRef")),"READ_RAW");
  }
  private Cause projection(Claim work){
    return new Cause(CodelistRecoveryApi.key(work.request),"READ_PROJECTION");
  }

  private void recover(Claim work){
    Cause stage=projection(work);
    try{
      contract.verifyStoredMapping(work.target);
      var reader=contract.readers(work.target).get(str(work.leaf,"field"));
      stage=raw(work);
      var context=context(work);
      stage=recheck();
      var result=owner.recheck(path,work.request);
      CodelistRecoveryApi.reconcile(work.request,result);
      if(result.has("value")){
        var proof=result.get("value");
        reader.verify(context,proof,proof.get("iri"));
        var actual=reader.resolve(context);
        check(Objects.equals(actual.reason(),proof.path("reason").textValue())
            && Objects.equals(actual.date(),proof.path("referenceDate").textValue()));
      }
      stage=projection(work);
      tx.executeWithoutResult(status->application.apply(work,result));
    }catch(RuntimeException failure){
      finish(work,CodelistRetry.cause(stage,failure),failure);
    }
  }

  private void probe(Claim work){
    var cause=work.ticket.retry().cause();
    try{
      switch(cause.operation()){
        case "READ_ARTIFACT" -> contract.codes.probe(cause.dependency());
        case "RECHECK" -> {
          check(recheck().equals(cause));
          var response=owner.recheck(path,work.request);
          CodelistRecoveryApi.reconcile(work.request,response);
          check(Set.of("RESOLVED","STILL_UNRESOLVED").contains(str(response,"result")));
        }
        case "READ_RAW" -> {
          check(raw(work).equals(cause));
          context(work);
        }
        case "READ_PROJECTION" -> {
          check(projection(work).equals(cause));
          application.probe(work);
        }
        default -> throw invalid();
      }
    }catch(RuntimeException failure){
      finish(work,cause,failure);
      return;
    }
    finish(work,cause,null);
  }

  private void finish(Claim work,Cause cause,RuntimeException failure){
    tx.executeWithoutResult(status->{
      if(db.sql("""
          select 1 from ouf_udp.codelist_recovery_operation r
          join ouf_udp.codelist_target t on t.occurrence_id=r.occurrence_id
            and t.version=r.expected_version and t.target_ref=r.target_ref
          where r.id=:id and r.fence=:f and t.target_bundle=cast(:b as jsonb)
          for update of r
          """).param("id",work.id).param("f",work.fence).param("b",work.target.toString())
          .query(Integer.class).optional().isEmpty())return;
      store.finish(work.ticket,clock.instant(),cause,failure);
    });
  }

  // A new criterion can require an additional source field. Reopen only the accepted
  // occurrence, with current authority, outside the claim transaction.
  private JsonNode context(Claim work){
    boolean complete=true;
    for(var dep:work.leaf.path("dependsOn"))complete&=work.context.has(dep.asText());
    if(!work.ticket.probe() && (complete || "CSV".equals(work.target.at("/source/mode").asText())))return work.context;
    var payload=db.sql("""
        select coalesce(d.payload,h.payload_json)::text from ouf_udp.codelist_target t
        join ouf_udp.codelist_recovery_operation r on r.occurrence_id=t.occurrence_id
        left join ouf_udp.lot_readable_delivery d on t.visible_hash is not null and d.handoff_id=t.handoff_id
        left join ouf_udp.handoff_intake h on t.visible_hash is null and h.handoff_id=t.handoff_id
        where r.id=:id and r.fence=:f and r.state in ('RUNNING','PROBING') and t.target_ref=r.target_ref
          and t.version=r.expected_version and r.lease_until>clock_timestamp()
        """).param("id",work.id).param("f",work.fence).query(String.class).optional()
        .orElseThrow(PublicationAccessFailure::network);
    var p=read(payload);
    check(p.path("rawObjectRef").equals(work.request.get("originalRef")));
    var lake=intake.sourceRaw(LotIntake.map(p),LotIntake.map(p.get("sourceIdentity")));
    var raw=intake.lotRaw(lake);
    check(ApiObservation.itemHash((ObjectNode)raw).equals(ApiObservation.parse(LotIntake.map(p)).hash()));
    var indices=p.has("lotOccurrence")?LotOccurrence.parse(p).indices():List.<Integer>of();
    var context=CodelistPendingService.input(work.leaf,raw.path("properties"),indices,false,p);
    CodelistValueVerifier.same(context,work.context,"original","observedAt");
    return context;
  }

  private void schedule(){
    // Release obsolete work even when its retry date is far in the future.
    db.sql("""
        update ouf_udp.codelist_recovery_operation r set state='STALE_TARGET',fence=fence+1
        from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
        join ouf_udp.lot_profile origin on origin.bundle_ref=s.bundle_ref
        where o.id=r.occurrence_id and r.state in ('READY','RUNNING','PROBE','PROBING')
          and (o.status<>'OPEN' or o.version<>r.expected_version or origin.revoked
            or exists(select from ouf_udp.lot_profile p where p.bundle_ref=r.target_ref and p.revoked)
            or exists(select from ouf_udp.codelist_target t where t.occurrence_id=o.id and t.target_ref<>r.target_ref))
        """).update();
    var rows=db.sql("""
        select t.tenant_id,t.source_id,t.occurrence_id,t.pending_id,t.source_revision,t.version,t.original_ref,
          t.bundle_ref,t.target_ref,t.target_leaf::text leaf_json,t.proof::text proof_json,t.target_bundle->>'generation' generation
        from ouf_udp.codelist_target t where not exists(
          select from ouf_udp.codelist_recovery_operation r
          left join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id
          where r.occurrence_id=t.occurrence_id and not (r.state='STALE_TARGET'
            and r.expected_version=t.version and b.operation_id is not null and b.response is null
            and b.request#>>'{target,ruleHash}'=t.target_leaf#>>'{codelist,ruleHash}')
            and (r.target_ref=t.target_ref
            or b.request#>>'{target,ruleHash}'=t.target_leaf#>>'{codelist,ruleHash}'
            or r.state in ('READY','RUNNING','PROBE','PROBING')))
        order by t.opened_at,t.occurrence_id limit 16
        """).query().listOfRows();
    for(var row:rows){
      JsonNode request;
      try{request=CodelistRecoveryApi.request(row,clock.instant());}
      catch(IllegalArgumentException | FrozenContractValidator.ContractViolation invalid){
        String problem=hash(List.of("INVALID_REQUEST",row.get("tenant_id"),row.get("source_id"),row.get("target_ref")));
        incident(problem);
        db.sql("""
            insert into ouf_udp.codelist_recovery_operation(id,occurrence_id,expected_version,target_ref,effect_key,incident_key,state)
            values(gen_random_uuid(),:o,:v,:r,:key,:dep,'INVALID') on conflict do nothing
            """).param("o",row.get("occurrence_id")).param("v",row.get("version")).param("r",row.get("target_ref"))
            .param("key",hash(List.of(problem,row.get("occurrence_id")))).param("dep",problem).update();
        continue;
      }
      UUID id=UUID.fromString(str(request,"operationId"));
      var resumed=db.sql("""
          update ouf_udp.codelist_recovery_operation r
          set target_ref=:target,state=case when exists(
            select from ouf_udp.codelist_recovery_session s where s.operation_id=r.id
              and s.number=r.session_no and s.exhausted_at is not null) then 'PROBE' else 'READY' end,fence=fence+1
          where r.effect_key=:key and r.state='STALE_TARGET' and r.expected_version=:version
            and exists(select from ouf_udp.codelist_target t where t.occurrence_id=r.occurrence_id
              and t.version=r.expected_version and t.target_ref=:target)
            and not exists(select from ouf_udp.codelist_recovery_effect e where e.effect_key=r.effect_key)
          returning r.id
          """).param("target",row.get("target_ref")).param("version",row.get("version"))
          .param("key",str(request,"idempotencyKey")).query(UUID.class).optional();
      if(resumed.isPresent()){
        ((ObjectNode)request).put("operationId",resumed.get().toString());
        check(db.sql("""
            update ouf_udp.codelist_recovery_outbox set request=cast(:q as jsonb)
            where operation_id=:id and response is null
            """).param("id",resumed.get()).param("q",request.toString()).update()==1);
        continue;
      }
      String dependency=hash(List.of("RECHECK",row.get("tenant_id"),row.get("source_id"),row.get("target_ref")));
      int created=db.sql("""
          insert into ouf_udp.codelist_recovery_operation(id,occurrence_id,expected_version,target_ref,effect_key,incident_key)
          values(:id,:o,:v,:r,:key,:dep) on conflict do nothing
          """).param("id",id).param("o",row.get("occurrence_id")).param("v",row.get("version"))
          .param("r",row.get("target_ref")).param("key",str(request,"idempotencyKey")).param("dep",dependency).update();
      if(created==0)continue;
      db.sql("insert into ouf_udp.codelist_recovery_outbox(operation_id,request) values(:id,cast(:q as jsonb))")
          .param("id",id).param("q",request.toString()).update();
      store.start(id,1,clock.instant());
    }
  }

  Claim claim(){
    var now=clock.instant();
    var rows=db.sql("""
        select r.id,b.request::text request,t.target_bundle::text target,
          t.target_leaf::text leaf,t.context::text context
        from ouf_udp.codelist_recovery_operation r join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id
        join ouf_udp.codelist_target t on t.occurrence_id=r.occurrence_id and t.version=r.expected_version
          and t.target_ref=r.target_ref
        where r.state in ('READY','RUNNING','PROBE','PROBING') and r.due<=:now
        order by r.due,r.id limit 1 for update of r skip locked
        """).param("now",CodelistRecoveryStore.utc(now)).query().listOfRows();
    if(rows.isEmpty())return null;
    var row=rows.getFirst();
    UUID id=(UUID)row.get("id");
    var request=read((String)row.get("request"));
    var initial=new Cause(request.at("/target/indexHash").asText(),"READ_ARTIFACT");
    var ticket=store.reserve(id,initial,clock.instant());
    if(ticket==null || !ticket.dispatch())return null;
    return new Claim(id,ticket.fence(),request,read((String)row.get("target")),
        read((String)row.get("leaf")),read((String)row.get("context")),ticket);
  }

  static boolean exhausted(long attempts,Instant start,Instant now){
    return CodelistRetry.exhausted(attempts,start,now);
  }
  private void incident(String key){
    db.sql("""
        insert into ouf_udp.codelist_incident(incident_key) values(:key)
        on conflict(incident_key) do update set status='OPEN'
        """).param("key",key).update();
  }
}
