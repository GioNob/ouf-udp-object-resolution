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
@org.springframework.boot.autoconfigure.condition.ConditionalOnExpression(
    "${ouf.udp.codelist-v1-enabled:false} or ${ouf.udp.codelist-v2-enabled:false} or ${ouf.udp.codelist-v3-enabled:false}")
@ConditionalOnProperty(name={"ouf.udp.codelist-recovery-enabled","ouf.udp.deferred-visibility.enabled",
    "ouf.udp.execution.enabled"},havingValue="true")
final class CodelistRecoveryOutbox {
  boolean v1Enabled=true;
  @Value("${ouf.udp.codelist-v3-enabled:false}") boolean v3Enabled;
  @Value("${ouf.udp.codelist-v2-enabled:false}") boolean v2Enabled;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final PublishedRuntimeConfiguration owner;
  private final LotContract contract;
  private final CodelistRecoveryApplication application;
  private final String path;
  private final CodelistRecoveryStore store;
  @org.springframework.beans.factory.annotation.Autowired HandoffIntakeService intake;
  record Claim(UUID id,long fence,JsonNode request,JsonNode target,JsonNode leaf,JsonNode context,
               Ticket ticket){}

  @org.springframework.beans.factory.annotation.Autowired
  CodelistRecoveryOutbox(JdbcClient db,TransactionTemplate tx,PublishedRuntimeConfiguration owner,
      LotContract contract,CanonicalMaterializer materializer,@Value("${ouf.udp.codelist-recheck-path:}") String path,
      @Value("${ouf.udp.codelist-v1-enabled:false}") boolean legacy){
    this(db,tx,owner,contract,materializer,legacy?path:CodelistExchange.RECHECK.path());
    v1Enabled=legacy;
  }

  CodelistRecoveryOutbox(JdbcClient db,TransactionTemplate tx,PublishedRuntimeConfiguration owner,
      LotContract contract,CanonicalMaterializer materializer,String path){
    this.db=db;this.tx=tx;this.owner=owner;this.contract=contract;this.path=path;
    this.store=new CodelistRecoveryStore(db);
    this.application=new CodelistRecoveryApplication(db,materializer,contract);
    check(CodelistExchange.RECHECK.path().equals(path));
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
    return new Cause(owner.codelistRouteId(path),"RECHECK");
  }
  private Cause raw(Claim work){
    return new Cause(hash(work.request.get("originalRef")),"READ_RAW");
  }
  private Cause projection(Claim work){
    return new Cause(CodelistRecoveryApi.key(work.request),"READ_PROJECTION");
  }

  private void recover(Claim work){
    var progress=new CodelistProgress(tx,store,work.ticket,()->{
      if(!current(work))throw new CodelistRecoveryStore.LeaseLost();
    },until->{});
    try(var window=GatewayReadPacing.recovery(store::now,()->progress.before(recheck()))){
      progress.before(projection(work));
      CodelistRecoveryApi.bind(work.request,work.target,work.leaf);
      var result=progress.get("verified");
      contract.verifyStoredMapping(work.target,progress);
      var leaf=work.leaf;
      var descriptor=index(work.target.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef"));
      var reader=contract.codes.load(work.target,leaf,descriptor);
      progress.before(raw(work));
      // Older CSV checkpoints could contain synthetic nulls.
      String checkpoint=work.ticket.v2() && "CSV".equals(work.target.at("/source/mode").asText())?"verifiedCsvContext":"context";
      var input=progress.get(checkpoint);
      if(input==null){
        input=context(work);
        progress.done(checkpoint,input);
      }
      if(work.ticket.v2()){
        // V2 has no remote RECHECK contract. Resolve the protected occurrence under
        // the newly verified target, and publish through the same fenced transaction.
        var proof=reader.resolveV2(input);
        progress.before(projection(work));
        tx.executeWithoutResult(status->application.applyLocal(work,proof));
        return;
      }
      CodelistValueVerifier.same(input,work.context,"original","observedAt");
      if(result==null){
        progress.before(recheck());
        result=owner.codelist(CodelistExchange.RECHECK,work.request);
      }
      CodelistRecoveryApi.reconcile(work.request,result);
      if(result.has("value")){
        var proof=result.get("value");
        reader.verify(input,proof,proof.get("iri"));
      }
      if(progress.get("verified")==null)progress.done("verified",result);
      progress.before(projection(work));
      var verified=result;
      tx.executeWithoutResult(status->application.apply(work,verified));
    }catch(RuntimeException failure){
      finish(work,CodelistRetry.cause(progress.stage(),failure),failure);
    }
  }

  private void probe(Claim work){
    var cause=work.ticket.retry().cause();
    if(!Boolean.TRUE.equals(tx.execute(status->current(work) && store.dispatchProbe(work.ticket))))return;
    try(var window=GatewayReadPacing.recovery(store::now,()->confirmProbe(work))){
      switch(cause.operation()){
        case "READ_CREDENTIAL" -> owner.probeCredential(cause);
        case "READ_ARTIFACT" -> contract.codes.probe(cause.dependency());
        case "RECHECK" -> {
          check(recheck().equals(cause));
          CodelistRecoveryApi.bind(work.request,work.target,work.leaf);
          owner.codelist(CodelistExchange.PROBE_RECHECK,CodelistExchange.probe(work.request,work.fence));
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

  private void confirmProbe(Claim work){
    tx.executeWithoutResult(status->{
      if(!current(work))throw new CodelistRecoveryStore.LeaseLost();
      store.confirmProbe(work.ticket);
    });
  }

  private boolean current(Claim work){
    return db.sql("""
          select 1 from ouf_udp.codelist_recovery_operation r
          join ouf_udp.codelist_target t on t.occurrence_id=r.occurrence_id
            and t.version=r.expected_version and t.target_ref=r.target_ref
          where r.id=:id and r.fence=:f and t.target_bundle=cast(:b as jsonb)
          for update of r
          """).param("id",work.id).param("f",work.fence).param("b",work.target.toString())
          .query(Integer.class).optional().isPresent();
  }

  private void finish(Claim work,Cause cause,RuntimeException failure){
    tx.executeWithoutResult(status->{
      if(current(work))store.finish(work.ticket,cause,failure);
    });
  }

  // A new criterion can require an additional source field. Reopen only the accepted
  // occurrence, with current authority, outside the claim transaction.
  static JsonNode inputs(JsonNode leaf,JsonNode context,boolean csv){
    var values=CodelistV2.originals(context.required("originals"));
    String field=str(leaf,"field");
    check(CodelistV2.v3Leaf(leaf)?values.containsKey(field):
        !CodelistPendingService.missing(values.getOrDefault(field,JSON.nullNode())));
    var input=JSON.createArrayNode();
    input.addObject().put("field",field).set("original",values.get(field));
    for(var dep:leaf.at("/codelist/rule/dependsOn")){
      String name=dep.textValue();
      if(!values.containsKey(name))return null;
      input.addObject().put("field",name).set("original",values.get(name));
    }
    return input;
  }

  private Cause missingDependency(Claim work){
    return new Cause(raw(work).dependency(),"CSV_DEPENDENCY_UNAVAILABLE");
  }

  private JsonNode context(Claim work){
    boolean csv="CSV".equals(work.target.at("/source/mode").asText());
    if(work.ticket.v2()){
      var input=inputs(work.leaf,work.context,csv);
      if(input!=null)return input;
    }else{
      boolean complete=true;
      for(var dep:work.leaf.path("dependsOn"))complete&=work.context.has(dep.asText());
      if(!work.ticket.probe() && (complete || csv))return work.context;
    }
    var payload=db.sql("""
        select coalesce(d.payload,h.payload_json)::text, c.lot::text, origin.bundle::text,
          case when e.row_ordinal is not null then 'BULK' end, w.record, w.record_hash
        from ouf_udp.codelist_target t
        join ouf_udp.codelist_recovery_operation r on r.occurrence_id=t.occurrence_id
        left join ouf_udp.lot_readable_delivery d on t.visible_hash is not null and d.handoff_id=t.handoff_id
        left join ouf_udp.lot_delivery e on e.handoff_id=d.handoff_id
        left join ouf_udp.lot_row w on w.candidate_id=e.candidate_id and w.ordinal=e.row_ordinal
        left join ouf_udp.lot_candidate c on c.id=d.candidate_id and c.bundle_ref=t.bundle_ref
        left join ouf_udp.lot_profile origin on origin.bundle_ref=c.bundle_ref
        left join ouf_udp.handoff_intake h on t.visible_hash is null and h.handoff_id=t.handoff_id
        where r.id=:id and r.fence=:f and r.state in ('RUNNING','PROBING') and t.target_ref=r.target_ref
          and t.version=r.expected_version and r.lease_until>clock_timestamp()
        """).param("id",work.id).param("f",work.fence).query((r,i)->new String[]{r.getString(1),r.getString(2),r.getString(3),r.getString(4),
            r.getString(5),r.getString(6)})
        .optional().orElse(null);
    if(payload==null || payload[0]==null || csv && payload[1]==null)
      throw csv?PublicationAccessFailure.network().at(missingDependency(work)):PublicationAccessFailure.network();
    var p=read(payload[0]);
    check(p.path("rawObjectRef").equals(work.request.get("originalRef")));
    boolean bulk=payload[3]!=null;
    var lake=intake.sourceRaw(LotIntake.map(p),LotIntake.map(p.get("sourceIdentity")),bulk);
    var origin=csv?read(payload[2]):null;
    if(csv && !bulk)check(CsvColumnAccess.rawAllowed(origin,lake.accessLabel()) && CsvColumnAccess.rawAllowed(work.target,lake.accessLabel()));
    if(work.ticket.probe())confirmProbe(work);
    JsonNode raw;
    try{raw=bulk?LotRow.read(payload[4],payload[5]):intake.lotRaw(lake);}
    catch(RuntimeException failure){
      if(csv && "UDP_LAKE_CHECKSUM_MISMATCH".equals(failure.getMessage()))
        throw new CodelistV2Index.Integrity("UDP_LAKE_CHECKSUM_MISMATCH");
      if(csv && failure instanceof PublicationAccessFailure remote)throw remote.at(missingDependency(work));
      if(csv && CodelistRetry.temporary(failure))throw PublicationAccessFailure.network().at(missingDependency(work));
      throw failure;
    }
    if(csv){
      raw=LotOccurrence.verify(origin,read(payload[1]),p,raw,lake).properties();
    }else check(ApiObservation.itemHash((ObjectNode)raw).equals(ApiObservation.parse(LotIntake.map(p)).hash()));
    var indices=p.has("lotOccurrence")?LotOccurrence.parse(p).indices():List.<Integer>of();
    if(work.ticket.v2()){
      var saved=CodelistV2.originals(work.context.required("originals"));
      var input=JSON.createArrayNode();
      var fields=new LinkedHashSet<String>();
      fields.add(str(work.leaf,"field"));
      for(var dep:work.leaf.at("/codelist/rule/dependsOn"))fields.add(dep.textValue());
      for(var field:fields){
        var cell=LotOccurrence.value(csv?raw:raw.path("properties"),field,indices,csv);
        if(csv && cell.isMissingNode())throw PublicationAccessFailure.network().at(missingDependency(work));
        if(cell.isMissingNode())cell=JSON.nullNode();
        check(!saved.containsKey(field) || saved.get(field).equals(cell));
        input.addObject().put("field",field).set("original",cell);
      }
      return input;
    }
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
        select t.tenant_id,t.source_id,t.occurrence_id,coalesce(t.pending_id,t.occurrence_id) pending_id,t.source_revision,t.version,t.original_ref,
          t.bundle_ref,t.target_ref,t.target_leaf::text leaf_json,t.proof::text proof_json,t.target_bundle->>'generation' generation
        from ouf_udp.codelist_target t where
          ((:v3 and t.proof->>'contract'='ouf.codelist.value.v3'
            and t.target_leaf#>>'{codelist,contract}'='ouf.codelist.rule.v3')
          or (:v2 and t.proof->>'contract'='ouf.codelist.value.v2'
            and t.target_leaf#>>'{codelist,contract}'='ouf.codelist.rule.v2')
          or (:v1 and t.proof->>'contract' is distinct from 'ouf.codelist.value.v3'
            and t.target_leaf#>>'{codelist,contract}' is distinct from 'ouf.codelist.rule.v3'
            and t.proof->>'contract' is distinct from 'ouf.codelist.value.v2'
            and t.target_leaf#>>'{codelist,contract}' is distinct from 'ouf.codelist.rule.v2')) and not exists(
          select from ouf_udp.codelist_recovery_operation r
          left join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id
          where r.occurrence_id=t.occurrence_id and not (r.state='STALE_TARGET'
            and r.expected_version=t.version and b.operation_id is not null and b.response is null
            and not jsonb_exists(r.progress,'context') and not jsonb_exists(r.progress,'verifiedCsvContext')
            and b.request#>>'{target,ruleHash}'=t.target_leaf#>>'{codelist,ruleHash}')
            and (r.target_ref=t.target_ref
            or b.request#>>'{target,ruleHash}'=t.target_leaf#>>'{codelist,ruleHash}'
            or r.state in ('READY','RUNNING','PROBE','PROBING')))
        order by t.opened_at,t.occurrence_id limit 16
        """).param("v3",v3Enabled).param("v2",v2Enabled).param("v1",v1Enabled).query().listOfRows();
    for(var row:rows){
      JsonNode request;
      try{request=CodelistRecoveryApi.request(row,store.now());}
      catch(IllegalArgumentException | java.time.DateTimeException | FrozenContractValidator.ContractViolation invalid){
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
          set target_ref=:target,progress='{}',state=case when exists(
            select from ouf_udp.codelist_recovery_session s where s.operation_id=r.id
              and s.number=r.session_no and s.exhausted_at is not null) then 'PROBE' else 'READY' end,fence=fence+1
          where r.effect_key=:key and r.state='STALE_TARGET' and r.expected_version=:version
            and not jsonb_exists(r.progress,'context') and not jsonb_exists(r.progress,'verifiedCsvContext')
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
      store.start(id,1,store.now());
    }
  }

  Claim claim(){
    var rows=db.sql("""
        select r.id,b.request::text request,t.target_bundle::text target,
          t.target_leaf::text leaf,t.context::text context
        from ouf_udp.codelist_recovery_operation r join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id
        join ouf_udp.codelist_target t on t.occurrence_id=r.occurrence_id and t.version=r.expected_version
          and t.target_ref=r.target_ref
        where r.state in ('READY','RUNNING','PROBE','PROBING') and r.due<=clock_timestamp()
          and case t.target_leaf#>>'{codelist,contract}' when 'ouf.codelist.rule.v3' then :v3
            when 'ouf.codelist.rule.v2' then :v2 else :v1 end
        order by r.due,r.id limit 1 for update of r skip locked
        """).param("v3",v3Enabled).param("v2",v2Enabled).param("v1",v1Enabled).query().listOfRows();
    if(rows.isEmpty())return null;
    var row=rows.getFirst();
    UUID id=(UUID)row.get("id");
    var request=read((String)row.get("request"));
    var initial=new Cause(request.at("/target/indexHash").asText(),"READ_ARTIFACT");
    var ticket=store.reserve(id,initial);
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
