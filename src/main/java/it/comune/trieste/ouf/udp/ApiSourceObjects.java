package it.comune.trieste.ouf.udp;

import java.time.OffsetDateTime;
import java.sql.Types;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

import static it.comune.trieste.ouf.udp.ApiObservation.Outcome;

/** All methods run inside the fenced claim transaction. */
final class ApiSourceObjects {
  private static final String KEY = "tenant_id=:tenant and source_id=:s and type_code=:t and source_object_id=:o";
  private final JdbcClient db;
  private final Map<String,Object> args = new HashMap<>();
  final ApiObservation observation;
  ApiObservation.State before;
  Outcome outcome;
  private UUID previousHistoryTarget;
  private UUID conflictDecision;
  private boolean newHistory;

  ApiSourceObjects(JdbcClient db, String tenant, ResolutionRepository.Claim claim) {
    this.db = db;
    var payload = claim.payload();
    observation = ApiObservation.parse(payload);
    var identity = HandoffIntakeService.object(payload,"sourceIdentity");
    if(tenant.isBlank() || (payload.containsKey("tenantId") && !tenant.equals(payload.get("tenantId"))))
      throw new IllegalStateException("UDP_API_BINDING_DRIFT");
    args.put("tenant",tenant);
    args.put("s",identity.get("sourceId"));
    args.put("t",identity.get("typeCode"));
    args.put("o",identity.get("sourceObjectId"));
    args.put("h",claim.handoffId());
    args.put("run",payload.get("ingestionRunId"));
    args.put("epoch",observation.epoch());
    args.put("rev",observation.revision());
    args.put("gen",observation.generation());
    args.put("kind",observation.kind());
    args.put("render",observation.rendering());
    args.put("hash",observation.hash());
    args.put("op",observation.operation());
  }
  private JdbcClient.StatementSpec sql(String query) { return db.sql(query).params(args); }

  boolean evaluate(String canonicalType) {
    // A V39 predecessor admits API handoffs without api_tenant_id (the fence still parks them).
    // Its intake authorized the same installation tenant, so the bridge adopts it here.
    sql("update ouf_udp.materialization_job set api_tenant_id=:tenant where handoff_id=:h and api_semantics and api_tenant_id is null").update();
    if(sql("select 1 from ouf_udp.materialization_job where handoff_id=:h and api_tenant_id=:tenant").query(Integer.class).optional().isEmpty())
      throw new IllegalStateException("UDP_API_BINDING_DRIFT");
    // Serialize outcome positions in commit order within each authorized pagination scope.
    String tenant=(String)args.get("tenant"),source=(String)args.get("s");
    ApiQuarantineService.lockSource(db,tenant,source);
    if (sql("select "+ApiConflictOccurrences.BLOCKED_BY_OCCURRENCE.formatted(":tenant", ":s", ":h"))
        .query(Boolean.class).single()) return false;
    var block=sql("""
        select d.decision_id from ouf_udp.api_source_block b
        left join ouf_udp.api_quarantine_decision d on d.handoff_id=b.evidence_handoff
          and d.handoff_id=:h and d.tenant_id=b.tenant_id and d.action='ACCEPT_INCOMING'
        where b.tenant_id=:tenant and b.source_id=:s
        """).query().listOfRows();
    if(!block.isEmpty()){
      conflictDecision=(UUID)block.getFirst().get("decision_id");
      if(conflictDecision==null)return false;
    }
    String currentEpoch=ApiQuarantineService.currentEpoch(db,tenant,source);
    if(currentEpoch!=null && !observation.epoch().equals(currentEpoch))
      throw new IllegalStateException("UDP_SOURCE_EPOCH_CHANGED");
    new GovernedIdentityScopeLock(db).acquire((String)args.get("tenant"),canonicalType);
    GovernedIdentityScopeLock.lockBinding(db,args.get("s"),args.get("t"),args.get("o"));
    var rows=sql("select * from ouf_udp.api_source_object where "+KEY+" for update").query().listOfRows();
    wasArchived(rows,canonicalType);
    if(!rows.isEmpty()){
      var row=rows.getFirst();
      before=new ApiObservation.State((Long)row.get("last_revision"),(String)row.get("retired_by"),(Long)row.get("generation"),
          row.get("absence_snapshot_at")==null?null:OffsetDateTime.parse((String)row.get("absence_snapshot_at")),
          (UUID)row.get("urban_object_id"));
    }
    if(newHistory && observation.operation().equals("UPSERT"))before=null;
    if(conflictDecision!=null){
      if(before==null || before.revision()!=observation.revision())
        throw new IllegalStateException("UDP_API_BINDING_DRIFT");
      if(observation.operation().equals("TOMBSTONE"))
        outcome=before.retiredBy()==null?Outcome.RETIRED:Outcome.DUPLICATE;
      else if(before.retiredBy()!=null && before.binding()!=null)
        outcome=Outcome.REACTIVATED;
      else outcome=Outcome.APPLIED;
      return true;
    }
    boolean absence=observation.kind().equals("ABSENCE");
    String scope=" from ouf_udp.api_handoff_outcome where "+KEY+" and epoch=:epoch and "+
        (absence?"kind='ABSENCE' and generation=:gen":"kind<>'ABSENCE' and revision=:rev");
    String exact=" and kind=:kind and generation is not distinct from cast(:gen as bigint) and rendering=:render";
    var prior=sql("with observations as (select *"+scope+exact+"""
        ), decisions as (
          select o.handoff_id,o.conflict_with,r.chosen_handoff,r.position
          from observations o join ouf_udp.api_conflict_resolution r using(handoff_id)
        ), winner as (
          select coalesce((select chosen_handoff from decisions order by position desc limit 1),
            (select handoff_id from observations where outcome<>'CONFLICT' order by position limit 1)) handoff_id
        )
        select o.handoff_id,o.operation,o.item_sha256,exists(
          select 1 from decisions d join observations rejected
            on rejected.handoff_id=case when d.chosen_handoff=d.handoff_id then d.conflict_with else d.handoff_id end
          where rejected.item_sha256=:hash and rejected.operation=:op
        ) rejected
        from observations o join winner w using(handoff_id)
        """).query().listOfRows().stream().findFirst();
    boolean conflict=prior.isPresent() && !sameFingerprint(prior.get());
    boolean rejected=conflict && Boolean.TRUE.equals(prior.orElseThrow().get("rejected"));
    boolean republished=!absence && prior.isEmpty() && sql("select exists(select 1"+scope+" and rendering<>:render and outcome<>'CONFLICT')")
        .query(Boolean.class).single();
    outcome=rejected?Outcome.SUPERSEDED:observation.decide(newHistory&&!absence?null:before,prior.isPresent(),conflict,republished);
    args.put("conflict",outcome==Outcome.CONFLICT?prior.orElseThrow().get("handoff_id"):null);
    return true;
  }

  private boolean sameFingerprint(Map<String,Object> row){
    return observation.hash().equals(row.get("item_sha256")) && observation.operation().equals(row.get("operation"));
  }

  private void wasArchived(List<Map<String,Object>> rows,String canonicalType){
    if(rows.isEmpty() || observation.epoch().equals(rows.getFirst().get("epoch")))return;
    var old=rows.getFirst();
    args.put("oldEpoch",old.get("epoch"));
    newHistory=sql("""
        select exists(select 1 from ouf_udp.api_source_object_archive a
          join ouf_udp.api_epoch_transition e using(decision_id)
          where e.tenant_id=:tenant and e.source_id=:s and a.type_code=:t and a.source_object_id=:o
            and a.state->>'epoch'=:oldEpoch)
        """).query(Boolean.class).single();
    if(!newHistory)throw new IllegalStateException("UDP_API_BINDING_DRIFT");
    previousHistoryTarget=(UUID)old.get("urban_object_id");
    if(previousHistoryTarget!=null){
      args.put("oldTarget",previousHistoryTarget);
      args.put("type",canonicalType);
      if(sql("""
          select 1 from ouf_udp.urban_object_record where urban_object_id=:oldTarget and tenant_id=:tenant
            and canonical_type=:type and status in ('ACTIVE','RETIRED') for update
          """).query(Integer.class).optional().isEmpty())throw new IllegalStateException("UDP_API_BINDING_DRIFT");
    }
  }

  void reassessArchivedBinding(){
    if(previousHistoryTarget==null)return;
    // Identity review can commit before the new epoch's first materialization.
    // On resumption, preserve the binding selected by that review.
    if(sql("select 1 from ouf_udp.resolution_decision where handoff_id=:h").query(Integer.class).optional().isPresent())return;
    int removed=sql("""
        delete from ouf_udp.source_binding where source_id=:s and type_code=:t and source_object_id=:o
          and urban_object_id=:oldTarget and state in ('ACTIVE','RETIRED')
        """).update();
    if(removed!=1)throw new IllegalStateException("UDP_API_BINDING_DRIFT");
  }

  UUID previousHistoryTarget(){return previousHistoryTarget;}

  void retireUnsupported(UUID target){
    args.put("target",target);
    sql("""
        update ouf_udp.urban_object_record set status='RETIRED' where urban_object_id=:target and status='ACTIVE'
          and not exists(select 1 from ouf_udp.source_binding where urban_object_id=:target and state='ACTIVE')
        """).update();
  }

  UUID binding(){return before==null?null:before.binding();}
  boolean upsert(){return outcome==Outcome.APPLIED || outcome==Outcome.REACTIVATED;}

  boolean propertyRetired(String bundle,String canonicalType,String property,OffsetDateTime publishedAt){
    return sql("""
        select exists(select 1 from ouf_udp.api_property_retirement r
          join ouf_udp.handoff_intake h on h.handoff_id=:h
          where r.tenant_id=:tenant and r.source_id=:s and r.type_code=:t and r.canonical_type=:canonical
            and r.publication_ref<>:bundle and r.property_iri=:property
            and coalesce(:publishedAt<r.publication_activated_at,h.received_at<=r.verified_before))
        """).param("canonical",canonicalType).param("bundle",bundle).param("property",property)
        .param("publishedAt",publishedAt,Types.TIMESTAMP_WITH_TIMEZONE).query(Boolean.class).single();
  }

  static UUID keyOccupant(JdbcClient db,UUID binding){
    return db.sql("""
        select occupant.urban_object_id
        from ouf_udp.urban_object_record retired join ouf_udp.urban_object_record occupant
          on occupant.tenant_id=retired.tenant_id and occupant.canonical_type=retired.canonical_type
          and occupant.category_iri is not distinct from retired.category_iri
          and coalesce(occupant.category_canonical_key,occupant.canonical_key)=coalesce(retired.category_canonical_key,retired.canonical_key)
          and occupant.urban_object_id<>retired.urban_object_id
        where retired.urban_object_id=:target and retired.status='RETIRED' and occupant.status='ACTIVE'
        """).param("target",binding).query(UUID.class).optional().orElse(null);
  }

  void lockTarget(String type) {
    args.put("target",binding());
    args.put("type",type);
    var rows=sql("""
        select b.state binding_state,u.status from ouf_udp.source_binding b join ouf_udp.urban_object_record u using(urban_object_id)
        where b.source_id=:s and b.type_code=:t and b.source_object_id=:o and u.urban_object_id=:target
          and u.tenant_id=:tenant and u.canonical_type=:type for update of u,b
        """).query().listOfRows();
    String expected=before.retiredBy()==null?"ACTIVE":"RETIRED";
    if(rows.size()!=1 || !expected.equals(rows.getFirst().get("binding_state"))
        || !("ACTIVE".equals(rows.getFirst().get("status")) || ("RETIRED".equals(expected) && "RETIRED".equals(rows.getFirst().get("status")))))
      throw new IllegalStateException("UDP_API_BINDING_DRIFT");
  }
  void changeBinding(boolean active) {
    args.put("bindingState",active?"ACTIVE":"RETIRED");
    sql("update ouf_udp.source_binding set state=:bindingState where source_id=:s and type_code=:t and source_object_id=:o and urban_object_id=:target").update();
    if(active) sql("update ouf_udp.urban_object_record set status='ACTIVE' where urban_object_id=:target and status='RETIRED'").update();
    else retireUnsupported(binding());
  }

  void withdrawPrevious(UUID target) {
    args.put("target",target);
    sql("""
        insert into ouf_udp.api_withdrawn_support(handoff_id,withdrawn_by)
        select m.handoff_id,:h from ouf_udp.materialization_observation m join ouf_udp.handoff_intake h using(handoff_id)
        where m.urban_object_id=:target and h.source_id=:s and h.type_code=:t and h.source_object_id=:o and h.handoff_id<>:h
          and not exists(select 1 from ouf_udp.api_withdrawn_support w where w.handoff_id=h.handoff_id)
        on conflict do nothing
        """).update();
  }

  void finish(UUID target) {
    args.put("target",target);
    args.put("result",outcome.name());
    boolean retired=outcome==Outcome.RETIRED;
    if (upsert() || retired) {
      if (retired && newHistory) {
        reassessArchivedBinding();
        target=null;
        args.put("target",null);
      }
      args.put("state",retired?"RETIRED":"ACTIVE");
      args.put("by",retired?observation.kind():null);
      args.put("absence",retired && observation.kind().equals("ABSENCE")?observation.snapshotAt().toString():null);
      args.put("current",retired?null:args.get("h"));
      sql("""
          insert into ouf_udp.api_source_object as old
          (tenant_id,source_id,type_code,source_object_id,epoch,last_revision,state,retired_by,absence_snapshot_at,generation,urban_object_id,current_handoff)
          values(:tenant,:s,:t,:o,:epoch,:rev,:state,:by,:absence,:gen,:target,:current)
          on conflict(tenant_id,source_id,type_code,source_object_id) do update set
            epoch=excluded.epoch,last_revision=excluded.last_revision,state=excluded.state,retired_by=excluded.retired_by,
            absence_snapshot_at=excluded.absence_snapshot_at,generation=case when old.epoch=excluded.epoch
              then greatest(old.generation,excluded.generation) else excluded.generation end,
            urban_object_id=excluded.urban_object_id,current_handoff=excluded.current_handoff
          """).update();
    } else if(outcome==Outcome.SEEN) {
      sql("update ouf_udp.api_source_object set generation=greatest(generation,:gen) where "+KEY).update();
    } else if(outcome==Outcome.REVISION_ADVANCED) {
      sql("update ouf_udp.api_source_object set last_revision=:rev where "+KEY).update();
    }
    if(conflictDecision!=null){
      String handoff=(String)args.get("h");
      ApiQuarantineService.appendConflictResult(db,handoff,conflictDecision,handoff,outcome.name(),target);
      ApiQuarantineService.releaseConflict(db,(String)args.get("tenant"),(String)args.get("s"),handoff);
      return;
    }
    sql("""
        insert into ouf_udp.api_handoff_outcome(handoff_id,tenant_id,source_id,type_code,source_object_id,ingestion_run_id,
          epoch,kind,revision,generation,rendering,item_sha256,operation,outcome,urban_object_id,object_status,conflict_with)
        values(:h,:tenant,:s,:t,:o,:run,:epoch,:kind,:rev,:gen,:render,:hash,:op,:result,:target,
          (select status from ouf_udp.urban_object_record where urban_object_id=:target),:conflict)
        """).update();
    if(outcome==Outcome.CONFLICT) sql("insert into ouf_udp.api_source_block values(:tenant,:s,:h)").update();
  }
}
