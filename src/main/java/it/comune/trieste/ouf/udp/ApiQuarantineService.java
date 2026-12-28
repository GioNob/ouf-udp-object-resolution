package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.ResourceContext;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ApiQuarantineService {
  static final String READ = "resolution.issue.read";
  static final String APPROVE = "resolution.match.approve";
  static final String KEY_COLLISION = "UDP_API_REACTIVATION_KEY_OCCUPIED";
  private static final String STALE_WITHDRAWAL = """
      (jsonb_exists(i.evidence_json,'withdrawalCandidates') and not exists(
        select 1 from ouf_udp.urban_geometry_role_current g where g.urban_object_id=i.source_object_id
          and g.geometry_role=i.evidence_json->>'geometryRole'
          and g.geometry_revision_id=(i.evidence_json->>'currentGeometryRevision')::uuid))
      """;
  private final JdbcClient db;
  private final ApiConflictOccurrences occurrences;

  public ApiQuarantineService(JdbcClient db, ApiConflictOccurrences occurrences) {
    this.db = db;
    this.occurrences = occurrences;
  }

  @Transactional
  public UUID approveLot(com.fasterxml.jackson.databind.JsonNode body,TrustedHumanContext actor,
                         Consumer<ResourceContext> authorize){
    actor.require(APPROVE);
    LotCompatibility.exact(body,"tenant","sourceId","bundleRef","ingestionRunId","handoffId","decisionRef",
        "occurrenceRef","itemSha256","disposition");
    String tenant=LotContract.str(body,"tenant"),source=LotContract.str(body,"sourceId");
    if(!tenant.equals(actor.tenantId()))throw new SecurityException();
    String handoff=LotContract.str(body,"handoffId"),run=LotCompatibility.uuid(body,"ingestionRunId");
    String occurrence=LotContract.str(body,"occurrenceRef"),action=LotContract.str(body,"disposition");
    UUID id=UUID.fromString(LotCompatibility.uuid(body,"decisionRef"));
    LotContract.check(Set.of("APPLIED","RETRY_AUTHORIZED","TERMINAL_DISCARD").contains(action));
    lockSource(db,tenant,source);
    var delivery=db.sql("""
        select d.candidate_id,d.item->>'typeCode' as type_code,d.payload->'dataAccessLabels' as labels
        from ouf_udp.lot_readable_delivery d join ouf_udp.lot_page_evidence p using(candidate_id,handoff_id)
        join ouf_udp.lot_candidate c on c.id=d.candidate_id
        where d.tenant_id=:t and d.source_id=:s and d.handoff_id=:h
          and d.candidate_id=(select candidate_id from ouf_udp.lot_observation where handoff_id=:h) and d.payload->>'ingestionRunId'=:run
          and d.payload#>>'{contractRefs,bundleRef}'=:r and d.payload#>>'{apiObservation,itemSha256}'=:sha
          and p.occurrence_ref=:o and p.item_sha256=:sha
          and ((:act='APPLIED' and exists(select from ouf_udp.lot_result f
                 where f.candidate_id=d.candidate_id and f.handoff_id=d.handoff_id and f.outcome<>'CONFLICT')) or (:act<>'APPLIED' and d.state='HELD'))
        for update of c
        """).param("t",tenant).param("s",source).param("h",handoff).param("run",run)
        .param("r",LotContract.str(body,"bundleRef")).param("sha",LotContract.str(body,"itemSha256"))
        .param("o",occurrence).param("act",action).query().listOfRows().stream().findFirst()
        .orElseThrow(ApiQuarantineService::stale);
    var labels=LotContract.read(delivery.get("labels").toString());
    LotContract.check(labels.isArray() && !labels.isEmpty());
    for(var label:labels)authorize.accept(new ResourceContext("materialization-job",delivery.get("candidate_id").toString(),
        tenant,null,Map.of("module","UDP","sourceRef",source,"jobRef",run,
        "typeRef",delivery.get("type_code").toString(),"dataAccessLabel",LotContract.str(label,"labelId"))));
    String digest=LotContract.hash(body);
    if(db.sql("""
        select exists(select from ouf_udp.lot_human_approval u join ouf_udp.governance_audit a on a.audit_id=u.decision_ref
          where u.decision_ref=:id and a.actor_subject=:actor and a.tenant_id=:t and a.evidence_hash=:hash)
        """).param("id",id).param("actor",actor.subject()).param("t",tenant).param("hash",digest)
        .query(Boolean.class).single())return id;
    int inserted=db.sql("""
        insert into ouf_udp.governance_audit(audit_id,action,outcome,actor_type,actor_subject,tenant_id,capability,
          authorization_decision_ref,correlation_id,evidence_hash)
        select :id,:act,'APPROVED','HUMAN',:actor,:t,:cap,:auth,:corr,:hash
        where not exists(select from ouf_udp.lot_conclusion where handoff_id=:h and occurrence_ref=:o
          and disposition<>'RETRY_AUTHORIZED') on conflict do nothing
        """).param("id",id).param("act",action).param("actor",actor.subject()).param("t",tenant)
        .param("cap",APPROVE).param("auth",actor.authorizationDecisionRef()).param("corr",actor.correlationId())
        .param("hash",digest).param("h",handoff).param("o",occurrence).update();
    if(inserted!=1)throw stale();
    db.sql("insert into ouf_udp.lot_human_approval(decision_ref,handoff_id,occurrence_ref) values(:id,:h,:o)")
        .param("id",id).param("h",handoff).param("o",occurrence).update();
    return id;
  }

  @Transactional(readOnly=true)
  public Map<String,Object> reviewOccurrences(UUID id,TrustedHumanContext actor,
      Consumer<ResourceContext> authorize) {
    actor.require(READ);
    var job=job(id,actor.tenantId(),false);
    authorize.accept(job.resource());
    authorize.accept(job.sourceResource());
    var original=new LinkedHashMap<>(db.sql("""
        select h.handoff_id as "handoffId", h.source_object_id as "sourceObjectId",
          h.payload_json#>>'{sourceIdentity,sourceRevision}' as "sourceRevision",
          h.payload_json#>>'{contractRefs,bundleRef}' as "publicationRef",
          h.payload_json#>>'{apiObservation,kind}' kind,
          h.payload_json#>>'{apiObservation,renderedSchemaVersion}' as "renderedSchemaVersion",
          h.payload_json#>>'{apiObservation,itemSha256}' as "itemSha256",
          h.payload_json->>'operation' operation
        from ouf_udp.handoff_intake h where h.handoff_id=:h
        """).param("h",job.handoff()).query().singleRow());
    var evidence=occurrences.evidence(job.tenant(),job.handoff(),id,authorize);
    if (evidence.stream().anyMatch(row->row.envelope()!=null)) {
      var envelope=occurrences.originalEnvelope(job.handoff());
      original.put("item",occurrences.originalItem(job.tenant(),id,envelope,authorize));
      original.put("envelope",envelope);
    }
    boolean canReview="SUCCEEDED".equals(job.state())
        && evidence.stream().anyMatch(row->row.decisionId()==null && row.envelope()!=null);
    var actions=canReview?List.of("KEEP_ORIGINAL","ACCEPT_REREAD"):List.of();
    return Map.of("original",original,"occurrences",evidence,"actions",actions);
  }

  @Transactional
  public UUID discardOccurrence(UUID id,ApiConflictOccurrences.Discard discard,TrustedHumanContext actor,
      Consumer<ResourceContext> authorize) {
    actor.require(APPROVE);
    var job=job(id,actor.tenantId(),true);
    lockSource(db,job.tenant(),job.source());
    authorize.accept(job.resource());
    authorize.accept(job.sourceResource());
    if (!"SUCCEEDED".equals(job.state())) throw stale();
    return occurrences.decide(job.tenant(),job.handoff(),id,discard,actor,authorize);
  }

  @Transactional(readOnly=true)
  public Review review(UUID id, TrustedHumanContext actor, Consumer<ResourceContext> authorize) {
    actor.require(READ);
    var job = job(id, actor.tenantId(), false);
    authorize.accept(job.resource());
    var choices = choices(job);
    if (!choices.isEmpty()) authorize.accept(job.sourceResource());
    var conflict = choices.contains("KEEP_PRIOR") ? conflictEvidence(job, authorize) : null;
    var key = choices.contains("RESUME_REACTIVATION") ? keyEvidence(job.handoff()) : Map.<String,Object>of();
    return new Review(job.version(), job.handoff(), job.code(), choices,
        conflict == null ? null : conflict.prior(), conflict == null ? null : conflict.incomingHash(),
        conflict == null ? null : conflict.priorHash(), conflict == null ? null : conflict.incomingOperation(),
        conflict == null ? null : conflict.priorOperation(),
        job.epoch(), choices.contains("SAME_HISTORY") ? currentEpoch(db, job.tenant(), job.source()) : null,
        (UUID)key.get("binding"), (UUID)key.get("occupant"), (String)key.get("canonical_key"));
  }

  @Transactional
  public UUID decide(UUID id, Decision command, TrustedHumanContext actor, Consumer<ResourceContext> authorize) {
    if (command == null || command.decisionId() == null || command.expectedVersion() == null
        || command.expectedVersion() < 0 || command.action() == null || command.reasonCode() == null
        || !command.reasonCode().matches("[A-Z][A-Z0-9_]{0,63}")
        || (command.evidenceSha256() != null && !command.evidenceSha256().matches("sha256:[a-f0-9]{64}")))
      throw error(HttpStatus.BAD_REQUEST, "UDP_API_QUARANTINE_DECISION_INVALID");
    String capability = capability(command);
    actor.require(capability);
    var job = job(id, actor.tenantId(), true);
    lockSource(db, job.tenant(), job.source());
    authorize.accept(job.resource());
    authorize.accept(job.sourceResource());
    var prior = db.sql("""
        select d.handoff_id,d.job_version,d.tenant_id,d.action,d.evidence_ref,d.actor_subject,d.reason_code,e.previous_epoch
        from ouf_udp.api_quarantine_decision d left join ouf_udp.api_epoch_transition e using(decision_id)
        where decision_id=:id
        """).param("id", command.decisionId()).query().listOfRows();
    if (!prior.isEmpty()) {
      var row = prior.getFirst();
      if (job.handoff().equals(row.get("handoff_id")) && job.tenant().equals(row.get("tenant_id"))
          && command.expectedVersion().equals(row.get("job_version")) && command.action().equals(row.get("action"))
          && actor.subject().equals(row.get("actor_subject")) && command.reasonCode().equals(row.get("reason_code"))
          && Objects.equals(command.expectedPreviousEpoch(), row.get("previous_epoch"))
          && Objects.equals(command.evidenceSha256(), row.get("evidence_ref"))) {
        if (Set.of("KEEP_PRIOR","ACCEPT_INCOMING").contains(command.action())) conflictEvidence(job, authorize);
        return command.decisionId();
      }
      throw stale();
    }
    if (job.version() != command.expectedVersion() || !choices(job).contains(command.action())) throw stale();
    boolean conflict = Set.of("KEEP_PRIOR", "ACCEPT_INCOMING").contains(command.action());
    var evidence = conflict ? conflictEvidence(job, authorize) : null;
    boolean epoch = Set.of("SAME_HISTORY","NEW_HISTORY").contains(command.action());
    if (epoch != (command.expectedPreviousEpoch() != null)) throw stale();
    if ("SAME_HISTORY".equals(command.action()) && command.evidenceSha256() == null)
      throw error(HttpStatus.BAD_REQUEST, "UDP_API_EPOCH_CONTINUITY_EVIDENCE_REQUIRED");

    db.sql("""
        insert into ouf_udp.api_quarantine_decision
          (decision_id,handoff_id,job_version,tenant_id,action,evidence_ref,actor_subject,
            authorization_decision_ref,reason_code,correlation_id,failure_code)
        values(:id,:h,:v,:tenant,:action,:evidence,:actor,:auth,:reason,:correlation,:failure)
        """).param("id",command.decisionId()).param("h",job.handoff()).param("v",job.version())
        .param("tenant",job.tenant()).param("action",command.action()).param("evidence",command.evidenceSha256())
        .param("actor",actor.subject()).param("auth",actor.authorizationDecisionRef())
        .param("reason",command.reasonCode()).param("correlation",actor.correlationId()).param("failure",job.code()).update();

    switch (command.action()) {
      case "KEEP_PRIOR", "ACCEPT_INCOMING" -> {
        boolean incoming = "ACCEPT_INCOMING".equals(command.action());
        if (incoming && conflictAffectsCurrentRevision(db,job.tenant(),job.source(),job.handoff())) {
          // The published worker releases the source block when its effects and outcome commit.
          transition(job, false);
        } else {
          String chosen = incoming ? job.handoff() : evidence.prior();
          appendConflictResult(db, job.handoff(), command.decisionId(), chosen, "SUPERSEDED", evidence.target());
          releaseConflict(db, job.tenant(), job.source(), job.handoff());
          transition(job, true);
        }
      }
      case "SAME_HISTORY", "NEW_HISTORY" -> {
        acceptEpoch(job, command);
        transition(job, false);
      }
      case "RESUME_REACTIVATION" -> {
        var key = keyEvidence(job.handoff());
        var type = db.sql("select canonical_type from ouf_udp.urban_object_record where urban_object_id=:id and tenant_id=:t")
            .param("id",key.get("binding")).param("t",job.tenant()).query(String.class).optional().orElseThrow(ApiQuarantineService::stale);
        new GovernedIdentityScopeLock(db).acquire(job.tenant(),type);
        if (ApiSourceObjects.keyOccupant(db,(UUID)key.get("binding")) != null)
          throw error(HttpStatus.CONFLICT,"UDP_API_REACTIVATION_KEY_OCCUPIED");
        transition(job, false);
      }
      case "DISCARD" -> transition(job, true);
      case "RETRY_RECONCILED" -> transition(job, false);
      case "REASSESS_WITHDRAWAL" -> {
        db.sql("""
            update ouf_udp.spatial_resolution_issue i set state='SUPERSEDED'
            where i.handoff_id=:h and i.state='OPEN' and i.reason_code='SPATIAL_AUTHORITY_CONFLICT' and
            """ + STALE_WITHDRAWAL).param("h",job.handoff()).update();
        if (!choices(job).contains(command.action())) throw stale();
        transition(job, false);
      }
      default -> throw stale();
    }
    db.sql("""
        insert into ouf_udp.governance_audit(audit_id,action,outcome,actor_type,actor_subject,tenant_id,capability,
          authorization_decision_ref,reason,correlation_id,evidence_hash)
        select decision_id,'UDP_API_'||action,'APPROVED','HUMAN',actor_subject,tenant_id,:capability,
          authorization_decision_ref,reason_code,correlation_id,:digest
        from ouf_udp.api_quarantine_decision where decision_id=:id
        """).param("id",command.decisionId()).param("capability",capability)
        .param("digest",HistoricalContractCatalog.hash(job.handoff()+"|"+job.version()+"|"+command.decisionId())).update();
    db.sql("""
        insert into ouf_udp.handoff_event(event_id,handoff_id,event_type,safe_detail)
        values(gen_random_uuid(),:h,'API_QUARANTINE_DECIDED',
          jsonb_build_object('decisionId',cast(:id as uuid),'action',cast(:action as text)))
        """).param("h",job.handoff()).param("id",command.decisionId()).param("action",command.action()).update();
    return command.decisionId();
  }

  private void transition(Job job, boolean completed) {
    int changed = db.sql("""
        update ouf_udp.materialization_job set state=:state,state_version=state_version+1,
          claimed_by=null,lease_until=null,safe_failure_code=null,updated_at=transaction_timestamp()
        where job_id=:id and state='QUARANTINED' and state_version=:version
        """).param("state",completed ? "SUCCEEDED" : "READY").param("id",job.id()).param("version",job.version()).update();
    if (changed != 1) throw stale();
    if (completed) db.sql("""
        update ouf_udp.handoff_intake set state='PROCESSED',processed_at=transaction_timestamp()
        where handoff_id=:h and state in ('DURABLE','PROCESSING')
        """).param("h",job.handoff()).update();
  }

  private void acceptEpoch(Job job, Decision command) {
    String previous = currentEpoch(db, job.tenant(), job.source());
    if (previous == null || !previous.equals(command.expectedPreviousEpoch()) || previous.equals(job.epoch()) || db.sql("""
        select exists(select 1 from ouf_udp.api_epoch_transition where tenant_id=:t and source_id=:s
          and previous_epoch=:next) or exists(select 1 from ouf_udp.api_source_block where tenant_id=:t and source_id=:s)
        """).param("t",job.tenant()).param("s",job.source()).param("next",job.epoch()).query(Boolean.class).single())
      throw stale();
    boolean same = "SAME_HISTORY".equals(command.action());
    db.sql("""
        insert into ouf_udp.api_epoch_transition(decision_id,tenant_id,source_id,previous_epoch,accepted_epoch,same_history)
        values(:id,:t,:s,:old,:next,:same)
        """).param("id",command.decisionId()).param("t",job.tenant()).param("s",job.source())
        .param("old",previous).param("next",job.epoch()).param("same",same).update();
    if (same) {
      db.sql("""
          update ouf_udp.api_source_object set epoch=:next where tenant_id=:t and source_id=:s and epoch=:old
          """).param("t",job.tenant()).param("s",job.source()).param("old",previous).param("next",job.epoch()).update();
    } else {
      db.sql("""
          insert into ouf_udp.api_source_object_archive(decision_id,type_code,source_object_id,state)
          select :id,o.type_code,o.source_object_id,to_jsonb(o)||jsonb_build_object('binding',to_jsonb(b))
          from ouf_udp.api_source_object o left join ouf_udp.source_binding b using(source_id,type_code,source_object_id)
          where o.tenant_id=:t and o.source_id=:s
          """).param("id",command.decisionId()).param("t",job.tenant()).param("s",job.source()).update();
    }
  }

  private List<String> choices(Job job) {
    if (!"QUARANTINED".equals(job.state())) return List.of();
    return switch (Objects.toString(job.code(),"")) {
      case "UDP_EVENT_CONFLICT" -> db.sql("""
          select 1 from ouf_udp.api_source_block where tenant_id=:t and source_id=:s and evidence_handoff=:h
          """).param("t",job.tenant()).param("s",job.source()).param("h",job.handoff()).query(Integer.class).optional()
          .map(block -> List.of("KEEP_PRIOR","ACCEPT_INCOMING")).orElseGet(List::of);
      case "UDP_SOURCE_EPOCH_CHANGED" -> Objects.equals(job.epoch(), currentEpoch(db, job.tenant(), job.source()))
          ? List.of() : List.of("SAME_HISTORY","NEW_HISTORY");
      case KEY_COLLISION -> List.of("RESUME_REACTIVATION","DISCARD");
      case "UDP_CONTRACT_INVALID" -> List.of("DISCARD");
      case "UDP_API_BINDING_DRIFT", "UDP_API_SPATIAL_VALIDITY_REVIEW",
           "UDP_SPATIAL_REVIEW_REQUIRED", "UDP_API_PUBLICATION_SOURCE_MISMATCH" -> List.of("RETRY_RECONCILED","DISCARD");
      case "UDP_SPATIAL_AUTHORITY_CONFLICT" -> db.sql("""
          select exists(select 1 from ouf_udp.spatial_resolution_issue i
            where i.handoff_id=:h and i.state='OPEN' and i.reason_code='SPATIAL_AUTHORITY_CONFLICT' and not
          """ + STALE_WITHDRAWAL + ")").param("h",job.handoff()).query(Boolean.class).single()
          ? List.of("DISCARD") : List.of("REASSESS_WITHDRAWAL","DISCARD");
      default -> List.of();
    };
  }

  static String capability(Decision command) {
    return command != null && "REASSESS_WITHDRAWAL".equals(command.action()) ? "authority.override" : APPROVE;
  }

  static boolean conflictAffectsCurrentRevision(JdbcClient db,String tenant,String source,String handoff) {
    return db.sql("""
        select exists(
          select 1 from ouf_udp.api_source_object s
          where s.tenant_id=o.tenant_id and s.source_id=o.source_id and s.type_code=o.type_code
            and s.source_object_id=o.source_object_id
            and s.last_revision=o.revision
            and (o.generation is null or o.generation=s.generation)
            and (case when o.kind='ABSENCE' then s.retired_by='ABSENCE'
                      else s.retired_by is distinct from 'ABSENCE' end)
        )
        from ouf_udp.api_source_block b join ouf_udp.api_handoff_outcome o on o.handoff_id=b.evidence_handoff
        where b.tenant_id=:t and b.source_id=:s and b.evidence_handoff=:h
        """).param("t",tenant).param("s",source).param("h",handoff).query(Boolean.class).single();
  }

  private Map<String,Object> keyEvidence(String handoff) {
    return db.sql("""
        select u.urban_object_id binding,(e.safe_detail->>'occupant')::uuid occupant,coalesce(u.category_canonical_key,u.canonical_key) canonical_key
        from ouf_udp.handoff_event e join ouf_udp.urban_object_record u on u.urban_object_id=(e.safe_detail->>'binding')::uuid
        where e.handoff_id=:h and e.safe_detail->>'safeFailureCode'=:code
        order by e.created_at desc,e.event_id desc limit 1
        """).param("h",handoff).param("code",KEY_COLLISION).query().listOfRows().stream().findFirst()
        .orElseThrow(ApiQuarantineService::stale);
  }

  private ConflictEvidence conflictEvidence(Job job, Consumer<ResourceContext> authorize) {
    var evidence = db.sql("""
        select old.handoff_id,coalesce(r.urban_object_id,old.urban_object_id),incoming.item_sha256,old.item_sha256,incoming.operation,old.operation,
          old.ingestion_run_id,old.type_code,j.job_id,l.access_label
        from ouf_udp.api_handoff_outcome incoming join ouf_udp.api_handoff_outcome old on old.handoff_id=incoming.conflict_with
        left join ouf_udp.api_conflict_resolution r on r.handoff_id=old.handoff_id
        join ouf_udp.handoff_intake h on h.handoff_id=old.handoff_id
        join ouf_udp.materialization_job j on j.handoff_id=old.handoff_id
        join ouf_udp.lake_object l on l.lake_object_id=coalesce(h.raw_lake_object_id,h.source_raw_lake_object_id)
        where incoming.handoff_id=:h and incoming.tenant_id=:t and old.tenant_id=:t and old.source_id=:s
          and l.tenant_id=:t and l.source_id=h.source_id and l.type_code=h.type_code and l.tier='RAW'
        """).param("h",job.handoff()).param("t",job.tenant()).param("s",job.source()).query((r,n) ->
        new ConflictEvidence(r.getString(1),r.getObject(2,UUID.class),r.getString(3),r.getString(4),r.getString(5),r.getString(6),
            resource(r.getObject(9,UUID.class),job.tenant(),job.source(),r.getString(7),r.getString(8),r.getString(10))))
        .optional().orElseThrow(ApiQuarantineService::stale);
    authorize.accept(evidence.resource());
    return evidence;
  }

  private Job job(UUID id, String tenant, boolean lock) {
    return db.sql("""
        select j.job_id,j.state_version,j.state,coalesce(j.api_provenance_quarantine_code,j.safe_failure_code),
          h.handoff_id,h.source_id,h.ingestion_run_id,
          h.type_code,l.access_label,h.payload_json#>>'{apiObservation,epoch}' epoch
        from ouf_udp.materialization_job j join ouf_udp.handoff_intake h using(handoff_id)
        join ouf_udp.lake_object l on l.lake_object_id=coalesce(h.raw_lake_object_id,h.source_raw_lake_object_id)
        where j.job_id=:id and j.api_semantics and coalesce(j.api_tenant_id,l.tenant_id)=:tenant and l.tenant_id=:tenant
          and l.source_id=h.source_id and l.type_code=h.type_code and l.tier='RAW'
        """+(lock ? " for update of j" : "")).param("id",id).param("tenant",tenant).query((r,n) ->
        new Job(r.getObject(1,UUID.class),r.getLong(2),r.getString(3),r.getString(4),r.getString(5),tenant,
            r.getString(6),r.getString(7),r.getString(8),r.getString(9),r.getString(10))).optional()
        .orElseThrow(()->error(HttpStatus.NOT_FOUND,"UDP_API_QUARANTINE_NOT_FOUND"));
  }

  static void lockSource(JdbcClient db, String tenant, String source) {
    db.sql("""
        select pg_advisory_xact_lock(hashtextextended('api-source:'||jsonb_build_array(cast(:t as text),cast(:s as text))::text,0))
        """).param("t",tenant).param("s",source).query().singleRow();
  }

  // Groups of one source advance together. Revocation, closing and publication take lockSource and wait for them.
  // Never call both in one transaction: two holders of the shared lock would wait for each other.
  static void shareSource(JdbcClient db, String tenant, String source) {
    db.sql("""
        select pg_advisory_xact_lock_shared(hashtextextended('api-source:'||jsonb_build_array(cast(:t as text),cast(:s as text))::text,0))
        """).param("t",tenant).param("s",source).query().singleRow();
  }

  static String currentEpoch(JdbcClient db, String tenant, String source) {
    return db.sql("""
        select coalesce(
          (select e.accepted_epoch from ouf_udp.api_epoch_transition e where e.tenant_id=:t and e.source_id=:s
             and not exists(select 1 from ouf_udp.api_epoch_transition next where next.tenant_id=:t and next.source_id=:s
               and next.previous_epoch=e.accepted_epoch)),
          (select epoch from ouf_udp.api_handoff_outcome where tenant_id=:t and source_id=:s order by position limit 1))
        """).param("t",tenant).param("s",source).query(String.class).optional().orElse(null);
  }

  static void appendConflictResult(JdbcClient db, String handoff, UUID decision, String chosen, String outcome, UUID target) {
    db.sql("""
        insert into ouf_udp.api_conflict_resolution(handoff_id,decision_id,position,chosen_handoff,outcome,urban_object_id)
        values(:h,:id,nextval(pg_get_serial_sequence('ouf_udp.api_handoff_outcome','position')::regclass),:chosen,:outcome,:target)
        """).param("h",handoff).param("id",decision).param("chosen",chosen).param("outcome",outcome).param("target",target).update();
  }

  static void releaseConflict(JdbcClient db, String tenant, String source, String handoff) {
    if (db.sql("delete from ouf_udp.api_source_block where tenant_id=:t and source_id=:s and evidence_handoff=:h")
        .param("t",tenant).param("s",source).param("h",handoff).update() != 1) throw stale();
  }

  private static ResourceContext resource(UUID id, String tenant, String source, String run, String type, String label) {
    return new ResourceContext("materialization-job",id.toString(),tenant,null,Map.of("module","UDP","sourceRef",source,
        "jobRef",run,"typeRef",type,"dataAccessLabel",label));
  }

  private static ResponseStatusException stale() {
    return error(HttpStatus.CONFLICT, "UDP_API_QUARANTINE_CHANGED");
  }
  private static ResponseStatusException error(HttpStatus status, String code) {
    return new ResponseStatusException(status, code);
  }
  private record Job(UUID id,long version,String state,String code,String handoff,String tenant,String source,
                     String run,String type,String label,String epoch) {
    ResourceContext resource() { return ApiQuarantineService.resource(id,tenant,source,run,type,label); }
    ResourceContext sourceResource() {
      return new ResourceContext("api-source",source,tenant,null,Map.of("module","UDP","sourceRef",source));
    }
  }
  private record ConflictEvidence(String prior,UUID target,String incomingHash,String priorHash,String incomingOperation,
                                  String priorOperation,ResourceContext resource) {}
  public record Decision(UUID decisionId,Long expectedVersion,String action,String reasonCode,String evidenceSha256,
                         String expectedPreviousEpoch) {}
  public record Review(long version,String handoffId,String failureCode,List<String> actions,String priorHandoff,
                       String incomingItemSha256,String priorItemSha256,String incomingOperation,String priorOperation,
                       String observedEpoch,String previousEpoch,UUID binding,UUID occupyingObject,String canonicalKey) {}
}
