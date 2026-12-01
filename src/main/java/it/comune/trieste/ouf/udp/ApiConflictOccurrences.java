package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.ResourceContext;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Consumer;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ApiConflictOccurrences {
  static final String OPEN = """
      not exists(select 1 from ouf_udp.api_conflict_occurrence_discard d
        left join ouf_udp.api_conflict_resolution r on r.handoff_id=d.correction_handoff
        where d.occurrence_ref=c.occurrence_ref and (d.correction_handoff is null or r.handoff_id is not null))
      """;
  // Allow the original delivery to reach an outcome, even if its conflicting reread arrived first.
  static final String BLOCKED_BY_OCCURRENCE = """
      (exists(select 1 from ouf_udp.api_conflict_occurrence c where c.tenant_id=%1$s and c.source_id=%2$s and
      """ + OPEN + """
      ) and not exists(select 1 from ouf_udp.api_conflict_occurrence c
        where c.tenant_id=%1$s and c.source_id=%2$s and c.handoff_id=%3$s and
      """ + OPEN + """
      ) and not exists(select 1 from ouf_udp.api_conflict_occurrence_discard d
        join ouf_udp.api_conflict_occurrence c using(occurrence_ref)
        where c.tenant_id=%1$s and c.source_id=%2$s and d.correction_handoff=%3$s))
      """;
  private final JdbcClient db;
  private final ObjectMapper json;
  private final HandoffIntakeService intake;

  ApiConflictOccurrences(JdbcClient db,ObjectMapper json,HandoffIntakeService intake) {
    this.db = db;
    this.json = json;
    this.intake = intake;
  }

  public record Report(String handoffId, String sourceId, String ingestionRunId, String occurrenceRef, String itemSha256,
                       Map<String,Object> envelope) {
    public Report(String handoffId,String sourceId,String ingestionRunId,String occurrenceRef,String itemSha256) {
      this(handoffId,sourceId,ingestionRunId,occurrenceRef,itemSha256,null);
    }
  }
  public record Receipt(String handoffId, String occurrenceRef, String itemSha256, boolean durable) {}
  public record Discard(UUID decisionId, String occurrenceRef, String itemSha256, String reasonCode, String action) {
    public Discard(UUID decisionId,String occurrenceRef,String itemSha256,String reasonCode) {
      this(decisionId,occurrenceRef,itemSha256,reasonCode,null);
    }
  }
  public record Evidence(String occurrenceRef,String itemSha256,UUID decisionId,String correctionHandoff,
                         JsonNode envelope,JsonNode item) {}

  @Transactional
  public Receipt report(String tenant, Report report) {
    if (!validEvidence(report.occurrenceRef(), report.itemSha256())) throw invalid();
    var original = db.sql("""
        select h.payload_json::text from ouf_udp.handoff_intake h
        join ouf_udp.materialization_job j using(handoff_id)
        where h.handoff_id=:h and h.source_id=:s and h.ingestion_run_id=:r and j.api_semantics
          and coalesce(j.api_tenant_id,:tenant)=:tenant
        """).param("h",report.handoffId()).param("s",report.sourceId()).param("r",report.ingestionRunId())
        .param("tenant",tenant).query(String.class).optional()
        .orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_HANDOFF_NOT_FOUND"));
    var originalEnvelope=readEnvelope(original);
    if (report.itemSha256().equals(ApiObservation.parse(originalEnvelope).hash())) throw invalid();
    var incoming=report.envelope()==null?null:verifyIncoming(report,originalEnvelope);
    ApiQuarantineService.lockSource(db, tenant, report.sourceId());

    var existing=get(tenant,report.handoffId(),report.occurrenceRef());
    if (existing.isEmpty() && db.sql("""
        select count(*) from ouf_udp.api_conflict_occurrence c where c.tenant_id=:tenant and c.source_id=:s and
        """+OPEN).param("tenant",tenant).param("s",report.sourceId()).query(Long.class).single()>=128)
      throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS,"UDP_API_CONFLICT_CAPACITY");
    db.sql("""
        insert into ouf_udp.api_conflict_occurrence(occurrence_ref,handoff_id,tenant_id,source_id,item_sha256)
        values(:ref,:h,:tenant,:s,:hash) on conflict(occurrence_ref) do nothing
        """).param("ref",report.occurrenceRef()).param("h",report.handoffId()).param("tenant",tenant)
        .param("s",report.sourceId()).param("hash",report.itemSha256()).update();
    if (get(tenant,report.handoffId(),report.occurrenceRef()).stream()
        .noneMatch(row->row.itemSha256().equals(report.itemSha256()))) throw changed();
    if (incoming!=null) attach(report,incoming);
    return new Receipt(report.handoffId(),report.occurrenceRef(),report.itemSha256(),true);
  }

  private Incoming verifyIncoming(Report report,Map<String,Object> original) {
    var envelope=report.envelope();
    intake.validateApiEnvelope(envelope);
    var incoming=ApiObservation.parse(envelope);
    var prior=ApiObservation.parse(original);
    var identity=HandoffIntakeService.object(envelope,"sourceIdentity");
    var originalIdentity=HandoffIntakeService.object(original,"sourceIdentity");
    if (!report.handoffId().equals(envelope.get("handoffId")) || !incoming.hash().equals(report.itemSha256())
        || !incoming.epoch().equals(prior.epoch()) || !incoming.kind().equals(prior.kind())
        || !incoming.rendering().equals(prior.rendering()) || incoming.revision()!=prior.revision()
        || !Objects.equals(incoming.generation(),prior.generation())
        || !Objects.equals(incoming.snapshotAt(),prior.snapshotAt())
        || !Objects.equals(HandoffIntakeService.object(envelope,"contractRefs").get("bundleRef"),
            HandoffIntakeService.object(original,"contractRefs").get("bundleRef"))
        || !List.of("sourceId","typeCode","sourceObjectId").stream()
            .allMatch(key->Objects.equals(identity.get(key),originalIdentity.get(key)))) throw invalid();
    var raw=intake.sourceRaw(envelope,identity);
    var segment=intake.compactedSegment(raw);
    var item=intake.readRaw(raw,segment);
    verifyItem(item,identity,incoming,raw);
    var originalRaw=intake.sourceRaw(original,originalIdentity);
    verifyItem(intake.readRaw(originalRaw,intake.compactedSegment(originalRaw)),originalIdentity,prior,originalRaw);
    return new Incoming(raw,segment,item);
  }

  private static void verifyItem(JsonNode item,Map<String,Object> identity,ApiObservation observation,
                                 LakeCatalogRepository.LakeObject raw) {
    if ("ABSENCE".equals(observation.kind())) {
      if (!raw.hash().equals("sha256:"+observation.hash())) throw invalid();
      HandoffIntakeService.verifyAbsenceProof(item,identity,observation);
      return;
    }
    if (!(item instanceof ObjectNode object) || !Objects.equals(identity.get("sourceObjectId"),item.path("id").textValue())
        || !("TOMBSTONE".equals(observation.operation())?"DELETE":"UPSERT").equals(item.path("op").textValue())) throw invalid();
    try {
      var changed=OffsetDateTime.parse(item.path("changedAt").asText(""));
      var revision=item.path("revision");
      if (item.has("revision") && (!revision.isIntegralNumber() || !revision.canConvertToLong() || revision.longValue()<1))
        throw invalid();
      long reportedRevision=item.has("revision")?revision.longValue():Math.addExact(
          Math.multiplyExact(changed.toEpochSecond(),1_000_000L),changed.getNano()/1_000);
      if (reportedRevision!=observation.revision() || !changed.isEqual(observation.observedAt())
          || !ApiObservation.itemHash(object).equals(observation.hash())) throw invalid();
    } catch (java.time.DateTimeException | ArithmeticException | IllegalArgumentException malformed) {
      throw invalid();
    }
  }

  private void attach(Report report,Incoming incoming) {
    var inserted=db.sql("""
        insert into ouf_udp.api_conflict_occurrence_evidence(occurrence_ref,envelope,item,raw_id)
        values(:ref,cast(:envelope as jsonb),cast(:item as jsonb),:raw) on conflict do nothing
        """).param("ref",report.occurrenceRef()).param("envelope",write(report.envelope()))
        .param("item",write(incoming.item())).param("raw",incoming.raw().id()).update();
    if (inserted==1) intake.retainEvidenceRaw(incoming.raw(),incoming.segment());
    else if (!db.sql("""
        select exists(select 1 from ouf_udp.api_conflict_occurrence_evidence where occurrence_ref=:ref
          and envelope=cast(:envelope as jsonb) and item=cast(:item as jsonb) and raw_id=:raw)
        """).param("ref",report.occurrenceRef()).param("envelope",write(report.envelope()))
        .param("item",write(incoming.item())).param("raw",incoming.raw().id()).query(Boolean.class).single()) throw changed();
  }

  List<Evidence> evidence(String tenant,String handoff,UUID jobId,Consumer<ResourceContext> authorize) {
    var rows=get(tenant,handoff,null);
    rows.stream().filter(row->row.envelope()!=null)
        .forEach(row->authorize.accept(rawResource(tenant,jobId,readEnvelope(row.envelope().toString()))));
    return rows;
  }

  JsonNode originalItem(String tenant,UUID jobId,Map<String,Object> envelope,Consumer<ResourceContext> authorize) {
    var identity=HandoffIntakeService.object(envelope,"sourceIdentity");
    var raw=intake.sourceRaw(envelope,identity);
    authorize.accept(rawResource(tenant,jobId,envelope,raw));
    var item=intake.readRaw(raw,intake.compactedSegment(raw));
    verifyItem(item,identity,ApiObservation.parse(envelope),raw);
    return item;
  }

  ResourceContext rawResource(String tenant,UUID jobId,Map<String,Object> envelope) {
    return rawResource(tenant,jobId,envelope,intake.sourceRaw(envelope,HandoffIntakeService.object(envelope,"sourceIdentity")));
  }

  private static ResourceContext rawResource(String tenant,UUID jobId,Map<String,Object> envelope,
                                             LakeCatalogRepository.LakeObject raw) {
    return new ResourceContext("materialization-job",jobId.toString(),tenant,null,Map.of("module","UDP",
        "sourceRef",raw.source(),"jobRef",HandoffIntakeService.text(envelope,"ingestionRunId"),
        "typeRef",raw.type(),"dataAccessLabel",raw.accessLabel()));
  }

  private List<Evidence> get(String tenant,String handoff,String occurrence) {
    return db.sql("""
        select c.occurrence_ref,c.item_sha256,d.decision_id,d.correction_handoff,e.envelope::text,e.item::text
        from ouf_udp.api_conflict_occurrence c
        left join ouf_udp.api_conflict_occurrence_discard d using(occurrence_ref)
        left join ouf_udp.api_conflict_occurrence_evidence e using(occurrence_ref)
        where c.tenant_id=:tenant and c.handoff_id=:h and (cast(:ref as text) is null or c.occurrence_ref=:ref)
        order by c.reported_at,c.occurrence_ref
        """).param("tenant",tenant).param("h",handoff).param("ref",occurrence)
        .query((rs,n)->new Evidence(rs.getString(1),rs.getString(2),rs.getObject(3,UUID.class),rs.getString(4),
            readNode(rs.getString(5)),readNode(rs.getString(6)))).list();
  }

  UUID decide(String tenant,String handoff,UUID jobId,Discard decision,TrustedHumanContext actor,
              Consumer<ResourceContext> authorize) {
    if (decision==null || decision.decisionId()==null || !validEvidence(decision.occurrenceRef(),decision.itemSha256())
        || decision.reasonCode()==null || !decision.reasonCode().matches("[A-Z][A-Z0-9_]{0,63}")) throw invalid();
    var evidence=get(tenant,handoff,decision.occurrenceRef()).stream().findFirst().orElseThrow(ApiConflictOccurrences::changed);
    if (!evidence.itemSha256().equals(decision.itemSha256())) throw changed();
    String action=Objects.requireNonNullElse(decision.action(),"KEEP_ORIGINAL");
    if (!List.of("KEEP_ORIGINAL","ACCEPT_REREAD").contains(action)) throw invalid();
    boolean accept="ACCEPT_REREAD".equals(action);
    if (evidence.decisionId()==null && evidence.envelope()==null) throw changed();
    if (evidence.envelope()!=null) {
      authorize.accept(rawResource(tenant,jobId,originalEnvelope(handoff)));
      authorize.accept(rawResource(tenant,jobId,readEnvelope(evidence.envelope().toString())));
    }
    String digest=HistoricalContractCatalog.hash(handoff+"|"+decision.occurrenceRef()+"|"+decision.itemSha256());
    String auditAction="UDP_API_"+action;
    if (evidence.decisionId()!=null) {
      if (!decision.decisionId().equals(evidence.decisionId()) || !db.sql("""
          select exists(select 1 from ouf_udp.governance_audit where audit_id=:id and actor_subject=:actor
            and action=:action and reason=:reason and evidence_hash=:digest)
          """).param("id",decision.decisionId()).param("actor",actor.subject()).param("reason",decision.reasonCode())
          .param("action",auditAction).param("digest",digest).query(Boolean.class).single()) throw changed();
      return evidence.decisionId();
    }
    int inserted=db.sql("""
        insert into ouf_udp.governance_audit(audit_id,action,outcome,actor_type,actor_subject,tenant_id,capability,
          authorization_decision_ref,reason,correlation_id,evidence_hash)
        values(:id,:action,'APPROVED','HUMAN',:actor,:tenant,:capability,:auth,:reason,:correlation,:digest)
        on conflict(audit_id) do nothing
        """).param("id",decision.decisionId()).param("actor",actor.subject()).param("tenant",tenant)
        .param("action",auditAction).param("capability",ApiQuarantineService.APPROVE).param("auth",actor.authorizationDecisionRef())
        .param("reason",decision.reasonCode()).param("correlation",actor.correlationId()).param("digest",digest).update();
    if (inserted!=1) throw changed();
    String correction=accept?correct(tenant,handoff,decision,actor,evidence):null;
    db.sql("""
        insert into ouf_udp.api_conflict_occurrence_discard(occurrence_ref,decision_id,correction_handoff)
        values(:ref,:id,:correction)
        """).param("ref",decision.occurrenceRef()).param("id",decision.decisionId()).param("correction",correction).update();
    return decision.decisionId();
  }

  private String correct(String tenant,String handoff,Discard decision,TrustedHumanContext actor,Evidence evidence) {
    var envelope=readEnvelope(evidence.envelope().toString());
    var observation=ApiObservation.parse(envelope);
    String source=HandoffIntakeService.text(HandoffIntakeService.object(envelope,"sourceIdentity"),"sourceId");
    if (db.sql("select exists(select 1 from ouf_udp.api_source_block where tenant_id=:t and source_id=:s)")
        .param("t",tenant).param("s",source).query(Boolean.class).single()) throw changed();
    String correction="api:"+HistoricalContractCatalog.hash(handoff+"|"+decision.occurrenceRef()).substring(7);
    var raw=intake.sourceRaw(envelope,HandoffIntakeService.object(envelope,"sourceIdentity"));
    intake.admitCorrection(correction,tenant,envelope,raw);
    int inserted=db.sql("""
        insert into ouf_udp.api_handoff_outcome(handoff_id,tenant_id,source_id,type_code,source_object_id,ingestion_run_id,
          epoch,kind,revision,generation,rendering,item_sha256,operation,outcome,urban_object_id,object_status,conflict_with)
        select :correct,tenant_id,source_id,type_code,source_object_id,:run,epoch,kind,revision,generation,rendering,
          :hash,:op,'CONFLICT',urban_object_id,object_status,handoff_id from ouf_udp.api_handoff_outcome
        where tenant_id=:t and handoff_id=:original
        """).param("correct",correction).param("run",envelope.get("ingestionRunId")).param("hash",evidence.itemSha256())
        .param("op",observation.operation()).param("t",tenant).param("original",handoff).update();
    if (inserted!=1) throw changed();
    db.sql("""
        insert into ouf_udp.api_quarantine_decision(decision_id,handoff_id,job_version,tenant_id,action,evidence_ref,
          actor_subject,authorization_decision_ref,reason_code,correlation_id,failure_code)
        values(:id,:h,0,:t,'ACCEPT_INCOMING',:proof,:actor,:auth,:reason,:corr,'UDP_EVENT_CONFLICT')
        """).param("id",decision.decisionId()).param("h",correction)
        .param("t",tenant).param("proof","sha256:"+evidence.itemSha256()).param("actor",actor.subject())
        .param("auth",actor.authorizationDecisionRef()).param("reason",decision.reasonCode())
        .param("corr",actor.correlationId()).update();
    db.sql("insert into ouf_udp.api_source_block values(:t,:s,:h)")
        .param("t",tenant).param("s",source).param("h",correction).update();
    if (!Objects.equals(ApiQuarantineService.currentEpoch(db,tenant,source),observation.epoch())
        || !ApiQuarantineService.conflictAffectsCurrentRevision(db,tenant,source,correction)) {
      UUID target=(UUID)db.sql("select urban_object_id from ouf_udp.api_handoff_outcome where handoff_id=:h")
          .param("h",correction).query().singleRow().get("urban_object_id");
      ApiQuarantineService.appendConflictResult(db,correction,decision.decisionId(),correction,"SUPERSEDED",target);
      ApiQuarantineService.releaseConflict(db,tenant,source,correction);
      db.sql("update ouf_udp.materialization_job set state='SUCCEEDED',state_version=state_version+1 where handoff_id=:h")
          .param("h",correction).update();
      db.sql("update ouf_udp.handoff_intake set state='PROCESSED',processed_at=transaction_timestamp() where handoff_id=:h")
          .param("h",correction).update();
    }
    return correction;
  }

  Map<String,Object> originalEnvelope(String handoff) {
    return readEnvelope(db.sql("select payload_json::text from ouf_udp.handoff_intake where handoff_id=:h")
        .param("h",handoff).query(String.class).single());
  }

  private Map<String,Object> readEnvelope(String value) {
    try { return json.readValue(value,new TypeReference<>(){}); }
    catch (JsonProcessingException malformed) { throw new IllegalStateException("UDP_STORED_JSON_INVALID"); }
  }

  private JsonNode readNode(String value) {
    if (value==null) return null;
    try { return json.readTree(value); }
    catch (JsonProcessingException malformed) { throw new IllegalStateException("UDP_STORED_JSON_INVALID"); }
  }

  private String write(Object value) {
    try { return json.writeValueAsString(value); }
    catch (JsonProcessingException malformed) { throw invalid(); }
  }

  private record Incoming(LakeCatalogRepository.LakeObject raw,LakeCatalogRepository.Segment segment,JsonNode item) {}

  private static boolean validEvidence(String occurrence,String hash) {
    return occurrence!=null && occurrence.matches("api-page:[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}/[0-9]{1,19}/[0-9]{1,4}")
        && hash!=null && hash.matches("[a-f0-9]{64}");
  }

  private static ResponseStatusException invalid() {
    return new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_API_CONFLICT_EVIDENCE_INVALID");
  }

  private static ResponseStatusException changed() {
    return new ResponseStatusException(HttpStatus.CONFLICT,"UDP_API_CONFLICT_OCCURRENCE_CHANGED");
  }
}
