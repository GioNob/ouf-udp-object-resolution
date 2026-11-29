package it.comune.trieste.ouf.udp;

import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class ApiConflictOccurrences {
  private static final String OPEN = """
      not exists(select 1 from ouf_udp.api_conflict_occurrence_discard d where d.occurrence_ref=c.occurrence_ref)
      """;
  // Allow the original delivery to reach an outcome, even if its conflicting reread arrived first.
  static final String BLOCKED_BY_OCCURRENCE = """
      (exists(select 1 from ouf_udp.api_conflict_occurrence c where c.tenant_id=%1$s and c.source_id=%2$s and
      """ + OPEN + """
      ) and not exists(select 1 from ouf_udp.api_conflict_occurrence c
        where c.tenant_id=%1$s and c.source_id=%2$s and c.handoff_id=%3$s and
      """ + OPEN + "))";
  private final JdbcClient db;

  ApiConflictOccurrences(JdbcClient db) {
    this.db = db;
  }

  public record Report(String handoffId, String sourceId, String ingestionRunId, String occurrenceRef, String itemSha256) {}
  public record Receipt(String handoffId, String occurrenceRef, String itemSha256, boolean durable) {}
  public record Discard(UUID decisionId, String occurrenceRef, String itemSha256, String reasonCode) {}
  public record Evidence(String occurrenceRef, String itemSha256, UUID decisionId) {}

  @Transactional
  public Receipt report(String tenant, Report report) {
    if (!validEvidence(report.occurrenceRef(), report.itemSha256())) throw invalid();
    ApiQuarantineService.lockSource(db, tenant, report.sourceId());
    var original = db.sql("""
        select h.payload_json#>>'{apiObservation,itemSha256}' from ouf_udp.handoff_intake h
        join ouf_udp.materialization_job j using(handoff_id)
        where h.handoff_id=:h and h.source_id=:s and h.ingestion_run_id=:r and j.api_semantics
          and coalesce(j.api_tenant_id,:tenant)=:tenant
        """).param("h",report.handoffId()).param("s",report.sourceId()).param("r",report.ingestionRunId())
        .param("tenant",tenant).query(String.class).optional()
        .orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_HANDOFF_NOT_FOUND"));
    if (report.itemSha256().equals(original.replaceFirst("^sha256:",""))) throw invalid();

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
    return new Receipt(report.handoffId(),report.occurrenceRef(),report.itemSha256(),true);
  }

  List<Evidence> evidence(String tenant,String handoff) {
    return get(tenant,handoff,null);
  }

  private List<Evidence> get(String tenant,String handoff,String occurrence) {
    return db.sql("""
        select c.occurrence_ref,c.item_sha256,d.decision_id from ouf_udp.api_conflict_occurrence c
        left join ouf_udp.api_conflict_occurrence_discard d using(occurrence_ref)
        where c.tenant_id=:tenant and c.handoff_id=:h and (cast(:ref as text) is null or c.occurrence_ref=:ref)
        order by c.reported_at,c.occurrence_ref
        """).param("tenant",tenant).param("h",handoff).param("ref",occurrence)
        .query((rs,n)->new Evidence(rs.getString(1),rs.getString(2),rs.getObject(3,UUID.class))).list();
  }

  UUID discard(String tenant,String handoff,Discard decision,TrustedHumanContext actor) {
    if (decision==null || decision.decisionId()==null || !validEvidence(decision.occurrenceRef(),decision.itemSha256())
        || decision.reasonCode()==null || !decision.reasonCode().matches("[A-Z][A-Z0-9_]{0,63}")) throw invalid();
    var evidence=get(tenant,handoff,decision.occurrenceRef()).stream().findFirst().orElseThrow(ApiConflictOccurrences::changed);
    if (!evidence.itemSha256().equals(decision.itemSha256())) throw changed();
    String digest=HistoricalContractCatalog.hash(handoff+"|"+decision.occurrenceRef()+"|"+decision.itemSha256());
    if (evidence.decisionId()!=null) {
      if (!decision.decisionId().equals(evidence.decisionId()) || !db.sql("""
          select exists(select 1 from ouf_udp.governance_audit where audit_id=:id and actor_subject=:actor
            and reason=:reason and evidence_hash=:digest)
          """).param("id",decision.decisionId()).param("actor",actor.subject()).param("reason",decision.reasonCode())
          .param("digest",digest).query(Boolean.class).single()) throw changed();
      return evidence.decisionId();
    }
    int inserted=db.sql("""
        insert into ouf_udp.governance_audit(audit_id,action,outcome,actor_type,actor_subject,tenant_id,capability,
          authorization_decision_ref,reason,correlation_id,evidence_hash)
        values(:id,'UDP_API_KEEP_ORIGINAL','APPROVED','HUMAN',:actor,:tenant,:capability,:auth,:reason,:correlation,:digest)
        on conflict(audit_id) do nothing
        """).param("id",decision.decisionId()).param("actor",actor.subject()).param("tenant",tenant)
        .param("capability",ApiQuarantineService.APPROVE).param("auth",actor.authorizationDecisionRef())
        .param("reason",decision.reasonCode()).param("correlation",actor.correlationId()).param("digest",digest).update();
    if (inserted!=1) throw changed();
    db.sql("insert into ouf_udp.api_conflict_occurrence_discard(occurrence_ref,decision_id) values(:ref,:id)")
        .param("ref",decision.occurrenceRef()).param("id",decision.decisionId()).update();
    return decision.decisionId();
  }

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
