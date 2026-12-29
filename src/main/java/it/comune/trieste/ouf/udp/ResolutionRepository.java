package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class ResolutionRepository {
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.lake.tenant-id:}") private String tenant = "";
  private static final String CURRENT_CLAIM="job_id=:j and handoff_id=:handoff and state in ('RUNNING','ROW_RUNNING') and claimed_by=:w and state_version=:v and coalesce(api_provenance_dispatch_at,api_delta_dispatch_at,lease_until)>clock_timestamp()";
  private final JdbcClient db;
  private final ObjectMapper json;
  private final FrozenContractValidator contracts;
  public ResolutionRepository(JdbcClient db,ObjectMapper json,FrozenContractValidator contracts){
    this.db=db;
    this.json=json;
    this.contracts=contracts;
  }
  void validateStoredApiHandoff(Claim claim){
    if(claim.payload().containsKey("codeResolutions"))
      LotContract.validatePayload(contracts,LotContract.JSON.valueToTree(claim.payload()));
    else contracts.validate("/contracts/rc3/ingestion/handoff-payload-v1.json",claim.payload());
    RowPropertyProvenance.validateApiHandoff(claim.payload());
    ApiObservation.parse(claim.payload());
  }
  @Transactional public Optional<Claim> claim(String worker,Duration lease){
    return claim(worker,lease,false);
  }
  @Transactional public Optional<Claim> claimPublished(String worker,Duration lease){
    return claim(worker,lease,true);
  }
  // Former finite read budgets stopped before resolution. Reclaim only those proven
  // pre-effect waits, through the same file/API fences and worker as a normal pause.
  private static final String LEGACY_WAIT="""
      (j.state='QUARANTINED' and j.claimed_by is null and j.lease_until is null
       and j.api_provenance_quarantine_code is null and h.state='DURABLE'
       and j.updated_at<=transaction_timestamp()-interval '15 minutes'
       and ((j.safe_failure_code='UDP_REFERENCE_INTEGRITY_MISSING'
             and j.integrity_attempts>0 and jsonb_array_length(j.missing_ref_hashes)>0)
         or (j.safe_failure_code='UDP_PUBLICATION_RETRY_EXHAUSTED' and j.dependency_episode_id is not null))
       and not exists(select from ouf_udp.materialization_observation o where o.handoff_id=j.handoff_id)
       and not exists(select from ouf_udp.object_revision r where r.source_handoff_id=j.handoff_id)
       and not exists(select from ouf_udp.property_contribution p where p.handoff_id=j.handoff_id)
       and not exists(select from ouf_udp.source_binding b where b.first_handoff_id=j.handoff_id))
      """;
  private Optional<Claim> claim(String worker,Duration lease,boolean published){
    // Historical jobs without api_semantics retain file behavior even if their envelope carried the extension.
    return db.sql("""
        with candidate as (
          select j.job_id from ouf_udp.materialization_job j join ouf_udp.handoff_intake h using(handoff_id)
          where (:published and j.api_semantics and (
              (j.state in ('PAUSED','RUNNING') and j.api_delta_dispatch_at<=transaction_timestamp())
              or (j.state in ('ROW_PAUSED','ROW_RUNNING') and j.api_provenance_dispatch_at<=transaction_timestamp())
              or
        """ + LEGACY_WAIT + """
              or (j.state='QUARANTINED' and coalesce(j.api_provenance_quarantine_code,j.safe_failure_code)='UDP_EVENT_CONFLICT'
                and not exists(select 1 from ouf_udp.api_handoff_outcome a where a.handoff_id=h.handoff_id)
                and exists(select 1 from ouf_udp.api_conflict_resolution r join ouf_udp.api_handoff_outcome a using(handoff_id)
                  where a.tenant_id=j.api_tenant_id and a.source_id=h.source_id))
              or (j.state='QUARANTINED' and coalesce(j.api_provenance_quarantine_code,j.safe_failure_code)='UDP_SOURCE_EPOCH_CHANGED'
                and exists(select 1 from ouf_udp.api_epoch_transition e
                  where e.tenant_id=coalesce(j.api_tenant_id,(select l.tenant_id from ouf_udp.lake_object l
                    where l.lake_object_id=coalesce(h.raw_lake_object_id,h.source_raw_lake_object_id)
                      and l.source_id=h.source_id and l.type_code=h.type_code and l.tier='RAW'))
                    and e.source_id=h.source_id
                    and e.accepted_epoch=h.payload_json#>>'{apiObservation,epoch}'
                    and not exists(select 1 from ouf_udp.api_epoch_transition next where next.tenant_id=e.tenant_id
                      and next.source_id=e.source_id and next.previous_epoch=e.accepted_epoch))))
            and not
        """ + ApiConflictOccurrences.BLOCKED_BY_OCCURRENCE.formatted("coalesce(j.api_tenant_id,:tenant)", "h.source_id", "h.handoff_id") + """

            and not exists(select 1 from ouf_udp.api_source_block b
              where b.source_id=h.source_id and b.tenant_id=coalesce(j.api_tenant_id,:tenant)
                and (b.evidence_handoff<>h.handoff_id or not exists(
                  select 1 from ouf_udp.api_quarantine_decision d where d.handoff_id=b.evidence_handoff
                    and d.tenant_id=b.tenant_id and d.action='ACCEPT_INCOMING'))))
          or (not j.api_semantics and (j.state in ('READY','ROW_READY') or (j.state in ('RUNNING','ROW_RUNNING') and j.lease_until<transaction_timestamp())
            or (j.state in ('PAUSED','ROW_PAUSED') and j.next_integrity_check_at<=transaction_timestamp())
            or
        """ + LEGACY_WAIT + """
            ))
          order by j.created_at for update of j skip locked limit 1
        )
        update ouf_udp.materialization_job j set state='RUNNING',state_version=state_version+1,claimed_by=:w,
          lease_until=transaction_timestamp()+(:m*interval '1 millisecond'),attempts=attempts+1,updated_at=transaction_timestamp(),
          api_delta_dispatch_at=case when j.api_semantics then transaction_timestamp()+(:m*interval '1 millisecond') end,
          api_provenance_dispatch_at=case when j.api_semantics and jsonb_exists(h.payload_json,'propertyProvenance')
            then transaction_timestamp()+(:m*interval '1 millisecond') end,
          safe_failure_code=case when j.api_semantics and (j.state='QUARANTINED'
            or j.safe_failure_code in ('UDP_EVENT_CONFLICT','UDP_SOURCE_EPOCH_CHANGED'))
            then null else j.safe_failure_code end
        from candidate c,ouf_udp.handoff_intake h where j.job_id=c.job_id and h.handoff_id=j.handoff_id
        returning j.job_id,j.handoff_id,h.type_code,(case when j.api_semantics then h.payload_json else h.payload_json-'apiObservation' end)::text,j.integrity_baseline_hash,j.integrity_attempts,
          j.state_version,j.updated_at,coalesce(j.api_provenance_dispatch_at,j.api_delta_dispatch_at,j.lease_until)
        """)
      .param("tenant",tenant).param("published",published).param("w",worker).param("m",lease.toMillis()).query((r,n)->new Claim(r.getObject(1,UUID.class),r.getString(2),r.getString(3),read(r.getString(4)),worker,r.getString(5),r.getInt(6),r.getLong(7),r.getTimestamp(8).toInstant(),r.getTimestamp(9).toInstant())).optional();
  }
  void renewClaim(Claim claim,java.time.Instant until){
    // V42 routes RUNNING to the API clock, then V41 restores ROW_RUNNING for provenance jobs.
    int changed=db.sql("update ouf_udp.materialization_job set state='RUNNING',lease_until=:until where "+CURRENT_CLAIM)
        .param("until",CodelistRecoveryStore.utc(until)).param("j",claim.jobId()).param("handoff",claim.handoffId())
        .param("w",claim.worker()).param("v",claim.stateVersion()).update();
    if(changed!=1)throw new CodelistRecoveryStore.LeaseLost();
  }
  public void lockClaim(Claim claim){
    if(db.sql("select 1 from ouf_udp.materialization_job where "+CURRENT_CLAIM+" for update")
        .param("j",claim.jobId()).param("w",claim.worker()).param("v",claim.stateVersion()).param("handoff",claim.handoffId())
        .query(Integer.class).optional().isEmpty())throw new IllegalStateException("UDP_RESOLUTION_LEASE_LOST");
  }
  @Transactional public void parkForApiSource(Claim claim){
    int changed=db.sql("""
        update ouf_udp.materialization_job set state='PAUSED',state_version=state_version+1,claimed_by=null,
          lease_until=null,next_integrity_check_at=transaction_timestamp(),safe_failure_code=null,
          updated_at=transaction_timestamp() where
        """+CURRENT_CLAIM).param("j",claim.jobId()).param("w",claim.worker())
        .param("v",claim.stateVersion()).param("handoff",claim.handoffId()).update();
    if(changed!=1)throw new IllegalStateException("UDP_RESOLUTION_LEASE_LOST");
  }
  @Transactional public void recordMaterializationType(Claim claim,String canonicalType){
    lockClaim(claim);
    var recorded=db.sql("""
        select safe_detail->>'canonicalType' from ouf_udp.handoff_event
        where handoff_id=:h and event_type='MATERIALIZATION_TYPE_VERIFIED'
        """).param("h",claim.handoffId()).query(String.class).optional();
    if(recorded.isEmpty()){
      event(claim.handoffId(),"MATERIALIZATION_TYPE_VERIFIED",Map.of("canonicalType",canonicalType));
    }else if(!recorded.orElseThrow().equals(canonicalType)){
      throw new IllegalStateException("UDP_MATERIALIZATION_TYPE_DRIFT");
    }
  }
  @Transactional public void integrityPassed(Claim claim,String baselineHash){int n=db.sql("update ouf_udp.materialization_job set integrity_baseline_hash=:hash,missing_ref_hashes='[]'::jsonb,integrity_checked_at=transaction_timestamp(),next_integrity_check_at=null,safe_failure_code=null,updated_at=transaction_timestamp() where "+CURRENT_CLAIM).param("hash",baselineHash).param("j",claim.jobId()).param("w",claim.worker()).param("v",claim.stateVersion()).param("handoff",claim.handoffId()).update();if(n!=1)throw new IllegalStateException("UDP_RESOLUTION_LEASE_LOST");event(claim.handoffId(),"REFERENCE_INTEGRITY_PASSED",Map.of("baselineHash",baselineHash));}
  @Transactional public void quarantine(Claim claim,String code){quarantine(claim,code,Map.of());}
  @Transactional public void quarantine(Claim claim,String code,Map<String,Object> diagnostics){String safe=safe(code);int n=db.sql("update ouf_udp.materialization_job set state='QUARANTINED',state_version=state_version+1,claimed_by=null,lease_until=null,integrity_attempts=integrity_attempts+1,integrity_checked_at=transaction_timestamp(),next_integrity_check_at=null,safe_failure_code=:code,updated_at=transaction_timestamp() where "+CURRENT_CLAIM).param("code",safe).param("j",claim.jobId()).param("w",claim.worker()).param("v",claim.stateVersion()).param("handoff",claim.handoffId()).update();if(n!=1)throw new IllegalStateException("UDP_RESOLUTION_LEASE_LOST");var detail=new LinkedHashMap<String,Object>(diagnostics);detail.put("safeFailureCode",safe);event(claim.handoffId(),"UDP_RESOLUTION_REVIEW_REQUIRED".equals(safe)?"RESOLUTION_REVIEW_REQUIRED":"REFERENCE_INTEGRITY_QUARANTINED",detail);}
  @Transactional public void awaitValidity(Claim claim,java.time.OffsetDateTime validFrom){
    int n=db.sql("update ouf_udp.materialization_job set state='PAUSED',state_version=state_version+1,claimed_by=null,lease_until=null,next_integrity_check_at=:at,safe_failure_code='UDP_GEOMETRY_NOT_YET_VALID',updated_at=transaction_timestamp() where "+CURRENT_CLAIM).param("at",validFrom).param("j",claim.jobId()).param("w",claim.worker()).param("v",claim.stateVersion()).param("handoff",claim.handoffId()).update();
    if(n!=1)throw new IllegalStateException("UDP_RESOLUTION_LEASE_LOST");event(claim.handoffId(),"GEOMETRY_VALIDITY_DEFERRED",Map.of("validFrom",validFrom.toString()));
  }
  @Transactional public void complete(Claim claim){int n=db.sql("update ouf_udp.materialization_job set state='SUCCEEDED',state_version=state_version+1,claimed_by=null,lease_until=null,updated_at=transaction_timestamp() where "+CURRENT_CLAIM).param("j",claim.jobId()).param("w",claim.worker()).param("v",claim.stateVersion()).param("handoff",claim.handoffId()).update();if(n!=1)throw new IllegalStateException("UDP_RESOLUTION_LEASE_LOST");db.sql("update ouf_udp.handoff_intake set state='PROCESSED',processed_at=transaction_timestamp() where handoff_id=:h and state in('DURABLE','PROCESSING')").param("h",claim.handoffId()).update();event(claim.handoffId(),"RESOLUTION_COMPLETED",Map.of());}
  @Transactional public void fail(Claim claim,String safeCode){int changed=db.sql("update ouf_udp.materialization_job set state='FAILED',state_version=state_version+1,claimed_by=null,lease_until=null,safe_failure_code=:c,updated_at=transaction_timestamp() where "+CURRENT_CLAIM).param("c",safe(safeCode)).param("j",claim.jobId()).param("w",claim.worker()).param("v",claim.stateVersion()).param("handoff",claim.handoffId()).update();if(changed!=1)return;db.sql("update ouf_udp.handoff_intake set state='FAILED',failure_code=:c where handoff_id=:h").param("c",safe(safeCode)).param("h",claim.handoffId()).update();event(claim.handoffId(),"RESOLUTION_FAILED",Map.of());}
  private void event(String handoff,String type,Map<String,Object> detail){db.sql("insert into ouf_udp.handoff_event(event_id,handoff_id,event_type,safe_detail) values(gen_random_uuid(),:h,:t,cast(:d as jsonb))").param("h",handoff).param("t",type).param("d",write(detail)).update();}
  private Map<String,Object> read(String value){try{return json.readValue(value,new TypeReference<>(){});}catch(Exception e){throw new IllegalStateException("UDP_STORED_JSON_INVALID",e);}}
  private String write(Object value){try{return json.writeValueAsString(value);}catch(Exception e){throw new IllegalStateException("UDP_STORED_JSON_INVALID",e);}}
  private static String safe(String value){return value!=null&&value.matches("UDP_[A-Z0-9_]{1,70}")?value:"UDP_RESOLUTION_FAILED";}
  public record Claim(UUID jobId,String handoffId,String typeCode,Map<String,Object> payload,String worker,String integrityBaselineHash,int integrityAttempts,long stateVersion,
      java.time.Instant claimedAt,java.time.Instant leaseUntil){
    public Claim(UUID jobId,String handoffId,String typeCode,Map<String,Object> payload,String worker,String integrityBaselineHash,int integrityAttempts,long stateVersion){
      this(jobId,handoffId,typeCode,payload,worker,integrityBaselineHash,integrityAttempts,stateVersion,null,null);
    }
    public Claim(UUID jobId,String handoffId,String typeCode,Map<String,Object> payload,String worker,String integrityBaselineHash,int integrityAttempts){this(jobId,handoffId,typeCode,payload,worker,integrityBaselineHash,integrityAttempts,-1);}
  }
}
