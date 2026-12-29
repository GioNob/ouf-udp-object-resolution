package it.comune.trieste.ouf.udp;

import java.time.*;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/** Durable retry of idempotent reference reads. Thresholds report an episode, never end it. */
@Service
public class PublicationDependencyRecovery {
  private final JdbcClient db;private final int maximumAttempts;private final long maximumMillis;
  public PublicationDependencyRecovery(JdbcClient db,
      @Value("${ouf.udp.publication-recovery.max-attempts:128}") int attempts,
      @Value("${ouf.udp.publication-recovery.max-elapsed-ms:86400000}") long millis){
    if(attempts<1||attempts>128||millis<1||millis>86400000)throw new IllegalArgumentException("UDP_PUBLICATION_RECOVERY_CONFIG_INVALID");
    this.db=db;this.maximumAttempts=attempts;this.maximumMillis=millis;
  }
  // Reporting has its own clock. Never acquire a claim or move the owner's retry floor.
  @org.springframework.scheduling.annotation.Scheduled(fixedDelay=60000,initialDelay=60000)
  @Transactional public void reportOverdue(){
    db.sql("""
        with due as (
          select j.* from ouf_udp.materialization_job j
          where state in ('PAUSED','ROW_PAUSED') and dependency_episode_id is not null
            and dependency_started_at<=transaction_timestamp()-(:ms * interval '1 millisecond')
            and not exists(select from ouf_udp.handoff_event e where e.event_id=j.dependency_episode_id)
          order by dependency_started_at,job_id limit 256 for update of j skip locked
        )
        """+ISSUE+" from due on conflict(event_id) do nothing").param("ms",maximumMillis).update();
  }

  @Transactional public boolean beforeAttempt(ResolutionRepository.Claim claim){
    var row=lock(claim);
    if(row.get("dependency_started_at")==null)return true;
    if(!time(row,"observed_at").isBefore(time(row,"dependency_started_at").plusMillis(maximumMillis)))
      openIssue(claim);
    db.sql("update ouf_udp.materialization_job set dependency_attempts=dependency_attempts+1,dependency_cumulative_attempts=dependency_cumulative_attempts+1 where job_id=:j")
      .param("j",claim.jobId()).update();
    return true;
  }
  @Transactional public void defer(ResolutionRepository.Claim claim,PublicationAccessFailure failure){
    if(!failure.retryable())throw new IllegalArgumentException("UDP_NONTRANSIENT_RETRY_DENIED");
    waitForRead(claim,failure.retryNotBefore(),null);
  }
  @Transactional public void missing(ResolutionRepository.Claim claim,List<String> hashes){
    waitForRead(claim,null,hashes);
  }
  private void waitForRead(ResolutionRepository.Claim claim,Instant retryAfter,List<String> missing){
    var row=lock(claim);var now=time(row,"observed_at");
    int attempts=((Number)row.get("dependency_attempts")).intValue();
    Instant started;
    if(row.get("dependency_started_at")==null){
      started=claim.claimedAt()==null ? time(row,"updated_at") : claim.claimedAt();
      attempts=1;
      // V16 missing references had their own durable counter and no publication episode.
      if(row.get("integrity_checked_at")!=null&&Boolean.TRUE.equals(row.get("had_missing_refs"))){
        started=time(row,"integrity_checked_at");
        attempts+=claim.integrityAttempts();
      }
      db.sql("""
          update ouf_udp.materialization_job set dependency_episode_id=gen_random_uuid(),
            dependency_started_at=:started,dependency_attempts=:attempts,
            dependency_cumulative_attempts=dependency_cumulative_attempts+:attempts where job_id=:j
          """).param("attempts",attempts).param("started",started.atOffset(ZoneOffset.UTC)).param("j",claim.jobId()).update();
    }else started=time(row,"dependency_started_at");
    boolean report=attempts>=maximumAttempts||!now.isBefore(started.plusMillis(maximumMillis));
    int step=report?Integer.MAX_VALUE:attempts;
    var due=report?now.plusSeconds(900):now.plusMillis(delayMillis(step,ThreadLocalRandom.current().nextDouble(.8,1.2)));
    if(retryAfter!=null && retryAfter.isAfter(due)){
      // Spread workers beyond the admission floor, even when the server delay dominates.
      long spread=delayMillis(step,1.0)/5;
      due=retryAfter.plusMillis(ThreadLocalRandom.current().nextLong(spread+1));
      if(!retryAfter.isAfter(now.plusSeconds(900)) && due.isAfter(now.plusSeconds(900)))due=now.plusSeconds(900);
    }
    if(missing!=null){
      db.sql("""
          update ouf_udp.materialization_job set integrity_attempts=integrity_attempts+1,
            missing_ref_hashes=to_jsonb(cast(:hashes as text[])),integrity_checked_at=transaction_timestamp()
          where job_id=:j
          """).param("hashes",missing.toArray(String[]::new)).param("j",claim.jobId()).update();
    }
    db.sql("update ouf_udp.materialization_job set state='PAUSED',state_version=state_version+1,claimed_by=null,lease_until=null,next_integrity_check_at=:due,safe_failure_code=:code,updated_at=transaction_timestamp() where job_id=:j")
      .param("code",missing==null?"UDP_PUBLICATION_UNAVAILABLE":"UDP_REFERENCE_INTEGRITY_MISSING")
      .param("due",OffsetDateTime.ofInstant(due,ZoneOffset.UTC)).param("j",claim.jobId()).update();
    if(report)openIssue(claim);
    event(claim,missing==null?"PUBLICATION_DEPENDENCY_RETRY_WAIT":"REFERENCE_INTEGRITY_PAUSED",attempts);
  }
  @Transactional public boolean recovered(ResolutionRepository.Claim claim){
    var row=lock(claim);if(row.get("dependency_started_at")==null)return true;
    event(claim,"PUBLICATION_DEPENDENCY_RECOVERED",((Number)row.get("dependency_attempts")).intValue());
    db.sql("update ouf_udp.materialization_job set dependency_episode_id=null,dependency_started_at=null,dependency_attempts=0 where job_id=:j")
      .param("j",claim.jobId()).update();
    return true;
  }
  private Map<String,Object> lock(ResolutionRepository.Claim claim){
    var rows=db.sql("select dependency_started_at,dependency_attempts,updated_at,integrity_checked_at,jsonb_array_length(missing_ref_hashes)>0 had_missing_refs,transaction_timestamp() observed_at from ouf_udp.materialization_job where job_id=:j and handoff_id=:h and state in ('RUNNING','ROW_RUNNING') and claimed_by=:w and state_version=:v and coalesce(api_provenance_dispatch_at,api_delta_dispatch_at,lease_until)>clock_timestamp() for update")
      .param("j",claim.jobId()).param("h",claim.handoffId()).param("w",claim.worker()).param("v",claim.stateVersion()).query().listOfRows();
    if(rows.size()!=1)throw new IllegalStateException("UDP_RESOLUTION_LEASE_LOST");
    return rows.getFirst();
  }
  private static final String ISSUE="""
        insert into ouf_udp.handoff_event(event_id,handoff_id,event_type,safe_detail)
        select dependency_episode_id,handoff_id,'PUBLICATION_DEPENDENCY_ISSUE_OPEN',
          jsonb_build_object('episodeId',dependency_episode_id,'attempts',dependency_attempts,
            'startedAt',dependency_started_at,'safeFailureCode',safe_failure_code)
        """;
  private void openIssue(ResolutionRepository.Claim claim){
    db.sql(ISSUE+" from ouf_udp.materialization_job where job_id=:j on conflict(event_id) do nothing")
        .param("j",claim.jobId()).update();
  }
  private void event(ResolutionRepository.Claim claim,String type,int attempts){
    db.sql("""
        insert into ouf_udp.handoff_event(event_id,handoff_id,event_type,safe_detail)
        select gen_random_uuid(),handoff_id,:type,
          jsonb_build_object('episodeId',dependency_episode_id,'attempts',:attempts,
            'cumulativeAttempts',dependency_cumulative_attempts,'profile','ouf.publication-read-retry.v2')
          || case when :type='REFERENCE_INTEGRITY_PAUSED' then
            jsonb_build_object('missingRefHashes',missing_ref_hashes,'integrityAttempt',integrity_attempts)
            else '{}'::jsonb end
        from ouf_udp.materialization_job where job_id=:j
        """)
      .param("type",type).param("attempts",attempts).param("j",claim.jobId()).update();
  }
  private static Instant time(Map<String,Object> row,String key){Object value=row.get(key);return value instanceof OffsetDateTime offset?offset.toInstant():((java.sql.Timestamp)value).toInstant();}
  static long delayMillis(int attempts,double multiplier){
    if(attempts<1||multiplier<.8||multiplier>1.2)throw new IllegalArgumentException();
    long[] delays={5000,15000,60000,300000,900000};
    return Math.min(900_000L,(long)(delays[Math.min(attempts-1,delays.length-1)]*multiplier));
  }
}
