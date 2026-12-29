package it.comune.trieste.ouf.udp;

import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import static it.comune.trieste.ouf.udp.CodelistRetry.*;
import static it.comune.trieste.ouf.udp.CodelistRetry.State.*;
import static it.comune.trieste.ouf.udp.LotContract.*;

/** Transitions run inside the caller's short transaction. No I/O under the row locks. */
record CodelistRecoveryStore(JdbcClient db) {
  record Ticket(UUID id,long fence,String scope,String incident,CodelistRetry retry,boolean v2) {
    Ticket(UUID id,long fence,String scope,String incident,CodelistRetry retry){
      this(id,fence,scope,incident,retry,false);
    }
    String reportingKey(Cause cause,Instant now){
      // The age threshold may already have opened this episode before attempt 128.
      return retry.number()==1 && (!v2 || !retry.exhausted(now))?key(cause):incident;
    }
    boolean probe(){return retry.state()==PROBING;}
    boolean dispatch(){return probe() || retry.state()==RUNNING;}
    String key(Cause cause){return hash(List.of(scope,cause.operation(),cause.dependency()));}
  }
  static OffsetDateTime utc(Instant time){return time.truncatedTo(java.time.temporal.ChronoUnit.MICROS).atOffset(ZoneOffset.UTC);}

  static final class LeaseLost extends IllegalStateException {
    LeaseLost(){super("UDP_CODELIST_LEASE_LOST");}
  }

  Instant now(){
    return db.sql("select clock_timestamp()").query((r,i)->r.getTimestamp(1).toInstant()).single();
  }

  UUID create(String kind,String ref,String key){
    return create(kind,ref,key,null);
  }

  UUID create(String kind,String ref,String key,UUID attestation){
    var now=now();
    var id=UUID.randomUUID();
    int n=db.sql("""
        insert into ouf_udp.codelist_recovery_operation
          (id,kind,expected_version,target_ref,effect_key,incident_key,due,attestation_ref)
        values(:id,:kind,1,:ref,:key,:key,:now,:att) on conflict do nothing
        """).param("id",id).param("kind",kind).param("ref",ref,java.sql.Types.VARCHAR)
        .param("att",attestation,java.sql.Types.OTHER).param("key",key).param("now",utc(now)).update();
    if(n==0)return null;
    start(id,1,now);
    return id;
  }

  void start(UUID id,long number,Instant now){
    db.sql("insert into ouf_udp.codelist_recovery_session(operation_id,number,started) values(:id,:n,:now)")
        .param("id",id).param("n",number).param("now",utc(now)).update();
  }

  Ticket lock(UUID id,Cause initial){
    return db.sql("""
        select r.*,s.started,s.attempts session_attempts,
          jsonb_path_exists(coalesce(p.bundle,i.mapping),'$.include[*].codelist ? (@.contract == "ouf.codelist.rule.v2" || @.contract == "ouf.codelist.rule.v3")') v2,
          coalesce(p.tenant_id,a.tenant_id) tenant_id,coalesce(p.source_id,a.source_id) source_id
        from ouf_udp.codelist_recovery_operation r
        join ouf_udp.codelist_recovery_session s on s.operation_id=r.id and s.number=r.session_no
        left join ouf_udp.lot_profile p on p.bundle_ref=r.target_ref
        left join ouf_udp.lot_attestation a on a.attestation_ref=r.attestation_ref
        left join ouf_udp.lot_install_request i on i.attestation_ref=r.attestation_ref
        where r.id=:id for update of r
        """).param("id",id).query((r,i)->new Ticket(id,r.getLong("fence"),
            hash(List.of(r.getString("tenant_id"),r.getString("source_id"))),r.getString("incident_key"),
            new CodelistRetry(State.valueOf(r.getString("state")),r.getLong("session_no"),
                r.getTimestamp("started").toInstant(),r.getLong("session_attempts"),r.getLong("attempts"),
                r.getLong("probes"),r.getTimestamp("due").toInstant(),r.getString("failed_operation")==null
                ?initial:new Cause(r.getString("failed_dependency"),r.getString("failed_operation"))),r.getBoolean("v2")))
        .single();
  }

  Ticket reserve(UUID id,Cause initial){
    var ticket=lock(id,initial);
    var now=now();
    var prior=ticket.retry;
    var next=ticket.v2?prior.reserveV2(now):prior.reserve(now);
    if(next==prior)return null;
    if(next.state()==PROBING){
      String key=ticket.key(next.cause());
      db.sql("""
          insert into ouf_udp.codelist_probe(probe_key,due) values(:key,:now) on conflict do nothing
          """).param("key",key).param("now",utc(now)).update();
      var slot=db.sql("""
          select p.due,p.positive_at>s.exhausted_at as recovered
          from ouf_udp.codelist_probe p,ouf_udp.codelist_recovery_session s
          where p.probe_key=:key and s.operation_id=:id and s.number=:n for update of p
          """).param("key",key).param("id",id).param("n",prior.number())
          .query((r,i)->new Slot(r.getTimestamp(1).toInstant(),r.getBoolean(2))).single();
      now=now();
      // Only a digest read is transferable without checking the other job's live inputs.
      if(slot.recovered && "READ_ARTIFACT".equals(prior.cause().operation())){
        next=prior.reopened(now);
      }else if(slot.due.isAfter(now)){
        next=prior.pause(slot.due,prior.cause());
      }else{
        next=prior.reserve(now);
        db.sql("""
            update ouf_udp.codelist_probe set due=:due,positive_at=null,owner_id=:id,owner_fence=:f,
              dispatched_at=null where probe_key=:key
            """).param("id",id).param("f",ticket.fence+1)
            .param("due",utc(next.due())).param("key",key).update();
      }
    }
    return save(ticket,next,now,false);
  }
  private record Slot(Instant due,boolean recovered){}

  private boolean active(Ticket ticket){
    return db.sql("""
        select 1 from ouf_udp.codelist_recovery_operation
        where id=:id and fence=:f and state=:state and lease_until>clock_timestamp() for update
        """).param("id",ticket.id).param("f",ticket.fence).param("state",ticket.retry.state().name())
        .query(Integer.class).optional().isPresent();
  }

  // Consume the reservation once. Move the shared floor from booking to actual dispatch.
  boolean dispatchProbe(Ticket ticket){
    return ticket.probe() && active(ticket) && db.sql("""
        update ouf_udp.codelist_probe p set dispatched_at=clock_timestamp(),
          due=clock_timestamp()+interval '15 minutes'
        from ouf_udp.codelist_recovery_operation r
        where p.probe_key=:key and p.owner_id=:id and p.owner_fence=:f and p.dispatched_at is null
          and r.id=p.owner_id and r.fence=p.owner_fence and r.lease_until>clock_timestamp()
        """).param("key",ticket.key(ticket.retry.cause())).param("id",ticket.id).param("f",ticket.fence)
        .update()==1;
  }

  // Admission, credentials or lake metadata lookup can delay the actual read.
  void confirmProbe(Ticket ticket){
    if(!active(ticket) || db.sql("""
        update ouf_udp.codelist_probe p set due=clock_timestamp()+interval '15 minutes'
        from ouf_udp.codelist_recovery_operation r
        where p.probe_key=:key and p.owner_id=:id and p.owner_fence=:f and p.dispatched_at is not null
          and r.id=p.owner_id and r.fence=p.owner_fence and r.lease_until>clock_timestamp()
        """).param("key",ticket.key(ticket.retry.cause())).param("id",ticket.id).param("f",ticket.fence)
        .update()!=1)throw new LeaseLost();
  }

  Ticket finish(Ticket ticket,Cause evidence,RuntimeException failure){
    var prior=ticket.retry;
    if(!active(ticket))return null;
    var now=now();
    var next=failure==null?prior.positive(now,evidence):ticket.v2?prior.failedV2(now,evidence,failure):prior.failed(now,evidence,failure);
    if(ticket.probe()){
      int changed=db.sql("""
          update ouf_udp.codelist_probe set due=greatest(due,:due),
            positive_at=case when :ok then :now else positive_at end where probe_key=:key
            and owner_id=:id and owner_fence=:f and (not :ok or dispatched_at is not null)
          """).param("due",utc(next.due())).param("ok",next.state()==READY).param("now",utc(now))
          .param("id",ticket.id).param("f",ticket.fence).param("key",ticket.key(prior.cause())).update();
      if(changed!=1)return null;
    }
    return save(ticket,next,now,true);
  }

  // Progress belongs to the immutable input, across workers and retry sessions.
  com.fasterxml.jackson.databind.JsonNode progress(Ticket ticket){
    return db.sql("""
        select progress::text from ouf_udp.codelist_recovery_operation
        where id=:id and fence=:f and state='RUNNING' and lease_until>clock_timestamp()
        """).param("id",ticket.id).param("f",ticket.fence).query(String.class).optional()
        .map(LotContract::read).orElseThrow(LeaseLost::new);
  }

  Instant renew(Ticket ticket,Cause stage,com.fasterxml.jackson.databind.JsonNode progress){
    return db.sql("""
        with boundary as (select clock_timestamp() as observed)
        update ouf_udp.codelist_recovery_operation r
        set progress=progress || cast(:progress as jsonb), failed_operation=:op,failed_dependency=:dep,
            due=case when :v2 then observed+interval '120 seconds'
              else least(observed+interval '120 seconds',s.started+interval '24 hours') end,
            lease_until=case when :v2 then observed+interval '120 seconds'
              else least(observed+interval '120 seconds',s.started+interval '24 hours') end
        from boundary,ouf_udp.codelist_recovery_session s
        where r.id=:id and r.fence=:f and r.state='RUNNING' and r.lease_until>observed
          and s.operation_id=r.id and s.number=r.session_no
        returning r.lease_until
        """).param("id",ticket.id).param("f",ticket.fence).param("progress",progress.toString()).param("v2",ticket.v2)
        .param("op",stage.operation()).param("dep",stage.dependency())
        .query((r,i)->r.getTimestamp(1).toInstant()).optional().orElseThrow(LeaseLost::new);
  }

  private Ticket save(Ticket ticket,CodelistRetry next,Instant now,boolean finishing){
    var prior=ticket.retry;
    var cause=next.cause();
    boolean exhausted=next.state()==PROBE;
    String incident=ticket.incident;
    boolean reporting=ticket.v2 && next.state()!=INVALID && next.exhausted(now);
    if(reporting || exhausted && prior.state()!=PROBE && prior.state()!=PROBING){
      incident=ticket.reportingKey(cause,now);
      db.sql("""
          insert into ouf_udp.codelist_incident(incident_key) values(:key)
          on conflict(incident_key) do update set status='OPEN'
          """).param("key",incident).update();
    }
    if(next.number()!=prior.number())start(ticket.id,next.number(),now);
    check(db.sql("""
        update ouf_udp.codelist_recovery_session set attempts=:a,probes=probes+:probes,
          failed_dependency=:dep,failed_operation=:op,
          exhausted_at=case when :exhausted then coalesce(exhausted_at,:now) else exhausted_at end
        where operation_id=:id and number=:n
        """).param("id",ticket.id).param("n",next.number()).param("a",next.attempts())
        .param("probes",next.probes()-prior.probes()).param("exhausted",exhausted).param("now",utc(now))
        .param("dep",cause.dependency()).param("op",cause.operation()).update()==1);
    if(db.sql("""
        update ouf_udp.codelist_recovery_operation set state=:state,fence=fence+1,due=:due,
          session_no=:n,attempts=:a,probes=:probes,incident_key=:key,failed_dependency=:dep,failed_operation=:op,
          lease_until=case when :running then :lease end
        where id=:id and fence=:f and (not :finishing or lease_until>clock_timestamp())
        """).param("finishing",finishing).param("id",ticket.id).param("f",ticket.fence).param("state",next.state().name())
        .param("n",next.number()).param("a",next.total()).param("probes",next.probes()).param("key",incident)
        .param("dep",cause.dependency()).param("op",cause.operation()).param("due",utc(next.due()))
        .param("running",next.state()==RUNNING || next.state()==PROBING)
        .param("lease",utc(next.state()==RUNNING?next.due():now.plusSeconds(120))).update()!=1)throw new LeaseLost();
    return new Ticket(ticket.id,ticket.fence+1,ticket.scope,incident,next,ticket.v2);
  }

  void complete(Ticket ticket,String result){
    if(db.sql("""
        update ouf_udp.codelist_recovery_operation set state=:result,progress='{}',lease_until=null
        where id=:id and fence=:f and state='RUNNING' and lease_until>clock_timestamp()
        """).param("id",ticket.id).param("f",ticket.fence).param("result",result).update()!=1)throw new LeaseLost();
    resolve(ticket.incident);
  }

  void resolve(String incident){
    db.sql("select 1 from ouf_udp.codelist_incident where incident_key=:key for update")
        .param("key",incident).query(Integer.class).optional();
    db.sql("""
        update ouf_udp.codelist_incident set status='RESOLVED' where incident_key=:key
        and not exists(select from ouf_udp.codelist_recovery_operation r where r.incident_key=:key
          and r.state in ('PROBE','PROBING','RUNNING','READY','INVALID'))
        """).param("key",incident).update();
  }
}
