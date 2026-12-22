package it.comune.trieste.ouf.udp;

import java.time.*;
import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import static it.comune.trieste.ouf.udp.CodelistRetry.*;
import static it.comune.trieste.ouf.udp.CodelistRetry.State.*;
import static it.comune.trieste.ouf.udp.LotContract.*;

/** Transitions run inside the caller's short transaction. No I/O under the row locks. */
record CodelistRecoveryStore(JdbcClient db) {
  record Ticket(UUID id,long fence,String scope,String incident,CodelistRetry retry) {
    boolean probe(){return retry.state()==PROBING;}
    boolean dispatch(){return probe() || retry.state()==RUNNING;}
    String key(Cause cause){return hash(List.of(scope,cause.operation(),cause.dependency()));}
  }
  static OffsetDateTime utc(Instant time){return time.truncatedTo(java.time.temporal.ChronoUnit.MICROS).atOffset(ZoneOffset.UTC);}

  UUID create(String kind,String ref,String key,Instant now){
    return create(kind,ref,key,now,null);
  }

  UUID create(String kind,String ref,String key,Instant now,UUID attestation){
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
          coalesce(p.tenant_id,a.tenant_id) tenant_id,coalesce(p.source_id,a.source_id) source_id
        from ouf_udp.codelist_recovery_operation r
        join ouf_udp.codelist_recovery_session s on s.operation_id=r.id and s.number=r.session_no
        left join ouf_udp.lot_profile p on p.bundle_ref=r.target_ref
        left join ouf_udp.lot_attestation a on a.attestation_ref=r.attestation_ref
        where r.id=:id for update of r
        """).param("id",id).query((r,i)->new Ticket(id,r.getLong("fence"),
            hash(List.of(r.getString("tenant_id"),r.getString("source_id"))),r.getString("incident_key"),
            new CodelistRetry(State.valueOf(r.getString("state")),r.getLong("session_no"),
                r.getTimestamp("started").toInstant(),r.getLong("session_attempts"),r.getLong("attempts"),
                r.getLong("probes"),r.getTimestamp("due").toInstant(),r.getString("failed_operation")==null
                ?initial:new Cause(r.getString("failed_dependency"),r.getString("failed_operation")))))
        .single();
  }

  Ticket reserve(UUID id,Cause initial,Instant now){
    var ticket=lock(id,initial);
    var prior=ticket.retry;
    var next=prior.reserve(now);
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
      if(slot.recovered){
        next=prior.reopened(now);
      }else if(slot.due.isAfter(now)){
        next=prior.pause(slot.due,prior.cause());
      }else{
        db.sql("update ouf_udp.codelist_probe set due=:due,positive_at=null where probe_key=:key")
            .param("due",utc(next.due())).param("key",key).update();
      }
    }
    return save(ticket,next,now);
  }
  private record Slot(Instant due,boolean recovered){}

  Ticket finish(Ticket ticket,Instant now,Cause evidence,RuntimeException failure){
    var prior=ticket.retry;
    boolean active=db.sql("""
        select 1 from ouf_udp.codelist_recovery_operation
        where id=:id and fence=:f and state=:state and lease_until>:now for update
        """).param("id",ticket.id).param("f",ticket.fence).param("state",prior.state().name())
        .param("now",utc(now)).query(Integer.class).optional().isPresent();
    if(!active)return null;
    var next=failure==null?prior.positive(now,evidence):prior.failed(now,evidence,failure);
    if(ticket.probe()){
      db.sql("""
          update ouf_udp.codelist_probe set due=greatest(due,:due),
            positive_at=case when :ok then :now else positive_at end where probe_key=:key
          """).param("due",utc(next.due())).param("ok",next.state()==READY).param("now",utc(now))
          .param("key",ticket.key(prior.cause())).update();
    }
    return save(ticket,next,now);
  }

  private Ticket save(Ticket ticket,CodelistRetry next,Instant now){
    var prior=ticket.retry;
    var cause=next.cause();
    boolean exhausted=next.state()==PROBE;
    String incident=ticket.incident;
    if(exhausted && prior.state()!=PROBE && prior.state()!=PROBING){
      if(prior.number()==1)incident=ticket.key(cause);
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
    check(db.sql("""
        update ouf_udp.codelist_recovery_operation set state=:state,fence=fence+1,due=:due,
          session_no=:n,attempts=:a,probes=:probes,incident_key=:key,failed_dependency=:dep,failed_operation=:op,
          lease_until=case when :running then :lease end
        where id=:id and fence=:f
        """).param("id",ticket.id).param("f",ticket.fence).param("state",next.state().name())
        .param("n",next.number()).param("a",next.total()).param("probes",next.probes()).param("key",incident)
        .param("dep",cause.dependency()).param("op",cause.operation()).param("due",utc(next.due()))
        .param("running",next.state()==RUNNING || next.state()==PROBING)
        .param("lease",utc(next.state()==RUNNING?next.due():now.plusSeconds(120))).update()==1);
    return new Ticket(ticket.id,ticket.fence+1,ticket.scope,incident,next);
  }

  void complete(Ticket ticket,String result){
    check(db.sql("""
        update ouf_udp.codelist_recovery_operation set state=:result
        where id=:id and fence=:f and state='RUNNING' and lease_until>clock_timestamp()
        """).param("id",ticket.id).param("f",ticket.fence).param("result",result).update()==1);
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
