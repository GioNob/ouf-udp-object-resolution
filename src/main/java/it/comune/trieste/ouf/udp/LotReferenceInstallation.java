package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Types;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/** Install a changed rule beside its predecessor. Only the short pointer
 * switch excludes a simultaneous publication in the same tenant. */
record LotReferenceInstallation(JdbcClient db,TransactionTemplate tx,java.util.function.Consumer<JsonNode> revalidate) {
  LotReferenceInstallation(JdbcClient db,TransactionTemplate tx){this(db,tx,ignored->{});}
  static final String LOCK="hashtextextended('lot-reference/'||:tenant,0)";
  /** Independent resume points per immutable generation. A null UUID
   * marks the end of a list, not the beginning of that same list. */
  record Page(String list,UUID after){}
  record Checkpoint(JsonNode versions,String last,UUID cursor,JsonNode progress){
    Checkpoint {
      if(progress!=null && progress.isNull())progress=null;
    }
    Checkpoint(JsonNode versions,String last,UUID cursor){this(versions,last,cursor,null);}
    JsonNode mark(String list,String generation,UUID after){
      com.fasterxml.jackson.databind.node.ObjectNode copy=progress==null?JSON.createObjectNode():progress.deepCopy();
      var entry=copy.putObject(list).put("generation",generation);
      if(after!=null)entry.put("cursor",after.toString());
      return copy;
    }
    Optional<Page> next(JsonNode current){
      boolean resume=versions!=null && last!=null;
      var lists=new TreeSet<String>();
      current.fieldNames().forEachRemaining(lists::add);
      if(progress!=null){
        // Finish a page stream already under way before starting a replacement on the other side.
        List<Page> pages=new ArrayList<>();
        for(String list:lists){
          var saved=progress.path(list);
          if(!current.get(list).equals(saved.get("generation")))pages.add(new Page(list,null));
          else if(saved.has("cursor"))return Optional.of(new Page(list,UUID.fromString(str(saved,"cursor"))));
        }
        return pages.stream().findFirst();
      }
      for(String list:lists){
        boolean same=resume && current.get(list).equals(versions.get(list));
        if(same && (list.compareTo(last)<0 || list.equals(last) && cursor==null))continue;
        return Optional.of(new Page(list,same && list.equals(last)?cursor:null));
      }
      return Optional.empty();
    }
  }
  record Work(String tenant,String rule,long fence,int attempts,JsonNode pending,Checkpoint checkpoint){}
  void advance(){advance(8);}
  void advance(int steps){
    db.sql("""
        insert into ouf_udp.lot_reference_install as i(tenant_id,rule_id,pending)
        select w.tenant_id,w.rule_id,w.spec from ouf_udp.lot_reference_wanted w
        left join ouf_udp.lot_reference_install old using(tenant_id,rule_id)
        where coalesce(old.pending,old.active) is distinct from w.spec order by w.tenant_id,w.rule_id
        on conflict(tenant_id,rule_id) do update set pending=excluded.pending,progress='{}',versions=null,last_list=null,last_object=null,
          fence=i.fence+1,due=clock_timestamp(),attempts=0,retry_since=null,reason=null,held=false,
          issue_opened=null,deadline=null,retry_after=null,leased=false,
          remote_started=false,incident_scope=null,waiting_since=null
        where coalesce(i.pending,i.active) is null or
          (excluded.pending->'binding' is not null and coalesce(i.pending,i.active)->>'version'=excluded.pending->>'version'
            and coalesce(i.pending,i.active) is distinct from excluded.pending and not i.held
            and exists(select from ouf_udp.lot_reference_wanted w where w.tenant_id=i.tenant_id
              and w.rule_id=i.rule_id and w.spec=excluded.pending)) or ((coalesce(i.pending,i.active)->>'version')::bigint,
               coalesce((coalesce(i.pending,i.active)->>'typeVersion')::bigint,0))
            < ((excluded.pending->>'version')::bigint,coalesce((excluded.pending->>'typeVersion')::bigint,0))
        """).update();
    // D-155. Reopen only an old exhaustion hold. Report overdue waits even when
    // Retry-After is still in the future or a worker died after reserving a read.
    db.sql("""
        update ouf_udp.lot_reference_install set held=false,leased=false,remote_started=false,
          reason=case when held or reason is null then 'PUBLICATION_UNAVAILABLE' else reason end,
          issue_opened=coalesce(issue_opened,clock_timestamp()),fence=fence+1,
          due=greatest(due,retry_after,coalesce(issue_opened,clock_timestamp())+interval '900 seconds')
        where pending->'binding' is not null and waiting_since is null and (
          (held and reason='PAUSED_EXHAUSTED') or
          (not held and issue_opened is null and (not leased or due<=clock_timestamp())
            and (attempts>=128 or retry_since<=clock_timestamp()-interval '24 hours'
                 or (attempts>0 and deadline<=clock_timestamp()))))
        """).update();
    for(int step=0;step<steps;step++){
      var claim=tx.execute(status->{
        // Acquire before taking the selection snapshot, also with several replicas.
        boolean slot=db.sql("select pg_try_advisory_xact_lock(hashtextextended('reference-claim',0))")
            .query(Boolean.class).single();
        return db.sql("""
          with next as (select q.tenant_id,q.rule_id from ouf_udp.lot_reference_install q
            where q.pending is not null and q.waiting_since is null and not q.held and q.due<=clock_timestamp()
              and (q.pending->'binding' is null or (
                :slot
                and q.pending=(select spec from ouf_udp.lot_reference_wanted where tenant_id=q.tenant_id and rule_id=q.rule_id)
                and (q.retry_after is null or q.retry_after<=clock_timestamp())
                and (select count(*) from ouf_udp.lot_reference_install b where b.leased and b.due>clock_timestamp())<2
                and not exists(select from ouf_udp.lot_reference_install b where b.leased and b.due>clock_timestamp()
                  and b.tenant_id=q.tenant_id and b.pending#>>'{binding,sourceId}'=q.pending#>>'{binding,sourceId}')))
            order by q.due,q.tenant_id,q.rule_id limit 1 for update of q skip locked)
          update ouf_udp.lot_reference_install i set fence=fence+1,due=clock_timestamp()+interval '5 minutes',
            leased=pending->'binding' is not null,remote_started=false,
            deadline=case when pending->'binding' is not null then coalesce(deadline,retry_since+interval '24 hours',
              clock_timestamp()+interval '24 hours') end
          from next where next.tenant_id=i.tenant_id and next.rule_id=i.rule_id
          returning i.tenant_id,i.rule_id,i.fence,attempts,pending::text,versions::text,last_list,last_object,progress::text
          """).param("slot",slot).query((rs,n)->new Work(rs.getString(1),rs.getString(2),rs.getLong(3),rs.getInt(4),
              LotServing.stored(rs.getString(5)),new Checkpoint(rs.getString(6)==null?null:read(rs.getString(6)),
              rs.getString(7),rs.getObject(8,UUID.class),read(rs.getString(9))))).optional();
      });
      if(claim.isEmpty())return;
      var work=claim.get();
      try{
        // Remote revalidation only at the switch boundary, without holding a connection or a lock.
        if(work.pending.has("binding")){
          if(!ReferenceRules.current(db,work.pending)){
            tx.executeWithoutResult(status->reconsider(work));
            continue;
          }
          if(work.checkpoint.versions!=null && work.checkpoint.next(work.checkpoint.versions).isEmpty()){
            // A crash during the read still spends the reserved attempt.
            if(bind(work,"""
                update ouf_udp.lot_reference_install set attempts=attempts+1,total_attempts=total_attempts+1,
                  remote_started=true
                """).update()!=1)throw new LotBuild.Lost();
            revalidate.accept(work.pending);
          }
        }
        tx.executeWithoutResult(status->step(work));
      }catch(LotBuild.Lost stale){
        // A newer intent or reservation won the conditional update.
      }catch(RuntimeException failure){
        failed(work,failure);
      }
    }
  }

  private void reconsider(Work w){
    ReferenceRules.lock(db,w.tenant);
    if(bind(w,"update ouf_udp.lot_reference_install set leased=false,due=clock_timestamp(),fence=fence+1 ")
        .update()!=1)throw new LotBuild.Lost();
    db.sql("""
        update ouf_udp.reference_plan p set status='WAITING_TARGET',due=clock_timestamp(),change_no=change_no+1
        from ouf_udp.reference_head h where h.event_id=p.event_id and h.tenant_id=:t and h.rule_id=:r and p.automatic
        """).param("t",w.tenant).param("r",w.rule).update();
  }

  void failed(Work work,RuntimeException failure){
    var verdict=failure instanceof ReferenceWire.Error error && error.status<500
        || failure instanceof PublicationAccessFailure remote && !remote.retryable()
        ? new LotRetry.Verdict(false,"UDP_LOT_REFERENCE_CHANGED"):LotRetry.of(failure);
    if(work.pending!=null && work.pending.has("binding")){
      var floor=LotRetry.retryAfter(failure,java.time.Instant.now());
      bind(work,"""
          update ouf_udp.lot_reference_install set
            attempts=attempts+case when remote_started then 0 else 1 end,
            total_attempts=total_attempts+case when remote_started then 0 else 1 end,
            incident_scope=:scope,leased=false,remote_started=false,
            active=case when :permanent then null else active end,
            retry_since=coalesce(retry_since,clock_timestamp()),retry_after=:floor,
            held=:permanent,reason=:reason,
            due=case when issue_opened is not null or deadline<=clock_timestamp()
                     or retry_since<=clock_timestamp()-interval '24 hours'
                 then greatest(:due,clock_timestamp()+interval '900 seconds') else :due end,
            issue_opened=case when :permanent or attempts+case when remote_started then 0 else 1 end>=128
                or deadline<=clock_timestamp() or retry_since<=clock_timestamp()-interval '24 hours'
              then coalesce(issue_opened,clock_timestamp()) else issue_opened end
          """).param("floor",floor==null?null:java.time.OffsetDateTime.ofInstant(floor,java.time.ZoneOffset.UTC),Types.TIMESTAMP_WITH_TIMEZONE)
          .param("scope",failure instanceof PublicationAccessFailure && verdict.temporary()?"semantic":work.rule)
          .param("permanent",!verdict.temporary()).param("reason",verdict.reason())
          .param("due",LotRetry.next(work.attempts+1,failure)).update();
      return;
    }
    bind(work,"""
        update ouf_udp.lot_reference_install set attempts=attempts+1,retry_since=coalesce(retry_since,clock_timestamp()),
          held=:held,reason=:reason,due=case when retry_since<=clock_timestamp()-interval '24 hours'
            then greatest(:due,clock_timestamp()+interval '900 seconds') else :due end,
          issue_opened=case when :held or attempts>=127 or retry_since<=clock_timestamp()-interval '24 hours'
            then coalesce(issue_opened,clock_timestamp()) else issue_opened end
        """).param("held",!verdict.temporary()).param("reason",verdict.reason())
        .param("due",LotRetry.next(work.attempts+1,failure)).update();
  }

  private JdbcClient.StatementSpec bind(Work w,String update){
    return db.sql(update+"""
         where tenant_id=:tenant and rule_id=:rule and fence=:f and due>clock_timestamp()
           and pending=(select spec from ouf_udp.lot_reference_wanted where tenant_id=:tenant and rule_id=:rule)
           and (pending->'binding' is null or leased)
        """)
        .param("tenant",w.tenant).param("rule",w.rule).param("f",w.fence);
  }

  private JsonNode current(Work w,LotReferenceIndex index){
    var versions=JSON.createObjectNode();
    if(index.plan()==null)return versions;
    var rule=index.plan().rule();
    db.sql("""
        select g.partition_id,g.visible_hash,exists(select from ouf_udp.lot_current c
          where c.visible_hash=g.visible_hash and c.tenant_id=:tenant)
        from ouf_udp.lot_partition s join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash
        join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p on p.bundle_ref=c.bundle_ref
        where s.id in (:a,:b) and p.tenant_id=:tenant and not p.revoked order by g.partition_id
        """).param("a",rule.from()).param("b",rule.to()).param("tenant",w.tenant).query(rs->{
          if(!rs.getBoolean(3))throw LotHead.denied();
          versions.put(rs.getString(1),rs.getString(2));
        });
    return versions;
  }

  private void step(Work w){
    var index=LotReferenceIndex.parse(w.pending);
    var versions=current(w,index);
    var page=w.checkpoint.next(versions);
    if(page.isPresent()){
      String list=page.get().list();
      UUID after=LotReferenceIndex.page(db,list,versions.get(list).asText(),List.of(index),
          page.get().after());
      if(bind(w,"""
          update ouf_udp.lot_reference_install set versions=cast(:versions as jsonb),last_list=:list,
            last_object=:after,progress=cast(:progress as jsonb),due=clock_timestamp(),leased=false
          """).param("progress",w.checkpoint.mark(list,versions.get(list).asText(),after).toString())
          .param("versions",versions.toString()).param("list",list).param("after",after,Types.OTHER)
          .update()!=1)throw new LotBuild.Lost();
      return;
    }
    if(!db.sql("select pg_try_advisory_xact_lock("+LOCK+")").param("tenant",w.tenant).query(Boolean.class).single()
        || !current(w,index).equals(versions))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_REFERENCE_CHANGED");
    if(w.pending.has("binding") && !ReferenceRules.current(db,w.pending)){
      reconsider(w);
      return;
    }
    if(index.plan()==null || w.pending.has("binding")){
      // A withdrawal has no key. A governed plan owns its own declaration, independent of configured peers.
      if(bind(w,"""
          update ouf_udp.lot_reference_install set active=pending,pending=null,due=clock_timestamp(),
            fence=fence+1,issue_opened=null,retry_since=null,attempts=0,reason=null,leased=false,
            deadline=null,retry_after=null,remote_started=false,incident_scope=null
          """).update()!=1)throw new LotBuild.Lost();
    }else activate(w);
  }

  /** A change of type is one switch, even when a rule is simultaneously moved to another type.
   * The tenant fence excludes publication. Each other participant must be between leases and
   * complete for its own current partitions. A late claim cannot publish any member. */
  private void activate(Work w){
    var peers=db.sql("""
        with recursive changes as (
          select d.rule_id,d.spec,i.active,d.spec#>>'{rule,a,elenco}' dest,i.active#>>'{rule,a,elenco}' prior
          from ouf_udp.lot_reference_wanted d left join ouf_udp.lot_reference_install i using(tenant_id,rule_id)
          where d.tenant_id=:t and d.spec->'binding' is null and d.spec is distinct from i.active),
        members as (
          select * from changes where rule_id=:r
          union
          select c.* from changes c join members m on c.dest in (m.dest,m.prior) or c.prior in (m.dest,m.prior))
        select m.rule_id,m.spec::text,i.progress::text,i.fence,
          i.pending=m.spec and not i.held and case when i.rule_id=:r then i.fence=:f and i.due>clock_timestamp()
            else i.due<=clock_timestamp() end available
        from members m left join ouf_udp.lot_reference_install i on i.tenant_id=:t and i.rule_id=m.rule_id
        order by m.rule_id
        """).param("t",w.tenant).param("r",w.rule).param("f",w.fence).query().listOfRows();
    if(peers.isEmpty())throw new LotBuild.Lost();
    for(var peer:peers){
      if(!Boolean.TRUE.equals(peer.get("available")) || !complete(w,peer)){
        if(bind(w,"update ouf_udp.lot_reference_install set due=clock_timestamp() ").update()!=1)
          throw new LotBuild.Lost();
        return;
      }
    }
    for(var peer:peers){
      if(db.sql("""
          update ouf_udp.lot_reference_install i set active=pending,pending=null,due=clock_timestamp(),
            fence=fence+1,issue_opened=null,retry_since=null,attempts=0,reason=null
          where tenant_id=:t and rule_id=:r and fence=:f and not held
            and pending=(select spec from ouf_udp.lot_reference_wanted where tenant_id=:t and rule_id=:r)
          """).param("t",w.tenant).param("r",peer.get("rule_id")).param("f",peer.get("fence")).update()!=1)
        throw new LotBuild.Lost();
    }
  }

  private boolean complete(Work w,Map<String,Object> peer){
    var index=LotReferenceIndex.parse(read((String)peer.get("spec")));
    var point=new Checkpoint(null,null,null,read((String)peer.get("progress")));
    return point.next(current(w,index)).isEmpty();
  }
}
