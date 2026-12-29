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
record LotReferenceInstallation(JdbcClient db,TransactionTemplate tx) {
  private static final String LOCK="hashtextextended('lot-reference/'||:tenant,0)";
  static void publish(JdbcClient db,LotIntake.Scope scope,String visible,LotBuild.Built build,boolean carry){
    db.sql("select pg_advisory_xact_lock_shared("+LOCK+")").param("tenant",scope.tenant()).query().singleRow();
    var indexes=LotReferenceIndex.active(db,scope.tenant(),scope.partition());
    if(build!=null && !indexes.equals(build.references()))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_REFERENCE_CHANGED");
    if(indexes.isEmpty() || build!=null && !carry)return;
    UUID after=null;
    do after=LotReferenceIndex.page(db,scope.partition(),visible,indexes,after,build!=null);
    while(after!=null);
  }

  /** One resume point per rule, pinned to both generations. A null UUID
   * marks the end of a list, not the beginning of that same list. */
  record Page(String list,UUID after){}
  record Checkpoint(JsonNode versions,String last,UUID cursor){
    Optional<Page> next(JsonNode current){
      boolean resume=current.equals(versions);
      var lists=new TreeSet<String>();
      current.fieldNames().forEachRemaining(lists::add);
      if(resume && last!=null)lists.headSet(last,cursor==null).clear();
      return lists.isEmpty()?Optional.empty():Optional.of(new Page(lists.first(),resume?cursor:null));
    }
  }
  private record Work(String tenant,String rule,long fence,int attempts,JsonNode pending,Checkpoint checkpoint){}
  void advance(){
    db.sql("""
        insert into ouf_udp.lot_reference_install as i(tenant_id,rule_id,pending)
        select w.tenant_id,w.rule_id,w.spec from ouf_udp.lot_reference_wanted w
        left join ouf_udp.lot_reference_install old using(tenant_id,rule_id)
        where coalesce(old.pending,old.active) is distinct from w.spec order by w.tenant_id,w.rule_id
        on conflict(tenant_id,rule_id) do update set pending=excluded.pending,versions=null,last_list=null,last_object=null,
          fence=i.fence+1,due=clock_timestamp(),attempts=0,retry_since=null,reason=null,held=false
        where ((coalesce(i.pending,i.active)->>'version')::bigint,
               coalesce((coalesce(i.pending,i.active)->>'typeVersion')::bigint,0))
            < ((excluded.pending->>'version')::bigint,coalesce((excluded.pending->>'typeVersion')::bigint,0))
        """).update();
    for(int step=0;step<8;step++){
      var claim=tx.execute(status->db.sql("""
          with next as (select tenant_id,rule_id from ouf_udp.lot_reference_install
            where pending is not null and not held and due<=clock_timestamp()
            order by due,tenant_id,rule_id limit 1 for update skip locked)
          update ouf_udp.lot_reference_install i set fence=fence+1,due=clock_timestamp()+interval '5 minutes'
          from next where next.tenant_id=i.tenant_id and next.rule_id=i.rule_id
          returning i.tenant_id,i.rule_id,i.fence,attempts,pending::text,versions::text,last_list,last_object
          """).query((rs,n)->new Work(rs.getString(1),rs.getString(2),rs.getLong(3),rs.getInt(4),
              LotServing.stored(rs.getString(5)),new Checkpoint(rs.getString(6)==null?null:read(rs.getString(6)),
              rs.getString(7),rs.getObject(8,UUID.class)))).optional());
      if(claim.isEmpty())return;
      var work=claim.get();
      try{
        tx.executeWithoutResult(status->step(work));
      }catch(LotBuild.Lost stale){
        // A newer intent or reservation won the conditional update.
      }catch(RuntimeException failure){
        var verdict=LotRetry.of(failure);
        bind(work,"""
            update ouf_udp.lot_reference_install set attempts=attempts+1,retry_since=coalesce(retry_since,clock_timestamp()),
              held=:held,reason=:reason,due=:due,
              issue_opened=case when :held or attempts>=127 or retry_since<=clock_timestamp()-interval '24 hours'
                then coalesce(issue_opened,clock_timestamp()) else issue_opened end
            """).param("held",!verdict.temporary()).param("reason",verdict.reason())
            .param("due",LotRetry.next(work.attempts+1,failure)).update();
      }
    }
  }

  private JdbcClient.StatementSpec bind(Work w,String update){
    return db.sql(update+"""
         where tenant_id=:tenant and rule_id=:rule and fence=:f and due>clock_timestamp()
           and pending=(select spec from ouf_udp.lot_reference_wanted where tenant_id=:tenant and rule_id=:rule)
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
        where s.id in (:a,:b) and p.tenant_id=:tenant order by g.partition_id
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
          page.get().after(),false);
      if(bind(w,"""
          update ouf_udp.lot_reference_install set versions=cast(:versions as jsonb),last_list=:list,
            last_object=:after,due=clock_timestamp()
          """).param("versions",versions.toString()).param("list",list).param("after",after,Types.OTHER)
          .update()!=1)throw new LotBuild.Lost();
      return;
    }
    if(!db.sql("select pg_try_advisory_xact_lock("+LOCK+")").param("tenant",w.tenant).query(Boolean.class).single()
        || !current(w,index).equals(versions))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_REFERENCE_CHANGED");
    if(bind(w,"""
        update ouf_udp.lot_reference_install i set active=pending,pending=null,due=clock_timestamp(),issue_opened=null,
          retry_since=null,attempts=0,reason=null
        """).update()!=1)throw new LotBuild.Lost();
  }
}
