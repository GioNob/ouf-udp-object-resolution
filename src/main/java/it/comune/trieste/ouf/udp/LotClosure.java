package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Closes an announced lot after its last group. Runs with the promotion cycle, never inside the request of a group:
 * two last groups do not see each other, and a crash after the last commit needs no special recovery.
 *
 * <pre>
 * WAITING, final manifest, every group RECEIVED
 *   received + quarantined = expected, same hash of all items --> READY
 *   anything else                                     --> HELD MANIFEST_MISMATCH
 * </pre>
 *
 * It works also with the bulk routes off: what has been announced must end.
 */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotClosure {
  private static final Logger LOG=LoggerFactory.getLogger(LotClosure.class);
  private static final String COMPLETE="""
      c.transport='BULK' and c.state='WAITING' and c.reason is distinct from 'NO_MATCH' and c.manifest_final
        and c.outcome is not null and not exists(select from ouf_udp.lot_group g where g.candidate_id=c.id and g.state='DECLARED')
      """;
  private final JdbcClient db;
  private final TransactionTemplate tx;

  LotClosure(JdbcClient db,TransactionTemplate tx){
    this.db=db;
    this.tx=tx;
  }

  /** One lot that cannot be closed now never stops the others. */
  void run(){
    record Candidate(String id,int attempts){}
    for(var candidate:db.sql("""
        select c.id,c.attempts from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
        where p.enabled and not p.revoked and c.due<=clock_timestamp() and\s"""+COMPLETE+" order by c.due,c.id limit 16")
        .query((rs,i)->new Candidate(rs.getString(1),rs.getInt(2))).list()){
      String id=candidate.id();
      try{close(id);}
      catch(RuntimeException failure){
        LOG.warn("UDP_LOT_CLOSURE_RETRY failure={}",failure.getClass().getSimpleName());
        try{
          db.sql("""
              update ouf_udp.lot_candidate set due=:due,attempts=attempts+1,total_attempts=total_attempts+1
              where id=:id and state='WAITING' and attempts=:previous
              """).param("previous",candidate.attempts()).param("id",id)
              .param("due",LotRetry.next(candidate.attempts()+1,failure)).update();
        }catch(RuntimeException later){return;}
      }
    }
  }

  private record Items(long count,String hash){}

  void close(String id){
    String held=tx.execute(status->{
      // The rows are immutable: hash them without the lock of the source, then prove under it that none was added.
      var items=items(id);
      if(items==null)return null; // Another process is closing this lot, or has closed it. If it dies, the next cycle does it.
      db.sql("set local lock_timeout='5s'").update();
      var source=db.sql("""
          select p.tenant_id,p.source_id from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref) where c.id=:id
          """).param("id",id).query().singleRow();
      ApiQuarantineService.lockSource(db,(String)source.get("tenant_id"),(String)source.get("source_id"));
      var outcome=db.sql("select c.outcome::text from ouf_udp.lot_candidate c where c.id=:id and "+COMPLETE+" for update of c")
          .param("id",id).query(String.class).optional().map(LotContract::read);
      if(outcome.isEmpty())return null;
      var count=db.sql("""
          select (select count(*) from ouf_udp.lot_delivery where candidate_id=:id) as received,
            (select count(*) from ouf_udp.lot_rejection where candidate_id=:id) as rejected,
            (select count(distinct ordinal) from ouf_udp.lot_rejection where candidate_id=:id) as quarantined,
            (select coalesce(sum(bytes),0)::bigint from ouf_udp.lot_group where candidate_id=:id) as bytes
          """).param("id",id).query().singleRow();
      long received=(Long)count.get("received"),rejected=(Long)count.get("rejected"),expected=outcome.get().get("handoffCount").longValue();
      if(received+rejected!=items.count())return null; // A group entered in the meantime: the next cycle hashes again.
      long quarantined=(Long)count.get("quarantined");
      String reason=items.count()==expected && quarantined<=outcome.get().get("represented").longValue()
          && items.hash().equals(str(outcome.get(),"handoffsHash"))?null:"MANIFEST_MISMATCH";
      if(reason==null && rejected>0 && outcome.get().has(HELD_ROWS)){
        var scope=LotIntake.Scope.of(outcome.get().get("lot"));
        if(LotHead.isPeriodic(db,scope.tenant(),scope.source(),scope.ref()))
          LotModel.observe(db,scope,outcome.get(),quarantined);
      }
      db.sql("""
          update ouf_udp.lot_candidate set accepted=:n,rejected=:rejected,quarantined_rows=:rows,
            bytes=bytes+:bytes,state=:state,reason=:reason,
            fence=fence+case when :state='HELD' then 1 else 0 end,due=clock_timestamp()
          where id=:id
          """).param("n",received).param("rejected",rejected).param("rows",quarantined)
          .param("bytes",count.get("bytes")).param("state",reason==null?"READY":"HELD")
          .param("reason",reason,java.sql.Types.VARCHAR).param("id",id).update();
      return reason;
    });
    if(held!=null)LotRetry.warn(held);
  }

  // Same bytes as hash(list of items ordered by handoffId), without holding the list. The identifiers are ASCII.
  private Items items(String id){
    // Held until the lot is closed, and the state is read again after it: the whole lot is read once, however many processes run.
    if(!db.sql("select pg_try_advisory_xact_lock(hashtextextended('udp:lot-closure:'||:id,0))").param("id",id).query(Boolean.class).single()
        || db.sql("select c.id from ouf_udp.lot_candidate c where c.id=:id and "+COMPLETE).param("id",id).query(String.class).optional().isEmpty())
      return null;
    try{
      var digest=MessageDigest.getInstance("SHA-256");
      var count=new long[1];
      digest.update((byte)'[');
      db.sql("""
          select item::text from (
            select handoff_id,item from ouf_udp.lot_delivery where candidate_id=:id
            union all select handoff_id,item from ouf_udp.lot_rejection where candidate_id=:id
          ) manifest order by handoff_id collate "C"
          """)
          .withFetchSize(1000).param("id",id).query(rs->{
            var out=new StringBuilder(count[0]++==0?"":",");
            ApiObservation.appendCanonical(read(rs.getString(1)),out);
            digest.update(out.toString().getBytes(StandardCharsets.UTF_8));
          });
      digest.update((byte)']');
      return new Items(count[0],"sha256:"+HexFormat.of().formatHex(digest.digest()));
    }catch(NoSuchAlgorithmException unavailable){throw new IllegalStateException(unavailable);}
  }
}
