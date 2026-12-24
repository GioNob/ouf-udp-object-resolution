package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import jakarta.annotation.PreDestroy;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Prepares a file while its groups are still being received, one lot at a time. The states are in V73.
 *
 * It only spares time. It writes rows that nobody can read, never changes the state of a lot and never publishes: when the
 * lot is closed LotPromotion makes all its checks, on the versions of that moment, and finds the rows already there. If
 * they are not, or come from other inputs, it writes them as it does without this class.
 *
 * Off by default. When it is off the rows of the lots that will never be published are still removed.
 */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotAhead {
  private static final Logger LOG=LoggerFactory.getLogger(LotAhead.class);
  private static final int REMOVED=5_000,TURNS=40;
  @Value("${ouf.udp.lot-bulk.ahead.enabled:false}") boolean enabled;
  /** Threads that prepare while the groups arrive: they share the database with them. */
  @Value("${ouf.udp.lot-bulk.ahead.workers:2}") int workers=2;
  @Value("${ouf.udp.lot-bulk.ahead.max-elements:1000000}") long maxElements=1_000_000;
  @Value("${ouf.udp.lot-bulk.ahead.idle-seconds:60}") int idleSeconds=60;
  Duration lease=Duration.ofSeconds(30),beat=Duration.ofSeconds(5);
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final LotPromotion promotion;
  private final LotWorkerCycle cycles=new LotWorkerCycle(LotAhead.class);
  // Not the thread of the scheduler: an arrival lasts minutes, and the publications go on in the meantime.
  private final ExecutorService thread=Executors.newSingleThreadExecutor(Thread.ofPlatform().name("lot-ahead").daemon().factory());
  private final AtomicBoolean busy=new AtomicBoolean();
  private volatile boolean stopping;

  LotAhead(JdbcClient db,TransactionTemplate tx,LotPromotion promotion){
    this.db=db;
    this.tx=tx;
    this.promotion=promotion;
  }

  @Scheduled(fixedDelayString="${ouf.udp.execution.poll-delay-ms:1000}",
             initialDelayString="${ouf.udp.execution.initial-delay-ms:1000}")
  void tick(){
    if(stopping || !busy.compareAndSet(false,true))return;
    thread.execute(()->{
      try{cycles.run(this::cycle);}
      finally{busy.set(false);}
    });
  }

  @PreDestroy void stop() throws InterruptedException {
    stopping=true;
    thread.shutdown();
    thread.awaitTermination(10,TimeUnit.SECONDS);
  }

  void cycle(){
    clean();
    if(!enabled)return;
    var claim=claim();
    if(claim!=null)prepare(claim);
  }

  /** A lot with some groups received and others still to come. */
  LotPromotion.Claim claim(){
    return db.sql("""
        with work as (
          select c.id,p.bundle,c.outcome,
            exists(select from ouf_udp.lot_attestation a where a.bundle_ref=c.bundle_ref
              and a.tenant_id=p.tenant_id and a.source_id=p.source_id and a.capabilities->>'sourceBinding'='OWNER') as owner_bound
          from ouf_udp.lot_candidate c join ouf_udp.lot_authorized p using(bundle_ref)
          left join ouf_udp.lot_ahead a on a.candidate_id=c.id
          where c.transport='BULK' and c.state='WAITING' and c.reason is distinct from 'NO_MATCH' and c.manifest_final
            and c.deadline>clock_timestamp() and p.enabled and not p.revoked and p.bundle#>>'{source,mode}'='CSV'
            and (c.outcome->>'handoffCount')::bigint<=:most
            and (a.candidate_id is null or a.lease<=clock_timestamp() and a.due<=clock_timestamp())
            and exists(select from ouf_udp.lot_group g where g.candidate_id=c.id and g.state='DECLARED')
            -- Once the publication has begun to write, it finishes.
            and not exists(select from ouf_udp.lot_build b where b.candidate_id=c.id and b.fence>=0)
            and (select count(*) from ouf_udp.lot_group g where g.candidate_id=c.id and g.state='RECEIVED')>coalesce(a.groups,0)
          order by c.deadline,c.id limit 1
        ), taken as (
          insert into ouf_udp.lot_ahead as a(candidate_id,fence,lease)
          select id,nextval('ouf_udp.lot_ahead_attempt'),clock_timestamp()+cast(:lease as interval) from work
          on conflict(candidate_id) do update set fence=excluded.fence,lease=excluded.lease where a.lease<=clock_timestamp()
          returning a.candidate_id,a.fence
        )
        select t.fence,w.bundle::text,w.outcome::text,w.owner_bound from taken t join work w on w.id=t.candidate_id
        """).param("most",maxElements).param("lease",lease.toString()).query((rs,i)->{
          var event=read(rs.getString(3));
          return new LotPromotion.Claim(LotIntake.Scope.of(event.get("lot")),rs.getLong(1),1,read(rs.getString(2)),event,rs.getBoolean(4),true);
        }).optional().orElse(null);
  }

  void prepare(LotPromotion.Claim claim){
    if(LotGraph.crossing(claim.bundle())){
      release(claim,0,null);
      return;
    }
    // Heard now and then from the thread that prepares: a lease never outlives a preparation that no longer moves.
    var heard=new AtomicLong(System.nanoTime());
    var lost=new AtomicBoolean();
    var beating=Thread.ofPlatform().name("lot-ahead-lease").daemon().unstarted(()->beat(claim,heard,lost));
    beating.start();
    try{
      promotion.ahead(claim,new LotBuild.Arrivals(workers,Duration.ofSeconds(idleSeconds)),()->{
        heard.set(System.nanoTime());
        if(stopping || lost.get())throw new LotBuild.Lost();
      });
      release(claim,0,null);
    }catch(LotBuild.Idle idle){
      release(claim,idle.received,OffsetDateTime.now());
    }catch(LotBuild.Lost another){
      // Withdrawn, stopped or taken by the publication: if it is still arriving, someone looks at it again.
      release(claim,0,LotRetry.next(1,another));
    }catch(RuntimeException failure){
      // Never a verdict on the lot, not even for a definitive cause: LotPromotion finds the same one and records it.
      var verdict=LotRetry.of(failure);
      LOG.info("UDP_LOT_AHEAD_STOPPED lot={} reason={} retry={}",claim.scope().id(),verdict.reason(),verdict.temporary());
      release(claim,0,verdict.temporary()?LotRetry.next(1,failure):null);
    }finally{
      beating.interrupt();
    }
  }

  private void beat(LotPromotion.Claim claim,AtomicLong heard,AtomicBoolean lost){
    try{
      while(!lost.get()){
        Thread.sleep(beat);
        if(System.nanoTime()-heard.get()>TimeUnit.MINUTES.toNanos(5))return;
        try{
          if(!renew(claim))lost.set(true);
        }catch(RuntimeException unavailable){
          LOG.info("UDP_LOT_AHEAD_LEASE_RETRY lot={} failure={}",claim.scope().id(),unavailable.getClass().getSimpleName());
        }
      }
    }catch(InterruptedException finished){Thread.currentThread().interrupt();}
  }
  private boolean renew(LotPromotion.Claim claim){
    return db.sql("""
        update ouf_udp.lot_ahead a set lease=clock_timestamp()+cast(:lease as interval)
        where a.candidate_id=:id and a.fence=:f and a.lease>clock_timestamp()
          and exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
            where c.id=a.candidate_id and c.state in ('WAITING','READY') and p.enabled and not p.revoked)
        """).param("lease",lease.toString()).param("id",claim.scope().id()).param("f",claim.fence()).update()==1;
  }

  /** @param due when another attempt may begin, null for never. If this fails too, the lease ends by itself. */
  private void release(LotPromotion.Claim claim,int groups,OffsetDateTime due){
    db.sql("""
        update ouf_udp.lot_ahead set lease=clock_timestamp(),groups=:groups,due=coalesce(cast(:due as timestamptz),'infinity')
        where candidate_id=:id and fence=:f
        """).param("groups",groups).param("due",due,java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
        .param("id",claim.scope().id()).param("f",claim.fence()).update();
  }

  // --- What nobody will ever publish ---

  private void clean(){
    for(var row:db.sql("""
        select c.id,c.state,b.visible_hash from ouf_udp.lot_ahead a join ouf_udp.lot_candidate c on c.id=a.candidate_id
        left join ouf_udp.lot_build b on b.candidate_id=c.id and b.state<>'PUBLISHED'
        where a.lease<=clock_timestamp() and (c.state in ('PROMOTED','HELD')
          or c.state='WAITING' and c.reason is distinct from 'NO_MATCH' and c.deadline<=clock_timestamp())
        order by c.id limit 16
        """).query().listOfRows()){
      String id=(String)row.get("id"),visible=(String)row.get("visible_hash");
      if("PROMOTED".equals(row.get("state")) || visible==null || removed(id,visible))
        db.sql("delete from ouf_udp.lot_ahead where candidate_id=:id and lease<=clock_timestamp()").param("id",id).update();
    }
  }

  /**
   * Some rows at a time, true when none is left. The build stays, empty and with no inputs: if the lot is taken up again
   * its preparation begins from the start. One that has already begun has inputs of its own, and nothing more is removed.
   */
  private boolean removed(String id,String visible){
    tx.executeWithoutResult(status->db.sql("select fence from ouf_udp.lot_candidate where id=:id and state in ('HELD','WAITING') for share")
        .param("id",id).query(Long.class).optional()
        // The attempt of the lot itself: those before it, of whatever process, write nothing more.
        .ifPresent(fence->db.sql("""
            update ouf_udp.lot_build set state='BUILDING',inputs='',fence=:f where visible_hash=:h and state<>'PUBLISHED' and inputs<>''
            """).param("f",fence).param("h",visible).update()));
    int turns=0;
    for(String table:LotBuild.TABLES){
      Integer rows;
      do{
        if(turns++==TURNS)return false;
        rows=tx.execute(status->db.sql("select 1 from ouf_udp.lot_build where visible_hash=:h and state='BUILDING' and inputs='' for update")
            .param("h",visible).query(Integer.class).optional().isEmpty()?null:db.sql("delete from ouf_udp."+table
            +" where ctid=any(array(select ctid from ouf_udp."+table+" where visible_hash=:h limit :n))").param("h",visible)
            .param("n",REMOVED).update());
        if(rows==null)return false;
      }while(rows==REMOVED);
    }
    LOG.info("UDP_LOT_AHEAD_REMOVED lot={}",id);
    return true;
  }
}
