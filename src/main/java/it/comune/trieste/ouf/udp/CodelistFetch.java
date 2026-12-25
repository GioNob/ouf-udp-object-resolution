package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistRecoveryStore.utc;
import static it.comune.trieste.ouf.udp.CodelistRetry.State.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** One durable budget per immutable Semantic read. The worker cannot issue CHECK or publish. */
@Component
@ConditionalOnProperty(name={"ouf.udp.execution.enabled","ouf.udp.deferred-visibility.enabled",
    "ouf.udp.codelist-v1-enabled"},havingValue="true")
final class CodelistFetch implements CodelistArtifacts.Fetch {
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.codelist-v2-enabled:false}") boolean v2Enabled;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.codelist-v3-enabled:false}") boolean v3Enabled;
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.codelist-v1-enabled:false}") boolean v1Enabled=true;
  /** How long a reading that does not succeed keeps its slot. It goes on being tried also without. */
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.codelist-slot-minutes:60}") int slotMinutes=60;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final PublishedRuntimeConfiguration client;
  private final CodelistRecoveryStore clock;

  CodelistFetch(JdbcClient db,TransactionTemplate tx,PublishedRuntimeConfiguration client){
    this.db=db;
    this.tx=tx;
    this.client=client;
    this.clock=new CodelistRecoveryStore(db);
  }

  private record Work(String id,long fence,CodelistExchange route,JsonNode request,JsonNode page,
                      CodelistRetry retry,JsonNode cached){}

  @Override public CodelistArtifacts.Fetch scoped(JsonNode scope){
    // Local authorization pins are not part of the Semantic wire request.
    return new CodelistArtifacts.Fetch(){
      public JsonNode get(CodelistExchange route,JsonNode request,JsonNode page){
        var pin=JSON.createObjectNode();
        pin.set("scope",scope);
        if(page!=null)pin.setAll((com.fasterxml.jackson.databind.node.ObjectNode)page);
        return CodelistFetch.this.get(route,request,pin);
      }
      public void installed(String digest){CodelistFetch.this.installed(digest);}
    };
  }

  private static String key(CodelistExchange route,JsonNode request,JsonNode pin){
    if(!CodelistV2.extension(request))return hash(List.of("SEMANTIC",route.scope(),request));
    check(pin!=null && pin.has("scope"));
    return hash(List.of("SEMANTIC",route.scope(),request,pin));
  }

  @Override public JsonNode get(CodelistExchange route,JsonNode request,JsonNode page){
    if(!(CodelistV2.third(request)?v3Enabled:CodelistV2.extension(request)?v2Enabled:v1Enabled))throw new CodelistV2.Disabled();
    String id=key(route,request,page);
    var work=tx.execute(status->{
      // Short admission lock only. Reserve room for the largest reply per active read.
      db.sql("select pg_advisory_xact_lock(hashtextextended('udp:codelist:fetch',0))").query().singleRow();
      if(!db.sql("""
          select exists(select from ouf_udp.codelist_fetch where id=:id and state<>'INSTALLED'
              and not (state='INVALID' and request#>>'{extensions,0}' in ('ouf.codelist.v2','ouf.codelist.v3')))
            or (select count(*) filter(where held) < 16
                and coalesce(sum(coalesce(pg_column_size(response),case when held then 67108864 end,0)),0) <= 1073741824-67108864
                -- Nobody may want an old reading any more, and it never ends by itself: it must not keep out the new ones.
                from (select response,state<>'VERIFIED' and (lease_until>clock_timestamp()
                    or started>clock_timestamp()-make_interval(mins=>:minutes)) held
                  from ouf_udp.codelist_fetch where state not in ('INSTALLED','INVALID')) f)
          """).param("id",id).param("minutes",slotMinutes).query(Boolean.class).single())throw PublicationAccessFailure.network();
      db.sql("""
          insert into ouf_udp.codelist_fetch as f(id,route,request,page_pin)
          values(:id,:route,cast(:q as jsonb),cast(:pin as jsonb))
          on conflict(id) do update set state='READY',started=clock_timestamp(),due=clock_timestamp(),
            session_no=f.session_no+1,attempts=0,response=null where f.state='INSTALLED'
              or (f.request#>>'{extensions,0}' in ('ouf.codelist.v2','ouf.codelist.v3') and
                ((f.state='INVALID' and f.page_pin->>'closedReason' is distinct from 'LIMIT') or (f.state='VERIFIED' and jsonb_exists(f.response,'extensions'))))
          """).param("id",id).param("route",route.name()).param("q",request.toString())
          .param("pin",page==null?null:page.toString(),java.sql.Types.VARCHAR).update();
      var selected=reserve(id);
      if(selected!=null)check(Objects.equals(page,selected.page));
      return selected;
    });
    if(work==null)throw PublicationAccessFailure.network();
    if(work.cached!=null){
      if(CodelistV2.extension(work.request))authorizeScope(work);
      return work.cached;
    }
    return execute(work);
  }

  // Only release the redundant protected checkpoint after the durable file has been re-read.
  @Override public void installed(String digest){
    db.sql("""
        update ouf_udp.codelist_fetch set state='INSTALLED',response=null
        where state='VERIFIED' and coalesce(page_pin->>'pageHash',request->>'digest',request->>'indexHash')=:digest
        """).param("digest",digest).update();
  }

  @Scheduled(fixedDelayString="${ouf.udp.codelist-poll-ms:1000}")
  void tick(){
    try{
      if(v2Enabled || v3Enabled)db.sql("""
          insert into ouf_udp.codelist_incident(incident_key)
          select id from ouf_udp.codelist_fetch where state in ('READY','RUNNING')
            and case request#>>'{extensions,0}' when 'ouf.codelist.v2' then :v2 when 'ouf.codelist.v3' then :v3 else false end
            and started<=clock_timestamp()-interval '24 hours'
          on conflict(incident_key) do update set status='OPEN'
            where ouf_udp.codelist_incident.status<>'OPEN'
          """).param("v2",v2Enabled).param("v3",v3Enabled).update();
      var work=tx.execute(status->db.sql("""
          select id from ouf_udp.codelist_fetch where state in ('READY','RUNNING','PROBE','PROBING')
            and case request#>>'{extensions,0}' when 'ouf.codelist.v3' then :third when 'ouf.codelist.v2' then :enabled else :legacy end
            and due<=clock_timestamp() order by due,id limit 1 for update skip locked
          """).param("third",v3Enabled).param("enabled",v2Enabled).param("legacy",v1Enabled).query(String.class).optional().map(this::reserve).orElse(null));
      if(work!=null)execute(work);
    }catch(PublicationAccessFailure deferred){
      // Persisted by execute. No polling inside a job.
    }catch(RuntimeException failure){
      org.slf4j.LoggerFactory.getLogger(getClass()).warn("UDP_CODELIST_FETCH_INCOMPLETE");
    }
  }

  private Work reserve(String id){
    var work=db.sql("""
        select *,request::text q,page_pin::text p,response::text answer from ouf_udp.codelist_fetch
        where id=:id for update
        """).param("id",id).query((r,i)->{
          var route=CodelistExchange.valueOf(r.getString("route"));
          var cause=new CodelistRetry.Cause(id,route.name());
          var retry=r.getString("answer")==null?new CodelistRetry(CodelistRetry.State.valueOf(r.getString("state")),
              r.getLong("session_no"),r.getTimestamp("started").toInstant(),r.getLong("attempts"),
              r.getLong("total"),r.getLong("probes"),r.getTimestamp("due").toInstant(),cause):null;
          return new Work(id,r.getLong("fence"),route,read(r.getString("q")),
              r.getString("p")==null?null:read(r.getString("p")),retry,
              retry==null?read(r.getString("answer")):null);
        }).single();
    if(work.page!=null && "LIMIT".equals(work.page.path("closedReason").asText()))throw new CodelistV2.Limit();
    if(work.cached!=null)return work;
    var prior=work.retry;
    check(prior.state()!=INVALID);
    var now=clock.now();
    var next=CodelistV2.extension(work.request)?prior.reserveV2(now):prior.reserve(now);
    if(next==prior)throw PublicationAccessFailure.deferred(prior.due());
    save(work,next,null,false);
    if(next.state()==PROBE)return null;
    return new Work(id,work.fence+1,work.route,work.request,work.page,next,null);
  }

  static final class Revoked extends IllegalArgumentException {
    Revoked(){super("UDP_CODELIST_REVOKED");}
  }

  private void authorizeScope(Work work){
    var scope=work.page.get("scope");
    if(!(CodelistV2.third(work.request)?v3Enabled:v2Enabled))throw new CodelistV2.Disabled();
    if(db.sql("""
          select exists(select from ouf_udp.lot_control where tenant_id=:t and source_id=:s and bundle_ref=:r
            and kind='withdrawal') or exists(select from ouf_udp.lot_authority_event
            where tenant_id=:t and source_id=:s and bundle_ref=:r and denied)
            or exists(select from ouf_udp.lot_profile where bundle_ref=:r and revoked)
          """).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId")).param("r",str(scope,"bundleRef"))
          .query(Boolean.class).single())throw new Revoked();
  }

  private void authorize(Work work){
    if(CodelistV2.extension(work.request))authorizeScope(work);
    if(!db.sql("""
        select exists(select from ouf_udp.codelist_fetch where id=:id and fence=:f
          and state in ('RUNNING','PROBING') and lease_until>clock_timestamp())
        """).param("id",work.id).param("f",work.fence).query(Boolean.class).single())
      throw new CodelistRecoveryStore.LeaseLost();
  }

  private JsonNode execute(Work work){
    var retry=work.retry;
    boolean probe=retry.state()==PROBING;
    JsonNode reply;
    try(var window=GatewayReadPacing.recovery(clock::now,()->authorize(work))){
      check(key(work.route,work.request,work.page).equals(work.id) &&
          (work.route==CodelistExchange.PAGE_U || work.route==CodelistExchange.MANIFEST_U
            || work.route.name().startsWith("ARTIFACT_U_")));
      authorize(work);
      reply=client.codelist(work.route,work.request);
      if(CodelistV2.extension(work.request))authorize(work);
      work.route.response(work.request,reply);
      if(work.route==CodelistExchange.PAGE_U){
        if(CodelistV2.extension(work.request))CodelistV2Index.page(work.page,reply);
        else CodelistArtifacts.page(work.request,work.page,reply);
      }
    }catch(RuntimeException failure){
      var next=CodelistV2.extension(work.request)?retry.failedV2(clock.now(),retry.cause(),failure)
          :retry.failed(clock.now(),retry.cause(),failure);
      tx.executeWithoutResult(status->{
        save(work,next,null,true);
        if(failure instanceof CodelistV2.Limit && CodelistV2.extension(work.request)){
          // Local pin metadata only. The key already binds scope, publication and digest.
          db.sql("""
              update ouf_udp.codelist_fetch set page_pin=page_pin || '{"closedReason":"LIMIT"}'::jsonb
              where id=:id and state='INVALID' and fence=:f
              """).param("id",work.id).param("f",work.fence+1).update();
          org.slf4j.LoggerFactory.getLogger(getClass()).warn("UDP_CODELIST_VERSION_CLOSED reason=LIMIT");
        }
        if(failure instanceof CodelistV2Index.Integrity)incident(work.id);
      });
      if(next.state()==INVALID){
        if(CodelistV2.extension(work.request) && failure instanceof PublicationAccessFailure remote && remote.closesVersion()){
          org.slf4j.LoggerFactory.getLogger(getClass()).warn("UDP_CODELIST_VERSION_CLOSED reason={}",remote.getMessage());
          throw new IllegalArgumentException(remote.getMessage());
        }
        throw failure;
      }
      throw PublicationAccessFailure.deferred(next.due());
    }
    tx.executeWithoutResult(status->save(work,probe?retry.positive(clock.now(),retry.cause()):retry,
        probe?null:reply,true));
    if(probe)throw PublicationAccessFailure.network();
    return reply;
  }

  private void save(Work work,CodelistRetry next,JsonNode result,boolean finishing){
    boolean running=result==null && (next.state()==RUNNING || next.state()==PROBING);
    var until=next.state()==PROBING?clock.now().plusSeconds(120):next.due();
    if(db.sql("""
        update ouf_udp.codelist_fetch set state=:state,fence=fence+1,due=:due,
          session_no=:n,started=:start,attempts=:a,total=:total,probes=:probes,
          lease_until=case when :running then :until end,response=cast(:reply as jsonb)
        where id=:id and fence=:f and (not :finishing or lease_until>clock_timestamp())
        """).param("state",result==null?next.state().name():"VERIFIED").param("due",utc(next.due()))
        .param("n",next.number()).param("start",utc(next.started())).param("a",next.attempts())
        .param("total",next.total()).param("probes",next.probes()).param("running",running)
        .param("until",utc(until)).param("reply",result==null?null:result.toString(),java.sql.Types.VARCHAR)
        .param("id",work.id).param("f",work.fence).param("finishing",finishing).update()!=1)
      throw new CodelistRecoveryStore.LeaseLost();
    if(next.state()==PROBE && work.retry.state()!=PROBING ||
        CodelistV2.extension(work.request) && result==null && next.state()!=INVALID && next.exhausted(clock.now())){
      db.sql("""
          insert into ouf_udp.codelist_fetch_history(id,session_no,started,attempts)
          values(:id,:n,:start,:a) on conflict do nothing
          """).param("id",work.id).param("n",next.number()).param("start",utc(next.started())).param("a",next.attempts()).update();
      incident(work.id);
    }
    if(result!=null)clock.resolve(work.id);
  }
  private void incident(String id){
    db.sql("""
        insert into ouf_udp.codelist_incident(incident_key) values(:id)
        on conflict(incident_key) do update set status='OPEN'
        """).param("id",id).update();
  }
}
