package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Finds the occurrences that another installed rule may answer and gives each its operation.
 * One row of codelist_recheck stands for the open occurrences of one publication and generation, with the same property and
 * the same compared rule. The transaction that changes something signals the rows concerned (triggers of codelist_recheck).
 *
 * <pre>
 * (absent)  -- first open occurrence -->               SETTLED, signalled
 * SETTLED   -- signal, same rule installed -->         SETTLED, or (absent) when nothing is open
 * SETTLED   -- signal, another rule installed -->      COMPARING from the first occurrence
 * COMPARING -- one batch read, others follow -->       COMPARING
 * COMPARING -- signal, same publication installed -->  COMPARING, once more from the first at the end
 * COMPARING -- signal, other publication -->           COMPARING from the first occurrence
 * COMPARING -- last occurrence, all permitted -->      SETTLED
 * COMPARING -- last occurrence, some refused -->       WAITING
 * COMPARING -- nothing is permitted to any of them --> WAITING, their operations leave the queue
 * WAITING   -- signal, or its turn -->                 as SETTLED with a signal
 * </pre>
 *
 * A row only says where to look: permission and visibility come from codelist_target each time. Permissions can also
 * return with the clock, without any change to signal, so every cycle looks at one WAITING row, in turn. Every cycle also
 * verifies one row of all, in turn, against the publication installed now: a lost signal would be found there.
 */
final class CodelistRecheck {
  static final String ACTIVE="('READY','RUNNING','PROBE','PROBING')";
  /** Occurrences whose authority is read in one cycle, and occurrences only counted by one look. */
  static final int BATCH=16,WINDOW=200;
  /** r answers the occurrence: same publication or rule, and not a stale one that never read its context. */
  private static final String ANSWERED="""
      (not (r.state='STALE_TARGET'
        and r.expected_version=o.version and b.operation_id is not null and b.response is null
        and not jsonb_exists(r.progress,'context') and not jsonb_exists(r.progress,'verifiedCsvContext')
        and b.request#>>'{target,ruleHash}'=:rule)
       and (r.target_ref=:target or b.request#>>'{target,ruleHash}'=:rule or r.state in ('READY','RUNNING','PROBE','PROBING')))
      """;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final CodelistRecoveryStore store;
  private final CodelistRecoveryOutbox outbox;
  // Each instance follows its own round. A restart begins anywhere, so that no row is always the last one.
  private UUID waiting=UUID.randomUUID(),verified=UUID.randomUUID();

  CodelistRecheck(JdbcClient db,TransactionTemplate tx,CodelistRecoveryStore store,CodelistRecoveryOutbox outbox){
    this.db=db;this.tx=tx;this.store=store;this.outbox=outbox;
  }

  /** At most BATCH looks, each in its own transaction, until BATCH occurrences have been read. */
  void cycle(){
    tx.executeWithoutResult(status->{
      plan(db);
      verify();
    });
    Optional<UUID> suspended=tx.execute(status->{
      plan(db);
      return db.sql("""
          (select id from ouf_udp.codelist_recheck where state='WAITING' and id>:last order by id limit 1)
          union all (select id from ouf_udp.codelist_recheck where state='WAITING' order by id limit 1) limit 1
          """).param("last",waiting).query(UUID.class).optional();
    });
    if(suspended.isPresent()){
      waiting=suspended.get();
      tx.executeWithoutResult(status->lock(waiting).ifPresent(this::look));
    }
    int read=0;
    for(int i=0;i<BATCH && read<BATCH;i++){
      var done=tx.execute(status->lock(null).map(this::look).orElse(-1));
      if(done==null || done<0)return;
      read+=done;
    }
  }

  private void verify(){
    var row=db.sql("""
        select g.id,case when g.state='SETTLED' and not g.signalled then
          (select l.target_ref from ouf_udp.codelist_latest l where l.bundle_ref=g.bundle_ref)
            is distinct from g.target_ref end lost from (
          (select * from ouf_udp.codelist_recheck where id>:last order by id limit 1)
          union all (select * from ouf_udp.codelist_recheck order by id limit 1) limit 1) g
        """).param("last",verified).query().listOfRows();
    if(row.isEmpty())return;
    verified=(UUID)row.getFirst().get("id");
    if(Boolean.TRUE.equals(row.getFirst().get("lost")))
      db.sql("update ouf_udp.codelist_recheck set signalled=true where id=:id").param("id",verified).update();
  }

  /** Only the short queue transactions. A hash or merge join can read an entire index even with sequential scans
   * disabled, especially inside the permission views when estimates still describe an empty database. */
  static void plan(JdbcClient db){
    db.sql("""
        select set_config('plan_cache_mode','force_custom_plan',true),set_config('enable_seqscan','off',true),
          set_config('enable_hashjoin','off',true),set_config('enable_mergejoin','off',true)
        """).query().singleRow();
  }

  private Optional<Map<String,Object>> lock(UUID id){
    plan(db);
    String which=id==null?"(signalled or state='COMPARING') order by turn,id":"id=:id and state='WAITING'";
    var query=db.sql("""
        select id,bundle_ref,visible_hash,field,iri,contract,checked_hash,state,signalled,target_ref,refused,again
        from ouf_udp.codelist_recheck where %s limit 1 for update skip locked
        """.formatted(which));
    return (id==null?query:query.param("id",id)).query().listOfRows().stream().findFirst();
  }

  /** The caller holds the row. The statements that follow see everything committed before its lock. */
  private int look(Map<String,Object> row){
    var id=(UUID)row.get("id");
    boolean signalled=Boolean.TRUE.equals(row.get("signalled"));
    // Time alone makes no operation obsolete.
    if(signalled)release(id);
    var latest=db.sql("""
        select l.target_ref,(select leaf#>>'{codelist,ruleHash}' from jsonb_array_elements(l.target_bundle->'include') leaf
          where leaf->>'field'=:field and leaf#>>'{target,propertyIri}'=:iri and leaf#>>'{codelist,ruleHash}'<>:checked limit 1) as rule
        from ouf_udp.codelist_latest l where l.bundle_ref=:origin
        """).param("field",row.get("field")).param("iri",row.get("iri")).param("checked",row.get("checked_hash"))
        .param("origin",row.get("bundle_ref")).query().listOfRows().stream().findFirst().orElse(Map.of());
    var target=(String)latest.get("target_ref");
    var rule=(String)latest.get("rule");
    if(rule==null)return end(id,target,"SETTLED");
    boolean running="COMPARING".equals(row.get("state")) && target.equals(row.get("target_ref"));
    boolean again=running && (signalled || Boolean.TRUE.equals(row.get("again")));
    boolean refused=running && Boolean.TRUE.equals(row.get("refused"));
    if(!running)restart(id);
    if(!running && (!outbox.enabled((String)row.get("contract")) || closed((String)row.get("bundle_ref"),target))){
      suspend(id);
      return end(id,target,"WAITING");
    }

    // Keep each EXISTS correlated. Even with hash joins disabled, PostgreSQL can
    // otherwise build a hashed subplan over the history of unrelated occurrences.
    var seen=db.sql("""
        select o.id,o.asks from ouf_udp.codelist_recheck g cross join lateral (
          select w.id,w.opened_at,
            (w.visible_hash is not null or exists(select from ouf_udp.api_source_object u
              where u.tenant_id=w.tenant_id and u.source_id=w.source_id and u.urban_object_id=w.urban_id
                and u.current_handoff=w.handoff_id and u.state='ACTIVE' and u.last_revision::text=w.source_revision offset 0))
            and (exists(select from ouf_udp.codelist_recovery_operation r where r.occurrence_id=w.id and r.state in %s
                  and (r.suspended or r.target_ref<>:target) offset 0)
              or not exists(select from ouf_udp.codelist_pending_occurrence o
                join ouf_udp.codelist_recovery_operation r on r.occurrence_id=o.id
                left join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id where o.id=w.id and %s offset 0)) asks
          from (select x.id,x.opened_at,s.visible_hash,s.tenant_id,s.source_id,s.urban_id,s.handoff_id,s.source_revision
            from (select * from ouf_udp.codelist_pending_occurrence p where p.recheck_id=g.id and p.status='OPEN'
              and (p.opened_at,p.id)>(g.after_time,g.after_id) order by p.opened_at,p.id limit :window) x
            cross join lateral (select * from ouf_udp.codelist_property_state y where y.id=x.property_id offset 0) s) w) o
        where g.id=:id order by o.opened_at,o.id
        """.formatted(ACTIVE,ANSWERED)).param("target",target).param("rule",rule).param("window",WINDOW).param("id",id)
        .query((r,i)->Map.entry(r.getObject(1,UUID.class),r.getBoolean(2))).list();
    // One is enough to know whether the generation is visible.
    int limit=running?BATCH:1;
    var ids=new ArrayList<UUID>();
    UUID last=null;
    for(var item:seen){
      if(ids.size()==limit)break;
      last=item.getKey();
      if(item.getValue())ids.add(last);
    }
    boolean finished=seen.size()<WINDOW && (seen.isEmpty() || last.equals(seen.getLast().getKey()));
    var found=ids.isEmpty()?List.<Map<String,Object>>of():permitted(ids);
    if(found.size()<ids.size()){
      refused=true;
      if(found.isEmpty() && (row.get("visible_hash")!=null || closed((String)row.get("bundle_ref"),target))){
        suspend(id);
        end(id,target,"WAITING");
        return ids.size();
      }
    }
    if(!found.isEmpty())answer(found,rule);
    if(finished && !again)end(id,target,refused?"WAITING":"SETTLED");
    else{
      if(finished){
        restart(id);
        again=refused=false;
        last=null;
      }
      db.sql("""
          update ouf_udp.codelist_recheck g set state='COMPARING',signalled=false,target_ref=:target,refused=:refused,again=:again,
            turn=clock_timestamp(),
            after_time=coalesce((select o.opened_at from ouf_udp.codelist_pending_occurrence o where o.id=:last),after_time),
            after_id=coalesce(:last,after_id) where g.id=:id
          """).param("target",target).param("refused",refused).param("again",again)
          .param("last",last,java.sql.Types.OTHER).param("id",id).update();
    }
    return ids.size();
  }

  private void restart(UUID id){
    db.sql("""
        update ouf_udp.codelist_recheck set after_time='-infinity',after_id='00000000-0000-0000-0000-000000000000' where id=:id
        """).param("id",id).update();
  }

  private int end(UUID id,String target,String state){
    if("SETTLED".equals(state) && db.sql("""
        delete from ouf_udp.codelist_recheck g where g.id=:id
          and not exists(select from ouf_udp.codelist_pending_occurrence o where o.recheck_id=g.id and o.status='OPEN')
          and not exists(select from ouf_udp.codelist_recovery_operation r where r.recheck_id=g.id and r.state in %s)
        """.formatted(ACTIVE)).param("id",id).update()==1)return 0;
    db.sql("""
        update ouf_udp.codelist_recheck set state=:state,signalled=false,target_ref=:target,refused=false,again=false,
          turn=clock_timestamp() where id=:id
        """).param("state",state).param("target",target,java.sql.Types.VARCHAR).param("id",id).update();
    return 0;
  }

  // Release obsolete work even when its retry date is far in the future. An operation in use at this moment is skipped:
  // it ends by itself, or its claim signals again.
  private void release(UUID id){
    db.sql("""
        update ouf_udp.codelist_recovery_operation set state='STALE_TARGET',fence=fence+1,suspended=false where id in (
          select r.id from ouf_udp.codelist_recovery_operation r
          join ouf_udp.codelist_pending_occurrence o on o.id=r.occurrence_id
          join ouf_udp.codelist_property_state s on s.id=o.property_id
          join ouf_udp.lot_profile origin on origin.bundle_ref=s.bundle_ref
          join ouf_udp.lot_profile target on target.bundle_ref=r.target_ref
          where r.recheck_id=:id and r.state in %s
            and (o.status<>'OPEN' or o.version<>r.expected_version or origin.revoked or target.revoked)
          for update of r skip locked)
        """.formatted(ACTIVE)).param("id",id).update();
  }

  private void suspend(UUID id){
    db.sql("""
        update ouf_udp.codelist_recovery_operation set suspended=true where id in (
          select id from ouf_udp.codelist_recovery_operation where recheck_id=:id and state in %s and not suspended
          for update skip locked)
        """.formatted(ACTIVE)).param("id",id).update();
  }

  private boolean closed(String origin,String target){
    return db.sql("""
        select not (exists(select from ouf_udp.lot_authorized where bundle_ref=:origin)
          and exists(select from ouf_udp.lot_authorized where bundle_ref=:target))
        """).param("origin",origin).param("target",target).query(Boolean.class).single();
  }

  private List<Map<String,Object>> permitted(List<UUID> ids){
    return db.sql("""
        select t.tenant_id,t.source_id,t.occurrence_id,coalesce(t.pending_id,t.occurrence_id) pending_id,t.source_revision,t.version,t.original_ref,
          t.bundle_ref,t.target_ref,t.target_leaf::text leaf_json,t.proof::text proof_json,t.target_bundle->>'generation' generation
        from unnest(cast(:ids as uuid[])) asked(id)
        cross join lateral (select * from ouf_udp.codelist_target x where x.occurrence_id=asked.id offset 0) t
        where ((:v3 and t.proof->>'contract'='ouf.codelist.value.v3'
            and t.target_leaf#>>'{codelist,contract}'='ouf.codelist.rule.v3')
          or (:v2 and t.proof->>'contract'='ouf.codelist.value.v2'
            and t.target_leaf#>>'{codelist,contract}'='ouf.codelist.rule.v2')
          or (:v1 and t.proof->>'contract' is distinct from 'ouf.codelist.value.v3'
            and t.target_leaf#>>'{codelist,contract}' is distinct from 'ouf.codelist.rule.v3'
            and t.proof->>'contract' is distinct from 'ouf.codelist.value.v2'
            and t.target_leaf#>>'{codelist,contract}' is distinct from 'ouf.codelist.rule.v2'))
        order by t.opened_at,t.occurrence_id
        """).param("ids",array(ids)).param("v3",outbox.v3Enabled).param("v2",outbox.v2Enabled).param("v1",outbox.v1Enabled)
        .query().listOfRows();
  }

  private static String array(List<UUID> ids){
    return ids.stream().map(UUID::toString).collect(java.util.stream.Collectors.joining(",","{","}"));
  }

  /** The operation already there for the same target goes back in the queue, one for another target is stale. */
  private void answer(List<Map<String,Object>> found,String rule){
    String target=(String)found.getFirst().get("target_ref");
    String ids=array(found.stream().map(item->(UUID)item.get("occurrence_id")).toList());
    db.sql("""
        update ouf_udp.codelist_recovery_operation set suspended=false,
          state=case when target_ref=:target then state else 'STALE_TARGET' end,
          fence=case when target_ref=:target then fence else fence+1 end
        where id in (select id from ouf_udp.codelist_recovery_operation where occurrence_id=any(cast(:ids as uuid[])) and state in %s
          and (suspended or target_ref<>:target) for update skip locked)
        """.formatted(ACTIVE)).param("target",target).param("ids",ids).update();
    var open=new HashSet<>(db.sql("""
        select o.id from ouf_udp.codelist_pending_occurrence o where o.id=any(cast(:ids as uuid[])) and not exists(
          select from ouf_udp.codelist_recovery_operation r left join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id
          where r.occurrence_id=o.id and %s)
        """.formatted(ANSWERED)).param("ids",ids).param("target",target).param("rule",rule).query(UUID.class).list());
    for(var item:found)if(open.contains(item.get("occurrence_id")))create(item);
  }

  private void create(Map<String,Object> row){
    JsonNode request;
    try{request=CodelistRecoveryApi.request(row,store.now());}
    catch(IllegalArgumentException | java.time.DateTimeException | FrozenContractValidator.ContractViolation invalid){
      String problem=hash(List.of("INVALID_REQUEST",row.get("tenant_id"),row.get("source_id"),row.get("target_ref")));
      incident(problem);
      db.sql("""
          insert into ouf_udp.codelist_recovery_operation(id,occurrence_id,expected_version,target_ref,effect_key,incident_key,state)
          values(gen_random_uuid(),:o,:v,:r,:key,:dep,'INVALID') on conflict do nothing
          """).param("o",row.get("occurrence_id")).param("v",row.get("version")).param("r",row.get("target_ref"))
          .param("key",hash(List.of(problem,row.get("occurrence_id")))).param("dep",problem).update();
      return;
    }
    UUID id=UUID.fromString(str(request,"operationId"));
    var resumed=db.sql("""
        update ouf_udp.codelist_recovery_operation r
        set target_ref=:target,progress='{}',state=case when exists(
          select from ouf_udp.codelist_recovery_session s where s.operation_id=r.id
            and s.number=r.session_no and s.exhausted_at is not null) then 'PROBE' else 'READY' end,fence=fence+1
        where r.effect_key=:key and r.state='STALE_TARGET' and r.expected_version=:version
          and not jsonb_exists(r.progress,'context') and not jsonb_exists(r.progress,'verifiedCsvContext')
          and not exists(select from ouf_udp.codelist_recovery_effect e where e.effect_key=r.effect_key)
        returning r.id
        """).param("target",row.get("target_ref")).param("version",row.get("version"))
        .param("key",str(request,"idempotencyKey")).query(UUID.class).optional();
    if(resumed.isPresent()){
      ((ObjectNode)request).put("operationId",resumed.get().toString());
      check(db.sql("""
          update ouf_udp.codelist_recovery_outbox set request=cast(:q as jsonb)
          where operation_id=:id and response is null
          """).param("id",resumed.get()).param("q",request.toString()).update()==1);
      return;
    }
    String dependency=hash(List.of("RECHECK",row.get("tenant_id"),row.get("source_id"),row.get("target_ref")));
    int created=db.sql("""
        insert into ouf_udp.codelist_recovery_operation(id,occurrence_id,expected_version,target_ref,effect_key,incident_key)
        values(:id,:o,:v,:r,:key,:dep) on conflict do nothing
        """).param("id",id).param("o",row.get("occurrence_id")).param("v",row.get("version"))
        .param("r",row.get("target_ref")).param("key",str(request,"idempotencyKey")).param("dep",dependency).update();
    if(created==0)return;
    db.sql("insert into ouf_udp.codelist_recovery_outbox(operation_id,request) values(:id,cast(:q as jsonb))")
        .param("id",id).param("q",request.toString()).update();
    store.start(id,1,store.now());
  }

  private void incident(String key){
    db.sql("""
        insert into ouf_udp.codelist_incident(incident_key) values(:key)
        on conflict(incident_key) do update set status='OPEN'
        """).param("key",key).update();
  }
}
