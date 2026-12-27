package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotIntake.map;

import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The result of each element of an interface in a grouped lot. Decided and written by the parts of the build, it becomes
 * readable with the publication of the lot. Only the elements touched in the meantime are decided again under the lock.
 */
final class LotResults {
  private LotResults(){}

  static void finish(JdbcClient db,LotIntake.Scope key,List<LotGraph.Contribution> items){
    if(items.isEmpty())return;
    check(!db.sql("select exists(select from unnest(cast(:ids as text[])) x(h) where "
        +ApiConflictOccurrences.BLOCKED_BY_OCCURRENCE.formatted(":t",":s","x.h")+")")
        .param("ids",items.stream().map(LotGraph.Contribution::handoff).toArray(String[]::new))
        .param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single());
    stage(db,key,null,items,h->0);
  }

  /** @param visible null for the single route, already under the publication lock
   *  @param ordinal the place of a handoff in the order of the results */
  static void stage(JdbcClient db,LotIntake.Scope key,String visible,List<LotGraph.Contribution> items,
      java.util.function.ToIntFunction<String> ordinal){
    if(items.isEmpty())return;
    var prior=new HashMap<Integer,Map<String,Object>>();
    db.sql("""
        select x.n::int as n,f.urban_object_id,d.payload::text as payload
        from unnest(cast(:o as text[]),cast(:t as text[])) with ordinality as x(o,t,n)
        cross join lateral (
          select f.candidate_id,f.handoff_id,f.urban_object_id from ouf_udp.lot_result f join ouf_udp.lot_delivery e using(candidate_id,handoff_id)
          where f.tenant_id=:tenant and f.source_id=:source and f.source_object_id=x.o and e.item->>'typeCode'=x.t
            and f.urban_object_id is not null
            and not exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_model m using(bundle_ref)
              where c.id=f.candidate_id and not m.same_identity)
          order by f.position desc limit 1) f
        join ouf_udp.lot_delivery d using(candidate_id,handoff_id)
        """).param("o",items.stream().map(c->c.decision()==null?c.sourceObject():null).toArray(String[]::new))
        .param("t",items.stream().map(LotGraph.Contribution::type).toArray(String[]::new))
        .param("tenant",key.tenant()).param("source",key.source()).query().listOfRows()
        .forEach(row->prior.put((Integer)row.get("n")-1,row));
    String epoch=visible==null?ApiQuarantineService.currentEpoch(db,key.tenant(),key.source()):null;
    var outcomes=new String[items.size()];
    var revisions=new Long[items.size()];
    for(int i=0;i<outcomes.length;i++){
      var observation=ApiObservation.parse(map(items.get(i).payload()));
      var before=prior.get(i);
      check(epoch==null || epoch.equals(observation.epoch()));
      var item=items.get(i);
      // For the rest of the lot a row that stops is an event not applied. Its reason is in lot_source_event.
      if(item.decision()!=null && (item.excluded() || item.position().step()==0))
        outcomes[i]=(item.decision().outcome()==ApiObservation.Outcome.CONFLICT?ApiObservation.Outcome.SUPERSEDED
            :item.decision().outcome()).name();
      else outcomes[i]=decide(observation,before==null?null:ApiObservation.parse(map(read((String)before.get("payload")))),
          before==null?null:(UUID)before.get("urban_object_id")).name();
      revisions[i]=observation.revision();
    }
    String insert=visible==null?"""
        insert into ouf_udp.lot_final(candidate_id,handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,
          revision,outcome,urban_object_id)
        select :h,x.h,:tenant,:source,x.run,x.o,x.r,x.outcome,cast(x.urban as uuid)
        """:"""
        insert into ouf_udp.lot_build_result(visible_hash,ordinal,handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,
          revision,outcome,urban_object_id)
        select :h,x.n,x.h,:tenant,:source,x.run,x.o,x.r,x.outcome,cast(x.urban as uuid)
        """;
    db.sql(insert+"""
        from unnest(cast(:n as int[]),cast(:handoff as text[]),cast(:run as text[]),cast(:o as text[]),
          cast(:r as bigint[]),cast(:outcome as text[]),cast(:urban as text[])) as x(n,h,run,o,r,outcome,urban)
        """+(visible==null?"order by x.h collate \"C\"":
        "on conflict(visible_hash,handoff_id) do update set outcome=excluded.outcome,urban_object_id=excluded.urban_object_id"))
        .param("h",visible==null?key.id():visible).param("tenant",key.tenant()).param("source",key.source())
        .param("n",items.stream().map(c->ordinal.applyAsInt(c.handoff())).toArray(Integer[]::new))
        .param("handoff",items.stream().map(LotGraph.Contribution::handoff).toArray(String[]::new))
        .param("run",items.stream().map(c->str(c.payload(),"ingestionRunId")).toArray(String[]::new))
        .param("o",items.stream().map(LotGraph.Contribution::sourceObject).toArray(String[]::new))
        .param("r",revisions).param("outcome",outcomes)
        .param("urban",items.stream().map(c->c.deleted() || c.excluded()?null:c.urban().toString()).toArray(String[]::new)).update();
  }

  /** @param old the last result of the same object, null for the first */
  static ApiObservation.Outcome decide(ApiObservation observation,ApiObservation old,UUID urban){
    ApiObservation.State state=null;
    boolean same=false,republished=false;
    if(old!=null){
      check(Objects.equals(old.epoch(),observation.epoch()) && old.revision()<=observation.revision());
      if(old.revision()==observation.revision()){
        check(old.hash().equals(observation.hash()) && old.operation().equals(observation.operation()));
        republished=!old.rendering().equals(observation.rendering());
        same=!republished && Objects.equals(old.generation(),observation.generation());
      }
      state=new ApiObservation.State(old.revision(),"TOMBSTONE".equals(old.operation())?"EVENT":null,old.generation(),null,urban);
    }
    var result=observation.decide(state,same,false,republished);
    check(result!=ApiObservation.Outcome.SUPERSEDED && result!=ApiObservation.Outcome.CONFLICT);
    return result;
  }

  /** Under the source lock: from here on nobody else publishes for this source. */
  static void settle(JdbcClient db,LotIntake.Scope key,String visible){settle(db,key,visible,null);}
  static void settle(JdbcClient db,LotIntake.Scope key,String visible,LotLifecycle lifecycle){
    var build=db.sql("select results_seen,epochs::text as epochs from ouf_udp.lot_build where visible_hash=:h").param("h",visible)
        .query().singleRow();
    var epochs=read((String)build.get("epochs"));
    if(epochs.isEmpty())return;
    String epoch=ApiQuarantineService.currentEpoch(db,key.tenant(),key.source());
    if(epoch!=null)for(var observed:epochs)check(epoch.equals(observed.textValue()));
    check(!db.sql("select exists(select from ouf_udp.lot_build_result mine where mine.visible_hash=:v and "
        +ApiConflictOccurrences.BLOCKED_BY_OCCURRENCE.formatted(":t",":s","mine.handoff_id")+")")
        .param("v",visible).param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single());
    var ordinals=new HashMap<String,Integer>();
    var changed=db.sql("""
        -- From the results published in the meantime, nearly always none, to the elements of this lot: never the opposite.
        with fresh as materialized (
          select f.source_object_id from ouf_udp.lot_final f where f.position>:seen and f.tenant_id=:t and f.source_id=:s
          union
          select f.source_object_id from ouf_udp.lot_build b join ouf_udp.lot_build_result f using(visible_hash)
          where b.state='PUBLISHED' and b.results_from>:seen and f.tenant_id=:t and f.source_id=:s)
        select r.ordinal,r.handoff_id,d.urban_id,d.payload::text as payload,r.urban_object_id from fresh
        cross join lateral (select * from ouf_udp.lot_build_result m where m.tenant_id=:t and m.source_id=:s
          and m.source_object_id=fresh.source_object_id and m.visible_hash=:v offset 0) r
        join ouf_udp.lot_delivery d on d.candidate_id=:id and d.handoff_id=r.handoff_id
        """).param("v",visible).param("id",key.id()).param("seen",build.get("results_seen")).param("t",key.tenant()).param("s",key.source())
        .query().listOfRows().stream().map(row->{
          ordinals.put((String)row.get("handoff_id"),(Integer)row.get("ordinal"));
          var item=new LotGraph.Contribution((UUID)Objects.requireNonNullElse(row.get("urban_object_id"),row.get("urban_id")),
              read((String)row.get("payload")),null);
          return lifecycle==null?item:lifecycle.apply(item);
        }).toList();
    stage(db,key,visible,changed,ordinals::get);
  }

  /** The last position given to a source, whatever the form of its lots. */
  static long last(JdbcClient db){
    return db.sql("""
        select greatest((select coalesce(max(position),0) from ouf_udp.lot_final),
          (select coalesce(max(results_from+results-1),0) from ouf_udp.lot_build where results_from is not null))
        """).query(Long.class).single();
  }
}
