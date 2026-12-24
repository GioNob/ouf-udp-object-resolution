package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotIntake.map;

import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The result of each element of an interface in a grouped lot. Decided by the parts of the build, then written under the
 * source lock with one statement. Only the elements touched in the meantime are decided again there.
 */
final class LotResults {
  private LotResults(){}

  static void stage(JdbcClient db,LotIntake.Scope key,String visible,List<LotGraph.Contribution> items){
    if(items.isEmpty())return;
    var prior=new HashMap<Integer,Map<String,Object>>();
    db.sql("""
        select x.n::int as n,f.urban_object_id,d.payload::text as payload
        from unnest(cast(:o as text[]),cast(:t as text[])) with ordinality as x(o,t,n)
        cross join lateral (
          select f.handoff_id,f.urban_object_id from ouf_udp.lot_final f join ouf_udp.lot_delivery e using(handoff_id)
          where f.tenant_id=:tenant and f.source_id=:source and f.source_object_id=x.o and e.item->>'typeCode'=x.t
          order by f.position desc limit 1) f
        join ouf_udp.lot_delivery d using(handoff_id)
        """).param("o",items.stream().map(LotGraph.Contribution::sourceObject).toArray(String[]::new))
        .param("t",items.stream().map(LotGraph.Contribution::type).toArray(String[]::new))
        .param("tenant",key.tenant()).param("source",key.source()).query().listOfRows()
        .forEach(row->prior.put((Integer)row.get("n")-1,row));
    var outcomes=new String[items.size()];
    var revisions=new Long[items.size()];
    for(int i=0;i<outcomes.length;i++){
      var observation=ApiObservation.parse(map(items.get(i).payload()));
      var before=prior.get(i);
      outcomes[i]=decide(observation,before==null?null:ApiObservation.parse(map(read((String)before.get("payload")))),
          before==null?null:(UUID)before.get("urban_object_id")).name();
      revisions[i]=observation.revision();
    }
    db.sql("""
        insert into ouf_udp.lot_build_result(visible_hash,handoff_id,ingestion_run_id,source_object_id,type_code,revision,outcome,urban_object_id)
        select :h,x.h,x.run,x.o,x.t,x.r,x.outcome,cast(x.urban as uuid) from unnest(cast(:handoff as text[]),cast(:run as text[]),
          cast(:o as text[]),cast(:t as text[]),cast(:r as bigint[]),cast(:outcome as text[]),cast(:urban as text[]))
          as x(h,run,o,t,r,outcome,urban)
        on conflict(visible_hash,handoff_id) do update set outcome=excluded.outcome,urban_object_id=excluded.urban_object_id
        """).param("h",visible).param("handoff",items.stream().map(LotGraph.Contribution::handoff).toArray(String[]::new))
        .param("run",items.stream().map(c->str(c.payload(),"ingestionRunId")).toArray(String[]::new))
        .param("o",items.stream().map(LotGraph.Contribution::sourceObject).toArray(String[]::new))
        .param("t",items.stream().map(LotGraph.Contribution::type).toArray(String[]::new))
        .param("r",revisions).param("outcome",outcomes)
        .param("urban",items.stream().map(c->c.deleted()?null:c.urban().toString()).toArray(String[]::new)).update();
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
  static void publish(JdbcClient db,LotIntake.Scope key,String visible){
    var build=db.sql("select results_seen,epochs::text as epochs from ouf_udp.lot_build where visible_hash=:h").param("h",visible)
        .query().singleRow();
    var epochs=read((String)build.get("epochs"));
    if(epochs.isEmpty())return;
    String epoch=ApiQuarantineService.currentEpoch(db,key.tenant(),key.source());
    if(epoch!=null)for(var observed:epochs)check(epoch.equals(observed.textValue()));
    check(!db.sql("select exists(select from ouf_udp.lot_build_result mine where mine.visible_hash=:v and "
        +ApiConflictOccurrences.BLOCKED_BY_OCCURRENCE.formatted(":t",":s","mine.handoff_id")+")")
        .param("v",visible).param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single());
    var changed=db.sql("""
        select d.urban_id,d.payload::text as payload,r.urban_object_id from ouf_udp.lot_build_result r
        join ouf_udp.lot_delivery d using(handoff_id)
        where r.visible_hash=:v and r.source_object_id in (select f.source_object_id from ouf_udp.lot_final f
          where f.position>:seen and f.tenant_id=:t and f.source_id=:s)
        """).param("v",visible).param("seen",build.get("results_seen")).param("t",key.tenant()).param("s",key.source())
        .query().listOfRows().stream().map(row->new LotGraph.Contribution(
            (UUID)Objects.requireNonNullElse(row.get("urban_object_id"),row.get("urban_id")),read((String)row.get("payload")),null)).toList();
    stage(db,key,visible,changed);
    db.sql("""
        insert into ouf_udp.lot_final(handoff_id,tenant_id,source_id,ingestion_run_id,source_object_id,revision,outcome,urban_object_id)
        select handoff_id,:t,:s,ingestion_run_id,source_object_id,revision,outcome,urban_object_id
        from ouf_udp.lot_build_result where visible_hash=:v order by handoff_id collate "C"
        """).param("t",key.tenant()).param("s",key.source()).param("v",visible).update();
  }
}
