package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

import org.springframework.jdbc.core.simple.JdbcClient;
import it.comune.trieste.ouf.udp.CodelistRecoveryOutbox.Claim;

/** Caller owns the publication transaction. No owner calls after taking the source lock. */
final class CodelistRecoveryApplication {
  private final JdbcClient db;
  private final CanonicalMaterializer materializer;
  CodelistRecoveryApplication(JdbcClient db,CanonicalMaterializer materializer){
    this.db=db;this.materializer=materializer;
  }

  private Map<String,Object> current(Claim work){
    var rows=db.sql("""
        select t.visible_hash,t.urban_id,t.handoff_id,t.iri,t.occurrence_id,t.version
        from ouf_udp.codelist_recovery_operation r
        join ouf_udp.codelist_target t on t.occurrence_id=r.occurrence_id
        join ouf_udp.codelist_pending_occurrence o on o.id=r.occurrence_id
        where r.id=:id and r.effect_key=:k and r.fence=:f and r.state='RUNNING' and r.due>clock_timestamp()
          and t.version=r.expected_version and t.target_ref=r.target_ref
          and t.target_bundle=cast(:target as jsonb) and t.source_revision=:revision
        for update of r,o
        """).param("id",work.id()).param("k",CodelistRecoveryApi.key(work.request())).param("f",work.fence())
        .param("target",work.target().toString()).param("revision",str(work.request(),"expectedSourceRevision"))
        .query().listOfRows();
    if(rows.isEmpty())throw PublicationAccessFailure.network();
    return rows.getFirst();
  }

  JsonNode apply(Claim work,JsonNode response){
    var request=work.request();
    CodelistRecoveryApi.reconcile(request,response);
    String key=CodelistRecoveryApi.key(request);
    ApiQuarantineService.lockSource(db,str(request,"tenant"),str(request,"sourceId"));
    var previous=db.sql("select receipt::text from ouf_udp.codelist_recovery_effect where effect_key=:k")
        .param("k",key).query(String.class).optional();
    if(previous.isPresent())return read(previous.get());
    var row=current(work);
    String result=str(response,"result");
    db.sql("insert into ouf_udp.codelist_recovery_effect(effect_key,receipt) values(:k,cast(:r as jsonb))")
        .param("k",key).param("r",response.toString()).update();
    if("RESOLVED".equals(result)){
      String concept=str(response.get("value"),"iri");
      CodelistRecoveryProjection.publish(db,materializer,work,row,concept);
    }
    current(work);
    check(db.sql("""
        update ouf_udp.codelist_pending_occurrence set version=version+1,status=:status,
          checked_hash=:hash,reason=coalesce(:reason,reason) where id=:o and version=:v and status='OPEN'
        """).param("o",row.get("occurrence_id")).param("v",row.get("version"))
        .param("status",Set.of("STILL_UNRESOLVED","STALE_TARGET").contains(result)?"OPEN":result)
        .param("hash",request.at("/target/ruleHash").asText())
        .param("reason",response.at("/value/reason").textValue(),java.sql.Types.VARCHAR).update()==1);
    if(work.probe())db.sql("""
        insert into ouf_udp.codelist_recovery_session(operation_id,number,started,attempts)
        values(:id,2,clock_timestamp(),1)
        """).param("id",work.id()).update();
    db.sql("update ouf_udp.codelist_recovery_outbox set response=cast(:r as jsonb) where operation_id=:id")
        .param("id",work.id()).param("r",response.toString()).update();
    check(db.sql("update ouf_udp.codelist_recovery_operation set state=:result where id=:id and fence=:f")
        .param("id",work.id()).param("f",work.fence()).param("result",result).update()==1);
    db.sql("""
        update ouf_udp.codelist_incident set status='RESOLVED' where incident_key=:key
        and not exists(select from ouf_udp.codelist_recovery_operation r where r.incident_key=:key
          and r.state in ('PROBE','RUNNING','READY'))
        """).param("key",work.incident()).update();
    return response;
  }
}
