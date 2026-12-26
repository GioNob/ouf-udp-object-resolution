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
  private final LotContract contract;
  CodelistRecoveryApplication(JdbcClient db,CanonicalMaterializer materializer,LotContract contract){
    this.db=db;this.materializer=materializer;this.contract=contract;
  }

  void probe(Claim work){current(work,true);}

  private Map<String,Object> current(Claim work,boolean probe){
    var rows=db.sql("""
        select t.visible_hash,t.urban_id,t.handoff_id,t.iri,t.occurrence_id,t.version
        from ouf_udp.codelist_recovery_operation r
        join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id
        cross join lateral (select * from ouf_udp.codelist_target x where x.occurrence_id=r.occurrence_id offset 0) t
        join ouf_udp.codelist_pending_occurrence o on o.id=r.occurrence_id
        where r.id=:id and r.effect_key=:k and r.fence=:f and r.state=:state and r.lease_until>clock_timestamp()
          and t.version=r.expected_version and t.target_ref=r.target_ref
          and t.target_bundle=cast(:target as jsonb) and t.source_revision=:revision
          and b.request=cast(:request as jsonb) and b.response is null
          and t.original_ref=b.request->>'originalRef' and t.bundle_ref=b.request#>>'{origin,bundleRef}'
          and t.target_leaf=cast(:leaf as jsonb)
        """+(probe?"":" for update of r,o")).param("state",probe?"PROBING":"RUNNING").param("id",work.id()).param("k",CodelistRecoveryApi.key(work.request())).param("f",work.fence())
        .param("target",work.target().toString()).param("revision",str(work.request(),"expectedSourceRevision"))
        .param("request",work.request().toString()).param("leaf",work.leaf().toString())
        .query().listOfRows();
    if(rows.isEmpty())throw PublicationAccessFailure.network();
    return rows.getFirst();
  }

  JsonNode apply(Claim work,JsonNode response){
    var request=work.request();
    CodelistRecoveryApi.bind(request,work.target(),work.leaf());
    check(!CodelistV2.leaf(work.leaf()));
    CodelistRecoveryApi.reconcile(request,response);
    return publish(work,response);
  }

  JsonNode applyLocal(Claim work,JsonNode proof){
    check(work.ticket().v2() && CodelistV2.leaf(work.leaf()));
    CodelistRecoveryApi.bind(work.request(),work.target(),work.leaf());
    CodelistV2.schema("value",proof);
    check(CodelistV2.third(proof)==CodelistV2.v3Leaf(work.leaf()));
    CodelistValueVerifier.same(work.request().get("target"),proof,"ruleId","ruleVersion","ruleHash","indexHash");
    check(work.leaf().at("/codelist/rule/target").equals(proof.get("target")));
    var receipt=JSON.createObjectNode().put("idempotencyKey",CodelistRecoveryApi.key(work.request()))
        .put("result",proof.has("iri")?"RESOLVED":"STILL_UNRESOLVED");
    receipt.set("value",proof);
    return publish(work,receipt);
  }

  private JsonNode publish(Claim work,JsonNode response){
    var request=work.request();
    String key=CodelistRecoveryApi.key(request);
    ApiQuarantineService.lockSource(db,str(request,"tenant"),str(request,"sourceId"));
    var previous=db.sql("""
        select e.receipt::text from ouf_udp.codelist_recovery_effect e
        join ouf_udp.codelist_recovery_operation r using(effect_key)
        join ouf_udp.codelist_recovery_outbox b on b.operation_id=r.id and b.response=e.receipt
        join ouf_udp.lot_authorized origin on origin.bundle_ref=b.request#>>'{origin,bundleRef}'
        join ouf_udp.lot_authorized dest on dest.bundle_ref=r.target_ref
        where e.effect_key=:k and r.id=:id and b.request=cast(:q as jsonb) and dest.bundle=cast(:target as jsonb)
        """).param("k",key).param("id",work.id()).param("q",request.toString())
        .param("target",work.target().toString()).query(String.class).optional();
    if(previous.isPresent()){
      check(read(previous.get()).equals(response));
      return response;
    }
    var row=current(work,false);
    String result=str(response,"result");
    db.sql("insert into ouf_udp.codelist_recovery_effect(effect_key,receipt) values(:k,cast(:r as jsonb))")
        .param("k",key).param("r",response.toString()).update();
    if("RESOLVED".equals(result)){
      String concept=str(response.get("value"),"iri");
      CodelistRecoveryProjection.publish(db,materializer,work,row,concept);
    }
    current(work,false);
    var value=response.path("value");
    boolean third=CodelistV2.third(value);
    boolean doubt=third && "DOUBT".equals(value.path("class").asText());
    boolean missing=CodelistV2.fieldMissing(value);
    boolean pendingV2=!third && CodelistV2.value(value) && !missing && !value.has("iri");
    // Other entries offered for the same value are another question.
    String question=doubt?question(work,row.get("occurrence_id"),value):null;
    if(doubt)db.sql("insert into ouf_udp.codelist_pending(code_key) values(:q) on conflict do nothing")
        .param("q",question).update();
    check(db.sql("""
        update ouf_udp.codelist_pending_occurrence o set version=version+1,status=:status,
          latest_proof=cast(:proof as jsonb),
          question_version=case when :doubt then 2 else question_version end,
          pending_id=case when :doubt then (select p.id from ouf_udp.codelist_pending p where p.code_key=:question)
            when :pendingV2 and o.pending_id is null
            then (select p.id from ouf_udp.codelist_property_state s
            join ouf_udp.codelist_pending p using(code_key) where s.id=o.property_id)
            when :clearGroup then null
            else o.pending_id end,
          checked_hash=:hash,reason=coalesce(:reason,reason) where id=:o and version=:v and status='OPEN'
        """).param("o",row.get("occurrence_id")).param("v",row.get("version"))
        .param("clearGroup",third || missing).param("pendingV2",pendingV2)
        .param("doubt",doubt).param("question",question,java.sql.Types.VARCHAR).param("proof",third?value.toString():null,java.sql.Types.VARCHAR)
        .param("status",Set.of("STILL_UNRESOLVED","STALE_TARGET").contains(result)?"OPEN":result)
        .param("hash",request.at("/target/ruleHash").asText())
        .param("reason",response.at("/value/reason").textValue(),java.sql.Types.VARCHAR).update()==1);
    check(db.sql("update ouf_udp.codelist_recovery_outbox set response=cast(:r as jsonb) where operation_id=:id and response is null")
        .param("id",work.id()).param("r",response.toString()).update()==1);
    new CodelistRecoveryStore(db).complete(work.ticket(),result);
    return response;
  }

  private String question(Claim work,Object occurrence,JsonNode proof){
    var s=db.sql("""
        select s.tenant_id,s.source_id,s.unit_ref,s.field,s.iri,s.family,s.context::text context
        from ouf_udp.codelist_property_state s join ouf_udp.codelist_pending_occurrence o on s.id=o.property_id where o.id=:o
        """).param("o",occurrence).query().singleRow();
    return contract.pending.question((String)s.get("tenant_id"),(String)s.get("source_id"),(String)s.get("unit_ref"),
        (String)s.get("field"),(String)s.get("iri"),(String)s.get("family"),work.leaf().at("/codelist/rule"),
        CodelistV2.originals(read((String)s.get("context")).required("originals")),proof);
  }
}
