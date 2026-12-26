package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import java.util.*;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** Brings open rows saved by an earlier version under the current question. Restartable after any block. */
@Component
@ConditionalOnProperty(name={"ouf.udp.codelist-v3-enabled","ouf.udp.deferred-visibility.enabled"},havingValue="true")
final class CodelistRegroup {
  private static final String STALE="""
      from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
      where o.question_version=1 and o.status='OPEN' and o.pending_id is not null
      """;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final CodelistPendingRepository pending;
  CodelistRegroup(JdbcClient db,TransactionTemplate tx,CodelistPendingRepository pending){
    this.db=db;this.tx=tx;this.pending=pending;
  }

  @Scheduled(fixedDelayString="${ouf.udp.codelist-poll-ms:1000}")
  void tick(){
    try{for(int i=0;i<20 && step(1000);i++);}
    catch(RuntimeException unavailable){
      org.slf4j.LoggerFactory.getLogger(getClass()).warn("UDP_CODELIST_REGROUP_INCOMPLETE");
    }
  }

  boolean step(int limit){
    return Boolean.TRUE.equals(tx.execute(status->{
      var scope=db.sql("select s.tenant_id,s.source_id "+STALE+" order by o.id limit 1").query().listOfRows();
      if(scope.isEmpty())return false;
      String tenant=(String)scope.getFirst().get("tenant_id"),source=(String)scope.getFirst().get("source_id");
      ApiQuarantineService.lockSource(db,tenant,source);
      var rows=db.sql("""
          select o.id,s.unit_ref,s.field,s.iri,s.family,s.context::text context,
            coalesce(o.latest_proof,s.proof)::text proof,(
              select leaf.value#>>'{codelist,rule}' from ouf_udp.lot_profile p
              cross join lateral jsonb_array_elements(p.bundle->'include') leaf
              where p.bundle_ref=s.bundle_ref and leaf.value->>'field'=s.field
                and leaf.value#>>'{target,propertyIri}'=s.iri limit 1) rule
          """+STALE+" and s.tenant_id=:t and s.source_id=:s order by o.id limit :n for update of o")
          .param("t",tenant).param("s",source).param("n",limit).query().listOfRows();
      var batch=JSON.createArrayNode();
      for(var row:rows){
        var proof=read((String)row.get("proof"));
        var item=batch.addObject().put("id",row.get("id").toString());
        if(CodelistPendingRepository.doubt(proof))item.put("key",pending.question(tenant,source,(String)row.get("unit_ref"),
            (String)row.get("field"),(String)row.get("iri"),(String)row.get("family"),read((String)row.get("rule")),
            CodelistV2.originals(read((String)row.get("context")).required("originals")),proof));
      }
      db.sql("""
          insert into ouf_udp.codelist_pending(code_key)
          select distinct x.key from jsonb_to_recordset(cast(:b as jsonb)) x(key text) where x.key is not null
          on conflict do nothing
          """).param("b",batch.toString()).update();
      db.sql("""
          update ouf_udp.codelist_pending_occurrence o set question_version=2,pending_id=coalesce(p.id,o.pending_id)
          from jsonb_to_recordset(cast(:b as jsonb)) x(id uuid,key text)
          left join ouf_udp.codelist_pending p on p.code_key=x.key where o.id=x.id
          """).param("b",batch.toString()).update();
      return true;
    }));
  }
}
