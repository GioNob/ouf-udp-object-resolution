package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;

@SpringBootTest(classes={UdpApplication.class,LotRuntimeTest.Config.class})
@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
class CodelistPostgresTest {
  @DynamicPropertySource static void properties(DynamicPropertyRegistry registry){LotRuntimeTest.properties(registry);}
  @Autowired JdbcClient db;

  @Test @Transactional void replayGroupsFiveThousandButDoesNotExposeUnpromotedData()throws Exception{
    var v=CodelistValueVerifierTest.vector("02-");
    var proof=v.at("/cases/0/expected");
    String ref=UUID.randomUUID().toString();
    var b=JSON.createObjectNode().put("contract","ouf.mapping-bundle.v1").put("bundleHash",hash(ref));
    b.putObject("scope").put("tenant",ref).put("sourceId",ref).put("bundleRef",ref);
    b.putObject("model").put("contract","ouf.row-model.v2");
    b.putObject("source").put("mode","CSV").putObject("unitProfileRef").put("unitRef","table:0");
    b.putArray("include").addObject().put("field",str(proof,"field")).set("codelist",v.get("published"));
    db.sql("""
        insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
        values(:r,:r,:r,cast(:b as jsonb),'ouf.lot-outcome.v1')
        """).param("r",ref).param("b",b.toString()).update();
    db.sql("insert into ouf_udp.lot_partition(id) values(:r)").param("r",ref).update();
    db.sql("insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot) values(:r,:r,:r,'{}')")
        .param("r",ref).update();
    db.sql("""
        insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document)
        values(:r,:r,:r,1,'{}')
        """).param("r",ref).update();
    var raw=JSON.createObjectNode();
    raw.set(str(proof,"field"),proof.get("original"));
    var items=new ArrayList<LotGraph.Contribution>();
    for(int i=0;i<5000;i++){
      ObjectNode p=v.at("/handoff/payload").deepCopy();
      p.put("handoffId",ref+i).put("ingestionRunId",ref).put("acquiredAt",v.at("/input/observedAt").asText());
      p.putObject("lotOccurrence").put("node","record").put("group","g").put("step",0).put("ordinal",i).putArray("indices");
      items.add(new LotGraph.Contribution(UUID.randomUUID(),p,raw));
    }
    var repo=new CodelistPendingRepository(db,Base64.getEncoder().encodeToString(new byte[32]),5000);
    repo.promote(b,ref,ref,items);
    repo.promote(b,ref,ref,items);
    var counts=db.sql("""
        select count(*) n,count(distinct pending_id) groups_count,count(*) filter(where status='OPEN') active
        from ouf_udp.codelist_pending_occurrence o join ouf_udp.codelist_property_state s on s.id=o.property_id
        where s.visible_hash=:r
        """).param("r",ref).query().singleRow();
    assertEquals(5000L,counts.get("n"));
    assertEquals(1L,counts.get("groups_count"));
    assertEquals(5000L,counts.get("active"));
    assertEquals(0L,db.sql("select count(*) from ouf_udp.codelist_current where visible_hash=:r")
        .param("r",ref).query(Long.class).single().longValue());
  }
}
