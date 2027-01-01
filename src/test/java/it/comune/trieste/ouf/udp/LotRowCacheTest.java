package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import java.util.function.Supplier;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.util.ReflectionTestUtils;

/** Whoever has already seen an installation gives the same answer as whoever reads it for the first time, whatever has changed. */
class LotRowCacheTest extends LotPostgresContext {
  private static final String PAST="to_jsonb((clock_timestamp()-interval '1 second')::text)";
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  private LotBuildBenchmark bench;
  private LotIntake.Scope key;

  @BeforeEach void setup() throws Exception {
    bench=new LotBuildBenchmark();
    beans.autowireBean(bench);
    bench.setup();
    var file=bench.arriving(12,false,300,1_000,Integer.MAX_VALUE);
    bench.announce(file);
    key=LotIntake.Scope.of(file.lot().lot());
  }

  private final List<String> statements=new ArrayList<>();
  private LotIntake fresh(){
    var client=BulkLot.tapped(db,statements::add);
    var intake=new LotIntake(client,bench.tx,bench.fixture.nativeIntake,bench.fixture.contract);
    intake.head=new LotHead(client,bench.tx,(RuntimeIntakeAuthorization)ReflectionTestUtils.getField(bench.fixture.intake.head,"auth"));
    return intake;
  }
  private static Object answer(Supplier<JsonNode> work){
    try{return work.get();}
    catch(RuntimeException refused){return refused.getClass().getName()+" "+refused.getMessage();}
  }
  private List<Object> answers(LotIntake intake){
    return List.of(answer(()->intake.head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null)),
        answer(()->bench.tx.execute(status->intake.profile(key))));
  }

  @ParameterizedTest @ValueSource(strings={
      "update ouf_udp.lot_profile set revoked=true",
      "update ouf_udp.lot_profile set enabled=false",
      "update ouf_udp.lot_profile set bundle=jsonb_set(bundle,'{other}','1')",
      "update ouf_udp.lot_profile set bundle=jsonb_set(bundle,'{bundleHash}','\"sha256:0\"')",
      "update ouf_udp.lot_profile set outcome_contract=outcome_contract",
      "delete from ouf_udp.lot_installation",
      "update ouf_udp.lot_installation set ingestion_attestation='other'",
      "update ouf_udp.lot_install_job set state='HELD',reason='OTHER'",
      "update ouf_udp.lot_install_job set state='READY'",
      "update ouf_udp.lot_install_job set reason='OTHER'",
      "update ouf_udp.lot_attestation set expires_at=clock_timestamp()-interval '1 second'",
      "update ouf_udp.lot_attestation set capabilities=jsonb_set(capabilities,'{contracts}','{}')",
      "update ouf_udp.lot_attestation set capabilities=jsonb_set(capabilities,'{onboardingVersionId}','\"other\"')",
      "update ouf_udp.lot_attestation set config_revision=config_revision+1",
      "update ouf_udp.lot_install_request set attestations=jsonb_set(attestations,'{0,expiresAt}',"+PAST+")",
      "update ouf_udp.lot_install_request set attestations=jsonb_set(attestations,'{1,expiresAt}',"+PAST+")",
      "update ouf_udp.lot_install_request set attestations=jsonb_set(attestations,'{0,compatible}','false')",
      "update ouf_udp.lot_install_request set mapping=jsonb_set(mapping,'{other}','1')",
      "update ouf_udp.lot_install_request set mapping=mapping",
      "update ouf_udp.lot_asset set row_hashes=row_hashes-0",
      "delete from ouf_udp.lot_asset",
      "update ouf_udp.lot_authority_event set fresh_until=clock_timestamp()-interval '1 second'",
      "update ouf_udp.lot_authority_event set denied=true",
      "insert into ouf_udp.lot_stream_fault(tenant_id,source_id) select distinct tenant_id,source_id from ouf_udp.lot_profile where not exists(select from ouf_udp.lot_stream_fault)",
      """
      insert into ouf_udp.lot_v62(producer,event_id,tenant_id,source_id,bundle_ref,scope,applies,version_id,authority_seq,
        authority_version,withdrawal_head,wire_body,body_hash,receipt_ref)
      select 'AUTHORIZATION',gen_random_uuid(),tenant_id,source_id,bundle_ref,scope,false,version_id,authority_seq+100,
        authority_version,withdrawal_head,'{"allowed":false}',body_hash,gen_random_uuid() from ouf_udp.lot_v62 limit 1"""})
  void aChangeHasTheSameEffect(String change){
    var before=fresh();
    var first=answers(before);
    assertThat(first).allMatch(JsonNode.class::isInstance);
    bench.tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      db.sql("set local session_replication_role=replica").update();
      assertThat(db.sql(change).update()).isPositive();
      db.sql("set local session_replication_role=origin").update();
      for(int again=0;again<2;again++)assertThat(answers(before)).isEqualTo(answers(fresh()));
    });
    // What was seen before the rollback is not there any more.
    assertThat(answers(before)).isEqualTo(first);
  }

  @Test void aDocumentAlreadyReadIsNotReadAgain(){
    var intake=fresh();
    var first=answers(intake);
    statements.clear();
    var again=answers(intake);
    for(int n=0;n<2;n++)assertThat(again.get(n)).isSameAs(first.get(n));
    assertThat(statements).hasSize(2).noneMatch(sql->sql.contains("r.mapping::text"));
  }

  @Test void onlyTheLastOnesAreKept(){
    var cache=new LotRowCache();
    for(int n=0;n<40;n++)cache.put(List.of("source"+n),new LotRowCache.Known("v",LotContract.JSON.createObjectNode()));
    assertThat(cache.get(List.of("source0"))).isNull();
    assertThat(cache.get(List.of("source39"))).isNotNull();
    assertThat((Map<?,?>)ReflectionTestUtils.getField(cache,"known")).hasSize(16);
  }
}
