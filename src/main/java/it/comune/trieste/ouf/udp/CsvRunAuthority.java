package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.CsvOwnerClient.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.UUID;
import java.util.function.Supplier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** The same source fence protects withdrawals, decision events, intake and the visible pointer. */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class CsvRunAuthority {
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final LotHead head;
  final CsvOwnerClient client;

  CsvRunAuthority(JdbcClient db,TransactionTemplate tx,LotHead head,CsvOwnerClient client){
    this.db=db;
    this.tx=tx;
    this.head=head;
    this.client=client;
  }

  static boolean ownerProfile(JdbcClient db,String tenant,String source,String ref){
    return db.sql("""
        select exists(select from ouf_udp.lot_attestation where tenant_id=:t and source_id=:s
          and bundle_ref=:r and capabilities->>'sourceBinding'='OWNER')
        """).param("t",tenant).param("s",source).param("r",ref).query(Boolean.class).single();
  }

  static void requireOwner(JdbcClient db,String tenant,String source,String ref){
    if(!ownerProfile(db,tenant,source,ref))throw LotHead.denied();
  }

  <T> T raw(Proof proof,String type,Runnable authorize,Supplier<T> effect){
    var key=proof.key();
    if(key.operation()!=Operation.RAW)throw LotHead.denied();
    return tx.execute(status->{
      ApiQuarantineService.lockSource(db,key.tenant(),key.source());
      client.protectCommit(proof,authorize);
      authorize.run();
      var installed=head.csvInstalled(key.tenant(),key.source(),proof.ref(),null,null);
      if(!index(installed.get("projections"),"typeCode").containsKey(type))throw LotHead.denied();
      bind(proof,str(installed.get("scope"),"typeCode"),true);
      authorize.run();
      client.checkCurrent(proof);
      return effect.get();
    });
  }

  // Scheduled promotion has no inbound servlet identity. Its own live grant and the
  // installed publication are rechecked even when preparation outlives the short TTL.
  Proof promotion(JsonNode lot,Proof previous){
    if(previous!=null && previous.generation().denied)throw LotHead.denied();
    var next=confirm(lot,Operation.PROMOTE,()->{});
    if(previous!=null && previous.generation()!=next.generation())throw LotHead.denied();
    return next;
  }

  Proof confirm(JsonNode lot,Operation operation,Runnable authorize){
    var scope=lot.get("scope");
    String tenant=str(scope,"tenant"),source=str(scope,"sourceId");
    var proof=client.run(tenant,source,str(lot,"ingestionRunId"),operation);
    // Check before protected evidence reads. Repeat after all slow work in the write transaction.
    tx.executeWithoutResult(status->{
      ApiQuarantineService.lockSource(db,tenant,source);
      client.protectCommit(proof,authorize);
      authorize.run();
      var mapping=head.csvInstalled(tenant,source,str(scope,"bundleRef"),null,null);
      if(!scope.equals(mapping.get("scope")))throw LotHead.denied();
      verify(proof,lot,operation);
    });
    return proof;
  }

  void verify(Proof proof,JsonNode lot,Operation operation){
    var scope=lot.get("scope");
    if(proof==null || !proof.key().equals(new Key(str(scope,"tenant"),str(scope,"sourceId"),str(lot,"ingestionRunId"),operation))
        || !proof.lot().equals(str(lot,"lotId")) || !proof.ref().equals(str(scope,"bundleRef")))throw LotHead.denied();
    bind(proof,str(scope,"typeCode"),operation!=Operation.PROMOTE);
  }

  // Publication is the first ONBOARDING PUBLISH event in grant26. The lot wire format has
  // no grantHash: freeze the first verified association and compare all subsequent answers.
  private void bind(Proof proof,String type,boolean mayInsert){
    var k=proof.key();
    if(!db.sql("""
        select exists(select from ouf_udp.lot_v62 v join ouf_udp.lot_attestation a
          using(tenant_id,source_id,bundle_ref)
          where v.tenant_id=:t and v.source_id=:s and v.bundle_ref=:r and v.producer='ONBOARDING'
            and v.applies and v.authority_seq=1 and v.event_id=:pub
            and v.version_id::text=a.capabilities->>'onboardingVersionId'
            and a.capabilities->>'sourceBinding'='OWNER')
        """).param("t",k.tenant()).param("s",k.source()).param("r",proof.ref())
        .param("pub",UUID.fromString(proof.publication())).query(Boolean.class).single())throw LotHead.denied();
    client.checkCurrent(proof);
    if(mayInsert)params("""
        insert into ouf_udp.lot_owner_run(tenant_id,run_id,source_id,type_code,bundle_ref,publication_id,lot_id,grant_hash)
        values(:t,:run,:s,:type,:r,:pub,:lot,:grant) on conflict do nothing
        """,proof,type).update();
    if(!params("""
        select exists(select from ouf_udp.lot_owner_run where tenant_id=:t and run_id=:run and source_id=:s
          and type_code=:type and bundle_ref=:r and publication_id=:pub and lot_id=:lot and grant_hash=:grant)
        """,proof,type).query(Boolean.class).single())throw LotHead.denied();
    client.checkCurrent(proof);
  }

  private JdbcClient.StatementSpec params(String sql,Proof proof,String type){
    return db.sql(sql).param("t",proof.key().tenant()).param("run",UUID.fromString(proof.key().run()))
        .param("s",proof.key().source()).param("type",type).param("r",proof.ref())
        .param("pub",UUID.fromString(proof.publication())).param("lot",UUID.fromString(proof.lot()))
        .param("grant",proof.grant());
  }
}
