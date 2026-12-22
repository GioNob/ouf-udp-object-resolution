package it.comune.trieste.ouf.udp;

import java.util.UUID;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import static it.comune.trieste.ouf.udp.LotContract.*;
import it.comune.trieste.ouf.udp.CodelistRetry.Cause;
import it.comune.trieste.ouf.udp.CodelistRecoveryStore.Ticket;

/** Before ACK the sender owns the envelope. UDP retries only the pinned mapping read. */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class CodelistLotRecovery {
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final LotContract contract;
  private final CodelistRecoveryStore store;

  CodelistLotRecovery(JdbcClient db,TransactionTemplate tx,LotContract contract){
    this.db=db;
    this.tx=tx;
    this.contract=contract;
    this.store=new CodelistRecoveryStore(db);
  }

  void binding(JsonNode pin,JsonNode lot){
    prepare(pin,null);
    contract.binding(pin,lot);
  }

  void prepare(JsonNode pin,UUID attestation){
    String ref=attestation==null?str(pin.get("scope"),"bundleRef"):null;
    var pending=db.sql("""
        select state from ouf_udp.codelist_recovery_operation
        where ((kind='LOT' and target_ref=:ref) or (kind='INSTALL' and attestation_ref=:att))
          and state in ('READY','RUNNING','PROBE','PROBING','INVALID')
        """).param("ref",ref,java.sql.Types.VARCHAR).param("att",attestation,java.sql.Types.OTHER)
        .query(String.class).optional();
    if(pending.isPresent()){
      if("INVALID".equals(pending.get()))throw invalid();
      throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"UDP_CODELIST_INDEX_UNAVAILABLE");
    }
    if(!contract.codes.compiled(pin)){
      var ticket=tx.execute(status->{
        var id=store.create(attestation==null?"LOT":"INSTALL",ref,hash(UUID.randomUUID().toString()),attestation);
        if(id==null)return null;
        for(var leaf:pin.path("include"))if(CodelistValueVerifier.controlled(leaf)){
          var receipt=str(leaf.at("/codelist/verification"),"receiptHash");
          return store.reserve(id,new Cause(receipt,"READ_ARTIFACT"));
        }
        throw invalid();
      });
      if(ticket==null)throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"UDP_CODELIST_INDEX_UNAVAILABLE");
      verify(new Work(ticket,pin));
    }
  }

  private record Work(Ticket ticket,JsonNode bundle){}
  private Work claim(){
    db.sql("""
        update ouf_udp.codelist_recovery_operation r set state='REVOKED',fence=fence+1
        from ouf_udp.lot_profile p where r.kind='LOT' and p.bundle_ref=r.target_ref
          and p.revoked and r.state in ('READY','RUNNING','PROBE','PROBING')
        """).update();
    db.sql("""
        update ouf_udp.codelist_recovery_operation r set state='REVOKED',fence=fence+1
        from ouf_udp.lot_install_job j where r.attestation_ref=j.attestation_ref
          and j.state='HELD' and j.reason in ('REVOKED','CONFLICT')
          and r.kind='INSTALL' and r.state in ('READY','RUNNING','PROBE','PROBING')
        """).update();
    var rows=db.sql("""
        select r.id,p.bundle::text bundle from ouf_udp.codelist_recovery_operation r
        join ouf_udp.codelist_mapping_read p on p.id=r.id
        where r.kind in ('LOT','INSTALL') and r.state in ('READY','RUNNING','PROBE','PROBING') and r.due<=clock_timestamp()
        order by r.due,r.id limit 1 for update of r skip locked
        """).query().listOfRows();
    if(rows.isEmpty())return null;
    var row=rows.getFirst();
    var ticket=store.reserve((UUID)row.get("id"),null);
    return ticket==null || !ticket.dispatch()?null:new Work(ticket,read((String)row.get("bundle")));
  }

  @Scheduled(fixedDelayString="${ouf.udp.codelist-poll-ms:1000}")
  void tick(){
    var work=tx.execute(status->claim());
    if(work==null)return;
    try{verify(work);}
    catch(RuntimeException failure){
      org.slf4j.LoggerFactory.getLogger(getClass()).warn("UDP_CODELIST_MAPPING_READ_INCOMPLETE");
    }
  }

  private void verify(Work work){
    var ticket=work.ticket;
    try{
      if(ticket.probe()){
        check("READ_ARTIFACT".equals(ticket.retry().cause().operation()));
        if(!Boolean.TRUE.equals(tx.execute(status->current(work) && store.dispatchProbe(ticket))))return;
        contract.codes.probe(ticket.retry().cause().dependency());
      }else{
        var progress=new CodelistProgress(tx,store,ticket,()->{
          if(!current(work))throw new CodelistRecoveryStore.LeaseLost();
        },until->{});
        contract.verifyStoredMapping(work.bundle,progress);
      }
    }catch(RuntimeException failure){
      finish(work,failure);
      throw failure;
    }
    finish(work,null);
  }

  private boolean current(Work work){
    var ticket=work.ticket;
    return db.sql("""
          select 1 from ouf_udp.codelist_recovery_operation r
          join ouf_udp.codelist_mapping_read p on p.id=r.id
          where r.id=:id and r.fence=:f and p.bundle=cast(:b as jsonb) for update of r
          """).param("id",ticket.id()).param("f",ticket.fence()).param("b",work.bundle.toString())
          .query(Integer.class).optional().isPresent();
  }

  private void finish(Work work,RuntimeException failure){
    var ticket=work.ticket;
    tx.executeWithoutResult(status->{
      if(!current(work))throw new CodelistRecoveryStore.LeaseLost();
      if(failure==null && !ticket.probe())store.complete(ticket,"VERIFIED");
      else store.finish(ticket,CodelistRetry.cause(ticket.retry().cause(),failure),failure);
    });
  }
}
