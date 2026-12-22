package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Instant;
import java.util.function.Consumer;
import org.springframework.transaction.support.TransactionTemplate;
import it.comune.trieste.ouf.udp.CodelistRetry.Cause;
import it.comune.trieste.ouf.udp.CodelistRecoveryStore.Ticket;
import static it.comune.trieste.ouf.udp.LotContract.*;

/** A short transaction per verified step. A lost lease rolls back both renewals and the checkpoint. */
final class CodelistProgress {
  private final TransactionTemplate tx;
  private final CodelistRecoveryStore store;
  private final Ticket ticket;
  private final Runnable guard;
  private final Consumer<Instant> renewJob;
  private final ObjectNode saved;
  private Cause stage;

  CodelistProgress(TransactionTemplate tx,CodelistRecoveryStore store,Ticket ticket,
      Runnable guard,Consumer<Instant> renewJob){
    this.tx=tx;
    this.store=store;
    this.ticket=ticket;
    this.guard=guard;
    this.renewJob=renewJob;
    saved=(ObjectNode)store.progress(ticket);
    stage=ticket.retry().cause();
  }

  JsonNode get(String key){return saved.get(key);}
  Cause stage(){return stage;}
  void before(Cause cause){save(cause,JSON.createObjectNode());}
  void done(String key,JsonNode value){save(stage,JSON.createObjectNode().set(key,value));}

  private void save(Cause cause,ObjectNode patch){
    stage=cause;
    tx.executeWithoutResult(status->{
      guard.run();
      renewJob.accept(store.renew(ticket,cause,patch));
    });
    saved.setAll(patch);
  }

  void mapping(JsonNode bundle,JsonNode leaf,Runnable verify){
    String key=hash(java.util.List.of(str(bundle,"bundleHash"),str(leaf,"field")));
    if(saved.path(key).asBoolean())return;
    before(new Cause(str(leaf.at("/codelist/verification"),"receiptHash"),"READ_ARTIFACT"));
    verify.run();
    done(key,JSON.getNodeFactory().booleanNode(true));
  }
}
