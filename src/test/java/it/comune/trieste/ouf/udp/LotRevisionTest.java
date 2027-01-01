package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotHeldRowsTest.*;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

class LotRevisionTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  private LotHeldRowsTest rows;
  private LotBulkPromotionTest lots;

  @BeforeEach void setup() throws Exception {
    rows=new LotHeldRowsTest();
    beans.autowireBean(rows);
    rows.setup();
    lots=rows.lots;
  }

  private String receive(Lot lot,boolean grouped) throws Exception {
    lots.receive(lot.outcome(),lot.deliveries(),grouped);
    return LotIntake.Scope.of(lot.outcome().get("lot")).id();
  }

  private void rejectProjection(Lot lot){
    var bulk=BulkLot.api(rows.runtime,lot.outcome(),lot.deliveries(),List.of(List.of(0L,1L)));
    var groups=bulk.groups(1);
    var bad=groups.stream().filter(g->g.at("/elements/0/row").asLong()==0
        && g.at("/elements/0/payload/lotOccurrence/step").asInt()==1).findFirst().orElseThrow();
    ((ObjectNode)bad.at("/elements/0")).put("idempotencyKey","handoff:"+hash("different").substring(7));
    assertThat(rows.runtime.intake.outcome(bulk.outcome,List.of(str(bulk.outcome,"outcomeHash"))).ref()).isNotNull();
    assertThat(bulk.announce(lots.api,bulk.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups)if(group!=bad)assertThat(bulk.send(lots.api,group).body().get("rejected")).isEmpty();
    assertThat(bulk.send(lots.api,bad).body().get("rejected").size()).isOne();
    lots.promoted(bulk.id());
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void quarantinedEvidenceCannotVetoWithdrawal(boolean grouped) throws Exception {
    rows.first(false);
    var before=rows.visible().get("A-1");
    rejectProjection(rows.lot(2,Held.NONE,row("A-1",5),row("A-2",2)));
    assertThat(rows.visible().get("A-1")).isEqualTo(before);
    receive(rows.lot(3,Held.NONE,gone("A-1",4)),grouped);
    assertThat(rows.names()).containsExactly("A-2");
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void stoppedLotKeepsItsStrongestWithdrawal(boolean grouped) throws Exception {
    rows.first(false);
    var lot=rows.lot(2,Held.NONE,gone("A-1",2),gone("A-1",4));
    // The smaller handoff names the older event.
    for(int i=0;i<2;i++){
      var message=lot.deliveries().get(i);
      String h="api:"+(i==0?"1":"2").repeat(64);
      ((ObjectNode)message.get("payload")).put("handoffId",h);
      ((ObjectNode)message.get("item")).put("handoffId",h).put("payloadHash",hash(message.get("payload")));
    }
    LotIntake.hold(db,receive(lot,grouped),"CONFLICT");
    assertThat(rows.names()).doesNotContain("A-1");
    var replacement=receive(rows.lot(2,Held.NONE,row("A-1",3),row("A-2",3)),!grouped);
    lots.worker(sql->{},1).tick();
    assertThat(lots.state(replacement)).isEqualTo("PROMOTED");
    assertThat(rows.names()).containsExactly("A-2");
    rows.publish(3,grouped,Held.NONE,row("A-1",5));
    assertThat(rows.names()).containsExactly("A-1");
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void earlyWithdrawalLetsThePredecessorThrough(boolean grouped) throws Exception {
    rows.first(false);
    var early=receive(rows.lot(3,Held.NONE,gone("A-1",4)),grouped);
    assertThat(rows.names()).containsExactly("A-2","A-3");
    var next=receive(rows.lot(2,Held.NONE,row("A-1",3),row("A-2",2)),!grouped);
    rows.runtime.worker.tick();
    assertThat(lots.state(next)).isEqualTo("PROMOTED");
    assertThat(rows.names()).containsExactly("A-2");
    rows.runtime.worker.tick();
    assertThat(lots.state(early)).isEqualTo("HELD STALE_BASE");
    rows.publish(3,grouped,Held.NONE,row("A-1",2),row("A-2",3));
    assertThat(rows.names()).containsExactly("A-2");
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void missingLocalProjectionReleasesThePlace(boolean grouped) throws Exception {
    rows.offices(false);
    var lot=rows.lot(1,Held.NONE,row("A-1",1),row("A-2",1));
    lot.deliveries().removeIf(d->d.at("/payload/lotOccurrence/ordinal").asInt()==0
        && d.at("/payload/lotOccurrence/step").asInt()==1);
    var broken=receive(lot,grouped);
    rows.runtime.worker.tick();
    assertThat(lots.state(broken)).isEqualTo("HELD NO_MATCH");
    rows.first(!grouped);
    assertThat(rows.names()).hasSize(3);
  }

  @Test void incompleteEarlyWithdrawalReleasesItsStalePlace() throws Exception {
    rows.first(false);
    var early=rows.lot(3,Held.NONE,gone("A-1",4),row("A-2",3));
    var withdrawal=early.deliveries().getFirst();
    assertThat(rows.runtime.intake.accept(withdrawal,true,str(withdrawal.get("item"),"handoffId"),null)).isNotNull();
    assertThat(rows.names()).doesNotContain("A-1");
    rows.publish(2,true,Held.NONE,row("A-2",2));
    rows.runtime.worker.tick();
    assertThat(lots.state(LotIntake.Scope.of(early.outcome().get("lot")).id())).isEqualTo("HELD STALE_BASE");
    rows.publish(3,false,Held.NONE,row("A-1",3),row("A-2",3));
    assertThat(rows.names()).containsExactly("A-2");
  }

  @Test void anotherPartitionCanSupplyAScopedKeyAfterALongWait() throws Exception {
    rows.offices(true);
    var lot=rows.lot(1,Held.NONE,row("A-1",1,"shared"));
    lot.deliveries().removeIf(d->d.at("/payload/lotOccurrence/step").asInt()!=0);
    var id=receive(lot,true);
    db.sql("update ouf_udp.lot_candidate set attempts=127 where id=:id").param("id",id).update();
    for(int attempt=128;attempt<=129;attempt++){
      lots.worker(sql->{},1).tick();
      assertThat(lots.state(id)).isEqualTo("READY UDP_LOT_EXTERNAL_KEY_PENDING");
      assertThat(db.sql("select attempts from ouf_udp.lot_candidate where id=:id and due>now()+interval '14 minutes'")
          .param("id",id).query(Integer.class).single()).isEqualTo(attempt);
      assertThat(lots.count("lot_issue")).isOne();
      if(attempt==128)lots.due();
    }
    var supplier=rows.lot(1,Held.NONE,row("A-2",1,"shared"));
    ((ObjectNode)supplier.outcome().get("lot")).put("partitionKey","other");
    for(var d:supplier.deliveries())d.set("lot",supplier.outcome().get("lot"));
    lots.promoted(receive(supplier,false));
    lots.due();
    lots.worker(sql->{},1).tick();
    assertThat(lots.state(id)).isEqualTo("PROMOTED");
    assertThat(lots.count("lot_external_edge")).isOne();
    assertThat(db.sql("select resolved_at is not null from ouf_udp.lot_issue").query(Boolean.class).single()).isTrue();
  }

  @Test void generatedHistoryMatchesTheHighestEligibleRevision() throws Exception {
    var random=new Random(1406);
    int latest=1;
    boolean visible=true;
    rows.publish(1,true,Held.NONE,row("A-1",1),row("A-2",1));
    var original=rows.visible().get("A-1").id();
    for(int sequence=2;sequence<=19;sequence++){
      int revision=random.nextInt(1,sequence*2);
      var neighbour=row("A-2",sequence);
      if(sequence%5==0){
        rejectProjection(rows.lot(sequence,Held.NONE,row("A-1",sequence*10),neighbour));
      }else{
        boolean withdraw=revision%3==0;
        var lot=rows.lot(sequence,Held.NONE,withdraw?gone("A-1",revision):row("A-1",revision),neighbour);
        var id=receive(lot,random.nextBoolean());
        if(revision>latest){
          latest=revision;
          visible=!withdraw;
        }
        if(!visible)assertThat(rows.names()).doesNotContain("A-1");
        lots.worker(sql->{},1).tick();
        assertThat(lots.state(id)).as("lot %s",sequence).isEqualTo("PROMOTED");
      }
      var shown=rows.visible();
      assertThat(shown.get("A-2").body()).contains("A-2 at "+sequence);
      assertThat(shown.containsKey("A-1")).as("lot %s",sequence).isEqualTo(visible);
      if(visible){
        assertThat(shown.get("A-1").id()).isEqualTo(original);
        assertThat(shown.get("A-1").body()).contains("A-1 at "+latest);
      }
    }
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void singleOlderUpdateKeepsTheRowAndPublishesItsNeighbour(boolean grouped) throws Exception {
    rows.publish(1,!grouped,Held.NONE,row("A-1",3),row("A-2",1));
    var before=rows.visible();
    var next=receive(rows.lot(2,Held.NONE,row("A-1",2),row("A-2",2)),grouped);
    rows.runtime.worker.tick();
    assertThat(lots.state(next)).isEqualTo("PROMOTED");
    assertThat(rows.visible().get("A-1")).isEqualTo(before.get("A-1"));
    rows.assertNew(before,rows.visible(),"A-2");
    assertThat(db.sql("select reason from ouf_udp.lot_source_event where candidate_id=:id and outcome='SUPERSEDED'")
        .param("id",next).query(String.class).list()).containsExactly("OLDER_SOURCE_REVISION");
  }
}
