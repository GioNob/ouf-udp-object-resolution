package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotHeldRowsTest.*;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;

class LotRevisionTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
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
}
