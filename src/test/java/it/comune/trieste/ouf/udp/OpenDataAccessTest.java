package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class OpenDataAccessTest {
  private final OpenDataRule.Key open=new OpenDataRule.Key("record","public");
  private final OpenDataRule.Key closed=new OpenDataRule.Key("record","hidden");

  private OpenDataAccess.Vertex vertex(){
    return new OpenDataAccess.Vertex(Map.of("urban_object_id",UUID.randomUUID(),"current_revision_id",UUID.randomUUID(),
        "visible_hash","generation","canonical_type","T","_policy_source","s","_policy_job","j"),read("""
          {"typeCode":"T","properties":{"public":"shown","hidden":"internal"},
           "columnAccess":{"inputs":{"public":[],"hidden":[]},"labels":{"public":"OPEN","hidden":"RESTRICTED"}}}
          """));
  }

  @Test void signalsAndCellsUseTheSamePropertyEvidence(){
    var root=vertex();
    var lots=new LotServing(null);
    var keys=List.of(open,closed,OpenDataTable.LOCAL_KEY);
    for(boolean historical:List.of(false,true)){
      var access=new OpenDataAccess(root,historical);
      var auth=new ServingAuthorizationContext("HUMAN","a","t",
          Set.of("urban.object.search","urban.object.history.read"),Set.of("OPEN"),"d","c");
      assertThat(access.visible(lots,auth,keys)).containsExactly(open);
      var internal=new ServingAuthorizationContext("HUMAN","b","t",auth.capabilities(),Set.of("OPEN","RESTRICTED"),"d","c");
      assertThat(access.visible(lots,internal,keys)).containsExactlyInAnyOrder(open,closed);
    }
  }

  @Test void denyAHiddenInputOfTheRowThatControlsALinkWithoutFollowingCycles(){
    var first=new OpenDataAccess(vertex(),false);
    var second=new OpenDataAccess(vertex(),false);
    first.dependsOn(second,Set.of(open,closed));
    second.dependsOn(first,Set.of(open));
    var viewer=new ServingAuthorizationContext("HUMAN","a","t",Set.of("urban.object.search"),Set.of("OPEN"),"d","c");
    var lots=new LotServing(null);
    assertThat(first.visible(lots,viewer,List.of(open))).isNull();
    assertThat(second.visible(lots,viewer,List.of(open))).containsExactly(open);
    var pins=first.pins();
    assertThat(pins.revisions()).hasSize(2);
    assertThat(JSON.convertValue(JSON.valueToTree(pins),OpenDataAccess.Pins.class)).isEqualTo(pins);
  }

  @Test void lostRequiresHistoryAndEveryHopAndPinsOnlyIdentities(){
    var root=vertex();
    var linked=vertex();
    var lots=spy(new LotServing(null));
    doReturn(new LotServing.Planned("T",Map.of("T",Set.of("public","hidden")))).when(lots).planned(anyString());
    var key=new OpenDataRule.Key("child","public");
    var access=new OpenDataAccess(root,true);
    access.step(root,linked,LotOverview.START,new LotOverview.Step("child",1,"T","p",true,true),
        Map.of("relationship_id",UUID.randomUUID()));
    var pins=access.pins();
    var encoded=JSON.valueToTree(pins);
    assertThat(encoded.toString()).doesNotContain("shown","internal","OPEN","RESTRICTED");
    assertThat(JSON.convertValue(encoded,OpenDataAccess.Pins.class)).isEqualTo(pins);
    var noHistory=new ServingAuthorizationContext("HUMAN","a","t",
        Set.of("urban.object.search","urban.object.read"),Set.of("OPEN"),"d","c");
    assertThat(access.visible(lots,noHistory,List.of(open,key))).isNull();
    var auth=new ServingAuthorizationContext("HUMAN","b","t",
        Set.of("urban.object.search","urban.object.read","urban.object.history.read"),Set.of("OPEN"),"d","c");
    assertThat(access.visible(lots,auth,List.of(open,key))).containsExactly(open);
    doReturn(true).when(lots).authorizedStep(any(),any(),any(),any(),eq(true),any(),eq(auth));
    assertThat(access.visible(lots,auth,List.of(open,key))).containsExactlyInAnyOrder(open,key);
  }
}
