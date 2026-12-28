package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class LotModelServingTest {
  @Test void permissionOnTheResultDoesNotGrantAccessToAnInput(){
    var auth=mock(ServingAuthorizationContext.class);
    when(auth.permits(anyString(),anyString(),any(),anyString(),anyMap())).thenReturn(true);
    var row=new HashMap<String,Object>();
    row.put("_policy_source","source");
    row.put("_policy_job","job");
    row.put("current_revision_id",UUID.randomUUID());
    row.put("canonical_type","type");
    row.put("_inputs",LotModel.dependencies(LotContractTest.vector("onboarding").get("mapping")).toString());
    var labels=LotContract.read("[{\"labelId\":\"OPEN\"}]");
    var scope=Map.of("propertyIri","urn:fixture:prisma:nomeEnte");
    var id=UUID.randomUUID();
    assertThat(LotServing.inputsAllowed(row,labels,auth,"urban.object.read",id,scope)).isTrue();
    when(auth.permits(anyString(),anyString(),any(),anyString(),
        argThat(s->s!=null && "urn:fixture:prisma:codiceEnte".equals(s.get("propertyIri"))))).thenReturn(false);
    assertThat(LotServing.inputsAllowed(row,labels,auth,"urban.object.read",id,scope)).isFalse();
  }
  @Test void keptObjectCarriesItsLastValidDateAndCannotBeShownEmpty(){
    var auth=mock(ServingAuthorizationContext.class);
    when(auth.permits(anyString(),anyString(),any(),anyString(),anyMap())).thenReturn(true);
    var lots=spy(new LotServing(null));
    var row=new HashMap<String,Object>();
    row.put("_policy_source","source");
    row.put("_policy_job","job");
    row.put("urban_object_id",UUID.randomUUID());
    row.put("current_revision_id",UUID.randomUUID());
    row.put("canonical_type","type");
    row.put("lot_body","""
        {"labels":[{"labelId":"OPEN"}],"properties":{"title":"Before"},"datatypes":{"title":"string"},
        "lastValidAt":"2026-01-03T00:00:00Z"}
        """);
    doReturn(true).when(lots).live(row,auth);
    for(String capability:List.of("urban.object.read","urban.object.search"))
      assertThat(lots.project(row,capability,auth)).containsEntry("warning","Oggetto non aggiornato")
          .containsEntry("lastValidAt","2026-01-03T00:00:00Z");
    when(auth.permits(anyString(),anyString(),any(),anyString(),argThat(s->s!=null && s.containsKey("propertyIri"))))
        .thenReturn(false);
    assertThat(lots.project(row,"urban.object.read",auth)).isNull();
  }
}
