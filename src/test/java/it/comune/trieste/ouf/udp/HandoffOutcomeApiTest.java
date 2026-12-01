package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import it.comune.trieste.ouf.authorization.TestAuthorization;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.server.ResponseStatusException;

/** ouf.delta-position.v1 §14: outcome reads are reserved to the configured Ingestion workload. */
class HandoffOutcomeApiTest {
  private final HandoffIntakeService service=mock(HandoffIntakeService.class);
  private final ApiConflictOccurrences conflicts=mock(ApiConflictOccurrences.class);
  private MockHttpServletRequest request(String subject,Set<String> capabilities){
    var request=new MockHttpServletRequest();
    TestAuthorization.bind(request,subject,"SERVICE",capabilities);
    return request;
  }
  private HandoffApi api(String workload){return new HandoffApi(service,new RuntimeIntakeAuthorization("tenant-a",workload),conflicts);}

  @Test void legacyHandoffNamedOutcomesAndTheFeedHaveDistinctRoutes() throws Exception {
    var mvc=MockMvcBuilders.standaloneSetup(api("ingestion")).build();
    when(service.handoff("outcomes")).thenReturn(Map.of("source_id","roads","ingestion_run_id","run-1",
        "receipt_ref","udp://handoffs/outcomes","state","DURABLE"));
    when(service.outcomes("tenant-a","roads","run-1",0,100))
        .thenReturn(Map.of("schema","ouf.udp-handoff-outcomes.v1","items",List.of()));

    mvc.perform(get("/api/internal/v1/handoffs/outcomes").with(request->{
      TestAuthorization.bind(request,"other-service","SERVICE",Set.of("udp.candidate.write"));
      return request;
    })).andExpect(status().isOk()).andExpect(jsonPath("$.receipt_ref").value("udp://handoffs/outcomes"));

    mvc.perform(get("/api/internal/v1/handoff-outcomes").param("sourceId","roads").param("ingestionRunId","run-1")
        .with(request->{
          TestAuthorization.bind(request,"ingestion","SERVICE",Set.of("udp.candidate.write"));
          return request;
        })).andExpect(status().isOk()).andExpect(jsonPath("$.schema").value("ouf.udp-handoff-outcomes.v1"));
    verify(service).handoff("outcomes");
    verify(service).outcomes("tenant-a","roads","run-1",0,100);
  }

  @Test void pageIsServedOnlyToTheIngestionWorkloadOfTheTenant(){
    when(service.outcomes("tenant-a","roads","run-1",0,100)).thenReturn(Map.of("items",List.of()));
    var ingestion=request("ingestion",Set.of("udp.candidate.write"));
    assertThat(api("ingestion").outcomes("roads","run-1",0,100,ingestion)).containsEntry("items",List.of());
    for(var denied:List.of(api("other"),api(""),new HandoffApi(service,new RuntimeIntakeAuthorization("tenant-b","ingestion"),conflicts)))
      assertThatThrownBy(()->denied.outcomes("roads","run-1",0,100,ingestion))
          .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(403));
    var withoutGrant=request("ingestion",Set.of("datalake.write"));
    assertThatThrownBy(()->api("ingestion").outcomes("roads","run-1",0,100,withoutGrant)).isInstanceOf(ResponseStatusException.class);
    verify(service,times(1)).outcomes(anyString(),anyString(),anyString(),anyLong(),anyInt());
  }
  @Test void pageBoundsAreClosed(){
    var ingestion=request("ingestion",Set.of("udp.candidate.write"));
    for(Object[] invalid:List.of(new Object[]{" ","run",0L,1},new Object[]{"roads"," ",0L,1},new Object[]{"roads","run",-1L,1},
        new Object[]{"roads","run",0L,0},new Object[]{"roads","run",0L,201}))
      assertThatThrownBy(()->api("ingestion").outcomes((String)invalid[0],(String)invalid[1],(Long)invalid[2],(Integer)invalid[3],ingestion))
          .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(400));
    verifyNoInteractions(service);
  }
  @Test void pendingAndDefinitiveApiHandoffsRequireTheWorkload(){
    var other=request("other-service",Set.of("udp.candidate.write"));
    when(service.handoff("api:pending")).thenReturn(Map.of("source_id","roads","ingestion_run_id","run-1","state","DURABLE"));
    assertThatThrownBy(()->api("ingestion").get("api:pending",other)).isInstanceOfSatisfying(
        ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(403));
    assertThat(api("ingestion").get("api:pending",request("ingestion",Set.of("udp.candidate.write"))))
        .containsEntry("state","DURABLE");
    when(service.handoff("file")).thenReturn(Map.of("source_id","roads","ingestion_run_id","run-1","state","DURABLE"));
    assertThat(api("ingestion").get("file",other)).containsEntry("state","DURABLE");
    when(service.handoff("api:done")).thenReturn(Map.of("source_id","roads","ingestion_run_id","run-1","outcome","APPLIED"));
    assertThatThrownBy(()->api("ingestion").get("api:done",other)).isInstanceOf(ResponseStatusException.class);
    assertThat(api("ingestion").get("api:done",request("ingestion",Set.of("udp.candidate.write")))).containsEntry("outcome","APPLIED");
  }

  @Test void conflictReportingRequiresTheSameWorkloadAndRoutesTheOriginalScope() {
    String id="api:"+"a".repeat(64);
    var evidence=new ApiConflictOccurrences.Report(id,"roads","run-1",
        "api-page:00000000-0000-0000-0000-000000000001/2/0","b".repeat(64));
    var receipt=new ApiConflictOccurrences.Receipt(id,evidence.occurrenceRef(),evidence.itemSha256(),true);
    when(conflicts.report("tenant-a",evidence)).thenReturn(receipt);
    var other=request("other-service",Set.of("udp.candidate.write"));
    assertThatThrownBy(()->api("ingestion").conflict(id,evidence,other)).isInstanceOfSatisfying(
        ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(403));
    verifyNoInteractions(conflicts);
    var result=api("ingestion").conflict(id,evidence,request("ingestion",Set.of("udp.candidate.write")));
    assertThat(result.getStatusCode().value()).isEqualTo(201);
    assertThat(result.getBody()).isEqualTo(receipt);
  }
}
