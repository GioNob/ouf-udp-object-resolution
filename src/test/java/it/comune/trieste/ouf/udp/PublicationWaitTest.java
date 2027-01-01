package it.comune.trieste.ouf.udp;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PublicationWaitTest {
  @TempDir Path dir;

  static PublishedRuntimeConfiguration gateway(Path dir,int status,String delay,String quota) throws Exception {
    var file=Files.writeString(dir.resolve("synthetic"),"fixture");
    var gateway=spy(new PublishedRuntimeConfiguration(LotContract.JSON,"https://offline.invalid",file.toString(),
        "tenant",new ReferenceBatchSettings(262144,1000,2049,3145728,3,1,1)));
    var http=mock(HttpClient.class);
    doReturn(http).when(gateway).gatewayClient();
    var headers=new HashMap<String,List<String>>();
    if(delay!=null)headers.put("Retry-After",List.of(delay));
    if(quota!=null)headers.put("X-RateLimit-Reset",List.of(quota));
    var failure=mock(HttpResponse.class);
    when(failure.statusCode()).thenReturn(status);
    when(failure.headers()).thenReturn(HttpHeaders.of(headers,(k,v)->true));
    var success=mock(HttpResponse.class);
    when(success.statusCode()).thenReturn(200);
    when(success.headers()).thenReturn(HttpHeaders.of(Map.of(),(k,v)->true));
    doReturn(CompletableFuture.completedFuture(failure),CompletableFuture.completedFuture(success))
        .when(http).sendAsync(any(),any());
    return gateway;
  }

  static final String PATH="/api/onboarding/v1/runtime/publications/resolve";

  @Test void unusableHeadersNeverInvalidateServerFailures() throws Exception {
    for(int status:new int[]{500,502,503,504,599})for(String delay:new String[]{"bad",null,"999999999999999999"}){
      var gateway=gateway(dir,status,delay,delay==null?"bad":null);
      var start=Instant.now();
      var failure=assertThrows(PublicationAccessFailure.class,()->gateway.exchange(PATH,null));
      var cause=new CodelistRetry.Cause("fixture","RESOLVE_PUBLICATION");
      var retry=new CodelistRetry(CodelistRetry.State.READY,1,start,0,0,0,start,cause)
          .reserve(start).failed(start,cause,failure);
      assertEquals(CodelistRetry.State.READY,retry.state(),"HTTP "+status);
      assertTrue(LotRetry.of(failure).temporary());
      assertFalse(retry.due().isBefore(start.plusSeconds(5)));
      assertFalse(retry.due().isAfter(start.plusSeconds(6)));
      assertEquals(CodelistRetry.State.RUNNING,retry.reserve(retry.due()).state());
      assertEquals(200,gateway.exchange(PATH,null).statusCode());
    }
  }

  @Test void localPacingCannotShortenOwnerDeadline() throws Exception {
    for(int status:new int[]{429,503,599}){
      var gateway=gateway(dir,status,"3600","bad");
      var start=Instant.now();
      var failure=assertThrows(PublicationAccessFailure.class,()->gateway.exchange(PATH,null))
          .at(new CodelistRetry.Cause("fixture","RESOLVE_PUBLICATION"));
      assertFalse(LotRetry.next(1,failure,start).toInstant().isBefore(start.plusSeconds(3600)));
      assertFalse(LotRetry.publication(0,null,failure,start,new Random(1)).toInstant().isBefore(start.plusSeconds(3600)));
    }
  }
}
