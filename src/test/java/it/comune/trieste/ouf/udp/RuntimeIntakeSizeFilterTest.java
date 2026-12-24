package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.TestAuthorization;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import java.net.URI;
import java.util.Arrays;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.handler;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class RuntimeIntakeSizeFilterTest {
  @Test void boundsAnUnknownLengthBodyOnTheEncodedRowRoute() throws Exception {
    var service = mock(HandoffIntakeService.class);
    var authorization = new RuntimeIntakeAuthorization("tenant-a");
    Filter unknownLength = (request, response, chain) -> chain.doFilter(
        new HttpServletRequestWrapper((HttpServletRequest) request) {
          @Override public int getContentLength() { return -1; }
          @Override public long getContentLengthLong() { return -1; }
        }, response);
    var mvc = MockMvcBuilders.standaloneSetup(new HandoffApi(service, authorization, mock(ApiConflictOccurrences.class)))
        .addFilters(unknownLength, new RuntimeIntakeSizeFilter())
        .build();
    byte[] body = new byte[10_485_761];
    Arrays.fill(body, (byte) ' ');
    body[0] = '{';
    body[1] = '}';

    mvc.perform(post(URI.create("/udp/rc3/row/v1/%68andoff")).contextPath("/udp")
        .header(HttpHeaders.TRANSFER_ENCODING, "chunked")
        .contentType(MediaType.APPLICATION_JSON).content(body).with(request -> {
          TestAuthorization.bind(request, "ingestion", "SERVICE", Set.of("udp.candidate.write"));
          return request;
        }))
        .andExpect(handler().methodName("acceptRowV1"))
        .andExpect(status().isBadRequest())
        .andExpect(result -> assertThat(result.getResolvedException()).hasRootCauseMessage("UDP_INTAKE_BODY_LIMIT"));
    verifyNoInteractions(service);
  }

  @Test void theBodyOfAFileAndOfAnOutcomeGrowWithTheConfiguredRows() throws Exception {
    var filter=new RuntimeIntakeSizeFilter();
    int usual=2*1024*1024;
    var file=java.util.List.of(LotCompatibility.PATH,"/api/internal/v1/udp/lot-control/ONBOARDING/install");
    for(String path:java.util.List.of(file.get(0),file.get(1),LotApi.OUTCOMES,LotApi.HANDOFFS)){
      assertThat(answer(filter,path,usual)).as(path).isEqualTo(200);
      assertThat(answer(filter,path,usual+1)).as(path).isEqualTo(413);
    }
    filter.csvMaxRows=100_000;
    filter.maxOutcomeBytes=usual*2;
    for(String path:file)assertThat(java.util.List.of(answer(filter,path,20_000_000),answer(filter,path,20_000_001))).containsExactly(200,413);
    assertThat(java.util.List.of(answer(filter,LotApi.OUTCOMES,usual*2),answer(filter,LotApi.OUTCOMES,usual*2+1))).containsExactly(200,413);
    assertThat(answer(filter,LotApi.HANDOFFS,usual+1)).isEqualTo(413);
  }
  private static int answer(Filter filter,String path,int length) throws Exception {
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST",path){
      @Override public long getContentLengthLong(){return length;}
      @Override public int getContentLength(){return length;}
    };
    var response=new org.springframework.mock.web.MockHttpServletResponse();
    filter.doFilter(request,response,new org.springframework.mock.web.MockFilterChain());
    return response.getStatus();
  }
}
