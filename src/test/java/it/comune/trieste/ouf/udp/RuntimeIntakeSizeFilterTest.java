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
}
