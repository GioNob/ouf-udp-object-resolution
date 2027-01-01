package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;

import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.http.*;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/** A real server, because the plain body of a refused request comes from its error page. */
@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT,classes=RuntimeConflictsTest.Config.class,
    properties={"ouf.udp.deferred-visibility.enabled=true","ouf.udp.lot-bulk.enabled=true","spring.autoconfigure.exclude="
        +"org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration,"
        +"org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration"})
class RuntimeConflictsTest {
  // Not annotated as a configuration, otherwise the scans of the other tests would find it.
  @EnableAutoConfiguration
  @Import({RuntimeLakeApi.class,LotApi.class,LotGroupApi.class,CsvOwnerFailures.class,RuntimeConflicts.class})
  static class Config {
    @Bean org.springframework.security.web.SecurityFilterChain open(
        org.springframework.security.config.annotation.web.builders.HttpSecurity security) throws Exception {
      return security.csrf(c->c.disable()).authorizeHttpRequests(a->a.anyRequest().permitAll()).build();
    }
  }
  @Value("${local.server.port}") int port;
  @MockitoBean RuntimeIntakeAuthorization authorization;
  @MockitoBean LakeLifecycleService lake;
  @MockitoBean LotIntake intake;
  @MockitoBean LotContract contract;
  @MockitoBean LotGroupIntake groups;

  @ParameterizedTest @CsvSource({
      "/api/internal/v1/lake/objects,409,UDP_RAW_REFERENCE_CHANGED,UDP_RAW_REFERENCE_CHANGED",
      "/api/internal/v1/lake/objects,409,UDP_RAW_KEY_CONFLICT,UDP_RAW_KEY_CONFLICT",
      "/api/internal/v1/udp/lot-handoffs,409,UDP_RAW_REFERENCE_CHANGED,UDP_RAW_REFERENCE_CHANGED",
      "/api/internal/v1/udp/lot-outcomes,409,,UDP_CONFLICT",
      "/api/internal/v1/udp/lot-manifests,409,UDP_LOT_STALE_BASE,UDP_LOT_STALE_BASE",
      "/api/internal/v1/udp/lot-handoff-groups,403,UDP_OTHER,",
      "/api/internal/v1/udp/lot-outcomes,409,row value 7,UDP_CONFLICT",
      "/api/internal/v1/udp/lot-handoffs,403,UDP_OTHER,"})
  void onlyConflictsGainACodeAndKeepEveryOtherField(String path,int status,String reason,String code) throws Exception {
    when(authorization.ownerBound(any())).thenThrow(new ResponseStatusException(HttpStatus.valueOf(status),reason));
    doThrow(new ResponseStatusException(HttpStatus.valueOf(status),reason)).when(authorization)
        .admitIngestion(any(HttpServletRequest.class),anyString());
    var request=java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:"+port+path))
        .header("Content-Type","application/json").POST(java.net.http.HttpRequest.BodyPublishers.ofString("{}")).build();
    var answer=java.net.http.HttpClient.newHttpClient().send(request,java.net.http.HttpResponse.BodyHandlers.ofByteArray());
    assertThat(answer.statusCode()).isEqualTo(status);
    var body=LotContract.JSON.readTree(answer.body());
    assertThat(body.path("code").textValue()).isEqualTo(code);
    assertThat(body.path("status").intValue()).isEqualTo(status);
    assertThat(body.path("error").textValue()).isEqualTo(HttpStatus.valueOf(status).getReasonPhrase());
    assertThat(body.path("path").textValue()).isEqualTo(path);
    assertThat(java.time.OffsetDateTime.parse(body.path("timestamp").textValue())).isNotNull();
    assertThat(body.size()).isEqualTo(code==null?4:5);
  }
}
