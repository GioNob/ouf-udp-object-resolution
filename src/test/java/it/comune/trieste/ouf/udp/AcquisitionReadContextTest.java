package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import it.comune.trieste.ouf.evidence.UdpAcquisitionReadApplication;
import org.junit.jupiter.api.Test;

class AcquisitionReadContextTest {
  @Test void standaloneReaderHasSnapshotsButNoWorkers(){
    try(var app=UdpAcquisitionReadApplication.application().run("--server.port=-1",
        "--spring.datasource.url=jdbc:postgresql:offline","--spring.datasource.username=reader",
        "--spring.datasource.password=unused","--spring.datasource.hikari.initialization-fail-timeout=-1")){
      assertThat(app.getBean(AcquisitionEvidenceService.class)).isNotNull();
      assertThat(app.getBean(ServingSnapshot.class)).isNotNull();
      assertThat(app.getBean(OwnerResponseFilter.class)).isNotNull();
      assertThat(app.getBeansOfType(ResolutionWorker.class)).isEmpty();
      assertThat(app.getBeansOfType(LakeShadowRebuildWorker.class)).isEmpty();
    }
  }
}
