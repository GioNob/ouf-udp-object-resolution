package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

/** The same server with the bulk routes off, as delivered: the paths do not exist. */
@TestPropertySource(properties="ouf.udp.lot-bulk.enabled=false")
class LotGroupApiOffTest extends LotGroupApiTest {
  @Test @Override void validMessagesGetTheAnswerOfTheContract() throws Exception {
    for(String path:List.of(LotBulk.MANIFESTS,LotBulk.GROUPS))
      assertThat(post(path,call("vectors/csv.json","groups")).statusCode()).as(path).isEqualTo(404);
  }
  @Override void refusalsCarryTheirCode(){}
  @Override void temporaryFailuresAskToRepeat(){}
  @Override void aHugeOrUnmeasuredBodyIsNotAwaited(){}
  @Override void aRefusalArrivesWholeAfterALargeBody(){}
  @Override void aTruncatedBodyHasNoEffect(){}
}
