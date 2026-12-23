package it.comune.trieste.ouf.udp;

import static org.junit.jupiter.api.Assertions.*;
import org.junit.jupiter.api.Test;

class FailureTraceTest {
  @Test void theTraceNamesTheReasonAndNeverAValue(){
    var trace=FailureTrace.of(new IllegalStateException("Mario Rossi",new IllegalArgumentException("CODELIST_RULE")));
    assertTrue(trace.startsWith("IllegalStateException at FailureTraceTest.java:"),trace);
    assertTrue(trace.contains(" < IllegalArgumentException:CODELIST_RULE at "),trace);
    assertFalse(trace.contains("Rossi"));
    assertEquals("",FailureTrace.of(null));
  }
}
