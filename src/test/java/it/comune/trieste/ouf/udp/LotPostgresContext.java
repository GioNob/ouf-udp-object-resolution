package it.comune.trieste.ouf.udp;

import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

// Spring includes the declaring method in the context cache key.
@SpringBootTest(classes={UdpApplication.class,LotRuntimeTest.Config.class})
abstract class LotPostgresContext {
  @DynamicPropertySource static void properties(DynamicPropertyRegistry registry){
    LotRuntimeTest.properties(registry);
  }
}
