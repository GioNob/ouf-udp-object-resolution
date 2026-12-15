package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

class LotStorageIsolationTest {
  @Test void verifiedRawSurvivesAChangeOfLotContextInEitherOrder(){
    try(var first=new AnnotationConfigApplicationContext(LotRuntimeTest.Config.class);
        var second=new AnnotationConfigApplicationContext(LotRuntimeTest.Config.class)){
      var a=first.getBean(LakeObjectStoragePort.class);
      var b=second.getBean(LakeObjectStoragePort.class);
      verifyReuse(a,b);
      verifyReuse(b,a);
    }
  }

  private static void verifyReuse(LakeObjectStoragePort writer,LakeObjectStoragePort reader){
    String key="lake/tenant/raw/"+UUID.randomUUID();
    byte[] bytes="{}".getBytes(StandardCharsets.UTF_8);
    writer.put(key,bytes,"application/json",HistoricalContractCatalog.hash("{}"));
    try{
      // The catalog already has a VERIFIED locator, so the second context skips put.
      assertThat(reader.read(key)).isEqualTo(bytes);
    }finally{
      writer.delete(key);
    }
  }
}
