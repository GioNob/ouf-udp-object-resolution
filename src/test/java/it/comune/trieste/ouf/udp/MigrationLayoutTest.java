package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import java.nio.file.*;
import org.junit.jupiter.api.Test;

class MigrationLayoutTest {
  @Test void defaultLocationsIncludeLakeVerification() throws Exception {
    var yaml=new org.springframework.boot.env.YamlPropertySourceLoader()
        .load("defaults",new org.springframework.core.io.ClassPathResource("application.yml")).getFirst();
    assertThat(yaml.getProperty("spring.flyway.locations")).isEqualTo("classpath:db/migration,classpath:db/lot");
  }

  @Test void baseEndsAt48AndAllLaterVersionsBelongToLot() throws Exception {
    for(String folder:new String[]{"migration","lot"}){
      try(var files=Files.walk(Path.of("src/main/resources/db",folder))){
        for(var path:files.filter(Files::isRegularFile).toList()){
          String name=path.getFileName().toString();
          if(!name.endsWith(".sql"))continue;
          // Installers compare the whole numbered inventory and refuse callbacks and repeatables.
          assertThat(name).matches("V[0-9]+__[A-Za-z0-9_-]+\\.sql");
          int version=Integer.parseInt(name.substring(1,name.indexOf("__")));
          assertThat(folder).as(name).isEqualTo(version<=48?"migration":"lot");
        }
      }
    }
  }
}
