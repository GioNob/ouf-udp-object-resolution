package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import java.nio.file.*;
import java.util.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Repeat the Flyway start with only the predecessor's resources after an upgrade. */
class LotModelMigrationTest extends LotPostgresContext {
  @Autowired Flyway flyway;
  @Autowired JdbcClient db;

  @Test void previousCsvLineCanRestartAfterTheUpgrade(@TempDir Path previous) throws Exception {
    try(var files=Files.list(Path.of("src/main/resources/db/lot"))){
      for(var file:files.toList()){
        String name=file.getFileName().toString();
        if(name.matches("V[0-9]+__.*\\.sql") && Integer.parseInt(name.substring(1,name.indexOf("__")))<=83)
          Files.copy(file,previous.resolve(name));
      }
    }
    String url=System.getenv("OUF_UDP_DB_URL"),name="lot_v86_"+UUID.randomUUID().toString().replace("-","");
    db.sql("create database "+name).update();
    try{
      var source=new DriverManagerDataSource(url.substring(0,url.lastIndexOf('/')+1)+name,
          System.getenv("OUF_UDP_DB_USER"),System.getenv("OUF_UDP_DB_PASSWORD"));
      var old=Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source)
          .locations("classpath:db/migration","filesystem:"+previous.toAbsolutePath()).load();
      var latest=Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).load();
      old.migrate();
      var jdbc=JdbcClient.create(source);
      jdbc.sql("insert into ouf_udp.lot_partition(id,read_number) values('previous',17)").update();
      latest.migrate();
      latest.validate();
      old.validate();
      assertThat(old.migrate().migrationsExecuted).isZero();
      assertThat(jdbc.sql("""
          select version from ouf_udp.flyway_schema_history where success and version::integer between 80 and 86
          order by installed_rank
          """).query(String.class).list()).containsExactly("80","81","82","83","84","85","86");
      assertThat(jdbc.sql("select read_number from ouf_udp.lot_partition where id='previous'").query(Long.class).single())
          .isEqualTo(17);
      jdbc.sql("select * from ouf_udp.lot_visible_object limit 1").query().listOfRows();
      jdbc.sql("select * from ouf_udp.codelist_visible_object limit 1").query().listOfRows();
    }finally{
      db.sql("drop database "+name+" with (force)").update();
    }
  }
}
