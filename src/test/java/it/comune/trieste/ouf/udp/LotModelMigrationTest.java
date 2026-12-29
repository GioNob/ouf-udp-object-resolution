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

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void referenceIndexesFromEmptyOrPopulatedV87(boolean populated){
    String url=System.getenv("OUF_UDP_DB_URL"),name="lot_ref_"+UUID.randomUUID().toString().replace("-","");
    db.sql("create database "+name).update();
    try{
      var source=new DriverManagerDataSource(url.substring(0,url.lastIndexOf('/')+1)+name,
          System.getenv("OUF_UDP_DB_USER"),System.getenv("OUF_UDP_DB_PASSWORD"));
      var jdbc=JdbcClient.create(source);
      if(populated){
        Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).target("87").load().migrate();
        jdbc.sql("insert into ouf_udp.lot_partition(id,read_number) values('previous',17)").update();
        jdbc.sql("""
            insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
            values('b','t','s','{"contract":"ouf.mapping-bundle.v1","model":{"contract":"ouf.row-model.v2"},
              "scope":{"bundleRef":"b","tenant":"t","sourceId":"s"},"bundleHash":"fixture"}','ouf.lot-outcome.v1')
            """).update();
        jdbc.sql("""
            insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot) values('c','previous','b','{"sequenceNo":1}')
            """).update();
        jdbc.sql("""
            insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document)
            values('g','c','previous',1,'{"suspendedEdges":[{"edge":["00000000-0000-0000-0000-000000000001","p",
                "00000000-0000-0000-0000-000000000002"],"requires":[]}]}')
            """).update();
        jdbc.sql("""
            insert into ouf_udp.lot_open_link values('g',gen_random_uuid(),'old','FORWARD','sha256:'||repeat('0',64),
              sha256(convert_to('old','UTF8')))
            """).update();
      }
      var latest=Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source).load();
      long start=System.nanoTime();
      assertThat(latest.migrate().migrationsExecuted).isPositive();
      assertThat(java.time.Duration.ofNanos(System.nanoTime()-start)).isLessThan(java.time.Duration.ofMinutes(2));
      latest.validate();
      assertThat(latest.migrate().migrationsExecuted).isZero();
      if(populated)assertThat(jdbc.sql("select read_number from ouf_udp.lot_partition where id='previous'")
          .query(Long.class).single()).isEqualTo(17);
      if(populated){
        assertThat(jdbc.sql("select relation_iri from ouf_udp.lot_open_link where plan is null")
            .query(String.class).list()).containsExactly("old");
        assertThat(jdbc.sql("select edge->>1 from ouf_udp.lot_waiting_edge where visible_hash='g'")
            .query(String.class).list()).containsExactly("p");
      }
      assertThat(jdbc.sql("select count(*) from ouf_udp.lot_open_link where plan is not null")
          .query(Long.class).single()).isZero();
    }finally{
      db.sql("drop database "+name+" with (force)").update();
    }
  }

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
      var base=Flyway.configure().configuration(flyway.getConfiguration()).dataSource(source)
          .locations("classpath:db/migration").load();
      base.migrate();
      assertThat(base.info().current().getVersion().getVersion()).isEqualTo("48");
      old.migrate();
      var jdbc=JdbcClient.create(source);
      jdbc.sql("insert into ouf_udp.lot_partition(id,read_number) values('previous',17)").update();
      latest.migrate();
      latest.validate();
      jdbc.sql("select execution_intent from ouf_udp.governance_plan limit 0").query().listOfRows();
      assertThat(jdbc.sql("select to_regclass('ouf_udp.materialization_dependency_reporting') is not null")
          .query(Boolean.class).single()).isTrue();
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
