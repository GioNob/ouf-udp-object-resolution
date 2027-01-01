package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import java.time.*;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

class ReadDeadlinesPostgresTest extends LotPostgresContext {
  @Autowired ReadDeadlines deadlines;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;

  @Test void ownerFloorOutlivesRollbackAndCannotBeShortened(){
    var key="udp:test:"+UUID.randomUUID();
    var due=Instant.parse("2027-01-01T10:00:00.123456789Z");
    try{
      tx.executeWithoutResult(status->{
        deadlines.extend(key,due);
        status.setRollbackOnly();
      });
      var restarted=new ReadDeadlines(db);
      assertThat(restarted.load(key)).isBetween(due,due.plusNanos(999));
      assertThat(deadlines.extend(key,due.minusSeconds(3599))).isEqualTo(restarted.load(key));
      assertThat(restarted.load(key)).isAfterOrEqualTo(due);
      assertThat(restarted.load(key+":other")).isEqualTo(Instant.MIN);
    }finally{
      db.sql("delete from ouf_udp.codelist_probe where probe_key=:key").param("key",key).update();
    }
  }

  @Autowired org.flywaydb.core.Flyway flyway;

  @Test void ownerFloorsFollowTheProcessIntoLotsAndSurviveEveryRestart(){
    try(var isolated=new IsolatedPostgres(db,flyway)){
      isolated.migrate(false);
      var jdbc=JdbcClient.create(isolated.source);
      assertThat(jdbc.sql("select to_regclass('ouf_udp.codelist_probe') is null").query(Boolean.class).single()).isTrue();
      var now=Instant.parse("2027-01-01T10:00:00Z");
      var calls=new java.util.concurrent.atomic.AtomicInteger();
      var route=GatewayReadPacing.Route.BATCH;
      var process=new ReadDeadlines(jdbc);
      assertThat(process.extend("udp:test:base",now.plusSeconds(3600))).isEqualTo(now.plusSeconds(3600));
      assertThat(process.extend("udp:test:base",now)).isEqualTo(now.plusSeconds(3600));
      isolated.migrate(true);
      assertThat(process.load("udp:test:base")).isEqualTo(now.plusSeconds(3600));
      assertThat(process.extend("udp:test:base",now)).isEqualTo(now.plusSeconds(3600));
      assertThat(new ReadDeadlines(jdbc).load("udp:test:base")).isEqualTo(now.plusSeconds(3600));
      for(int boot=0;boot<=4;boot++){
        var store=new ReadDeadlines(jdbc);
        var time=now.plusSeconds(boot*900L);
        if(boot==3){
          String key="udp:gateway:"+HistoricalContractCatalog.hash("catalog")+":"+route;
          assertThat(store.extend(key,time.plusSeconds(5))).isEqualTo(now.plusSeconds(3600));
        }
        // A restart forgets the local refresh timer and cached keys, never
        // the issuer's floor. With no floor it can cause one early refresh.
        var keys=new IamKeys("https://issuer.invalid","udp",Clock.fixed(time,ZoneOffset.UTC),url->{
          calls.incrementAndGet();
          throw IamKeys.failure(429,java.util.List.of("3600"),time);
        },Duration.ofMinutes(15));
        keys.persist(store);
        keys.check.poll();
        assertThat(calls.get()).isEqualTo(boot==4?2:1);
        var gateway=new GatewayReadPacing();
        gateway.configure(60_000,0);
        gateway.persist(store,"catalog");
        try(var clock=GatewayReadPacing.recovery(()->time,()->{})){
          if(boot==0){
            gateway.before(route,0);
            gateway.deferral(route,null,"3600",time);
          }else if(boot<4){
            assertThatThrownBy(()->gateway.before(route,0)).isInstanceOfSatisfying(PublicationAccessFailure.class,
                failure->assertThat(failure.retryNotBefore()).isEqualTo(now.plusSeconds(3600)));
          }else gateway.before(route,0);
          // Local spacing can advance one read after a restart. No Retry-After
          // was received on this independent route and no work is kept here.
          gateway.before(GatewayReadPacing.Route.PUBLICATION,7_200_000);
        }
      }
    }
  }
}
