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
}
