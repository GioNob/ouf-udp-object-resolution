package it.comune.trieste.ouf.udp;

import java.time.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.*;

/** Absolute lower bounds only. Namespaced keys never participate in a codelist probe lease. */
@Service
class ReadDeadlines {
  private final JdbcClient db;
  private volatile boolean installed;
  ReadDeadlines(JdbcClient db){this.db=db;}

  // The table belongs to the lot schema. Without lots the callers keep their
  // deadlines in memory: a missing table is a configuration, not an outage.
  private boolean installed(){
    if(!installed)installed=db.sql("select to_regclass('ouf_udp.codelist_probe') is not null").query(Boolean.class).single();
    return installed;
  }

  Instant load(String key){
    if(!installed())return Instant.MIN;
    return db.sql("select due from ouf_udp.codelist_probe where probe_key=:key")
        .param("key",key).query((rs,n)->rs.getTimestamp(1).toInstant()).optional().orElse(Instant.MIN);
  }

  // A caller can roll back its own work after a 503.
  @Transactional(propagation=Propagation.REQUIRES_NEW,timeout=2)
  public Instant extend(String key,Instant until){
    if(!installed())return until;
    return db.sql("""
        insert into ouf_udp.codelist_probe(probe_key,due) values(:key,:due)
        on conflict(probe_key) do update set due=greatest(codelist_probe.due,excluded.due)
        returning due
        """).param("key",key).param("due",until.plusNanos(999).truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            .atOffset(ZoneOffset.UTC)).query((rs,n)->rs.getTimestamp(1).toInstant()).single();
  }
}
