package it.comune.trieste.ouf.udp;

import java.time.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.*;

/** Absolute lower bounds only. Namespaced keys never participate in a codelist probe lease. */
@Service
class ReadDeadlines {
  private final JdbcClient db;
  private volatile boolean lots;
  ReadDeadlines(JdbcClient db){this.db=db;}

  // V55 may appear during a rolling upgrade. Continue to share its clock
  // with older lot workers and honour any outstanding base deadline too.
  private boolean lotsInstalled(){
    if(!lots)lots=db.sql("select to_regclass('ouf_udp.codelist_probe') is not null").query(Boolean.class).single();
    return lots;
  }

  Instant load(String key){
    String base="select due from ouf_udp.read_deadline where probe_key=:key";
    String both=base+" union all select due from ouf_udp.codelist_probe where probe_key=:key order by due desc limit 1";
    return db.sql(lotsInstalled()?both:base)
        .param("key",key).query((rs,n)->rs.getTimestamp(1).toInstant()).optional().orElse(Instant.MIN);
  }

  // A caller can roll back its own work after a 503.
  @Transactional(propagation=Propagation.REQUIRES_NEW,timeout=2)
  public Instant extend(String key,Instant until){
    boolean shared=lotsInstalled();
    String table=shared?"ouf_udp.codelist_probe":"ouf_udp.read_deadline";
    String floor=shared?"greatest(:due,(select due from ouf_udp.read_deadline where probe_key=:key))":":due";
    return db.sql("""
        insert into %s as saved(probe_key,due) values(:key,%s)
        on conflict(probe_key) do update set due=greatest(saved.due,excluded.due)
        returning due
        """.formatted(table,floor)).param("key",key).param("due",until.plusNanos(999).truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            .atOffset(ZoneOffset.UTC)).query((rs,n)->rs.getTimestamp(1).toInstant()).single();
  }
}
