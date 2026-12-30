package it.comune.trieste.ouf.udp;

import java.time.*;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.*;

/** Absolute lower bounds only. Namespaced keys never participate in a codelist probe lease. */
@Service
class ReadDeadlines {
  private final JdbcClient db;
  private volatile boolean lots;
  ReadDeadlines(JdbcClient db){this.db=db;}

  // The base schema alone has no clock table. Its waits live with the process and
  // follow into V55 when the lot schema appears. Every installation has V55.
  private final Map<String,Instant> base=new ConcurrentHashMap<>();

  private boolean lotsInstalled(){
    if(!lots)lots=db.sql("select to_regclass('ouf_udp.codelist_probe') is not null").query(Boolean.class).single();
    return lots;
  }

  Instant load(String key){
    var local=base.getOrDefault(key,Instant.MIN);
    if(!lotsInstalled())return local;
    var shared=db.sql("select due from ouf_udp.codelist_probe where probe_key=:key")
        .param("key",key).query((rs,n)->rs.getTimestamp(1).toInstant()).optional().orElse(Instant.MIN);
    return later(shared,local);
  }

  // A caller can roll back its own work after a 503.
  @Transactional(propagation=Propagation.REQUIRES_NEW,timeout=2)
  public Instant extend(String key,Instant until){
    var due=until.plusNanos(999).truncatedTo(ChronoUnit.MICROS);
    if(!lotsInstalled())return base.merge(key,due,ReadDeadlines::later);
    return db.sql("""
        insert into ouf_udp.codelist_probe as saved(probe_key,due) values(:key,:due)
        on conflict(probe_key) do update set due=greatest(saved.due,excluded.due)
        returning due
        """).param("key",key).param("due",later(due,base.getOrDefault(key,due)).atOffset(ZoneOffset.UTC))
        .query((rs,n)->rs.getTimestamp(1).toInstant()).single();
  }

  private static Instant later(Instant a,Instant b){return a.isAfter(b)?a:b;}
}
