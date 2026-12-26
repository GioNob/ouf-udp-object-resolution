package it.comune.trieste.ouf.udp;

import java.util.Set;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** The general lake scan also sees reserved, published and pending-deletion EXPORT objects. */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
record OpenDataExports(JdbcClient db) {
  void excludeRegistered(Set<String> candidates){
    db.sql("select locator from ouf_udp.open_data_file where locator=any(:keys)")
        .param("keys",candidates.toArray(String[]::new)).query(String.class).list().forEach(candidates::remove);
  }
}
