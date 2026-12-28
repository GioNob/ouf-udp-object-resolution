package it.comune.trieste.ouf.udp;

import org.springframework.jdbc.core.simple.JdbcClient;

/** The place of a lot in the sequence of its partition. The states are in V76, and the index lot_sequence enforces them. */
final class LotPlace {
  /** The place of a stopped lot, "c", now belongs to another one: it can never come back. */
  static final String TAKEN="""
      (exists(select from ouf_udp.lot_candidate other where other.partition_id=c.partition_id and other.state<>'HELD'
        and (other.lot->>'sequenceNo')::bigint=(c.lot->>'sequenceNo')::bigint))
      """;
  private LotPlace(){}

  static boolean taken(JdbcClient db,String id){
    return db.sql("select "+TAKEN+" from ouf_udp.lot_candidate c where c.id=:id").param("id",id).query(Boolean.class).single();
  }

  /** No lot waits or is ready in the partition, and at least one has been stopped. */
  static boolean released(JdbcClient db,String partition){
    return db.sql("""
        select exists(select from ouf_udp.lot_candidate where partition_id=:p and state='HELD')
          and not exists(select from ouf_udp.lot_candidate where partition_id=:p and state in ('WAITING','READY'))
        """).param("p",partition).query(Boolean.class).single();
  }
}
