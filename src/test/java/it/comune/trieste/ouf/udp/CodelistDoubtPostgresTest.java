package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.CodelistDoubtFixture.*;
import static org.junit.jupiter.api.Assertions.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
class CodelistDoubtPostgresTest extends LotPostgresContext {
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;

  private static Row row(String code,String title,String when,String... offered){
    return new Row(UUID.randomUUID(),code,title,when,offered.length==0?AB:List.of(offered));
  }
  private CodelistDoubtFixture source()throws Exception{
    return new CodelistDoubtFixture(db,tx,new CodelistPendingRepository(db,KEY),UUID.randomUUID().toString(),"OPEN");
  }

  @Test void aDateNeverAsksAnotherQuestionButContextAndOfferedEntriesDo()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01"),row("007","x","2024-01-02"),row("007","x","2024-01-03")));
    assertEquals(1,db.sql("select count(*) from ouf_udp.lot_authorized where bundle_ref=:r")
        .param("r",source.ref).query(Integer.class).single());
    assertEquals(3,db.sql("select count(*) from ouf_udp.codelist_current where source_id=:s")
        .param("s",source.source).query(Integer.class).single());
    assertEquals(1,source.groups());
    source.load(List.of(row("007","x","2024-01-01"),row("007","y","2024-01-01"),
        row("007","x","2024-01-02","urn:fixture:a","urn:fixture:c")));
    assertEquals(3,source.groups());
  }

  @Test void savedRowsJoinTheCurrentQuestionInBlocksWithoutLosingAny()throws Exception{
    var source=source();
    source.load(List.of(row("007","x","2024-01-01"),row("007","x","2024-01-02"),row("008","x","2024-01-03"),
        row("007","x","2024-01-04","urn:fixture:a","urn:fixture:c")));
    // As written by the earlier version: one group per value and date, blind to the entries offered.
    db.sql("""
        insert into ouf_udp.codelist_pending(code_key) select 'legacy:'||o.id from ouf_udp.codelist_pending_occurrence o
        join ouf_udp.codelist_property_state s on s.id=o.property_id where s.source_id=:s
        """).param("s",source.source).update();
    db.sql("""
        update ouf_udp.codelist_pending_occurrence o set question_version=1,pending_id=g.id
        from ouf_udp.codelist_pending g where g.code_key='legacy:'||o.id
        """).update();
    assertEquals(4,source.groups());
    assertTrue(new CodelistRegroup(db,tx,source.pending).step(1));
    assertEquals(4,source.groups());
    while(new CodelistRegroup(db,tx,source.pending).step(2));
    assertEquals(3,source.groups());
    // The same group a new lot would choose, and every row is still there.
    assertEquals(4,db.sql("""
        select count(*) from ouf_udp.codelist_current c join ouf_udp.codelist_pending p on p.id=c.pending_id
        where c.source_id=:s and c.code_key=p.code_key
        """).param("s",source.source).query(Integer.class).single());
  }
}
