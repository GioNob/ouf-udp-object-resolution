package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.mockStatic;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionTemplate;

/** Live keyset search. Changes behind the cursor are not part of the remainder. */
class AuthorizedSearchPostgresTest extends LotPostgresContext {
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  private static final String SEARCH="urban.object.search";
  private final long prefix=UUID.randomUUID().getMostSignificantBits();
  private UUID id(int position){return new UUID(prefix,position);}
  private String type;
  private final Set<UUID> permitted=new HashSet<>();
  private int queries;
  private long rows;
  private Runnable atCommit;

  private void insert(int first,int last){
    assertThat(db.sql("""
        insert into ouf_udp.urban_object_record(urban_object_id,tenant_id,canonical_type)
        select cast(:prefix||lpad(to_hex(i),16,'0') as uuid),'tenant-a',:type
        from generate_series(:first,:last) i
        """).param("prefix","%016x".formatted(prefix)).param("type",type)
        .param("first",first).param("last",last).update()).isEqualTo(last-first+1);
  }

  private void grants(LocalAuthorization engine,int version){
    var previous=engine.currentSnapshot().bundle();
    var grant=previous.grants().getFirst();
    var rules=permitted.stream().map(id->new Grant("read-"+id,SEARCH,grant.tenantId(),grant.subjectId(),null,null,
        grant.validFrom(),grant.validUntil(),new GrantConstraints("ALLOW",null,"object",id.toString(),
        Map.of("module","UDP"),Set.of("OPEN"),Set.of(),null,Set.of(),null))).toList();
    try{TestAuthorization.install(engine,new PolicyBundle(previous.bundleId(),version,Instant.now(),previous.capabilities(),rules));}
    catch(Exception failure){throw new AssertionError(failure);}
  }

  private long tupleReads(){
    return db.sql("""
        select seq_tup_read+coalesce(idx_tup_fetch,0) from pg_stat_xact_user_tables
        where schemaname='ouf_udp' and relname='urban_object_record'
        """).query(Long.class).single();
  }

  private void observe(String sql){
    if(queries++!=0)return;
    // Include all blocks and lookahead, and rows filtered by PostgreSQL before LIMIT.
    db.sql("set local plan_cache_mode=force_generic_plan").update();
    // The xact view also keeps earlier transactions of this session until PostgreSQL flushes them.
    long before=tupleReads();
    RuntimeIntakeAuthorization.beforeCommit(()->{
      rows=tupleReads()-before;
      assertThat(rows).as("tuple reads across %s queries",queries).isBetween(1L,20_032L);
      assertThat(queries).isLessThanOrEqualTo(32);
      atCommit.run();
    });
  }

  private GovernedServingService.SearchPage page(String cursor,boolean revoke,Runnable change){
    var request=new MockHttpServletRequest();
    TestAuthorization.bind(request,"reader","HUMAN",Set.of(SEARCH));
    var engine=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    grants(engine,2);
    queries=0;
    rows=0;
    atCommit=()->{
      change.run();
      if(revoke){
        assertThat(permitted.remove(id(6))).isTrue();
        grants(engine,3);
      }
    };
    var search=new GovernedServingService(BulkLot.tapped(db,this::observe),LotContract.JSON,null);
    ReflectionTestUtils.setField(search,"snapshots",new ServingSnapshot(tx));
    var page=search.search(type,2,cursor,ServingApi.context(request));
    assertThat(rows).isPositive();
    if(page.nextCursor()!=null){
      assertThat(page.outcome()).isEqualTo(SearchOutcome.PARTIAL);
      assertThat(page.nextCursor()).isNotBlank().isNotEqualTo(cursor);
      if(page.items().size()<2)assertThat(page.partial()).isTrue();
    }else{
      assertThat(page.outcome()).isEqualTo(SearchOutcome.COMPLETE);
      assertThat(page.partial()).isFalse();
    }
    return page;
  }

  @Test void sparseSearchResumesAfterDeadlineAndRevocationWithBoundedSql() throws Exception {
    for(int total:List.of(45_000,85_000)){
      type="ouf:Sparse-"+UUID.randomUUID();
      permitted.clear();
      for(int p:List.of(0,4,5,6,7,9,total-1,total,total+1))permitted.add(id(p));
      try{
        insert(1,total);
        db.sql("analyze ouf_udp.urban_object_record").update();
        String cursor;
        try(var deadline=ServingPagesTest.oneBlockPerRequest()){
          var empty=page(null,false,()->{});
          assertThat(empty.items()).isEmpty();
          assertThat(empty.partial()).isTrue();
          assertThat(empty.nextCursor()).doesNotContain(id(3).toString());
          cursor=empty.nextCursor();
        }
        try(var clock=mockStatic(AuthorizedPage.Window.class);
            var writer=Executors.newSingleThreadExecutor()){
          // Exercise the absolute work limit independently of machine speed.
          clock.when(AuthorizedPage.Window::start).thenAnswer(call->new AuthorizedPage.Window(()->0L));
          var first=page(cursor,false,()->{
            // A second connection commits while the first snapshot is still open.
            var changed=writer.submit(()->tx.executeWithoutResult(status->{
              assertThat(db.sql("delete from ouf_udp.urban_object_record where urban_object_id in (:ids)")
                  .param("ids",List.of(id(5),id(9))).update()).isEqualTo(2);
              insert(0,0);
              insert(total+1,total+1);
            }));
            try{changed.get(5,TimeUnit.SECONDS);}catch(Exception failed){throw new AssertionError(failed);}
          });
          var seen=new ArrayList<UUID>();
          first.items().forEach(item->seen.add((UUID)item.get("urbanObjectId")));
          assertThat(seen).containsExactly(id(4),id(5));
          assertThat(first.nextCursor()).isNotNull();
          // The snapshot includes 6. Revoke before release, discard this answer
          // and repeat from the last cursor the reader actually received.
          assertThatThrownBy(()->page(first.nextCursor(),true,()->{})).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
          cursor=first.nextCursor();
          int empty=0,pages=0;
          while(cursor!=null){
            assertThat(++pages).isLessThan(12);
            var next=page(cursor,false,()->{});
            if(next.items().isEmpty())empty++;
            next.items().forEach(item->seen.add((UUID)item.get("urbanObjectId")));
            cursor=next.nextCursor();
          }
          assertThat(empty).isPositive();
          assertThat(seen).containsExactly(id(4),id(5),id(7),id(total-1),id(total),id(total+1));
        }
      }finally{
        db.sql("delete from ouf_udp.urban_object_record where tenant_id='tenant-a' and canonical_type=:t")
            .param("t",type).update();
      }
    }
  }
}
