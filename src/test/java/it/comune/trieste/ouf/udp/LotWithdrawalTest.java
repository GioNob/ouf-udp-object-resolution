package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotHeldRowsTest.*;
import static org.assertj.core.api.Assertions.*;

import java.util.*;
import java.util.stream.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** A certain withdrawal hides its object at once, and nothing else, whatever becomes of its lot (D-206). */
class LotWithdrawalTest extends LotPostgresContext {
  private static final ServingAuthorizationContext READER=LotVisible.READER;
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  private LotHeldRowsTest rows;
  private LotServing serving;

  @BeforeEach void setup() throws Exception {
    rows=new LotHeldRowsTest();
    beans.autowireBean(rows);
    rows.setup();
    serving=LotHeadPostgresTest.serving(db);
  }

  /** Received whole, not published yet. */
  private String received(int sequence,boolean grouped,Row... now) throws Exception {
    var lot=rows.lot(sequence,Held.NONE,now);
    rows.lots.receive(lot.outcome(),lot.deliveries(),grouped);
    return LotIntake.Scope.of(lot.outcome().get("lot")).id();
  }
  private void published(String id) throws Exception {
    rows.lots.promoted(id);
  }
  private Map<String,Seen> without(Map<String,Seen> all,String... names){
    var rest=new TreeMap<>(all);
    rest.keySet().removeAll(List.of(names));
    return rest;
  }
  private Set<UUID> found(String type,int size){
    var found=new LinkedHashSet<UUID>();
    for(UUID after=null;;){
      var page=serving.search(type,after,size,null,READER);
      page.forEach(row->assertThat(found.add((UUID)row.get("urban_object_id"))).isTrue());
      if(page.size()<size)return found;
      after=(UUID)page.getLast().get("urban_object_id");
    }
  }
  private Set<UUID> ids(Map<String,Seen> objects){return objects.values().stream().map(Seen::id).collect(Collectors.toSet());}
  private String type(){return str(LotRuntimeTest.BUNDLE.get("roots"),"record");}

  @ParameterizedTest @CsvSource({"false,PUBLISHED","true,PUBLISHED","false,STOPPED","true,STOPPED"})
  void aWithdrawalHidesItsObjectAloneAndAtOnce(boolean grouped,String then) throws Exception {
    rows.first(grouped);
    var before=rows.visible();
    var id=received(2,grouped,row("A-1",2),row("A-2",2),gone("A-3",2));

    var left=without(before,"A-3");
    assertThat(rows.visible()).isEqualTo(left);
    // The office described by its row goes with it.
    assertThat(rows.objects()).isEqualTo(4);
    for(int size=1;size<4;size++)assertThat(found(type(),size)).isEqualTo(ids(left));
    assertThat(serving.current(before.get("A-3").id(),READER)).isEmpty();
    for(var one:left.values()){
      var row=serving.current(one.id(),READER).orElseThrow();
      assertThat(serving.project(row,"urban.object.read",READER)).containsEntry("status","ACTIVE");
      assertThat(serving.history(row,Long.MAX_VALUE,null,5,READER).items()).hasSize(1);
      assertThat(serving.relationships(row,false,null,5,READER).items()).hasSize(1);
    }
    // Neither the withdrawn row nor what it describes can be read as it was delivered. The others can.
    assertThat(readable("A-3")).containsExactly("TOMBSTONE");
    assertThat(readable("A-1")).containsExactly("UPSERT","UPSERT","UPSERT","UPSERT");

    if(then.equals("PUBLISHED")){
      published(id);
      rows.assertNew(before,rows.visible(),"A-1","A-2");
    }else{
      LotIntake.hold(db,id,"RETIRED_OR_REVOKED");
      assertThat(rows.visible()).isEqualTo(left);
      // Another lot takes its place, and does not bring the object back.
      published(received(2,!grouped,row("A-1",3),row("A-2",3)));
      rows.assertNew(before,rows.visible(),"A-1","A-2");
    }
    assertThat(rows.names()).containsExactly("A-1","A-2");
    assertThat(rows.objects()).isEqualTo(4);
    // Only a later event of the source does, and it is still itself.
    rows.publish(3,grouped,Held.NONE,row("A-1",5),row("A-2",5),row("A-3",5));
    rows.assertNew(before,rows.visible(),"A-1","A-2","A-3");
  }
  private List<String> readable(String object){
    return db.sql("select payload->>'operation' from ouf_udp.lot_readable_delivery where root_id=:r order by 1").param("r",object)
        .query(String.class).list();
  }

  /** What two rows describe goes only with the last of them. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void whatAnotherRowDescribesStays(boolean grouped) throws Exception {
    rows.offices(true);
    rows.publish(1,grouped,Held.NONE,row("A-1",1,"shared"),row("A-2",1,"alone"),row("A-3",1,"shared"),row("A-4",1,"alone"),row("A-5",1,"mine"));
    var before=rows.visible();
    assertThat(rows.objects()).isEqualTo(8);
    var id=received(2,grouped,gone("A-1",2),gone("A-2",2),row("A-3",2,"shared"),gone("A-4",2),row("A-5",2,"mine"));
    assertThat(rows.visible()).isEqualTo(without(before,"A-1","A-2","A-4"));
    assertThat(rows.objects()).isEqualTo(4);
    published(id);
    assertThat(rows.names()).containsExactly("A-3","A-5");
    assertThat(rows.objects()).isEqualTo(4);
  }

  /** A record that others name goes with its own row, and nobody finds a broken link in its place. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void whoNamesAWithdrawnRecordDoesNotKeepIt(boolean grouped) throws Exception {
    rows.records();
    rows.publish(1,grouped,Held.NONE,row("A-1",1,"A-3 at 1|A-3 at 1"),row("A-2",1,"A-3 at 1|A-3 at 1"),row("A-3",1,"A-1 at 1|A-1 at 1"));
    var before=rows.visible();
    var origin=serving.current(before.get("A-1").id(),READER).orElseThrow();
    assertThat(serving.relationships(origin,true,null,5,READER).items()).hasSize(1);
    assertThat(serving.relationships(origin,false,null,5,READER).items()).hasSize(1);
    received(2,grouped,row("A-1",1,"A-3 at 1|A-3 at 1"),row("A-2",1,"A-3 at 1|A-3 at 1"),gone("A-3",2));
    assertThat(rows.names()).containsExactly("A-1","A-2");
    for(boolean inbound:List.of(true,false)){
      var page=serving.relationships(serving.current(before.get("A-1").id(),READER).orElseThrow(),inbound,null,5,READER);
      assertThat(page.items()).isEmpty();
      assertThat(page.partial()).isFalse();
    }
  }

  /** Older than what is shown, or already overtaken: it is not the last word of the source. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void anOldWithdrawalHidesNothing(boolean grouped) throws Exception {
    rows.publish(1,grouped,Held.NONE,row("A-1",3),row("A-2",3));
    var before=rows.visible();
    received(2,grouped,row("A-1",4),gone("A-2",2));
    assertThat(rows.visible()).isEqualTo(before);
    assertThat(rows.objects()).isEqualTo(4);
  }

  /** An object kept because its row was held is described by an earlier lot. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void aKeptObjectIsHiddenToo(boolean grouped) throws Exception {
    rows.first(grouped);
    rows.publish(2,grouped,Held.of("A-2","A-3"),row("A-1",2));
    var before=rows.visible();
    assertThat(before).hasSize(3);
    var id=received(3,!grouped,row("A-1",3),row("A-2",3),gone("A-3",3));
    assertThat(rows.visible()).isEqualTo(without(before,"A-3"));
    assertThat(rows.objects()).isEqualTo(4);
    published(id);
    assertThat(rows.names()).containsExactly("A-1","A-2");
  }

  /** Nobody is asked about a value of a hidden object, nor shown what was decided about it. The other questions stay. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void theQuestionsOfAHiddenObjectClose(boolean grouped) throws Exception {
    rows.first(grouped);
    var before=rows.visible();
    tx.executeWithoutResult(status->{
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          insert into ouf_udp.codelist_property_state(tenant_id,source_id,unit_ref,bundle_ref,partition_id,visible_hash,urban_id,
            source_revision,handoff_id,field,iri,family,path,context,proof,observation_key)
          select v.tenant_id,v.source_id,'u',v.bundle_ref,g.partition_id,v.visible_hash,v.urban_object_id,'1',v.body->>'handoffId',f,'urn:'||f,
            'f','[]','{}','{}',v.urban_object_id||f
          from ouf_udp.lot_visible_object v join ouf_udp.lot_generation g using(visible_hash) cross join (values('open'),('answered')) x(f)
          """).update();
      db.sql("""
          insert into ouf_udp.codelist_pending_occurrence(pending_id,observation_key,property_id,reason,checked_hash,question_version,status,decision_id)
          select gen_random_uuid(),observation_key,id,'PARTIAL','h',2,case field when 'open' then 'OPEN' else 'RESOLVED' end,
            case field when 'answered' then gen_random_uuid() end from ouf_udp.codelist_property_state
          """).update();
    });
    assertThat(asked()).hasSize(12);
    received(2,grouped,row("A-1",2),row("A-2",2),gone("A-3",2));
    assertThat(asked()).hasSize(8).noneMatch(x->x.contains(before.get("A-3").id().toString()));
    assertThat(db.sql("select count(*) from ouf_udp.codelist_pending_occurrence where status='OPEN'").query(Integer.class).single()).isEqualTo(4);
  }
  private List<String> asked(){
    return db.sql("select status||' '||urban_id from ouf_udp.codelist_question").query(String.class).list();
  }

  // --- The size of a real source ---

  /** Hiding costs what the withdrawn rows cost, and reading what the page costs, whatever the size of the list. */
  @ParameterizedTest @CsvSource({"false,2000,200","true,2000,200"})
  void hidingAndReadingDoNotGrowWithTheList(boolean grouped,int size,int gone) throws Exception {
    int all=Integer.getInteger("lot.withdrawal.rows",size),hidden=Integer.getInteger("lot.withdrawal.gone",gone);
    rows.offices(true);
    // The office of the first row is that of all its copies. The second one has its own.
    rows.publish(1,grouped,Held.NONE,row("A-1",1,"shared"),row("A-2",1,"mine"));
    var shared=UUID.fromString(rows.visible().get("A-1").office().getFirst().split(" ")[1]);
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      copies(all);
      var before=reading("before",shared);
      int page=Math.min(1_000,hidden);
      // The identifiers that come first in the list: the worst place for whoever reads a page.
      var ids=db.sql("""
          select d.root_id from ouf_udp.lot_object o join (select handoff_id,urban_object_id from ouf_udp.lot_final
            union all select handoff_id,urban_object_id from ouf_udp.lot_build_result) f using(urban_object_id) join ouf_udp.lot_delivery d using(handoff_id)
          where o.body->>'typeCode'='MOD' order by o.urban_object_id limit :n
          """).param("n",hidden).query(String.class).list();
      db.sql("""
          insert into ouf_udp.lot_tombstone(partition_id,type_code,object_id,seq,candidate_id,handoff_id,origin)
          select p.id,'MOD',x,2,'c','h','SOURCE' from ouf_udp.lot_partition p cross join unnest(cast(:ids as text[])) x
          """).param("ids",ids.toArray(String[]::new)).update();
      long start=System.nanoTime(),read=count();
      for(int from=0;from<hidden;from+=page)hide(ids.subList(from,Math.min(hidden,from+page)));
      long work=count()-read;
      System.out.println("LOT_WITHDRAWAL grouped="+grouped+" rows="+all+" hidden="+hidden+" by="+page+" ms="+(System.nanoTime()-start)/1_000_000+" read="+work);
      assertThat(db.sql("select count(*) from ouf_udp.lot_hidden where urban_object_id=:id").param("id",shared).query(Integer.class).single()).isZero();
      assertThat(db.sql("select count(*) from ouf_udp.lot_hidden").query(Integer.class).single()).isGreaterThanOrEqualTo(hidden);
      assertThat(work).isLessThan(60L*hidden);
      start=System.nanoTime();
      hide(ids.subList(0,1));
      System.out.println("LOT_WITHDRAWAL one ms="+(System.nanoTime()-start)/1_000_000);
      // At once, with the plans chosen when nothing was hidden: a page of objects at most, each against the hidden ones,
      // plus the final checks of the page, its anchor and its endpoints.
      reading("at once",shared).forEach((name,reads)->assertThat(reads).as(name).isLessThan(before.get(name)+80L*hidden+200));
      // Then the database counts the new rows by itself.
      db.sql("analyze ouf_udp.lot_hidden").update();
      reading("after",shared).forEach((name,reads)->assertThat(reads).as(name).isLessThan(before.get(name)+4L*hidden+200));
    });
  }
  private void hide(List<String> ids){
    db.sql("select ouf_udp.hide_withdrawn(id,cast(:ids as text[])) from ouf_udp.lot_partition").param("ids",ids.toArray(String[]::new)).query(rs->{});
  }
  private long count(){
    return db.sql("""
        select sum(coalesce(seq_tup_read,0)+coalesce(idx_tup_fetch,0))::bigint from pg_stat_xact_user_tables where schemaname='ouf_udp'
        """).query(Long.class).single();
  }
  private Map<String,Long> reading(String when,UUID shared){
    var last=serving.search(type(),UUID.fromString("80000000-0000-0000-0000-000000000000"),50,null,READER);
    var origin=last.getFirst();
    var id=(UUID)origin.get("urban_object_id");
    var works=new LinkedHashMap<String,Runnable>();
    works.put("first page",()->assertThat(serving.search(type(),null,50,null,READER)).hasSize(50));
    works.put("middle page",()->assertThat(serving.search(type(),id,50,null,READER)).hasSize(50));
    works.put("one object",()->assertThat(serving.current(id,READER)).isPresent());
    works.put("its links",()->serving.relationships(origin,false,null,50,READER));
    var office=serving.current(shared,READER).orElseThrow();
    works.put("links of an office that all name",()->assertThat(serving.relationships(office,true,null,50,READER).items()).hasSize(50));
    var reads=new LinkedHashMap<String,Long>();
    works.forEach((name,work)->{
      work.run();
      long read=count(),start=System.nanoTime();
      for(int n=0;n<20;n++)work.run();
      long ms=(System.nanoTime()-start)/20_000;
      reads.put(name,(count()-read)/20);
      System.out.println("LOT_WITHDRAWAL "+when+" "+name+" us="+ms+" read="+reads.get(name));
    });
    return reads;
  }
  /** Many times the second row, each with its own identity, all naming the office of the first one. */
  private void copies(int all){
    db.sql("set local session_replication_role=replica").update();
    String copy="md5(%s||'-'||i)::uuid",handoff="'api:'||encode(sha256(convert_to(%s||i,'UTF8')),'hex')";
    var first=rows.visible();
    UUID own=first.get("A-2").id(),shared=UUID.fromString(first.get("A-1").office().getFirst().split(" ")[1]);
    db.sql("""
        insert into ouf_udp.lot_delivery select r.* from ouf_udp.lot_delivery d cross join lateral generate_series(1,:n) i
        cross join lateral jsonb_populate_record(null::ouf_udp.lot_delivery,to_jsonb(d)||jsonb_build_object('root_id','key-'||i,
          'handoff_id',%s,'idempotency_key',%s,'receipt',gen_random_uuid(),'key_digest',gen_random_uuid()::text,
          'occurrence_key',gen_random_uuid()::text,'row_ref',gen_random_uuid()::text)) r where d.root_id='A-2'
        """.formatted(handoff.formatted("d.handoff_id"),handoff.formatted("d.handoff_id"))).param("n",all).update();
    String urban="case when f.urban_object_id=:own then "+copy.formatted("f.urban_object_id")+" else :shared end";
    for(String table:List.of("lot_final","lot_build_result"))db.sql("""
        insert into ouf_udp.%1$s select r.* from ouf_udp.%1$s f join ouf_udp.lot_delivery d on d.handoff_id=f.handoff_id and d.root_id='A-2'
        cross join lateral generate_series(1,:n) i cross join lateral jsonb_populate_record(null::ouf_udp.%1$s,to_jsonb(f)||jsonb_build_object(
          'handoff_id',%2$s,%4$s,'source_object_id','key-'||i,'urban_object_id',%3$s)) r
        """.formatted(table,handoff.formatted("f.handoff_id"),urban,table.equals("lot_final")?"'position',-f.position*10000000-i":"'ordinal',1000+f.ordinal*10000000+i"))
        .param("n",all).param("own",own).param("shared",shared).update();
    db.sql("""
        insert into ouf_udp.lot_object(visible_hash,urban_object_id,canonical_type,body)
        select visible_hash,%s,canonical_type,body from ouf_udp.lot_object cross join generate_series(1,:n) i where urban_object_id=:own
        """.formatted(copy.formatted("urban_object_id"))).param("n",all).param("own",own).update();
    db.sql("""
        insert into ouf_udp.lot_edge(visible_hash,source_object_id,relation_iri,target_object_id)
        select visible_hash,%s,relation_iri,:shared from ouf_udp.lot_edge cross join generate_series(1,:n) i where source_object_id=:own
        """.formatted(copy.formatted("source_object_id"))).param("n",all).param("own",own).param("shared",shared).update();
    db.sql("analyze").update();
  }
}
