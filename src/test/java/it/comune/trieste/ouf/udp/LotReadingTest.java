package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.function.Consumer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

/** Reading one lot costs what that lot costs, and shows what it showed when every reading went through all of them. */
class LotReadingTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lake;
  private LotRuntimeTest runtime;
  private CsvLotFixture csv;

  private void published(int rows) throws Exception {
    runtime=new LotRuntimeTest();
    beans.autowireBean(runtime);
    runtime.setup();
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    csv=CsvLotFixture.manyRows(runtime,"bulk",rows);
    csv.checkAndGrant();
    csv.enqueue();
    runtime.gate.installNext();
    csv.prepare(1,null);
    var lot=BulkLot.csv(csv);
    var api=new LotGroupApi(runtime.authorization,
        new LotGroupIntake(db,tx,runtime.intake,runtime.contract,runtime.nativeIntake,lake,BulkLot.originals(runtime),runtime.validator),16);
    assertThat(runtime.intake.outcome(lot.outcome,List.of(LotContract.str(lot.outcome,"outcomeHash"))).ref()).isNotNull();
    var groups=lot.groups(200);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups)assertThat(lot.send(api,group).status()).isEqualTo(200);
    new LotClosure(db,tx).run();
    runtime.worker.tick();
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
  }

  /** As many other lots, each in a partition of its own, with one object. Everything done here is forgotten. */
  private void beside(int others,Runnable work){
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      db.sql("set local session_replication_role=replica").update();
      for(String sql:List.of("""
          insert into ouf_udp.lot_partition(id,seq,visible_hash) select 'p'||n,1,'v'||n from generate_series(1,:n) n
          ""","""
          insert into ouf_udp.lot_candidate select (jsonb_populate_record(c.x,jsonb_build_object('id','c'||n,'partition_id','p'||n,
            'bundle_ref','other'||n,'receipt',gen_random_uuid()))).*
          from (select x from ouf_udp.lot_candidate x limit 1) c,generate_series(1,:n) n
          ""","""
          insert into ouf_udp.lot_generation select 'v'||n,'c'||n,'p'||n,1,now(),
            jsonb_build_object('objects',jsonb_build_object(md5('o'||n)::uuid::text,1)) from generate_series(1,:n) n
          ""","""
          insert into ouf_udp.lot_original select 'c'||n,1,md5('raw'||n)::uuid,'sha256:'||repeat('0',64),1 from generate_series(1,:n) n
          ""","""
          insert into ouf_udp.lake_object select (jsonb_populate_record(l.x,jsonb_build_object('lake_object_id',md5('raw'||n)::uuid,
            'content_hash','other'||n))).* from (select x from ouf_udp.lake_object x limit 1) l,generate_series(1,:n) n
          ""","""
          insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body)
          select 'v'||n,md5('o'||n)::uuid,gen_random_uuid(),'urn:x','{"properties":{}}' from generate_series(1,:n) n
          """))db.sql(sql).param("n",others).update();
      publications(others);
      work.run();
    });
  }

  /** A file has a publication of its own, installed with its own proofs. */
  private void publications(int others){
    var names=Map.of("bundle_ref","'other'||n","attestation_ref","md5('other'||n||(t.x).attestation_ref)::uuid","event_id","md5('other'||n||(t.x).event_id)::uuid",
        "receipt_ref","gen_random_uuid()","scope","replace((t.x).scope,(t.x).bundle_ref,'other'||n)","bundle","jsonb_set((t.x).bundle,'{scope,bundleRef}',to_jsonb('other'||n))");
    for(String table:List.of("lot_profile","lot_attestation","lot_installation","lot_control","lot_authority_event","lot_asset","lot_v62")){
      var columns=db.sql("select column_name from information_schema.columns where table_schema='ouf_udp' and table_name=:t").param("t",table).query(String.class).list();
      String own=columns.contains("bundle_ref")?"x.bundle_ref=:ref":columns.contains("attestation_ref")?
          "x.attestation_ref=(select attestation_ref from ouf_udp.lot_installation where bundle_ref=:ref)":
          "x.event_id in (select event_id from ouf_udp.lot_control where bundle_ref=:ref)";
      String changed=columns.stream().filter(names::containsKey).map(c->"'"+c+"',"+names.get(c)).collect(java.util.stream.Collectors.joining(","));
      db.sql("insert into ouf_udp."+table+" select (jsonb_populate_record(t.x,jsonb_build_object("+changed+"))).* from (select x from ouf_udp."+table
          +" x where "+own+") t,generate_series(1,:n) n").param("n",others).param("ref",csv.ref).update();
    }
    assertThat(db.sql("select count(*) from ouf_udp.lot_authorized where bundle_ref like 'other%'").query(Integer.class).single()).isEqualTo(others);
  }

  // --- Cost ---

  // Of this connection only, including what it has not reported yet.
  private long touched(){
    return db.sql("select sum(coalesce(seq_tup_read,0)+coalesce(idx_tup_fetch,0)) from pg_stat_xact_all_tables where schemaname='ouf_udp'")
        .query(Long.class).single();
  }
  private Map<String,Long> costs(){
    db.sql("analyze").update();
    // A small table would be read whole whatever is asked.
    db.sql("set local enable_seqscan=off").update();
    var lots=LotHeadPostgresTest.serving(db);
    lots.linksChoice=true;
    var costs=new LinkedHashMap<String,Long>();
    var id=db.sql("select urban_object_id from ouf_udp.lot_object where canonical_type<>'urn:x' limit 1").query(UUID.class).single();
    var row=lots.current(id,LotVisible.READER).orElseThrow();
    ObjectNode request=((ObjectNode)csv.search.deepCopy()).put("contract","ouf.published-data.v1").put("pageSize",10);
    request.remove("limit");
    Consumer<Map.Entry<String,Runnable>> measure=reading->{
      long before=touched();
      reading.getValue().run();
      costs.put(reading.getKey(),touched()-before);
    };
    measure.accept(Map.entry("current",()->db.sql("select count(*) from ouf_udp.lot_current where visible_hash=:h").param("h",row.get("visible_hash")).query().singleRow()));
    measure.accept(Map.entry("receipt",()->lots.csvReceipt(csv.search,LotVisible.READER)));
    measure.accept(Map.entry("page",()->request.put("cursor",lots.published(request,LotVisible.READER).nextCursor())));
    for(int page=2;page<4;page++)request.put("cursor",lots.published(request,LotVisible.READER).nextCursor());
    measure.accept(Map.entry("fourth page",()->lots.published(request,LotVisible.READER)));
    var linked=request.deepCopy().put("contract",CsvLinks.CONTRACT);
    linked.remove("cursor");
    measure.accept(Map.entry("page with links",()->lots.publishedV2(linked,LotVisible.READER)));
    measure.accept(Map.entry("count of the links",()->lots.relatedCount(csv.search,LotVisible.READER)));
    measure.accept(Map.entry("objects of a type",()->assertThat(lots.search((String)row.get("canonical_type"),null,11,null,LotVisible.READER)).hasSize(11)));
    measure.accept(Map.entry("object",()->lots.current(id,LotVisible.READER)));
    measure.accept(Map.entry("links of an object",()->lots.relationships(row,false,null,50,LotVisible.READER)));
    return costs;
  }

  @Test void aReadingCostsTheSameWhateverTheOtherLotsAndTheRowsOfItsOwn() throws Exception {
    published(60);
    var few=new LinkedHashMap<String,Long>();
    var many=new LinkedHashMap<String,Long>();
    beside(5,()->few.putAll(costs()));
    beside(400,()->many.putAll(costs()));
    published(600);
    var large=new LinkedHashMap<String,Long>();
    beside(5,()->large.putAll(costs()));
    // An object known only by its identifier or its type is looked for in the generation in place of each partition: one row
    // for each. An index on all the objects would spare it, and make every load slower than the one before.
    var everywhere=Set.of("object","objects of a type");
    // PostgreSQL may choose another plan: some rows more, never as many as the lots or the rows.
    for(var costs:List.of(many,large))costs.forEach((reading,rows)->
        assertThat(rows).as(reading+" "+few+many+large)
            .isLessThan(2*few.get(reading)+100+(costs==many && everywhere.contains(reading)?400:0)));
  }

  /** The most expensive case: every partition has a whole page of the type, and only the first identifiers are wanted. */
  @Test void aTypeInEveryPartitionCostsOneRowForEach() throws Exception {
    published(60);
    var costs=new LinkedHashMap<Integer,Long>();
    for(int others:List.of(5,400))beside(others,()->{
      db.sql("""
          insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body)
          select 'v'||n,md5(n||'/'||k)::uuid,gen_random_uuid(),'urn:everywhere','{"properties":{}}'
          from generate_series(1,:n) n,generate_series(1,60) k
          """).param("n",others).update();
      // The same object in two partitions is one object.
      db.sql("""
          insert into ouf_udp.lot_object(visible_hash,urban_object_id,revision_id,canonical_type,body)
          select 'v2',urban_object_id,gen_random_uuid(),canonical_type,body from ouf_udp.lot_object
          where visible_hash='v1' and canonical_type='urn:everywhere' order by urban_object_id limit 3
          """).update();
      db.sql("analyze ouf_udp.lot_object").update();
      db.sql("analyze ouf_udp.lot_partition").update();
      db.sql("set local enable_seqscan=off").update();
      var expected=db.sql("select distinct urban_object_id from ouf_udp.lot_object where canonical_type='urn:everywhere' order by 1")
          .query(UUID.class).list();
      var lots=LotHeadPostgresTest.serving(db);
      var found=new ArrayList<UUID>();
      UUID after=null;
      for(int page=0;page<4;page++){
        long before=touched();
        var ids=lots.places("urn:everywhere",after,11,null).stream().map(Map.Entry::getKey).toList();
        costs.merge(others,touched()-before,Math::max);
        found.addAll(ids);
        after=ids.getLast();
      }
      assertThat(found).isEqualTo(expected.subList(0,44));
    });
    assertThat(costs.get(400)).as(costs.toString()).isLessThan(2*costs.get(5)+100+2*400);
  }

  // --- The rule of the files, only for the rows of the files ---

  private static void unreadable(LotServing lots,String error){
    when(lots.policy.health()).thenReturn(new it.comune.trieste.ouf.authorization.LocalAuthorization.AuthorizationHealth(
        true,"policy",1,java.time.Instant.now(),error));
  }

  private static void waits(org.assertj.core.api.ThrowableAssert.ThrowingCallable read){
    assertThatExceptionOfType(org.springframework.web.server.ResponseStatusException.class).isThrownBy(read)
        .satisfies(wait->{
          assertThat(wait.getStatusCode().value()).isEqualTo(503);
          assertThat(wait.getHeaders().getFirst("Retry-After")).isEqualTo("5");
        });
  }

  private static List<List<UUID>> pages(GovernedServingService service,int size,String publication){
    var pages=new ArrayList<List<UUID>>();
    for(String cursor=null;;){
      var page=service.search("urn:x",size,cursor,publication,LotVisible.READER);
      pages.add(page.items().stream().map(item->(UUID)item.get("urbanObjectId")).toList());
      cursor=page.nextCursor();
      if(cursor==null)return pages;
    }
  }

  @Test void anUnreadablePolicySuspendsOnlyTheRowsBoundToTheirOwner() throws Exception {
    published(3);
    beside(OTHERS,()->{
      db.sql("""
          update ouf_udp.lot_object set body=cast('{"labels":[{"labelId":"OPEN"}],"properties":{"urn:p":"a"},"datatypes":{"urn:p":"string"},
            "lineageId":"l","handoffId":"h"}' as jsonb) where canonical_type='urn:x'
          """).update();
      // Half of the lots are files bound to their owner, mixed with the others in the order of the identifiers.
      db.sql("update ouf_udp.lot_attestation set capabilities=capabilities-'sourceBinding' where bundle_ref like 'other%'").update();
      assertThat(db.sql("""
          update ouf_udp.lot_attestation set capabilities=capabilities||'{"sourceBinding":"OWNER"}'
          where bundle_ref like 'other%' and cast(substr(bundle_ref,6) as integer)<=:n
          """).param("n",OTHERS/2).update()).isEqualTo(OTHERS/2);
      var all=new ArrayList<UUID>();
      for(int n=1;n<=OTHERS;n++)all.add(object(n));
      var bound=List.copyOf(all.subList(0,OTHERS/2));
      var free=new ArrayList<>(all.subList(OTHERS/2,OTHERS));
      all.sort(Comparator.comparing(UUID::toString));
      free.sort(Comparator.comparing(UUID::toString));
      var lots=LotHeadPostgresTest.serving(db);
      var service=new GovernedServingService(db,LotContract.JSON,mock(AcquisitionEvidenceService.class));
      org.springframework.test.util.ReflectionTestUtils.setField(service,"lots",lots);
      var whole=List.of(all.subList(0,5),all.subList(5,10),all.subList(10,12));
      assertThat(pages(service,5,null)).isEqualTo(whole);

      // A copy still valid, one failed refresh: the mixed page waits whole, never shorter.
      unreadable(lots,"POLICY_REFRESH_FAILURE");
      waits(()->service.search("urn:x",12,null,LotVisible.READER));
      for(int n=1;n<=OTHERS;n++){
        UUID id=object(n);
        String publication="other"+n;
        if(bound.contains(id)){
          waits(()->service.search("urn:x",5,null,publication,LotVisible.READER));
          waits(()->service.current(id,LotVisible.READER));
          waits(()->service.lineage(id,null,LotVisible.READER));
          waits(()->service.history(id,5,null,null,LotVisible.READER));
          waits(()->service.relationships(id,5,null,LotVisible.READER));
        }else{
          assertThat(pages(service,5,publication)).containsExactly(List.of(id));
          assertThat(service.current(id,LotVisible.READER)).containsEntry("properties",Map.of("urn:p","a"));
          assertThat(service.lineage(id,null,LotVisible.READER)).hasSize(1);
          assertThat(service.history(id,5,null,null,LotVisible.READER).items()).isNotNull();
          assertThat(service.relationships(id,5,null,LotVisible.READER).items()).isEmpty();
        }
      }
      unreadable(lots,null);
      assertThat(pages(service,5,null)).isEqualTo(whole);

      // A readable policy without the role hides the bound rows: the page is filled with those that follow.
      lots.reader="replaced";
      assertThat(pages(service,5,null)).isEqualTo(List.of(free.subList(0,5),free.subList(5,6)));
      assertThat(lots.current(bound.getFirst(),LotVisible.READER)).isEmpty();
      lots.reader="synthetic-u";
      assertThat(pages(service,5,null)).isEqualTo(whole);
    });
  }

  // --- Equivalence of the views ---

  /** The views of V68, that examined every lot at each reading, under another name. */
  private void earlierViews(){
    try(var file=getClass().getResourceAsStream("/db/lot/V68__lot_build.sql")){
      String sql=new String(file.readAllBytes(),java.nio.charset.StandardCharsets.UTF_8);
      for(String view:List.of("lot_current","codelist_visible_edge")){
        int from=sql.indexOf("create or replace view ouf_udp."+view+" ");
        db.sql(sql.substring(from,sql.indexOf(';',from)).replaceAll("ouf_udp\\.(lot_current|codelist_visible_edge)\\b","ouf_udp.earlier_$1")).update();
      }
    }catch(java.io.IOException missing){throw new java.io.UncheckedIOException(missing);}
  }
  private static final int OTHERS=12;
  private static String[] some(Random random,double share){
    return java.util.stream.IntStream.rangeClosed(1,OTHERS).filter(n->random.nextDouble()<share).mapToObj(String::valueOf).toArray(String[]::new);
  }
  private final Map<Integer,UUID> objects=new HashMap<>();
  private UUID object(int n){
    return objects.computeIfAbsent(n,k->db.sql("select md5('o'||cast(:n as text))::uuid").param("n",k).query(UUID.class).single());
  }

  /** Denied, revoked, not promoted, replaced, without its original, and what depends on any of these, also in a circle. */
  private void state(Random random,String own,String ref){
    for(String table:List.of("lot_build_dependency","lot_reference","lot_suspended_edge","lot_dependency","lot_waiting","codelist_projection"))
      db.sql("delete from ouf_udp."+table).update();
    db.sql("update ouf_udp.lot_partition set denied=substr(id,2)=any(:n) where id like 'p%'").param("n",some(random,.1)).update();
    db.sql("update ouf_udp.lot_partition set visible_hash=case when substr(id,2)=any(:n) then null else 'v'||substr(id,2) end where id like 'p%'")
        .param("n",some(random,.1)).update();
    db.sql("update ouf_udp.lot_candidate set state=case when substr(id,2)=any(:n) then 'HELD' else 'PROMOTED' end where id like 'c%'")
        .param("n",some(random,.1)).update();
    db.sql("update ouf_udp.lake_object set state=case when substr(content_hash,6)=any(:n) then 'QUARANTINED' else 'VERIFIED' end where content_hash like 'other%'")
        .param("n",some(random,.1)).update();
    db.sql("update ouf_udp.lot_profile set revoked=substr(bundle_ref,6)=any(:n) where bundle_ref like 'other%'").param("n",some(random,.1)).update();
    for(int i=random.nextInt(9);i>0;i--){
      int from=random.nextInt(OTHERS+1),to=random.nextInt(OTHERS+1);
      if(from==to)continue;
      db.sql(random.nextBoolean()?"insert into ouf_udp.lot_build_dependency values(:v,:d) on conflict do nothing":
          "insert into ouf_udp.lot_reference values(:v,:d,gen_random_uuid(),gen_random_uuid(),'urn:x',gen_random_uuid())")
          .param("v",from==0?own:"v"+from).param("d",to==0?own:"v"+to).update();
    }
    for(int i=1;i<=OTHERS;i++)for(int k=0;k<2;k++)if(random.nextInt(3)>0)db.sql("""
        insert into ouf_udp.codelist_projection(visible_hash,urban_object_id,iri,concept,decision_id,target_ref)
        values('v'||:i,:o,'iri'||:k,'concept',gen_random_uuid(),:ref)
        """).param("i",i).param("o",object(i)).param("k",k).param("ref",random.nextInt(5)==0?"other"+(1+random.nextInt(OTHERS)):ref).update();
    for(int k=0;k<10;k++){
      int owner=1+random.nextInt(OTHERS),other=1+random.nextInt(OTHERS);
      if(owner!=other && random.nextInt(8)>0)db.sql("insert into ouf_udp.lot_dependency values('v'||:v,:o,'v'||:d) on conflict do nothing")
          .param("v",owner).param("o",object(other)).param("d",other).update();
      var ends=new ArrayList<>(List.of(object(owner).toString(),object(other).toString()));
      if(random.nextBoolean())Collections.reverse(ends);
      var edge=LotContract.JSON.createArrayNode().add(ends.getFirst()).add("urn:e"+k).add(ends.getLast());
      var requires=LotContract.JSON.createArrayNode();
      for(int n=0;n<2;n++)if(random.nextBoolean())requires.addArray().add(object(owner).toString()).add("iri"+n);
      db.sql("insert into ouf_udp.lot_suspended_edge values('v'||:v,gen_random_uuid(),cast(:edge as jsonb),cast(:requires as jsonb))")
          .param("v",owner).param("edge",random.nextInt(9)==0?null:edge.toString(),java.sql.Types.VARCHAR).param("requires",requires.toString()).update();
    }
    for(int i=1;i<=OTHERS;i++)LotClasses.waiting(db,"v"+i);
  }
  private List<UUID> pages(String publication,int size){
    var found=new ArrayList<UUID>();
    for(int before=-1;before<found.size();){
      before=found.size();
      LotHeadPostgresTest.serving(db).search("urn:x",found.isEmpty()?null:found.getLast(),size,publication,LotVisible.READER)
          .forEach(row->found.add((UUID)row.get("urban_object_id")));
    }
    return found;
  }
  private List<String> rows(String view,String visible){
    return db.sql("select v::text from ouf_udp."+view+" v where cast(:h as text) is null or v.visible_hash=:h order by 1")
        .param("h",visible,java.sql.Types.VARCHAR).query(String.class).list();
  }

  @Test void theViewsShowWhatTheEarlierOnesShowedInEveryState() throws Exception {
    published(3);
    var seen=new HashSet<Integer>();
    int[] edges=new int[2];
    beside(OTHERS,()->{
      earlierViews();
      String own=db.sql("select visible_hash from ouf_udp.lot_partition where id not like 'p%'").query(String.class).single();
      String ref=db.sql("select bundle_ref from ouf_udp.lot_candidate where partition_id not like 'p%'").query(String.class).single();
      for(int seed=0;seed<60;seed++){
        state(new Random(seed),own,ref);
        var current=rows("earlier_lot_current",null);
        var open=rows("earlier_codelist_visible_edge",null);
        assertThat(rows("lot_current",null)).as("state "+seed).isEqualTo(current);
        assertThat(rows("codelist_visible_edge",null)).as("state "+seed).isEqualTo(open);
        for(int n=0;n<=OTHERS;n++){
          String one=n==0?own:"v"+n;
          assertThat(rows("lot_current",one)).as(one+" in state "+seed).isEqualTo(rows("earlier_lot_current",one));
          assertThat(rows("codelist_visible_edge",one)).as(one+" in state "+seed).isEqualTo(rows("earlier_codelist_visible_edge",one));
        }
        for(String publication:Arrays.asList(null,"other"+(1+seed%OTHERS)))for(int size:new int[]{1,3,50})
          assertThat(pages(publication,size)).as("state "+seed).isEqualTo(db.sql("""
              select urban_object_id from ouf_udp.codelist_visible_object where canonical_type='urn:x'
                and (cast(:p as text) is null or bundle_ref=:p) order by 1
              """).param("p",publication,java.sql.Types.VARCHAR).query(UUID.class).list());
        seen.add(current.size());
        edges[0]+=open.size();
        // Shown also by the generation where they end.
        edges[1]+=db.sql("select count(*)-count(distinct relationship_id) from ouf_udp.codelist_visible_edge").query(Integer.class).single();
      }
    });
    assertThat(seen).hasSizeGreaterThan(6);
    assertThat(edges[0]).isGreaterThan(20);
    assertThat(edges[1]).isGreaterThan(20);
  }
}
