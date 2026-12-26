package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

/** Synthetic owner. CHECK proof verification belongs to the installing caller. */
class LotCsvVersionScaleTest extends LotPostgresContext {
  @Autowired JdbcTemplate db;
  @Autowired TransactionTemplate tx;
  @Autowired FrozenContractValidator validator;
  CsvComparison left,right;
  JsonNode examples;
  final CsvComparison.Access access=(op,start,page)->start.has("baseSequenceNo")
      ?examples.at("/1/result/visibilityBase"):JSON.getNodeFactory().nullNode();

  private static final String ANALYZE=
      "analyze ouf_udp.csv_input,ouf_udp.csv_slot,ouf_udp.csv_identity,ouf_udp.csv_effect,ouf_udp.csv_member,ouf_udp.csv_support,ouf_udp.csv_last_root";
  /** The database has just counted the rows of the comparison. Otherwise it still believes what it saw before. */
  private boolean measured;

  @BeforeEach void setup() throws Exception {
    try(var in=getClass().getResourceAsStream("/csv-version.json")){examples=JSON.readTree(in);}
    db.execute(LotCsvVersionTest.CLEAR);
    left=new CsvComparison(db,tx,validator,Instant::now,UUID::randomUUID,146800);
    right=new CsvComparison(db,tx,validator,Instant::now,UUID::randomUUID,146800);
  }

  /** Seconds in practice. A plan that repeats a scan for each row takes minutes, and stops here. The rows that the
   * database reads say it at any size and speed: a fixed number of times those of the comparison, never their square. */
  <T> T bounded(int count,java.util.function.Supplier<T> work){
    return tx.execute(status->{
      db.execute("set local statement_timeout='60s'");
      long before=rowsRead(); // the view still holds what the connection has not reported of earlier transactions
      T result=work.get();
      long read=rowsRead()-before;
      if("true".equals(System.getProperty("csv.scale")))System.out.printf("read=%d for each of %d rows%n",read/count,count);
      assertTrue(read<=100L*Math.max(count,1000),()->"rows="+count+" read="+read);
      return result;
    });
  }

  long rowsRead(){
    return db.queryForObject("""
        select sum(coalesce(seq_tup_read,0)+coalesce(idx_tup_fetch,0))::bigint from pg_stat_xact_user_tables
        where schemaname='ouf_udp' and relname like 'csv\\_%'
        """,Long.class);
  }

  boolean linked=true; // the model of this version has the linked role

  record Prepared(UUID ref,JsonNode start,JsonNode bound,String hash,CsvComparison.Publication pub){}

  ObjectNode row(int i,int held,boolean missing){
    ObjectNode row=examples.at("/0/groups/0/items/0").deepCopy();
    row.put("ordinal",i).put("rowHash",hash(List.of(i,held)));
    ((ObjectNode)row.at("/identity/parts/0")).put("value","id-"+i);
    if(i<held){
      row.put("group",missing?"!KEY_MISSING":"!NODE_IDENTITY_AMBIGUOUS");
      row.putArray("nodes");
      if(missing)row.putNull("identity");
    }
    if(!linked)row.putArray("nodes");
    return row;
  }

  Prepared prepare(Prepared prior,int count,int held,boolean missing,boolean benchmark){
    long began=System.nanoTime();
    var x=examples.get(prior==null?0:1);
    ObjectNode start=x.get("start").deepCopy();
    String practice=UUID.randomUUID().toString();
    start.put("practiceRef",practice).put("rows",count);
    var plan=(ObjectNode)start.get("identityPlan");
    if(!linked){
      ((ObjectNode)plan.get("retired")).set("nodes",plan.get("nodes"));
      plan.putArray("nodes");
      start.put("identityPlanHash",hash(plan));
    }
    if(prior!=null){
      var c=(ObjectNode)start.get("continuity");
      var d=(ObjectNode)start.get("destination");
      String base=str(prior.start,"practiceRef");
      d.put("basePracticeRef",base).put("basePublicationRef",base);
      c.put("basePracticeRef",base).put("basePublicationRef",base).put("baseOutcomeHash",prior.pub.outcomeHash())
          .put("decisionId",base).put("identityPlanHash",str(prior.start,"identityPlanHash"));
      start.put("baseSequenceNo",prior.start.path("baseSequenceNo").asInt()+1)
          .put("baseOutcomeHash",prior.pub.outcomeHash()).put("baseGenerationRef",prior.pub.generation().toString());
    }
    var hashes=JSON.createArrayNode();
    var labels=JSON.createArrayNode();
    for(int i=0;i<count;i++){
      var row=row(i,held,missing);
      hashes.add(row.get("rowHash"));
      labels.add(row.get("group"));
    }
    start.put("rowHashesHash",hash(hashes)).put("rowGroupsHash",hash(labels));
    UUID ref=UUID.fromString(str(left.call("start",start,access),"comparisonRef"));
    var pairs=JSON.createArrayNode();
    int width=benchmark?1000:Math.clamp(count/2,1,1000);
    int batches=(count+width-1)/width;
    var finish=JSON.createObjectNode().put("comparisonRef",ref.toString()).put("groupCount",batches);
    for(int n=batches;n>0;n--){
      int first=(n-1)*width,end=Math.min(n*width,count);
      var group=JSON.createObjectNode().put("comparisonRef",ref.toString()).put("groupNo",n)
          .put("firstRow",first).put("lastRow",end-1);
      var items=group.putArray("items");
      for(int i=first;i<end;i++)items.add(row(i,held,missing));
      group.put("itemsHash",hash(items));
      pairs.insert(0,JSON.createObjectNode().put("groupNo",n).put("itemsHash",hash(items)));
      (n%2==0?left:right).call("group",group,access);
      if(n==batches && n>1){
        var resume=JSON.createObjectNode().put("comparisonRef",ref.toString()).put("after",0);
        assertEquals(pairs,right.call("resume",resume,access).get("received"));
        finish.put("groupsHash",hash(pairs));
        assertEquals("CSV_INCOMPLETE",assertThrows(CsvComparison.Refusal.class,
            ()->right.call("finish",finish,access)).getMessage());
        right.call("group",group,access);
      }
    }
    finish.put("groupsHash",hash(pairs));
    long afterIntake=System.nanoTime();
    if(measured)db.execute(ANALYZE);
    if(benchmark)plan(ref,prior);
    long beforeFinish=System.nanoTime();
    var ready=bounded(count,()->right.call("finish",finish,access));
    assertEquals("READY",ready.path("state").asText());
    var counts=ready.get("counts");
    assertEquals(count-held,counts.get("represented").asInt());
    assertEquals(held,counts.get("heldRows").asInt());
    assertEquals(prior==null?0:held,counts.get("kept").asInt());
    assertEquals(missing && prior!=null?held:0,ready.get("uncertain").asInt());
    long beforeBind=System.nanoTime();
    ObjectNode candidate=x.get("candidate").deepCopy();
    ((ObjectNode)candidate.get("mapping")).put("onboardingVersionId",practice);
    ((ObjectNode)candidate.at("/mapping/scope")).put("bundleRef",practice);
    ((ObjectNode)candidate.at("/evidence/thsApproval")).put("decisionId",practice);
    var asset=(ObjectNode)candidate.get("asset");
    asset.put("rows",count).put("groupCount",batches).put("groupsHash",hash(pairs));
    for(String k:List.of("rowHashesHash","rowGroupsHash"))asset.set(k,start.get(k));
    var v=(ObjectNode)asset.get("version");
    for(String k:List.of("identityPlan","identityPlanHash"))v.set(k,start.get(k));
    v.put("comparisonRef",ref.toString()).put("comparisonHash",str(ready,"comparisonHash"));
    if(prior!=null){
      v.setAll((ObjectNode)start.get("destination"));
      for(String k:List.of("baseSequenceNo","baseGenerationRef","baseOutcomeHash"))v.set(k,start.get(k));
    }
    var confirmed=(ObjectNode)v.get("confirmedCounts");
    for(String k:List.of("new","recognized","returned","kept","heldRows","ceased"))confirmed.set(k,counts.get(k));
    String hash=hash(candidate);
    var bound=bounded(count,()->left.bind(candidate,asset,hash,access));
    assertEquals("BOUND",bound.path("state").asText());
    if(benchmark)System.out.printf("rows=%d intake=%d finish=%d bind=%d ms%n",count,
        (afterIntake-began)/1000000,(beforeBind-beforeFinish)/1000000,(System.nanoTime()-beforeBind)/1000000);
    return new Prepared(ref,start,bound,hash,new CsvComparison.Publication(UUID.randomUUID(),UUID.randomUUID(),hash));
  }

  void plan(UUID ref,Prepared prior){
    tx.executeWithoutResult(status->{
      db.execute("set local enable_nestloop=off; set local jit=off"); // as CsvVersionSql does
      var source=db.queryForObject("select source from ouf_udp.csv_comparison where ref=?",Long.class,ref);
      var json=db.queryForObject("explain (analyze,buffers,format json) "+CsvVersionSql.EFFECTS,
          String.class,ref,prior==null?null:prior.pub.generation(),source,ref,false);
      try{printPlan(JSON.readTree(json).at("/0/Plan"));}
      catch(java.io.IOException e){throw new AssertionError();}
      status.setRollbackOnly();
    });
  }
  static void printPlan(JsonNode node){
    System.out.printf("%s rows=%d loops=%d time=%.2f ms shared reads=%d%n",node.path("Node Type").asText(),
        node.path("Actual Rows").asLong(),node.path("Actual Loops").asLong(),node.path("Actual Total Time").asDouble(),
        node.path("Shared Read Blocks").asLong());
    for(var child:node.path("Plans"))printPlan(child);
  }

  void publish(Prepared p){
    long began=System.nanoTime();
    assertEquals("APPLIED",bounded(p.start.get("rows").asInt(),()->right.promote(p.ref,p.hash,p.pub,access,()->{})).path("state").asText());
    if("true".equals(System.getProperty("csv.scale")))System.out.printf("promotion=%d ms%n",(System.nanoTime()-began)/1000000);
  }

  @Test void heldForThreeGenerations(){
    var p=prepare(null,1000,0,false,false);
    publish(p);
    var original=p.pub.lot();
    for(int i=0;i<3;i++){
      p=prepare(p,1000,999,false,false);
      publish(p);
      assertEquals(1998,db.queryForObject("""
          select count(*) from ouf_udp.csv_member where generation=? and origin_lot=?
          """,Integer.class,p.pub.generation(),original));
    }
    assertEquals(2000,db.queryForObject("select count(*) from ouf_udp.csv_identity",Integer.class));
  }

  @Test void onlyOneWinnerAndNoProvisionalPublication() throws Exception {
    var base=prepare(null,10,0,false,false);
    publish(base);
    var a=prepare(base,11,1,true,false);
    var b=prepare(base,11,1,false,false);
    assertThrows(IllegalStateException.class,()->left.promote(a.ref,a.hash,a.pub,access,()->{throw new IllegalStateException();}));
    assertEquals(20,db.queryForObject("select count(*) from ouf_udp.csv_identity",Integer.class));
    var moves=new AtomicInteger();
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      Future<JsonNode> one=pool.submit(()->left.promote(a.ref,a.hash,a.pub,access,moves::incrementAndGet));
      Future<JsonNode> two=pool.submit(()->right.promote(b.ref,b.hash,b.pub,access,moves::incrementAndGet));
      assertEquals(Set.of("APPLIED","STALE"),Set.of(str(one.get(),"state"),str(two.get(),"state")));
    }
    assertEquals(1,moves.get());
    assertEquals(22,db.queryForObject("select count(*) from ouf_udp.csv_identity",Integer.class));
  }

  /** Certain with the rows that entered, kept with the held ones, and the same object when the role comes back. */
  @Test void aRoleThatLeavesTheModelFollowsItsRoots(){
    var p=prepare(null,10,0,false,false);
    publish(p);
    linked=false;
    p=prepare(p,10,2,false,false);
    publish(p);
    String members="select count(*) from ouf_udp.csv_member where not is_root and generation=?";
    assertEquals(2,db.queryForObject(members,Integer.class,p.pub.generation()));
    p=prepare(p,10,0,false,false);
    publish(p);
    assertEquals(0,db.queryForObject(members,Integer.class,p.pub.generation()));
    linked=true;
    p=prepare(p,10,0,false,false);
    publish(p);
    assertEquals(10,db.queryForObject(members,Integer.class,p.pub.generation()));
    assertEquals(20,db.queryForObject("select count(*) from ouf_udp.csv_identity",Integer.class));
  }

  /** The rows of a comparison are read back before the database has measured them. */
  @ParameterizedTest @ValueSource(booleans={false,true}) void plansDoNotDependOnStatistics(boolean fresh){
    // By now the connection keeps its plans; analyze drops them, so the next ones are chosen on empty tables.
    for(int i=0;i<12;i++)prepare(null,10,0,false,false);
    db.execute(LotCsvVersionTest.CLEAR);
    db.execute(ANALYZE);
    measured=fresh;
    var p=prepare(null,10000,0,false,false);
    publish(p);
    p=prepare(p,10000,100,false,false);
    publish(p);
    assertEquals(20000,db.queryForObject("select count(*) from ouf_udp.csv_member where generation=?",
        Integer.class,p.pub.generation()));
    assertEquals("on auto",db.queryForObject(
        "select current_setting('enable_nestloop')||' '||current_setting('plan_cache_mode')",String.class));
  }

  /** Rows that come back were last seen each in its own version: only their links are read, not those whole versions. */
  @Test void returningRowsDoNotReadTheirWholeVersions(){
    var p=prepare(null,1000,0,false,false);
    publish(p);
    var first=p.pub.generation();
    p=prepare(p,10,0,false,false);
    publish(p);
    tx.executeWithoutResult(status->{
      db.execute("create temp table past on commit drop as select object_id,gen_random_uuid() generation from ouf_udp.csv_last_root where generation='"+first+"'");
      assertEquals(990,db.queryForObject("select count(*) from past",Integer.class));
      db.update("""
          insert into ouf_udp.csv_support select v.generation,s.root_id,s.object_id,s.parent_id,s.role_id
          from past v join ouf_udp.csv_support s on s.root_id=v.object_id and s.generation=?
          """,first);
      // The other rows of those versions.
      db.update("""
          insert into ouf_udp.csv_support select generation,gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid()
          from past,generate_series(1,300)
          """);
      db.update("update ouf_udp.csv_last_root l set generation=v.generation from past v where v.object_id=l.object_id");
    });
    p=prepare(p,1000,0,false,false);
    assertEquals(990,db.queryForObject("""
        select count(*) from ouf_udp.csv_effect where ref=? and action='RETURNED' and jsonb_array_length(previous->'linkedIds')=1
        """,Integer.class,p.ref));
    publish(p);
  }

  @ParameterizedTest @CsvSource({"1000,false","1000,true","10000,false","10000,true","100000,false","100000,true"})
  @EnabledIfSystemProperty(named="csv.scale",matches="true")
  void oneHundredThousand(int count,boolean fresh){
    db.execute(ANALYZE);
    measured=fresh;
    System.out.printf("--- rows=%d fresh statistics=%s%n",count,fresh);
    var p=prepare(null,count,0,false,true);
    publish(p);
    var next=prepare(p,count,count/100,false,true);
    publish(next);
    assertEquals(2*count,db.queryForObject("select count(*) from ouf_udp.csv_member where generation=?",
        Integer.class,next.pub.generation()));
  }
}
