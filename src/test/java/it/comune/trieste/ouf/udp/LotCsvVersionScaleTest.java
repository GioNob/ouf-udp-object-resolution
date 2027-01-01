package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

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


  @Autowired org.springframework.beans.factory.config.AutowireCapableBeanFactory beans;

  @ParameterizedTest @ValueSource(booleans={false,true})
  void onboardingCheckThroughPublishedReads(boolean grouped) throws Exception {
    chain(4,grouped,false);
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void linksOfKeptRowsCloseAndReopen(boolean grouped) throws Exception {
    chain(4,grouped,true);
  }

  @Test @EnabledIfSystemProperty(named="csv.scale",matches="true")
  void oneHundredThousandThroughPublication() throws Exception {
    chain(100_000,true,false);
  }

  @Test void newFileWithAmbiguousChildAndMissingKey() throws Exception {
    chain(4,false,false,true);
  }

  @Test void differencesRecheckBaseAndIsolateReaders() throws Exception {
    var base=prepare(null,10,0,false,false);
    publish(base);
    var reading=prepare(base,11,1,true,false);
    var other=prepare(base,11,1,false,false);
    var query=JSON.createObjectNode().put("comparisonRef",reading.ref.toString())
        .put("comparisonHash",str(reading.bound,"comparisonHash")).put("offset",0).put("limit",1);
    var page=left.call("differences",query,access);
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      var denied=pool.submit(()->assertThrows(CsvComparison.Refusal.class,
          ()->left.call("differences",query,(op,start,answer)->{
            if(answer!=null)throw new CsvComparison.Refusal("CSV_AUTHORITY");
            return JSON.nullNode();
          })));
      var allowed=pool.submit(()->right.call("differences",query,access));
      assertEquals("CSV_AUTHORITY",denied.get().getMessage());
      assertEquals(page,allowed.get());
    }
    publish(other);
    assertEquals("CSV_BASE_CHANGED",assertThrows(CsvComparison.Refusal.class,
        ()->left.call("differences",query,access)).getMessage());
  }

  private boolean objectUrls;
  boolean cancelAutomatic;
  private Set<UUID> firstObjects;
  @Test void stableObjectSurvivesReplacementAndRenameUntilStop() throws Exception {
    objectUrls=true;
    chain(4,false,false);
  }

  @Test void rejectedReplacementKeepsTheRecognizedRowUntilTheNextGoodVersion() throws Exception {
    chain(4,true,false,false,true);
  }


  @Test void frozenReferencePagesRecheckVisibility() throws Exception {
    var jdbc=org.springframework.jdbc.core.simple.JdbcClient.create(db);
    var reader=spy(new ReferenceDoubts(jdbc,null,null,LotVisible.READER));
    var plan=ReferenceIngressTest.translated();
    var options=List.of(new LotReferences.Obj("b",UUID.randomUUID()),new LotReferences.Obj("b",UUID.randomUUID()));
    var visible=new LinkedHashMap<String,ReferenceDoubts.Group>();
    for(int i=0;i<27;i++){
      var group=new ReferenceDoubts.Group(ReferenceIngressTest.doubt(plan,UUID.randomUUID(),"\" "+i+" \"",options,0));
      visible.put(group.digest(),group);
    }
    var later=visible.remove(visible.lastEntry().getKey());
    // Supply just the authorized projection. Page state, order, expiry and options are real database records.
    doAnswer(call->new LinkedHashMap<>(visible)).when(reader).current();
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      var request=JSON.createObjectNode().put("contract","ReferenceDoubtsV1");
      var first=reader.readPage(request);
      assertEquals(26,first.get("groups").intValue());
      assertEquals(25,first.get("items").size());
      assertEquals(2,first.get("nextPage").intValue());
      visible.put(later.digest(),later);
      var next=request.deepCopy().put("listId",str(first,"listId")).put("page",2);
      var second=reader.readPage(next);
      assertEquals(first.get("expiresAt"),second.get("expiresAt"));
      assertEquals(1,second.get("items").size());
      assertEquals(1,second.get("arrivedLater").intValue());
      assertTrue(second.get("nextPage").isNull());
      assertEquals(hash(second),hash(reader.readPage(next)));
      visible.remove(second.at("/items/0/groupHash").asText());
      assertEquals("REFERENCE_GROUP_CHANGED",assertThrows(ReferenceWire.Error.class,()->reader.readPage(next)).getMessage());
    });
  }

  private boolean governed;
  @Test void governedReferencesResumeAndDecideAtomically() throws Exception {
    governed=true;
    try{chain(3,false,false);}
    finally{
      db.execute("""
          truncate ouf_udp.reference_list,ouf_udp.reference_group,ouf_udp.reference_event,ouf_udp.reference_plan,
            ouf_udp.reference_command,ouf_udp.reference_evidence,ouf_udp.lot_reference_install,ouf_udp.lot_reference_decision
          """);
    }
  }

  private ObjectNode approved;
  private ObjectNode definition;
  private void installPublishedKey(LotRuntimeTest runtime,CsvLotFixture csv,LotServing lots) throws Exception {
    var rules=new ReferenceRules(runtime.db,tx);
    approved=ReferenceIngressTest.fixture("install");
    var binding=approved.withObject("/binding");
    var spec=binding.withObject("/spec");
    var source=str(csv.mapping.get("scope"),"sourceId");
    binding.put("tenant",LotRuntimeTest.TENANT).put("sourceId",source).put("practiceRef",csv.practice)
        .put("revision",csv.mapping.at("/model/revision").intValue()).set("configurationHash",csv.mapping.get("configurationHash"));
    var cited=csv.mapping.at("/include/1/target");
    var field=cited.path("propertyIri").asText();
    String type=null;
    for(var p:csv.mapping.get("projections"))if(p.get("node").equals(cited.get("node")))type=p.path("classIri").asText();
    assertNotNull(type);
    definition=ReferenceIngressTest.fixture("definition").put("domain",type).put("range",type).put("maxIn",1);
    spec.put("definitionHash",hash(definition)).putNull("separator");
    spec.withObject("/target").put("type",type).put("sourceId",source);
    ((ObjectNode)spec.at("/components/0")).put("from",field).put("to",field);
    // This non-unique property is deliberately offered by the list owner.
    var declaration=JSON.createObjectNode().put("tipo",type);
    declaration.putObject("chiavi").putObject("alt").put("confronto","identico").putArray("campi").add(field);
    db.update("""
        insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
        values(?,'tipo',?,1,?::jsonb,'owner')
        """,LotRuntimeTest.TENANT,hash(List.of(LotRuntimeTest.TENANT,source,csv.type,str(csv.query,"partitionKey"))),declaration.toString());
    ReferenceWire.event(approved);
    var lookup=JSON.createObjectNode().put("eventId",str(approved,"eventId")).put("tenant",LotRuntimeTest.TENANT)
        .put("sourceId",source).put("bodyHash",hash(approved));
    assertEquals("ABSENT",rules.receipt(lookup,null,true).path("status").asText());
    assertEquals(source,rules.lookupSource(lookup));
    var chosen=rules.partitions(LotRuntimeTest.TENANT,source,type).getFirst().key(spec,null);
    assertNotNull(chosen);
    var selection=new ReferenceKeys(rules,lots,LotVisible.READER,PageCursor.LOCAL).authorizedTargets(binding,definition,chosen.id());
    var first=rules.accept(approved,definition,LotVisible.READER,"policy-test:1",()->{},selection);
    assertEquals("PREPARING",first.at("/state/status").asText());
    assertEquals(first.deepCopy().put("duplicate",true),rules.receipt(lookup,null,true));
    assertEquals(first.deepCopy().put("duplicate",true),rules.accept(approved,definition,LotVisible.READER,"policy-test:1",()->{},selection));
    var other=approved.deepCopy().put("eventId",UUID.randomUUID().toString());
    assertEquals("REFERENCE_VERSION_CONFLICT",assertThrows(ReferenceWire.Error.class,
        ()->rules.accept(other,definition,LotVisible.READER,"policy-test:1",()->{},selection)).getMessage());
    assertEquals("REFERENCE_EVENT_CONFLICT",assertThrows(ReferenceWire.Error.class,
        ()->rules.receipt(lookup.deepCopy().put("bodyHash",hash(other)),null,true)).getMessage());
    assertThrows(ReferenceWire.Error.class,()->rules.receipt(lookup.deepCopy().put("tenant","other"),null,true));
  }

  private void decideReferences(LotRuntimeTest runtime,LotServing lots) throws Exception {
    var rules=new ReferenceRules(runtime.db,tx);
    db.update("update ouf_udp.reference_plan set due=clock_timestamp()");
    rules.resume();
    assertEquals("PREPARING",rules.receipt(approved,"reader",true).at("/state/status").asText());
    new LotReferenceInstallation(runtime.db,tx).advance(1);
    assertTrue(rules.receipt(approved,"reader",true).at("/state/activeVersion").isNull());
    new LotReferenceInstallation(runtime.db,tx).advance();
    assertEquals("ACTIVE",rules.receipt(approved,"reader",true).at("/state/status").asText());
    var viewer=spy(LotVisible.READER);
    doReturn(true).when(viewer).permits(anyString(),any(it.comune.trieste.ouf.authorization.ResourceContext.class));
    var revoked=new java.util.concurrent.atomic.AtomicBoolean();
    doAnswer(call->new it.comune.trieste.ouf.authorization.AuthorizationPolicy.AuthorizationDecision(
        !revoked.get() || !ReferenceDoubts.DECIDE.equals(call.getArgument(0)),
        "TEST","policy-test:1:"+call.getArgument(0),"policy-test",1)).when(viewer).decide(anyString(),any());
    var feed=new LotReferenceFeed(runtime.db,tx,new org.springframework.mock.env.MockEnvironment());
    var doubts=new ReferenceDoubts(runtime.db,lots,feed,viewer);
    var query=JSON.createObjectNode().put("contract","ReferenceDoubtsV1");
    var page=tx.execute(status->doubts.readPage(query));
    assertEquals(1,page.path("groups").intValue());
    var stranger=spy(LotVisible.READER);
    doReturn("other-reader").when(stranger).subject();
    var foreign=new ReferenceDoubts(runtime.db,lots,feed,stranger);
    var stolen=query.deepCopy().put("listId",str(page,"listId")).put("page",1);
    assertEquals(404,assertThrows(ReferenceWire.Error.class,()->tx.execute(status->foreign.readPage(stolen))).status);
    var item=page.at("/items/0");
    assertEquals(3,item.path("rows").intValue());
    assertEquals(3,item.path("candidates").size());
    var again=query.deepCopy().put("listId",str(page,"listId")).put("page",1);
    assertEquals(hash(page),hash(tx.execute(status->doubts.readPage(again))));
    doReturn(false).when(viewer).permits(eq(ReferenceDoubts.READ),any(it.comune.trieste.ouf.authorization.ResourceContext.class));
    assertThrows(ReferenceWire.Error.class,()->tx.execute(status->doubts.readPage(again)));
    doReturn(true).when(viewer).permits(eq(ReferenceDoubts.READ),any(it.comune.trieste.ouf.authorization.ResourceContext.class));
    var cmd=ReferenceIngressTest.fixture("decision").put("listId",str(page,"listId")).put("groupId",str(item,"groupId"))
        .put("groupHash",str(item,"groupHash")).put("optionId",item.at("/candidates/0/optionId").asText());
    ReferenceWire.command(cmd);
    assertThrows(ReferenceWire.Error.class,()->tx.execute(status->doubts.decide(cmd.deepCopy().put("expectedVersion",2))));
    assertThrows(ReferenceWire.Error.class,()->tx.execute(status->doubts.decide(cmd.deepCopy().put("optionId",UUID.randomUUID().toString()))));
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      var group=doubts.current().get(str(cmd,"groupHash"));
      var occurrence=group.occurrences.firstKey();
      var origin=new LotReferenceFeed.End(group.origin(),UUID.fromString(occurrence));
      var target=new LotReferenceFeed.End(null,null);
      var tuple=group.key.get("originalTuple");
      long number=group.occurrences.get(occurrence)+1;
      var audit=UUID.randomUUID();
      ReferenceRules.audit(runtime.db,audit,viewer,ReferenceDoubts.FAMILY,"authority.override","previous:1:authority.override",
          "NO_VALID_TARGET","legacy",LotReferenceFeed.evidence(viewer.tenantId(),group.rule(),origin,tuple,number,target));
      assertThrows(IllegalArgumentException.class,()->feed.approve(viewer.tenantId(),group.rule(),origin,tuple,number,
          target,"other",audit.toString()));
      assertThrows(IllegalArgumentException.class,()->feed.approve(viewer.tenantId(),group.rule(),origin,tuple,number+1,
          target,viewer.subject(),audit.toString()));
      feed.approve(viewer.tenantId(),group.rule(),origin,tuple,number,target,viewer.subject(),audit.toString());
      assertEquals(1,db.queryForObject("select count(*) from ouf_udp.lot_reference_decision where decision_ref=?",
          Integer.class,audit.toString()));
    });
    try{
      assertEquals(403,assertThrows(ReferenceWire.Error.class,()->tx.executeWithoutResult(status->{
        doubts.decide(cmd);
        revoked.set(true);
      })).status);
    }finally{revoked.set(false);}
    assertEquals(0,db.queryForObject("select count(*) from ouf_udp.reference_command where command_key=?",
        Integer.class,UUID.fromString(str(cmd,"commandKey"))));
    assertEquals(0,db.queryForObject("select count(*) from ouf_udp.lot_reference_decision",Integer.class));
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      var review=cmd.deepCopy().put("choice","REVIEW_RULE").putNull("optionId").put("reason","WRONG_PROFILE");
      var receipt=doubts.decide(review);
      assertEquals(hash(receipt),hash(doubts.decide(review)));
      assertEquals("policy-test:1:"+ReferenceRules.CONFIG,db.queryForObject("""
          select authorization_decision_ref from ouf_udp.governance_audit
          where audit_id=? and action='LOT_REFERENCE_REVIEW_RULE' and capability='ouf.onboarding.configuration.write'
          """,String.class,UUID.fromString(str(receipt,"decisionRef"))));
      assertEquals("NEEDS_REVIEW",rules.receipt(approved,"reader",true).at("/state/status").asText());
      assertTrue(doubts.current().isEmpty());
      rules.resume();
      assertEquals("NEEDS_REVIEW",rules.receipt(approved,"reader",true).at("/state/status").asText());
    });
    // Real per-occurrence audit rows must justify a disappearance only in the deciding list.
    tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      var other=doubts.readPage(query);
      var reject=cmd.deepCopy().put("choice","REJECT").putNull("optionId").put("reason","NO_VALID_TARGET");
      assertEquals("DECIDED",str(doubts.decide(reject),"state"));
      assertTrue(doubts.current().isEmpty());
      var refreshed=doubts.readPage(again);
      assertTrue(refreshed.path("items").isEmpty());
      assertEquals(0,refreshed.path("arrivedLater").intValue());
      assertEquals(409,assertThrows(ReferenceWire.Error.class,()->doubts.readPage(
          again.deepCopy().put("listId",str(other,"listId")))).status);
      doReturn(false).when(viewer).permits(eq(ReferenceDoubts.READ),any(it.comune.trieste.ouf.authorization.ResourceContext.class));
      assertEquals(409,assertThrows(ReferenceWire.Error.class,()->doubts.readPage(again)).status);
      doReturn(true).when(viewer).permits(eq(ReferenceDoubts.READ),any(it.comune.trieste.ouf.authorization.ResourceContext.class));
    });
    var count="select count(*) from ouf_udp.lot_reference_decision";
    var reached=new CountDownLatch(1);
    var release=new CountDownLatch(1);
    try(var pool=Executors.newVirtualThreadPerTaskExecutor()){
      var pending=pool.submit(()->tx.execute(status->{
        var result=doubts.decide(cmd);
        reached.countDown();
        try{assertTrue(release.await(20,TimeUnit.SECONDS));}
        catch(InterruptedException stopped){throw new AssertionError(stopped);}
        return result;
      }));
      try{
        assertTrue(reached.await(20,TimeUnit.SECONDS));
        assertEquals(0,db.queryForObject(count,Integer.class));
        assertEquals(503,assertThrows(ReferenceWire.Error.class,()->tx.execute(status->doubts.decide(cmd))).status);
      }finally{release.countDown();}
      var receipt=pending.get();
      assertEquals(3,receipt.path("affected").asInt());
      assertEquals(3,db.queryForObject(count,Integer.class));
      var conflicts=tx.execute(status->doubts.current());
      assertFalse(conflicts.isEmpty());
      assertEquals(409,assertThrows(ReferenceWire.Error.class,()->tx.execute(status->doubts.readPage(again))).status);
      assertTrue(conflicts.values().stream().allMatch(g->"CONTRADICTED".equals(str(g.key,"reason"))));
      assertEquals(3,db.queryForObject("""
          select count(*) from ouf_udp.reference_evidence e join ouf_udp.governance_audit a using(audit_id)
          join ouf_udp.reference_command c on c.decision_ref=e.decision_ref
          where e.decision_ref=? and a.action='LOT_REFERENCE_DECISION' and a.actor_type='HUMAN'
            and a.capability='reference.doubt.decide' and a.authorization_decision_ref='policy-test:1:reference.doubt.decide'
            and c.authorization_decision_ref=a.authorization_decision_ref
          """,Integer.class,UUID.fromString(str(receipt,"decisionRef"))));
      assertEquals(hash(receipt),hash(tx.execute(status->doubts.decide(cmd))));
      assertThrows(ReferenceWire.Error.class,()->tx.execute(status->doubts.decide(cmd.deepCopy().put("reason","CONFIRMED_CONTEXT"))));
    }
    db.update("update ouf_udp.reference_list set expires_at=clock_timestamp() where list_id=?",UUID.fromString(str(page,"listId")));
    assertEquals(410,assertThrows(ReferenceWire.Error.class,()->tx.execute(status->doubts.readPage(again))).status);
    assertEquals("DECIDED",str(tx.execute(status->doubts.decide(cmd)),"state"));
    var next=approved.deepCopy().put("eventId",UUID.randomUUID().toString()).put("decisionRef",UUID.randomUUID().toString());
    next.withObject("/binding").put("expectedVersion",1);
    var binding=next.get("binding");
    var key=rules.db().sql("select key_id from ouf_udp.reference_plan where event_id=:event")
        .param("event",UUID.fromString(str(approved,"eventId"))).query(String.class).single();
    var selection=new ReferenceKeys(rules,lots,viewer,PageCursor.LOCAL).authorizedTargets(binding,definition,key);
    assertEquals(1,rules.accept(next,definition,viewer,"policy-test:1",()->{},selection).at("/state/activeVersion").asInt());
    var revoke=next.deepCopy().put("action","REVOKE").put("eventId",UUID.randomUUID().toString()).put("decisionRef",UUID.randomUUID().toString());
    revoke.withObject("/binding").put("expectedVersion",2);
    assertEquals("REVOKED",rules.accept(revoke,null,viewer,"policy-test:1",()->{},null).at("/state/status").asText());
    new LotReferenceInstallation(runtime.db,tx).advance();
    assertTrue(rules.receipt(revoke,"reader",true).at("/state/activeVersion").isNull());
    assertEquals(3,db.queryForObject(count,Integer.class));
    assertEquals(3,db.queryForObject("select count(*) from ouf_udp.reference_event",Integer.class));
  }

  void chain(int count,boolean grouped,boolean references) throws Exception {
    chain(count,grouped,references,false);
  }

  private void chain(int count,boolean grouped,boolean references,boolean mixed) throws Exception {
    chain(count,grouped,references,mixed,false);
  }

  private void chain(int count,boolean grouped,boolean references,boolean mixed,boolean reject) throws Exception {
    var owner=new LotHeadPostgresTest();
    beans.autowireBean(owner);
    owner.setup();
    var runtime=owner.fixture;
    var client=owner.configureOwner();
    runtime.contract.linksChoice=true;
    runtime.gate.csvMaxRows=146800;
    runtime.gate.versions=runtime.control.versions=runtime.worker.versions=left;
    runtime.intake.grouped=grouped;
    String source=LotCsvVersionWireTest.SOURCE;
    when(runtime.authorization.require(any(),anyString(),eq(source),nullable(String.class))).thenReturn(LotRuntimeTest.TENANT);
    var api=new CsvVersionApi(runtime.authorization,left,owner.db);
    java.util.function.BiFunction<String,JsonNode,JsonNode> exchange=(op,body)->{
      var request=new org.springframework.mock.web.MockHttpServletRequest();
      request.setContent(body.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
      var response=api.receive(op,request);
      assertEquals(200,response.getStatusCode().value(),op+" "+response.getBody());
      return (JsonNode)response.getBody();
    };
    var lots=LotHeadPostgresTest.serving(owner.db);
    lots.linksChoice=true;
    lots.csvMaxRows=146800;
    LotCsvVersionWireTest.Base previous=null;
    Set<UUID> original=null,withTarget=null;
    for(int sequence=1;sequence<=(count>10000?2:4);sequence++){
      long began=System.nanoTime();
      int step=sequence;
      var csv=new CsvLotFixture(runtime,owner.head.partitionKey,count,source,sequence,(b,plan,rows)->{
        if(governed)for(var row:rows)((ObjectNode)row).put("titolo","Luce");
        if(mixed)((ObjectNode)rows.get(1)).put("sigla","");
        if(references){
          LotCsvHeldRowsTest.reference(b,plan,rows);
          if(step%2==0)((ObjectNode)rows.get(count-1)).put("sigla","absent-target").put("titolo","next");
          return;
        }
        if(step==2)((ObjectNode)rows.get(count-1)).put("sigla","new");
        if(reject && step==2)((ObjectNode)rows.get(1)).put("titolo","Rejected replacement");
        if(step>=3)((ObjectNode)rows.get(1)).put("titolo","Updated");
      });
      int held=references && sequence>1?count-1:sequence==2?Math.max(1,count/100):0;
      for(int i=0;i<held;i++)csv.asset.withArray("rowGroups").set(i,JSON.getNodeFactory().textNode("!NODE_KEY_MISSING"));
      var labels=csv.asset.get("rowGroups");
      if(mixed){
        held=2;
        csv.asset.withArray("rowGroups").set(0,JSON.getNodeFactory().textNode("!NODE_IDENTITY_AMBIGUOUS"));
        csv.asset.withArray("rowGroups").set(1,JSON.getNodeFactory().textNode("!KEY_MISSING"));
      }
      var start=LotCsvVersionWireTest.compact(csv,previous,exchange);
      var counts=csv.asset.at("/version/confirmedCounts");
      int added=sequence==1?count-held:sequence==2?1:0;
      assertEquals(added,counts.required("new").intValue());
      assertEquals(count-held-added,counts.required("recognized").intValue());
      boolean returning=sequence==3 || references && sequence==4;
      assertEquals(returning?1:0,counts.required("returned").intValue());
      assertEquals(sequence==2 || returning?1:0,counts.required("ceased").intValue());
      if(sequence>1)assertEquals(references && sequence==2,csv.asset.at("/version/confirmReplacement").booleanValue());
      var lookup=JSON.createObjectNode().set("comparisonRef",csv.asset.at("/version/comparisonRef"));
      // checkAndGrant sends the actual CHECK bytes, archives both attestations and creates the independent asset copy.
      csv.checkAndGrant();
      var profile=runtime.owner.lotPublication(csv.mapping);
      when(runtime.owner.csvPublication(csv.mapping)).thenReturn(profile);
      if(sequence==1 && count<10000){
        // The caller lost the installation and no receipt or reservation survived.
        tx.executeWithoutResult(status->{csv.enqueue();status.setRollbackOnly();});
        assertEquals("READY",exchange.apply("lookup",lookup).path("state").asText());
      }
      csv.enqueue();
      csv.enqueue();
      assertEquals("BOUND",exchange.apply("lookup",lookup).path("state").asText());
      runtime.gate.installNext();
      if(grouped)csv.commonRaw=runtime.lake.store("{}".getBytes(),LotRuntimeTest.TENANT,source,"row","RAW",
          "application/json","AUDIT","RESTRICTED",OffsetDateTime.now().plusDays(365),"many");
      csv.prepare(sequence,previous==null?null:LotBuild.visible(previous.event()),labels);
      doAnswer(owner.ownerRun(csv)).when(runtime.owner).ownerRead(eq("lot-runs"),any());
      runtime.intake.runs=runtime.worker.runs=new CsvRunAuthority(owner.db,tx,owner.head,client);
      if(grouped){
        var bulk=new LotGroupApi(runtime.authorization,new LotGroupIntake(owner.db,tx,runtime.intake,runtime.contract,
            runtime.nativeIntake,owner.lakes,BulkLot.originals(runtime),runtime.validator),16);
        var lot=BulkLot.csv(csv);
        if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
        runtime.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
        var groups=lot.groups(count>10000?1000:2);
        if(reject && step==2){
          var element=groups.stream().flatMap(g->java.util.stream.StreamSupport.stream(g.get("elements").spliterator(),false))
              .filter(e->e.path("row").asInt()==1).findFirst().orElseThrow();
          ((ObjectNode)element).put("idempotencyKey","handoff:"+hash("different").substring(7));
          held++;
        }
        assertEquals(200,lot.announce(bulk,lot.manifest(true,groups)).status());
        for(var g:groups)assertEquals(200,lot.send(bulk,g).status());
        new LotClosure(owner.db,tx).run();
        runtime.worker.partSize=count>10000?1000:2;
      }else owner.completeOwner(csv);
      if(sequence==1 && count<10000 && !references){
        runtime.worker.versions=null;
        runtime.worker.tick();
        assertEquals("BOUND",exchange.apply("lookup",lookup).path("state").asText());
        assertEquals(1,db.update("""
            update ouf_udp.lot_candidate set due=clock_timestamp(),retry_after=clock_timestamp()
            where bundle_ref=? and state='READY' and reason='CSV_SERVICE_WAIT' and retry_since is not null
            """,csv.ref));
        runtime.worker.versions=right;
      }
      var claim=Objects.requireNonNull(runtime.worker.claim());
      var prepared=runtime.worker.prepare(claim);
      if(sequence==1 && count<10000){
        tx.executeWithoutResult(status->{runtime.worker.publish(claim,prepared);status.setRollbackOnly();});
        assertEquals("BOUND",exchange.apply("lookup",lookup).path("state").asText());
        assertEquals(0,db.queryForObject("select count(*) from ouf_udp.csv_identity",Integer.class));
      }
      bounded(count,()->{runtime.worker.publish(claim,prepared);return null;});
      tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
      if(governed){installPublishedKey(runtime,csv,lots);decideReferences(runtime,lots);return;}
      var applied=exchange.apply("lookup",lookup);
      assertEquals("APPLIED",applied.path("state").asText());
      var pinned=lots.generation(csv.search,LotRuntimeTest.TENANT);
      if(reject && sequence==2){
        assertEquals(1,db.queryForObject("""
            select count(*) from ouf_udp.csv_member where generation=? and is_root and origin_seq=1 and origin_pos=1
            """,Integer.class,UUID.fromString(str(applied,"generationRef"))));
        assertEquals(0,db.queryForObject("""
            select count(*) from ouf_udp.lot_object where visible_hash=? and body::text like '%Rejected replacement%'
            """,Integer.class,pinned.visibleHash()));
      }
      assertEquals(sequence,pinned.sequence());
      assertEquals(count-held,pinned.represented());
      assertEquals(sequence==1?0:held,pinned.kept());
      assertEquals(held,pinned.heldRows());
      int visible=count-held+pinned.kept();
      assertEquals(visible,lots.csvReceipt(csv.search,LotVisible.READER).count());
      var query=csv.search.deepCopy().put("contract","ouf.published-data.v1").put("pageSize",4);
      query.remove("limit");
      var page=lots.published(query,LotVisible.READER);
      assertEquals(visible,page.count());
      var members=new HashSet<>(db.queryForList("""
          select m.object_id from ouf_udp.csv_member m join ouf_udp.lot_object o on o.urban_object_id=m.object_id
          where m.generation=? and o.visible_hash=?
          """,UUID.class,UUID.fromString(str(applied,"generationRef")),pinned.visibleHash()));
      if(references){
        assertEquals(count,members.size());
        if(sequence==1)original=members;
        else if(sequence==2)withTarget=members;
        else assertEquals(sequence==3?original:withTarget,members);
        int linked=sequence%2==0?count-1:0;
        assertEquals(linked,db.queryForObject("select count(*) from ouf_udp.lot_edge where visible_hash=?",Integer.class,pinned.visibleHash()));
        assertEquals(count-linked,db.queryForObject("select count(*) from ouf_udp.lot_open_link where visible_hash=?",Integer.class,pinned.visibleHash()));
        previous=new LotCsvVersionWireTest.Base(csv,start,applied,claim.event());
        continue;
      }
      int width=1+csv.mapping.get("nodes").size();
      assertEquals(visible*width,members.size());
      assertEquals(visible*(width-1),db.queryForObject("select count(*) from ouf_udp.lot_edge where visible_hash=?",Integer.class,pinned.visibleHash()));
      if(mixed){
        LotOccurrence.verifyOutcome(csv.mapping,labels,claim.event());
        return;
      }
      if(count<10000 && sequence<=2)openData(runtime,lots,claim,csv,members);
      if((objectUrls || cancelAutomatic) && sequence<=2)publicEdition(runtime,lots,claim,csv,sequence);
      if(cancelAutomatic && sequence==2)return;
      if(count<10000 && sequence==2){
        var before=Visibility.approved(previous.csv().mapping);
        assertTrue(before.links().contains("urn:related"));
        var close=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",LotRuntimeTest.TENANT)
            .put("sourceId",source).put("bundleRef",previous.csv().ref).put("number",1).put("baseNumber",0)
            .put("baseHash",before.hash(false)).put("action","CLOSE").put("decisionRef",UUID.randomUUID().toString())
            .put("effectiveAt",OffsetDateTime.now().toString());
        close.set("opened",Visibility.Open.NOTHING.json());
        before.links().clear();
        close.set("open",before.json());
        var visibility=new Visibility(owner.db);
        for(boolean duplicate:List.of(false,true)){
          var receipt=tx.execute(status->visibility.receive(close,hash(close)));
          assertTrue(receipt.get("applied").asBoolean());
          assertEquals(duplicate,receipt.get("duplicate").asBoolean());
        }
      }
      if(count<10000 && sequence>=2)tx.executeWithoutResult(status->{
        var visibility=new Visibility(owner.db);
        assertTrue(visibility.state(visibility.dataSet(LotRuntimeTest.TENANT,source,csv.ref)).open().links().isEmpty());
      });
      if(sequence==1)original=members;
      else if(sequence==2){
        members.retainAll(original);
        assertEquals((count-1)*width,members.size());
      }else assertEquals(original,members);
      if(count>10000)System.out.printf("CHECK to reads including comparison, version %d: %d ms%n",
          sequence,(System.nanoTime()-began)/1000000);
      previous=new LotCsvVersionWireTest.Base(csv,start,applied,claim.event());
      csv.deliveries.clear();
    }
  }

  private void publicEdition(LotRuntimeTest runtime,LotServing lots,LotPromotion.Claim claim,CsvLotFixture csv,int sequence)
      throws Exception {
    var config=OpenDataFixture.config(Map.of("tenant",LotRuntimeTest.TENANT,"object-url-enabled","true",
        "public-base-url",OpenDataObjectTest.ORIGIN,"min-interval",cancelAutomatic?"0s":"1h"));
    var state=new OpenDataState(lots,config);
    var rows=new OpenDataRows(tx,state,runtime.contract,runtime.catalog,runtime.nativeIntake);
    var lake=mock(LakeObjectStoragePort.class);
    var data=new HashMap<String,byte[]>();
    doAnswer(call->{
      data.put(call.getArgument(0),call.<java.io.InputStream>getArgument(1).readAllBytes());
      return null;
    }).when(lake).putOriginal(anyString(),any(),anyLong(),anyString(),anyString());
    when(lake.open(anyString(),isNull())).thenAnswer(call->new java.io.ByteArrayInputStream(data.get(call.getArgument(0))));
    @SuppressWarnings("unchecked")
    org.springframework.beans.factory.ObjectProvider<LakeObjectStoragePort> storage=mock(org.springframework.beans.factory.ObjectProvider.class);
    when(storage.getObject()).thenReturn(lake);
    var worker=new OpenDataWorker(rows,tx,storage);
    var api=new OpenDataPublic(rows,storage);
    var partition=claim.scope().partition();
    if(cancelAutomatic && sequence==2){
      worker.execute(Objects.requireNonNull(worker.claim()));
      return;
    }
    var draft=OpenDataFixture.draft().put("name","set-"+sequence);
    for(var leaf:csv.mapping.get("include")){
      var target=leaf.get("target");
      draft.withArray("columns").addObject().put("node",str(target,"node")).put("iri",str(target,"propertyIri"))
          .put("header",str(leaf,"field"));
    }
    java.util.function.Consumer<String> send=action->tx.executeWithoutResult(status->{
      var now=OpenDataState.head(state.db,partition);
      var event=JSON.createObjectNode().put("tenant",LotRuntimeTest.TENANT).put("sourceId",LotCsvVersionWireTest.SOURCE)
          .put("bundleRef",csv.ref).put("eventId",UUID.randomUUID().toString()).put("decisionRef",UUID.randomUUID().toString())
          .put("effectiveAt",Instant.now().toString()).put("action",action).put("number",now.number()+1)
          .put("baseNumber",now.number()).put("baseHash",str(now.json(false),"stateHash")).putNull("rule").putNull("draftHash");
      if(action.equals("PREPARE"))event.set("rule",draft);
      if(action.equals("APPROVE"))event.put("draftHash",OpenDataState.editions(state.db,partition).stream()
          .filter(OpenDataState.Edition::ready).findFirst().orElseThrow().digest());
      assertTrue(state.receive(event,hash(event),false).path("applied").asBoolean());
    });
    if(cancelAutomatic){
      // The last root is replaced by a new key in the second file.
      var last=db.queryForObject("select object_id from ouf_udp.csv_member where is_root order by origin_pos desc limit 1",UUID.class);
      rows.snapshot.executeWithoutResult(status->{
        var source=OpenDataSource.current(lots,partition,LotRuntimeTest.TENANT);
        var selection=new OpenDataSelection(OpenDataFixture.rule(draft),rows.table(source),config);
        for(var row:rows.rows(source,selection))if(row.id().equals(last))
          draft.withArray("rows").addObject().put("id",last.toString()).put("valueHash",selection.select(row).valueHash()).put("publish",false);
      });
    }
    send.accept("PREPARE");
    worker.prepare(Objects.requireNonNull(worker.claim()));
    send.accept("APPROVE");
    var ids=new HashSet<>(db.queryForList("""
        select object_id from ouf_udp.open_data_object o join ouf_udp.open_data_edition e on o.edition_id=e.id
        where e.partition_id=? and e.state='PUBLISHED'
        """,UUID.class,partition));
    assertFalse(ids.isEmpty());
    if(sequence==1)firstObjects=ids;
    else{
      ids.retainAll(firstObjects);
      assertFalse(ids.isEmpty());
    }
    var id=ids.iterator().next();
    var object=decode(rows.snapshot.execute(status->api.object("set-1",id)));
    assertEquals(state.origin()+"/set-1/oggetti/"+id,str(object,"url"));
    assertEquals(state.origin()+"/set-"+sequence,str(object,"dataset"));
    if(sequence==2){
      assertThrows(org.springframework.dao.DataAccessException.class,()->db.update(
          "update ouf_udp.open_data set stable_slug='set-2' where partition_id=?",partition));
      send.accept("STOP");
      var response=new org.springframework.mock.web.MockHttpServletResponse();
      api.object(new org.springframework.mock.web.MockHttpServletRequest("GET",
          OpenDataPublic.PREFIX+"/set-1/oggetti/"+id),response);
      assertEquals(404,response.getStatus());
      assertEquals("Pagina o file non trovato.",response.getContentAsString());
    }
  }

  private void openData(LotRuntimeTest runtime,LotServing lots,LotPromotion.Claim claim,CsvLotFixture csv,Set<UUID> members){
    var config=OpenDataFixture.config(Map.of("tenant",LotRuntimeTest.TENANT));
    var rows=new OpenDataRows(tx,new OpenDataState(lots,config),runtime.contract,runtime.catalog,runtime.nativeIntake);
    var draft=OpenDataFixture.draft();
    for(var leaf:csv.mapping.get("include")){
      var target=leaf.get("target");
      draft.withArray("columns").addObject().put("node",str(target,"node")).put("iri",str(target,"propertyIri"))
          .put("header",str(leaf,"field"));
    }
    rows.snapshot.executeWithoutResult(status->{
      var source=OpenDataSource.current(lots,claim.scope().partition(),LotRuntimeTest.TENANT);
      var files=new OpenDataFiles(config,OpenDataFixture.rule(draft),rows.table(source));
      var outputs=new EnumMap<OpenDataFiles.Format,java.io.OutputStream>(OpenDataFiles.Format.class);
      for(var format:OpenDataFiles.Format.values())outputs.put(format,new java.io.ByteArrayOutputStream());
      assertDoesNotThrow(()->files.write(rows.rows(source,files.selection),source.generation().roots(),
          source.generation().heldRows(),outputs));
      for(var format:List.of(OpenDataFiles.Format.ttl,OpenDataFiles.Format.jsonld)){
        String content=outputs.get(format).toString();
        assertTrue(content.contains("urn:related"));
        for(var id:members)assertTrue(content.contains(OpenDataFixture.BASE+"/items#"+id),format+" "+id);
      }
    });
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
