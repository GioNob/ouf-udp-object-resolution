package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistV2Test.vector;
import static it.comune.trieste.ouf.udp.CodelistV2FlowTest.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
@Transactional
class CodelistV2PostgresTest extends LotPostgresContext {
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;

  private CodelistFetch worker(PublishedRuntimeConfiguration owner){
    var worker=new CodelistFetch(db,tx,owner);
    worker.v2Enabled=true;
    return worker;
  }

  @Test void csvDependencyExpansionRequiresV2AndUnchangedPolicy()throws Exception{
    // Run the migration's eligibility predicate against isolated origin and target leaves.
    String sql;
    try(var resource=getClass().getResourceAsStream("/db/lot/V61__codelist_v2_csv_dependencies.sql")){
      sql=new String(Objects.requireNonNull(resource).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8);
    }
    var predicate=sql.substring(sql.indexOf("and exists(select from jsonb_array_elements(origin.bundle"));
    var query="""
        select count(*) from (values ('code','{"contract":"ouf.codelist.value.v2"}'::jsonb)) s(field,proof)
        cross join (values (cast(:origin as jsonb))) origin(bundle)
        cross join (values (cast(:target as jsonb))) leaf(value)
        where true
        """+predicate;
    var origin=(ObjectNode)candidate(vector("10-time")).get("mapping");
    ((ObjectNode)origin.get("source")).put("mode","CSV");
    var prior=(ObjectNode)origin.at("/include/0");
    prior.put("dataAccessLabel","OPEN").put("policyRef","same");
    var target=prior.deepCopy();
    prior.putArray("dependsOn");
    assertEquals(1,db.sql(query).param("origin",origin.toString()).param("target",target.toString()).query(Integer.class).single());
    target.put("policyRef","other");
    assertEquals(0,db.sql(query).param("origin",origin.toString()).param("target",target.toString()).query(Integer.class).single());
    target.put("policyRef","same");
    ((ObjectNode)target.get("codelist")).put("contract","ouf.codelist.rule.v1");
    assertEquals(0,db.sql(query).param("origin",origin.toString()).param("target",target.toString()).query(Integer.class).single());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void publicationCanChangeIdButNotSchemeOrCriteria(boolean third)throws Exception{
    String sql;
    try(var resource=getClass().getResourceAsStream("/db/lot/V62__codelist_v3_recheck.sql")){
      sql=new String(Objects.requireNonNull(resource).readAllBytes(),java.nio.charset.StandardCharsets.UTF_8);
    }
    var query="""
        select count(*) from (values ('code',cast(:proof as jsonb),'old',:checked,:iri,'A')) s(field,proof,family,checked_hash,iri,bundle_ref)
        cross join (values (cast(:origin as jsonb),'A')) origin(bundle,bundle_ref)
        cross join (values ('{"configRevision":2}'::jsonb,'B')) t(bundle,bundle_ref)
        cross join (values (cast(:target as jsonb))) leaf(value)
        """+sql.substring(sql.indexOf("where leaf.value"));
    var v=third?CodelistV3Test.vector("08-intersection"):vector("08-intersection");
    var origin=(ObjectNode)candidate(v).get("mapping");
    origin.put("configRevision",1);
    ((ObjectNode)origin.get("source")).put("mode","CSV");
    var prior=(ObjectNode)origin.at("/include/0");
    prior.put("dataAccessLabel","OPEN");
    var target=prior.deepCopy();
    var rule=(ObjectNode)target.at("/codelist/rule");
    rule.put("ruleId","urn:rule:new").put("edition","8").put("generation","urn:g:new").put("indexHash",hash("new"));
    ((ObjectNode)target.get("codelist")).put("ruleHash",hash(rule));
    java.util.function.BiFunction<ObjectNode,String,Integer> eligible=(leaf,checked)->db.sql(query)
        .param("proof",v.at("/cases/1/expected").toString()).param("checked",checked)
        .param("iri",str(prior.get("target"),"propertyIri")).param("origin",origin.toString())
        .param("target",leaf.toString()).query(Integer.class).single();
    String old=str(prior.get("codelist"),"ruleHash");
    assertEquals(1,eligible.apply(target,old));
    assertEquals(0,eligible.apply(target,hash(rule)));
    var routes=(com.fasterxml.jackson.databind.node.ArrayNode)rule.get("routes");
    routes.add(routes.remove(0));
    assertEquals(1,eligible.apply(target,old));
    var other=target.deepCopy();
    ((ObjectNode)other.at("/codelist/rule/target")).put("schemeIri","urn:other");
    assertEquals(0,eligible.apply(other,old));
    ((ObjectNode)rule.at("/routes/1")).put("criterion","LABEL");
    assertEquals(0,eligible.apply(target,old));

    var typed=third?CodelistV3Test.vector("02-identifier"):vector("02-identifier");
    var original=typed.at("/published/rule");
    var changed=original.deepCopy();
    ((ObjectNode)changed.at("/routes/0/identifierType")).put("predicate","urn:other");
    assertFalse(db.sql("""
        select ouf_udp.codelist_route_criteria(cast(:a as jsonb)) =
               ouf_udp.codelist_route_criteria(cast(:b as jsonb))
        """).param("a",original.toString()).param("b",changed.toString()).query(Boolean.class).single());
  }

  @Test void evidenceLimitSurvivesRestartAndNewPinCanFetch()throws Exception{
    var v=vector("01-lexical");
    var q=CodelistArtifacts.request(candidate(v).get("mapping"),"evidence",hash(v.get("evidence")));
    q.putArray("extensions").add(CodelistV2.V2);
    var scope=JSON.createObjectNode();
    for(var k:List.of("tenant","sourceId","bundleRef"))scope.put(k,UUID.randomUUID().toString());
    var owner=mock(PublishedRuntimeConfiguration.class);
    var route=CodelistExchange.ARTIFACT_U_evidence;
    var answer=new Source(v).get(route,q,null);
    when(owner.codelist(route,q)).thenThrow(new CodelistV2.Limit()).thenReturn(answer);
    assertThrows(CodelistV2.Limit.class,()->worker(owner).scoped(scope).get(route,q,null));
    worker(owner).tick();
    assertThrows(CodelistV2.Limit.class,()->worker(owner).scoped(scope).get(route,q,null));
    verify(owner,times(1)).codelist(route,q);
    scope.put("bundleRef",UUID.randomUUID().toString());
    assertEquals(answer,worker(owner).scoped(scope).get(route,q,null));
    verify(owner,times(2)).codelist(route,q);
  }

  @Test void restartBackoffAndOneOpenIncidentUntilSuccess()throws Exception{
    var v=vector("01-lexical");
    var q=CodelistArtifacts.indexRequest(v.at("/published/rule"),-1);
    q.putArray("extensions").add(CodelistV2.V2);
    var scope=JSON.createObjectNode().put("bundleRef",UUID.randomUUID().toString());
    for(var k:List.of("tenant","sourceId"))scope.set(k,v.get("receipt").get(k));
    var route=CodelistExchange.MANIFEST_U;
    var answer=new Source(v).get(route,q,null);
    var calls=new AtomicInteger();
    var owner=mock(PublishedRuntimeConfiguration.class);
    when(owner.codelist(any(),any())).thenAnswer(call->{
      if(calls.incrementAndGet()<3)throw PublicationAccessFailure.codelist(503,"7200",java.time.Instant.now());
      return answer;
    });
    assertThrows(PublicationAccessFailure.class,()->worker(owner).scoped(scope).get(route,q,null));
    assertThrows(PublicationAccessFailure.class,()->worker(owner).scoped(scope).get(route,q,null));
    assertEquals(1,calls.get());
    assertEquals(1,db.sql("""
        update ouf_udp.codelist_fetch set started=clock_timestamp()-interval '26 hours',attempts=127,total=127,
          due=clock_timestamp()-interval '1 minute' where request=cast(:q as jsonb)
          and due>clock_timestamp()+interval '1 hour' and state='READY'
        """).param("q",q.toString()).update());
    worker(owner).tick();
    assertEquals(2,calls.get());
    worker(owner).tick();
    assertEquals(2,calls.get());
    assertEquals(1,db.sql("""
        update ouf_udp.codelist_fetch f set due=clock_timestamp()-interval '1 minute'
        from ouf_udp.codelist_incident i where f.id=i.incident_key and i.status='OPEN'
          and f.total=128 and f.session_no=1 and f.probes=0 and f.state='READY'
          and f.request=cast(:q as jsonb) and f.due>clock_timestamp()+interval '1 hour'
        """).param("q",q.toString()).update());
    worker(owner).tick();
    assertTrue(answer.equals(worker(owner).scoped(scope).get(route,q,null)));
    assertEquals(3,calls.get());
    assertEquals(1,db.sql("""
        select count(*) from ouf_udp.codelist_incident i join ouf_udp.codelist_fetch f on f.id=i.incident_key
        where f.request=cast(:q as jsonb) and i.status='RESOLVED' and f.total=129 and f.probes=0
        """).param("q",q.toString()).query(Integer.class).single());
  }

  @Test void malformedPageAndIntegrityRetryThenNewCheckReopensClosedVersion()throws Exception{
    var v=vector("01-lexical");
    var q=CodelistArtifacts.indexRequest(v.at("/published/rule"),0);
    q.putArray("extensions").add(CodelistV2.V2);
    var scope=JSON.createObjectNode();
    for(var k:List.of("tenant","sourceId","bundleRef"))scope.put(k,UUID.randomUUID().toString());
    var owner=mock(PublishedRuntimeConfiguration.class);
    var route=CodelistExchange.PAGE_U;
    var pin=v.at("/manifest/pages/0");
    var page=v.at("/pages/0");
    ObjectNode forged=page.deepCopy();
    ((ObjectNode)forged.at("/concepts/0")).put("iri","urn:test:other");
    when(owner.codelist(route,q)).thenReturn(JSON.createObjectNode(),forged)
        .thenThrow(PublicationAccessFailure.codelistV2(410,null,java.time.Instant.now())).thenReturn(page);
    assertThrows(PublicationAccessFailure.class,()->worker(owner).scoped(scope).get(route,q,pin));
    assertEquals(1,db.sql("""
        update ouf_udp.codelist_fetch set due=clock_timestamp()-interval '1 second'
        where request=cast(:q as jsonb) and state='READY' and attempts=1 and response is null
        """).param("q",q.toString()).update());
    worker(owner).tick();
    assertEquals(1,db.sql("""
        update ouf_udp.codelist_fetch f set due=clock_timestamp()-interval '1 second'
        from ouf_udp.codelist_incident i where f.id=i.incident_key and i.status='OPEN'
          and f.request=cast(:q as jsonb) and f.state='READY' and f.total=2
          and f.due>clock_timestamp()+interval '14 minutes' and f.response is null
        """).param("q",q.toString()).update());
    worker(owner).tick();
    worker(owner).tick();
    verify(owner,times(3)).codelist(route,q);
    assertTrue(page.equals(worker(owner).scoped(scope).get(route,q,pin)));
    assertEquals(1,db.sql("""
        select count(*) from ouf_udp.codelist_fetch f join ouf_udp.codelist_incident i on i.incident_key=f.id
        where f.request=cast(:q as jsonb) and f.state='VERIFIED' and f.session_no=2 and f.total=4 and i.status='RESOLVED'
        """).param("q",q.toString()).query(Integer.class).single());
  }

  @Test void readingsNobodyWantsAnyMoreLeaveTheirPlace()throws Exception{
    var v=vector("01-lexical");
    var q=CodelistArtifacts.indexRequest(v.at("/published/rule"),-1);
    q.putArray("extensions").add(CodelistV2.V2);
    var route=CodelistExchange.MANIFEST_U;
    var answer=new Source(v).get(route,q,null);
    java.util.function.Supplier<ObjectNode> publication=()->{
      var scope=JSON.createObjectNode();
      for(var k:List.of("tenant","sourceId","bundleRef"))scope.put(k,UUID.randomUUID().toString());
      return scope;
    };
    var away=mock(PublishedRuntimeConfiguration.class);
    when(away.codelist(any(),any())).thenThrow(PublicationAccessFailure.network());
    for(int i=0;i<16;i++)
      assertThrows(PublicationAccessFailure.class,()->worker(away).scoped(publication.get()).get(route,q,null));
    verify(away,times(16)).codelist(any(),any());
    var owner=mock(PublishedRuntimeConfiguration.class);
    when(owner.codelist(any(),any())).thenReturn(answer);
    var wanted=publication.get();
    // All the places are in use: the reading waits, without being asked for.
    assertThrows(PublicationAccessFailure.class,()->worker(owner).scoped(wanted).get(route,q,null));
    verifyNoInteractions(owner);
    // A reading in progress keeps its place, whatever its age.
    db.sql("update ouf_udp.codelist_fetch set started=clock_timestamp()-interval '3 days'").update();
    db.sql("update ouf_udp.codelist_fetch set state='RUNNING',lease_until=clock_timestamp()+interval '1 minute' where response is null").update();
    assertThrows(PublicationAccessFailure.class,()->worker(owner).scoped(wanted).get(route,q,null));
    db.sql("update ouf_udp.codelist_fetch set state='READY',lease_until=null where state='RUNNING'").update();
    assertEquals(answer,worker(owner).scoped(wanted).get(route,q,null));
    // The old ones are still tried, one at a time.
    db.sql("update ouf_udp.codelist_fetch set due=clock_timestamp()-interval '1 second' where state='READY'").update();
    worker(owner).tick();
    verify(owner,times(2)).codelist(any(),any());
  }

  @Test void withdrawalDuringPausePreventsDispatch()throws Exception{
    var v=vector("01-lexical");
    var q=CodelistArtifacts.indexRequest(v.at("/published/rule"),-1);
    q.putArray("extensions").add(CodelistV2.V2);
    var scope=JSON.createObjectNode();
    for(var k:List.of("tenant","sourceId","bundleRef"))scope.put(k,UUID.randomUUID().toString());
    var owner=mock(PublishedRuntimeConfiguration.class);
    var calls=new AtomicInteger();
    when(owner.codelist(any(),any())).thenAnswer(call->{calls.incrementAndGet();throw PublicationAccessFailure.network();});
    assertThrows(PublicationAccessFailure.class,()->worker(owner).scoped(scope).get(CodelistExchange.MANIFEST_U,q,null));
    db.sql("""
        insert into ouf_udp.lot_control(producer,event_id,tenant_id,source_id,bundle_ref,kind,body_hash,source_seq,version_id,effective_at)
        values('ONBOARDING',gen_random_uuid(),:t,:s,:r,'withdrawal',:h,1,gen_random_uuid(),clock_timestamp())
        """).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId")).param("r",str(scope,"bundleRef"))
        .param("h",hash(scope)).update();
    db.sql("update ouf_udp.codelist_fetch set due=clock_timestamp()-interval '1 minute' where request=cast(:q as jsonb)")
        .param("q",q.toString()).update();
    worker(owner).tick();
    assertEquals(1,calls.get());
    assertEquals(1,db.sql("select count(*) from ouf_udp.codelist_fetch where request=cast(:q as jsonb) and state='INVALID'")
        .param("q",q.toString()).query(Integer.class).single());
  }

  @Test void onlyDoubtsHavePendingGroupsWhileNegativesRemainRecheckable()throws Exception{
    checkPendingGroups(true);
  }

  @Test void missingDependencyNeverOpensV2PendingWithV3Off()throws Exception{
    checkPendingGroups(false);
  }

  private void checkPendingGroups(boolean third)throws Exception{
    var v=third?CodelistV3Test.vector("08-intersection"):vector("08-intersection");
    var reader=CodelistV2Test.reader(v);
    var repo=new CodelistPendingRepository(db,Base64.getEncoder().encodeToString(new byte[32]));
    String partition=UUID.randomUUID().toString();
    db.sql("insert into ouf_udp.lot_partition(id) values(:p)").param("p",partition).update();
    var b=(ObjectNode)candidate(v).get("mapping");
    var scope=(ObjectNode)b.get("scope");
    ((ObjectNode)b.get("source")).put("mode","CSV").putObject("unitProfileRef").put("unitRef",partition);
    b.put("contract","ouf.mapping-bundle.v1");
    ((ObjectNode)b.get("model")).put("contract","ouf.row-model.v2");
    String ref=UUID.randomUUID().toString();
    scope.put("bundleRef",ref);
    b.put("configRevision",1).put("bundleHash",unsigned(b,"bundleHash"));
    db.sql("""
        insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
        values(:r,:t,:s,cast(:b as jsonb),'ouf.lot-outcome.v1')
        """).param("r",ref).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId")).param("b",b.toString()).update();
    db.sql("insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot) values(:r,:p,:r,'{}')")
        .param("r",ref).param("p",partition).update();
    db.sql("""
        insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document)
        values(:r,:r,:p,:i,'{}')
        """).param("r",ref).param("p",partition).param("i",1).update();
    var items=new ArrayList<LotGraph.Contribution>();
    for(var c:v.get("cases")){
      var proof=reader.resolve(c.get("input"));
      var raw=JSON.createObjectNode();
      for(var cell:c.get("input"))raw.set(str(cell,"field"),cell.get("original"));
      var p=JSON.createObjectNode().put("handoffId",UUID.randomUUID().toString()).put("ingestionRunId",ref);
      p.putObject("lotOccurrence").put("node",str(proof.get("target"),"node")).put("group","g")
          .put("step",0).put("ordinal",items.size()).putArray("indices");
      String property=str(proof.get("target"),"propertyIri");
      p.putObject("codeResolutions").set(property,proof);
      var canonical=p.putObject("canonicalPayload");
      if(proof.has("iri"))canonical.set(property,proof.get("iri"));
      items.add(new LotGraph.Contribution(UUID.randomUUID(),p,raw));
    }
    repo.promote(b,partition,ref,items);
    repo.promote(b,partition,ref,items);
    if(!third){
      assertEquals(1,db.sql("""
          select count(*) from ouf_udp.codelist_property_state s
          left join ouf_udp.codelist_pending_occurrence o on s.id=o.property_id
          where s.visible_hash=:ref and s.proof->>'reason'='FIELD_MISSING'
            and s.code_key is null and o.id is null
          """).param("ref",ref).query(Integer.class).single());
      assertEquals(2,db.sql("""
          select count(*) from ouf_udp.codelist_property_state s
          join ouf_udp.codelist_pending_occurrence o on s.id=o.property_id
          where s.visible_hash=:ref and o.pending_id is not null
          """).param("ref",ref).query(Integer.class).single());
      return;
    }
    var states=db.sql("""
        select s.proof->>'class' kind,o.pending_id is not null pending,
          s.proof->'alternatives' alternatives,o.reason=s.proof->>'reason' consistent
        from ouf_udp.codelist_property_state s join ouf_udp.codelist_pending_occurrence o on s.id=o.property_id
        where s.visible_hash=:ref order by kind
        """).param("ref",ref).query().listOfRows();
    assertEquals(2,states.size());
    assertEquals("DOUBT",states.getFirst().get("kind"));
    assertEquals(true,states.getFirst().get("pending"));
    assertEquals(true,states.getFirst().get("consistent"));
    assertNotNull(states.getFirst().get("alternatives"));
    assertEquals("NEGATIVE",states.getLast().get("kind"));
    assertEquals(false,states.getLast().get("pending"));
  }

  @Test void publishedPageNamesUseOnlyTheInstalledPublication(@org.junit.jupiter.api.io.TempDir java.nio.file.Path directory)
      throws Exception{
    var v=PublishedNamesTest.vector(true);
    ((ObjectNode)v.at("/pages/0/concepts/0")).putArray("labels").addObject()
        .put("kind","PREF").put("language","it").put("value","Nome ufficiale");
    PublishedNamesTest.seal(v);
    var b=PublishedNamesTest.bundle(v,"record urn:p");
    var scope=b.get("scope");
    var request=PublishedDataTest.selector().put("contract",CsvLinks.CONTRACT)
        .put("sourceId",str(scope,"sourceId"));
    String ref=str(request,"publicationRef");
    b.put("contract","ouf.mapping-bundle.v1").put("configRevision",1);
    ((ObjectNode)b.get("model")).put("contract","ouf.row-model.v2");
    ((ObjectNode)scope).put("bundleRef",ref);
    b.put("bundleHash",unsigned(b,"bundleHash"));
    db.sql("""
        insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
        values(:r,:t,:s,cast(:b as jsonb),'ouf.lot-outcome.v1')
        """).param("r",ref).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId")).param("b",b.toString()).update();
    var page=PublishedNamesTest.page(request);
    PublishedNamesTest.property(page.at("/items/0"),"record","urn:p",v.at("/pages/0/concepts/0/iri").textValue());
    var labels=new ConceptLabels(db,PublishedNamesTest.cache(directory,v));
    var named=page.deepCopy();
    labels.publishedNames(named,str(scope,"tenant"),str(scope,"sourceId"));
    assertEquals("Nome ufficiale",named.at("/items/0/properties/0/labels/0/label").textValue());
    // Neither another tenant, nor another source, nor another publication can lend a name.
    for(int i=0;i<3;i++){
      var other=page.deepCopy();
      if(i==2)other.put("publicationRef","other:1:"+hash("other"));
      labels.publishedNames(other,i==0?"other":str(scope,"tenant"),i==1?"other":str(scope,"sourceId"));
      assertFalse(other.at("/items/0/properties/0").has("labels"));
    }
  }

  @Test void immutableGenerationStoresPeriodAndSeparateStableTriple()throws Exception{
    var v=vector("10-time");
    var reader=CodelistV2Test.reader(v);
    var repo=new CodelistPendingRepository(db,Base64.getEncoder().encodeToString(new byte[32]));
    String partition=UUID.randomUUID().toString();
    db.sql("insert into ouf_udp.lot_partition(id) values(:p)").param("p",partition).update();
    var b=(ObjectNode)candidate(v).get("mapping");
    var scope=(ObjectNode)b.get("scope");
    ((ObjectNode)b.get("source")).put("mode","CSV").putObject("unitProfileRef").put("unitRef",partition);
    b.put("contract","ouf.mapping-bundle.v1");
    ((ObjectNode)b.get("model")).put("contract","ouf.row-model.v2");
    String first=null;
    int count=0;
    for(int i=1;i<=2;i++){
      String ref=UUID.randomUUID().toString();
      if(first==null)first=ref;
      scope.put("bundleRef",ref);
      b.put("configRevision",i).put("bundleHash",unsigned(b,"bundleHash"));
      db.sql("""
          insert into ouf_udp.lot_profile(bundle_ref,tenant_id,source_id,bundle,outcome_contract)
          values(:r,:t,:s,cast(:b as jsonb),'ouf.lot-outcome.v1')
          """).param("r",ref).param("t",str(scope,"tenant")).param("s",str(scope,"sourceId")).param("b",b.toString()).update();
      db.sql("insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot) values(:r,:p,:r,'{}')")
          .param("r",ref).param("p",partition).update();
      db.sql("""
          insert into ouf_udp.lot_generation(visible_hash,candidate_id,partition_id,seq,document)
          values(:r,:r,:p,:i,'{}')
          """).param("r",ref).param("p",partition).param("i",i).update();
      var items=new ArrayList<LotGraph.Contribution>();
      for(var c:v.get("cases")){
        var proof=reader.resolve(c.get("input"));
        if(!proof.has("stableIri"))continue;
        var raw=JSON.createObjectNode();
        for(var cell:c.get("input"))raw.set(str(cell,"field"),cell.get("original"));
        var p=JSON.createObjectNode().put("handoffId",UUID.randomUUID().toString()).put("ingestionRunId",ref);
        p.putObject("lotOccurrence").put("node",str(proof.get("target"),"node")).put("group","g")
            .put("step",0).put("ordinal",items.size()).putArray("indices");
        String property=str(proof.get("target"),"propertyIri");
        p.putObject("codeResolutions").set(property,proof);
        p.putObject("canonicalPayload").set(property,proof.get("iri"));
        items.add(new LotGraph.Contribution(UUID.randomUUID(),p,raw));
      }
      count=items.size();
      repo.promote(b,partition,ref,items);
      repo.promote(b,partition,ref,items);
    }
    assertTrue(count>0);
    assertEquals(count,db.sql("""
        select count(*) from ouf_udp.codelist_property_state where visible_hash=:h and bundle_ref=:h
          and proof->>'stableIri'<>proof->>'iri' and proof->>'stableSource' is not null
          and proof->>'stablePredicate' is not null and proof->>'referenceDate' is not null
          and jsonb_array_length(proof->'routesUsed')>0 and context->>'edition'=:edition
          and context->>'indexHash'=proof->>'indexHash' and proof->>'ruleHash'=:rule
        """).param("h",first).param("edition",v.at("/manifest/edition").textValue())
        .param("rule",v.at("/published/ruleHash").textValue()).query(Integer.class).single());
  }
}
