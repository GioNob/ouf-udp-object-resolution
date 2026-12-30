package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.nio.charset.StandardCharsets;
import java.security.cert.X509Certificate;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
class LotHeadPostgresTest extends LotPostgresContext {
  @Autowired org.springframework.beans.factory.config.AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository lakes;
  LotRuntimeTest fixture;
  LotHead head;
  private LotHeadApi api;
  private LotCompatibility compatibility;
  private RuntimeIntakeAuthorization auth;
  private ObjectNode query;

  @BeforeEach void setup() throws Exception {
    assertThat(db.sql("select postgis_full_version()").query(String.class).single()).contains("POSTGIS");
    auth=new RuntimeIntakeAuthorization(TENANT,client("INGESTION"));
    auth.onboardingWorkload=client("ONBOARDING");
    auth.authorizationWorkload=client("AUTHORIZATION");
    auth.issuer="https://issuer.example.invalid";
    auth.audience="udp-synthetic";
    auth.onboardingCertificate=RuntimeIntakeAuthorization.fingerprint(certificate("ONBOARDING"));
    auth.authorizationCertificate=RuntimeIntakeAuthorization.fingerprint(certificate("AUTHORIZATION"));
    auth.ingestionCertificate=RuntimeIntakeAuthorization.fingerprint(certificate("INGESTION"));
    head=new LotHead(db,tx,auth);
    head.enabled=true;
    head.partitionKey=str(LotContractTest.vector("esempi/esito").get("lot"),"partitionKey");
    fixture=new LotRuntimeTest();
    beans.autowireBean(fixture);
    fixture.setup(head);
    compatibility=new LotCompatibility(auth,fixture.contract,fixture.owner,db,tx);
    compatibility.head=head;
    api=new LotHeadApi(auth,head);
    query=JSON.createObjectNode().put("partitionKey",head.partitionKey);
    query.set("scope",BUNDLE.get("scope"));
  }

  // Advance just the technical clock. The independent owner decisions remain live.
  private void advanceCheckDay(){
    tx.executeWithoutResult(status->{
      for(String table:List.of("lot_attestation","lot_installation","lot_install_request","lot_check_generation")){
        db.sql("alter table ouf_udp."+table+" disable trigger "+table+"_immutable").update();
        db.sql("update ouf_udp."+table+" set "+switch(table){
          case "lot_installation" -> "installed_at=installed_at-interval '25 hours'";
          case "lot_install_request" -> """
              created_at=created_at-interval '25 hours',
              attestations=jsonb_set(jsonb_set(attestations,'{0,expiresAt}',
                to_jsonb((attestations#>>'{0,expiresAt}')::timestamptz-interval '25 hours')),
                '{1,expiresAt}',to_jsonb((attestations#>>'{1,expiresAt}')::timestamptz-interval '25 hours'))
              """;
          default -> "expires_at=expires_at-interval '25 hours'";
        }).update();
        db.sql("alter table ouf_udp."+table+" enable trigger "+table+"_immutable").update();
      }
    });
  }

  private JsonNode renew() throws Exception {
    return proof(fixture.gate.checkMapping(JSON.writeValueAsBytes(fixture.checkedCandidate),new MockHttpServletRequest()));
  }

  @Test void renewedIngestionReadsTheSamePersistedHead() throws Exception {
    var promoted=promoteEmpty();
    auth.ingestionCertificate=RuntimeIntakeAuthorization.fingerprint(RuntimeIntakeAuthorizationTest.leaf("primo"));
    for(String name:List.of("primo","altro-ruolo","altra-installazione","rinnovato")){
      var r=request("INGESTION",scope("INGESTION","head"),query);
      r.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{RuntimeIntakeAuthorizationTest.leaf(name)});
      var result=api.read("INGESTION",r);
      if(name.equals("primo") || name.equals("rinnovato"))
        assertThat(str(proof(result),"visibleHash")).isEqualTo(visible(promoted));
      else assertThat(status(result)).isEqualTo(403);
    }
  }

  @Test void continuityBeforeGrantAcrossTwoExpiriesAndRestart() throws Exception {
    assertThat(db.sql("select bundle_ref from ouf_udp.lot_model where successor is null").query(String.class).list())
        .containsExactly(str(BUNDLE.get("scope"),"bundleRef"));
    var vectors=LotHeadTest.continuity();
    var previous=promoteEmpty();
    for(String day:List.of("second","third")){
      var sample=vectors.get(day);
      var base=sample.at("/request/base");
      advanceCheckDay();
      for(var waiting:List.of(readHead("INGESTION",query),installed("ONBOARDING",fixture.installedQuery))){
        assertThat(status(waiting)).isEqualTo(503);
        assertThat(waiting.getHeaders().getFirst("Retry-After")).isEqualTo("5");
      }
      var check=renew();
      assertThat(check.get("attestationRef")).isEqualTo(fixture.installedQuery.get("attestationRef"));
      assertThat(check.get("consumer")).isEqualTo(sample.at("/checks/1/consumer"));
      assertThat(check.get("compatible")).isEqualTo(sample.at("/checks/1/compatible"));
      assertThat(db.sql("select count(*) from ouf_udp.lot_check_generation").query(Long.class).single())
          .isEqualTo(base.get("sequenceNo").longValue());
      var restarted=new LotHead(db,tx,auth);
      restarted.enabled=true;
      restarted.partitionKey=head.partitionKey;
      api=new LotHeadApi(auth,restarted);
      compatibility.head=restarted;
      for(String reader:List.of("ONBOARDING","AUTHORIZATION","INGESTION")){
        if(!reader.equals("INGESTION"))
          assertThat(proof(installed(reader,fixture.installedQuery))).isEqualTo(fixture.installedQuery.deepCopy()
              .put("state",str(vectors.get("installedReply"),"state")));
        var result=proof(readHead(reader,query));
        assertThat(result.get("sequenceNo").longValue()).isEqualTo(base.get("sequenceNo").longValue());
        assertThat(result.get("lotId")).isEqualTo(previous.at("/lot/lotId"));
        assertThat(result.get("ingestionRunId")).isEqualTo(previous.at("/lot/ingestionRunId"));
        assertThat(str(result,"visibleHash")).isEqualTo(visible(previous));
      }
      assertThat(status(installed("ONBOARDING",fixture.installedQuery.deepCopy().put("candidateHash",hash("other"))))).isEqualTo(403);
      // Use the vector's lot identities with the local compiled mapping and its actual visible hash.
      var lot=sample.at("/request/lot");
      var next=outcome(lot.get("sequenceNo").intValue(),visible(previous));
      ((ObjectNode)next.get("lot")).put("lotId",str(lot,"lotId")).put("ingestionRunId",str(lot,"ingestionRunId"));
      empty(next);
      fixture.event.setAll(next);
      fixture.recheck("APPROVED");
      assertThat(fixture.intake.accept(next,false,null)).isNotNull();
      fixture.worker.tick();
      assertThat(str(proof(readHead("INGESTION",query)),"visibleHash")).isEqualTo(visible(next));
      previous=next;
    }
  }

  @Test void anotherCandidateCannotRenewTheInstalledOne() throws Exception {
    advanceCheckDay();
    var other=fixture.checkedCandidate.deepCopy();
    ((ObjectNode)other.at("/publication/syncProfile")).put("pollInterval","PT2M");
    var publication=other.get("publication");
    var pins=fixture.owner.lotPublication(BUNDLE);
    when(fixture.owner.lotCandidate(BUNDLE,publication)).thenReturn(new PublishedRuntimeConfiguration.Profiles(
        LotIntake.map(publication),null,pins.materialization(),null));
    assertThatThrownBy(()->fixture.gate.checkMapping(JSON.writeValueAsBytes(other),new MockHttpServletRequest()))
        .isInstanceOf(ResponseStatusException.class).hasMessageContaining("409");
    assertThat(db.sql("select count(*) from ouf_udp.lot_check_generation").query(Long.class).single()).isZero();
    assertThat(status(installed("ONBOARDING",fixture.installedQuery.deepCopy().put("candidateHash",hash(other))))).isEqualTo(403);
    assertThat(status(readHead("INGESTION",query))).isEqualTo(503);
  }

  @Test void concurrentChecksShareOneGenerationAndWithdrawalWins() throws Exception {
    advanceCheckDay();
    var start=new CyclicBarrier(2);
    Callable<JsonNode> check=()->{start.await(10,TimeUnit.SECONDS);return renew();};
    var pool=Executors.newFixedThreadPool(2);
    try{
      var first=pool.submit(check);
      var second=pool.submit(check);
      assertThat(first.get(15,TimeUnit.SECONDS)).isEqualTo(second.get(15,TimeUnit.SECONDS));
    }finally{pool.shutdownNow();}
    assertThat(db.sql("select count(*) from ouf_udp.lot_check_generation").query(Long.class).single()).isOne();
    var withdrawal=fixture.installedQuery.deepCopy().retain("tenant","sourceId","bundleRef")
        .put("eventId",UUID.randomUUID().toString()).put("sequence",1)
        .put("version",UUID.randomUUID().toString()).put("effectiveAt",OffsetDateTime.now().toString());
    assertThat(status(fixture.deliver("onboarding","withdrawals",withdrawal))).isEqualTo(200);
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    advanceCheckDay();
    assertThatThrownBy(this::renew).isInstanceOf(ResponseStatusException.class);
    assertThat(status(installed("AUTHORIZATION",fixture.installedQuery))).isEqualTo(403);
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
  }

  @Test void renewedInstallationAfterAbsentStillNeedsTheOwnerAndBothDecisions() throws Exception {
    fixture.setupPending(head,true);
    fixture.recheck("APPROVED");
    fixture.gate.installNext();
    assertThat(status(installed("ONBOARDING",fixture.installedQuery))).isEqualTo(200);
    assertThat(status(readHead("INGESTION",query))).isEqualTo(200);
    assertThat(status(fixture.deliver("authorization","decisions",fixture.grant("AUTHORIZATION",2,true,"UDP")))).isEqualTo(200);
    assertThat(status(installed("ONBOARDING",fixture.installedQuery))).isEqualTo(403);
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
  }

  @Test void originAndThreePromotionsWithEarlyCompleteAndUnchangedRevision() throws Exception {
    for(String reader:List.of("INGESTION","ONBOARDING","AUTHORIZATION")){
      var response=readHead(reader,query);
      assertThat(response.getHeaders().getCacheControl()).isEqualTo("no-store");
      assertThat(proof(response)).isEqualTo(query.deepCopy().put("sequenceNo",0)
          .putNull("lotId").putNull("ingestionRunId").putNull("outcomeHash").putNull("visibleHash"));
    }

    String base=null;
    for(int sequence=1;sequence<=3;sequence++){
      var outcome=outcome(sequence,base);
      var deliveries=sequence==3?empty(outcome):fixture.deliveries(outcome);
      var first=fixture.intake.accept(outcome,false,null);
      assertThat(first.duplicate()).isFalse();
      assertThat(fixture.intake.accept(outcome,false,null)).isEqualTo(new LotIntake.Ack(first.ref(),true));
      assertThat(current()).isEqualTo(sequence==1?0:1);
      if(sequence==1)assertThat(status(readHead("INGESTION",query))).isEqualTo(503);
      else assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(base);
      if(!deliveries.isEmpty())assertThat(fixture.worker.claim()).isNull();
      for(var delivery:deliveries){
        String key=str(delivery.get("item"),"handoffId");
        var ack=fixture.intake.accept(delivery,true,key);
        assertThat(fixture.intake.accept(delivery,true,key)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
      }
      if(sequence==1)promoteWithTwoWorkers();
      else fixture.worker.tick();
      base=visible(outcome);
      var result=proof(readHead("INGESTION",query));
      assertThat(result).isEqualTo(query.deepCopy().put("sequenceNo",(long)sequence)
          .put("lotId",str(outcome.get("lot"),"lotId")).put("ingestionRunId",str(outcome.get("lot"),"ingestionRunId"))
          .put("outcomeHash",str(outcome,"outcomeHash")).put("visibleHash",base));
      assertThat(current()).isOne();
      assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isEqualTo(sequence);
      long finals=db.sql("select count(*) from ouf_udp.lot_final where ingestion_run_id=:run")
          .param("run",str(outcome.get("lot"),"ingestionRunId")).query(Long.class).single();
      assertThat(finals).isEqualTo(deliveries.size());
      if(sequence==2)assertThat(db.sql("select count(*) from ouf_udp.lot_final where ingestion_run_id=:run and outcome='DUPLICATE'")
          .param("run",str(outcome.get("lot"),"ingestionRunId")).query(Long.class).single()).isPositive();
    }
  }

  @Test void falseBaseAndSupersededCandidateNeverReplaceTheHead() throws Exception {
    var first=promoteEmpty();
    var old=outcome(1,null);
    empty(old);
    assertThat(fixture.intake.accept(old,false,null)).isNull();
    var falseBase=outcome(2,hash("false base"));
    empty(falseBase);
    assertThat(fixture.intake.accept(falseBase,false,null)).isNotNull();
    fixture.worker.tick();
    assertThat(reason(falseBase)).isEqualTo("STALE_BASE");
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(first));
    assertThat(current()).isOne();
  }

  @Test void firstTombstoneRetiresCurrentEvenWithPeriodicAdmissionsOff() throws Exception {
    var first=outcome(1,null);
    stageWithRelations(first);
    fixture.worker.tick();
    assertThat(current()).isOne();
    var next=outcome(2,visible(first));
    var deletion=fixture.tombstone(next);
    String key=str(deletion.get("item"),"handoffId");
    head.enabled=false;
    head.partitionKey="";
    var ack=fixture.intake.accept(deletion,true,key);
    assertThat(ack.duplicate()).isFalse();
    assertThat(fixture.intake.accept(deletion,true,key)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
    assertThat(db.sql("select handoff_id from ouf_udp.lot_tombstone").query(String.class).single()).isEqualTo(key);
    assertThat(current()).isOne();
    assertHidden(deletion);
    head.partitionKey=str(query,"partitionKey");
    assertThatThrownBy(()->fixture.intake.accept(next,false,null)).isInstanceOf(ResponseStatusException.class);
    assertThat(fixture.worker.claim()).isNull();
    head.enabled=true;
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(first));
  }
  /** Its object alone: the version in place, and the others, stay. */
  private void assertHidden(JsonNode deletion){
    assertThat(db.sql("""
        select count(*) filter(where d.root_id=:r)=0 and count(*)>0 from ouf_udp.lot_visible_object o
        join ouf_udp.lot_generation g using(visible_hash) join ouf_udp.lot_final f on f.candidate_id=g.candidate_id and f.urban_object_id=o.urban_object_id
        join ouf_udp.lot_delivery d on d.candidate_id=f.candidate_id and d.handoff_id=f.handoff_id
        """).param("r",deletion.at("/item/sourceObjectId").asText()).query(Boolean.class).single()).isTrue();
  }

  @Test void firstTombstoneWhileDrainingRetiresButCannotOpenAPromotableLot() throws Exception {
    var first=outcome(1,null);
    stageWithRelations(first);
    fixture.worker.tick();
    assertThat(current()).isOne();
    var next=outcome(2,visible(first));
    var deletion=fixture.tombstone(next);
    var upsert=fixture.deliveries(next).stream().filter(d->d.at("/payload/lotOccurrence/step").asInt()==0
        && !d.at("/item/sourceObjectId").equals(deletion.at("/item/sourceObjectId"))).findFirst().orElseThrow();
    var items=List.of(deletion.get("item"),upsert.get("item")).stream()
        .sorted(Comparator.comparing(i->str(i,"handoffId"))).toList();
    next.put("handoffCount",items.size()).put("handoffsHash",hash(items));
    next.put("outcomeHash",unsigned(next,"outcomeHash"));
    fixture.contract.envelope(next,false);
    String key=str(deletion.get("item"),"handoffId");
    fixture.intake.draining=true;
    var ack=fixture.intake.accept(deletion,true,key);
    assertThat(ack.duplicate()).isFalse();
    assertThat(fixture.intake.accept(deletion,true,key)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
    assertThat(current()).isOne();
    assertHidden(deletion);
    // The object stays hidden. The place of the stopped lot is free, and the next one must know from where to carry the withdrawal.
    assertThat(status(readHead("INGESTION",query))).isEqualTo(200);
    for(boolean draining:List.of(true,false)){
      fixture.intake.draining=draining;
      assertThatThrownBy(()->fixture.intake.accept(upsert,true,str(upsert.get("item"),"handoffId")))
          .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode()+" "+e.getReason()).isEqualTo("409 CONFLICT UDP_LOT_DRAINING"));
      assertThatThrownBy(()->fixture.intake.accept(next,false,null))
          .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode()+" "+e.getReason()).isEqualTo("409 CONFLICT UDP_LOT_DRAINING"));
      assertThat(fixture.worker.claim()).isNull();
    }
    assertThat(db.sql("""
        select c.state='HELD' and c.accepted=1 and c.outcome is null and c.receipt is null
          and i.reason='DRAINING' and i.resolved_at is null
        from ouf_udp.lot_candidate c join ouf_udp.lot_issue i on i.candidate_id=c.id where c.id=:id
        """).param("id",LotIntake.Scope.of(next.get("lot")).id()).query(Boolean.class).single()).isTrue();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  @Test void lotAdmittedBeforeDrainingCanStillFinish() throws Exception {
    var first=outcome(1,null);
    var deliveries=fixture.deliveries(first);
    assertThat(fixture.intake.accept(first,false,null)).isNotNull();
    fixture.intake.draining=true;
    for(var delivery:deliveries)
      assertThat(fixture.intake.accept(delivery,true,str(delivery.get("item"),"handoffId"))).isNotNull();
    fixture.worker.tick();
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(first));
  }

  @Test void wrongPartitionTombstoneCannotConsumeVirginOrigin() throws Exception {
    var closing=outcome(1,null);
    head.partitionKey=str(query,"partitionKey")+"-other";
    ((ObjectNode)closing.get("lot")).put("partitionKey",head.partitionKey);
    var deletion=fixture.tombstone(closing);
    assertThatThrownBy(()->fixture.intake.accept(deletion,true,str(deletion.get("item"),"handoffId")))
        .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(403));
    assertThat(db.sql("select count(*) from ouf_udp.lot_partition").query(Long.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_candidate").query(Long.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_tombstone").query(Long.class).single()).isZero();
    head.partitionKey=str(query,"partitionKey");
    assertThat(proof(readHead("INGESTION",query)).path("sequenceNo").asLong()).isZero();
    var first=promoteEmpty();
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(first));
  }

  @Test void runCannotBeReusedByAnotherLotEvenWhenEmpty(){
    var first=promoteEmpty();
    assertThat(fixture.intake.accept(first,false,null).duplicate()).isTrue();
    for(boolean noRows:List.of(false,true)){
      var second=outcome(2,visible(first));
      ((ObjectNode)second.get("lot")).set("ingestionRunId",first.at("/lot/ingestionRunId"));
      if(noRows)empty(second);
      var message=noRows?second:fixture.deliveries(second).getFirst();
      String key=noRows?null:str(message.get("item"),"handoffId");
      assertThatThrownBy(()->fixture.intake.accept(message,!noRows,key))
          .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode()+" "+e.getReason()).isEqualTo("409 CONFLICT UDP_LOT_RUN_REUSED"));
      assertThat(db.sql("select count(*) from ouf_udp.lot_candidate").query(Long.class).single()).isOne();
    }
    assertThat(current()).isOne();
  }

  @Test void sequenceConflictTellsAWaitFromAStaleLot(){
    var first=promoteEmpty();
    db.sql("update ouf_udp.lot_partition set seq=4").update();
    for(int sequence:new int[]{3,6}){
      var other=outcome(sequence,visible(first));
      assertThatThrownBy(()->fixture.intake.accept(other,false,null)).isInstanceOfSatisfying(ResponseStatusException.class,
          e->assertThat(e.getStatusCode()+" "+e.getReason()).isEqualTo("409 CONFLICT "
              +(sequence==3?"UDP_LOT_STALE_BASE":"UDP_LOT_PREDECESSOR_PENDING")));
    }
  }

  @Test void earlyVersionsAreRememberedWithoutAcknowledgingOrTakingThePlaceOfTheSender(){
    var first=promoteEmpty();
    var second=outcome(2,visible(first));
    empty(second);
    var future=outcome(3,visible(second));
    empty(future);
    for(int i=0;i<2;i++)assertThatThrownBy(()->fixture.intake.accept(future,false,null))
        .hasMessageContaining("UDP_LOT_PREDECESSOR_PENDING");
    assertThat(db.sql("select count(*) from ouf_udp.lot_predecessor_wait where seq=3").query(Integer.class).single()).isOne();
    assertThat(db.sql("select count(*) from ouf_udp.lot_candidate where lot->>'sequenceNo'='3'").query(Integer.class).single()).isZero();
    for(var next:List.of(second,future)){
      assertThat(fixture.intake.accept(next,false,null)).isNotNull();
      fixture.worker.tick();
      assertThat(db.sql("select visible_hash from ouf_udp.lot_current").query(String.class).single()).isEqualTo(visible(next));
    }
    assertThat(db.sql("select count(*) from ouf_udp.lot_predecessor_wait").query(Integer.class).single()).isZero();
  }

  private void stageWithRelations(ObjectNode closing){
    stageWithRelations(closing,null);
  }

  private void stageWithRelations(ObjectNode closing,Integer generation){
    var deliveries=fixture.deliveries(closing,generation);
    assertThat(fixture.intake.accept(closing,false,null)).isNotNull();
    for(var delivery:deliveries)
      assertThat(fixture.intake.accept(delivery,true,str(delivery.get("item"),"handoffId"))).isNotNull();
  }

  @Test void unchangedPresenceAdvancesSnapshotAndReportsSeen() throws Exception {
    String base=null;
    for(int generation=1;generation<=2;generation++){
      var closing=outcome(generation,base);
      stageWithRelations(closing,generation);
      fixture.worker.tick();
      var current=proof(readHead("INGESTION",query));
      base=visible(closing);
      assertThat(current.path("sequenceNo").asInt()).isEqualTo(generation);
      assertThat(current.path("visibleHash").asText()).isEqualTo(base);
      var roots=db.sql("""
          select f.outcome from ouf_udp.lot_final f join ouf_udp.lot_delivery d using(handoff_id)
          where f.ingestion_run_id=:run and d.payload#>>'{lotOccurrence,step}'='0' and f.revision=1
          """).param("run",str(closing.get("lot"),"ingestionRunId")).query(String.class).list();
      assertThat(roots).isNotEmpty().containsOnly(generation==1?"APPLIED":"SEEN");
    }
  }

  @Test void coordinatedEdgeRemovalCannotPublish(){
    var first=outcome(1,null);
    stageWithRelations(first);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    var doc=(ObjectNode)prepared.document();
    for(String field:List.of("edges","inverse")){
      assertThat(doc.get(field).size()).isPositive();
      doc.putArray(field);
    }
    assertThatThrownBy(()->tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_final").query(Long.class).single()).isZero();
  }

  @Test void blockedWithoutBaseLeavesTheOriginToTheNextLot() throws Exception {
    var blocked=LotContractTest.outcome("esito-bloccato");
    blocked.set("lot",outcome(1,null).get("lot"));
    blocked.put("outcomeHash",unsigned(blocked,"outcomeHash"));
    assertThat(fixture.intake.accept(blocked,false,null)).isNotNull();
    assertThat(fixture.worker.claim()).isNull();
    assertThat(proof(readHead("INGESTION",query)).path("sequenceNo").asLong()).isZero();
    var next=outcome(1,null);
    empty(next);
    assertThat(fixture.intake.accept(next,false,null)).isNotNull();
    assertThat(status(readHead("INGESTION",query))).isEqualTo(503);
    fixture.worker.tick();
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(next));
    assertThat(reason(blocked)).isEqualTo("BLOCKED");
  }

  // --- A stopped lot gives its place back ---

  private void stop(JsonNode closing,String reason){
    assertThat(db.sql("update ouf_udp.lot_candidate set state='HELD',reason=:r,fence=fence+1 where id=:id and state in ('READY','WAITING')")
        .param("r",reason).param("id",LotIntake.Scope.of(closing.get("lot")).id()).update()).isOne();
  }
  private ObjectNode emptyLot(int sequence,String base){
    var closing=outcome(sequence,base);
    empty(closing);
    return closing;
  }
  private long living(int sequence){
    return db.sql("select count(*) from ouf_udp.lot_candidate where (lot->>'sequenceNo')::int=:n and state<>'HELD'")
        .param("n",sequence).query(Long.class).single();
  }
  private LotPromotion restarted(){
    var worker=new LotPromotion(db,tx,fixture.contract,fixture.owner,fixture.nativeIntake,fixture.materializer);
    worker.head=head;
    return worker;
  }

  @Test void aStoppedLotGivesItsPlaceToTheNextAndStaysInTheHistory() throws Exception {
    var first=promoteEmpty();
    var stopped=emptyLot(2,hash("false base"));
    assertThat(fixture.intake.accept(stopped,false,null)).isNotNull();
    fixture.worker.tick();
    assertThat(reason(stopped)).isEqualTo("STALE_BASE");
    var next=emptyLot(2,visible(first));
    assertThat(fixture.intake.accept(next,false,null)).isNotNull();
    restarted().tick();
    var now=proof(readHead("INGESTION",query));
    assertThat(now.path("sequenceNo").asLong()).isEqualTo(2);
    assertThat(now.path("visibleHash").asText()).isEqualTo(visible(next));
    // A published lot gives nothing back, and the stopped one is still there with its reason and its receipt.
    assertThat(fixture.intake.accept(emptyLot(2,visible(first)),false,null)).isNull();
    assertThat(reason(stopped)).isEqualTo("STALE_BASE");
    assertThat(fixture.intake.accept(stopped,false,null).duplicate()).isTrue();
    assertThat(db.sql("select count(*) from ouf_udp.lot_candidate").query(Long.class).single()).isEqualTo(3);
    assertThat(proof(readHead("INGESTION",query))).isEqualTo(now);
  }

  @Test void aStoppedLotCannotComeBackOnceItsPlaceIsTaken() throws Exception {
    var first=promoteEmpty();
    var stopped=emptyLot(2,visible(first));
    fixture.intake.accept(stopped,false,null);
    stop(stopped,"EXHAUSTED"); // A reason of an earlier version, which the worker takes up again by itself.
    var next=emptyLot(2,visible(first));
    assertThat(fixture.intake.accept(next,false,null)).isNotNull();
    String id=LotIntake.Scope.of(stopped.get("lot")).id();
    var person=new TrustedHumanContext("HUMAN","reviewer",TENANT,Set.of(MaterializationRecoveryService.CAPABILITY),
        "synthetic:decision","synthetic:request");
    assertThatThrownBy(()->new LotRecovery(db,tx,mock(HumanReviewBrowserGuard.class)).apply(id,
        new LotRecovery.Renewal(UUID.randomUUID(),1,"Dependency restored",3,3600),person,resource->{}))
        .isInstanceOfSatisfying(ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(409));
    assertThatThrownBy(()->db.sql("update ouf_udp.lot_candidate set state='READY' where id=:id").param("id",id).update())
        .isInstanceOf(org.springframework.dao.DuplicateKeyException.class);
    for(int cycle=0;cycle<3;cycle++)restarted().tick();
    assertThat(reason(stopped)).isEqualTo("EXHAUSTED");
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(next));
    assertThat(living(2)).isOne();
  }

  @Test void whoComesSecondNeverTakesAPlaceAlreadyTaken() throws Exception {
    var first=promoteEmpty();
    try(var pool=Executors.newFixedThreadPool(3)){
      for(int turn=0;turn<12;turn++){
        var stopped=emptyLot(2,visible(first));
        assertThat(fixture.intake.accept(stopped,false,null)).isNotNull();
        stop(stopped,"EXHAUSTED");
        // One process takes the stopped lot up again while two others bring a new one.
        var start=new CyclicBarrier(3);
        var worker=restarted();
        var racing=new ArrayList<Future<?>>();
        racing.add(pool.submit(()->{start.await(10,TimeUnit.SECONDS);return worker.claim();}));
        for(int i=0;i<2;i++){
          var next=emptyLot(2,visible(first));
          racing.add(pool.submit(()->{
            start.await(10,TimeUnit.SECONDS);
            try{return fixture.intake.accept(next,false,null);}
            catch(ResponseStatusException later){
              assertThat(later.getStatusCode().value()).isEqualTo(503);
              return null;
            }
          }));
        }
        for(var one:racing)one.get(30,TimeUnit.SECONDS);
        assertThat(living(2)).isLessThanOrEqualTo(1);
        db.sql("update ouf_udp.lot_candidate set state='HELD',reason='STALE_BASE',fence=fence+1 where state in ('READY','WAITING')").update();
      }
    }
    var last=emptyLot(2,visible(first));
    assertThat(fixture.intake.accept(last,false,null)).isNotNull();
    promoteWithTwoWorkers();
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(last));
    assertThat(living(2)).isOne();
  }

  @Test void theWithdrawalOfAStoppedLotIsCarriedByTheNextOne() throws Exception {
    var first=outcome(1,null);
    stageWithRelations(first);
    fixture.worker.tick();
    var stopped=outcome(2,visible(first));
    var deletion=fixture.tombstone(stopped);
    assertThat(fixture.intake.accept(deletion,true,str(deletion.get("item"),"handoffId"))).isNotNull();
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(first));
    stop(stopped,"UDP_LOT_INVALID");
    var base=proof(readHead("INGESTION",query));
    assertThat(base.path("sequenceNo").asLong()).isOne();
    assertThat(base.path("visibleHash").asText()).isEqualTo(visible(first));
    assertHidden(deletion); // What has been withdrawn stays hidden until the next publication.
    var next=emptyLot(2,visible(first));
    assertThat(fixture.intake.accept(next,false,null)).isNotNull();
    fixture.worker.tick();
    assertThat(current()).isOne();
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(next));
  }

  @Test void stoppedLotsNeverFillTheSource() throws Exception {
    var first=promoteEmpty();
    var stopped=emptyLot(2,visible(first));
    fixture.intake.accept(stopped,false,null);
    stop(stopped,"STALE_BASE");
    db.sql("""
        insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot,state,reason)
        select 'stopped-'||n,partition_id,bundle_ref,jsonb_set(lot,'{sequenceNo}',to_jsonb(1000+n)),'HELD','STALE_BASE'
        from ouf_udp.lot_candidate cross join generate_series(1,128) n where id=:id
        """).param("id",LotIntake.Scope.of(stopped.get("lot")).id()).update();
    assertThat(fixture.intake.accept(emptyLot(2,visible(first)),false,null)).isNotNull();
  }

  @Test void aStoppedFileLeavesTheOriginToTheNextOne() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    var stopped=csv.outcome.deepCopy();
    assertThat(closeCsv(stopped)).isNotNull();
    stop(stopped,"UDP_LOT_INVALID");
    assertCsvHead(csv,null);
    csv.deliveries.clear();
    csv.prepare(1,null);
    assertThat(closeCsv(csv.outcome)).isNotNull();
    reconcile(csv.deliveries,csv::accept);
    promoteWithTwoWorkers();
    assertCsvHead(csv,csv.outcome);
    assertThat(reason(stopped)).isEqualTo("UDP_LOT_INVALID");
  }

  @Test void changedDependencyAndIncompleteGraphCannotCommit() throws Exception {
    var base=promoteEmpty();
    var candidate=outcome(2,visible(base));
    empty(candidate);
    fixture.intake.accept(candidate,false,null);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    db.sql("update ouf_udp.lot_availability set generation=generation+1").update();
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    assertThat(reason(candidate)).isEqualTo("NO_MATCH");
    var next=Objects.requireNonNull(fixture.worker.claim());
    var updated=fixture.worker.prepare(next);
    ((ObjectNode)updated.document()).remove("inverse");
    assertThatThrownBy(()->tx.executeWithoutResult(status->fixture.worker.publish(next,updated)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(current()).isOne();
    assertThat(proof(readHead("INGESTION",query)).path("visibleHash").asText()).isEqualTo(visible(base));
  }

  @Test void withdrawalAfterPreparationFencesWorkerAndPreventsReplay() throws Exception {
    var base=promoteEmpty();
    var candidate=outcome(2,visible(base));
    empty(candidate);
    fixture.intake.accept(candidate,false,null);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    var veto=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT)
        .put("sourceId",SOURCE).put("bundleRef",str(BUNDLE.get("scope"),"bundleRef")).put("sequence",1)
        .put("version",UUID.randomUUID().toString()).put("effectiveAt",Instant.now().toString());
    assertThat(status(fixture.deliver("onboarding","withdrawals",veto))).isEqualTo(200);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    assertThat(status(installed("ONBOARDING",fixture.installedQuery))).isEqualTo(403);
    assertThatThrownBy(()->fixture.intake.accept(base,false,null)).isInstanceOf(ResponseStatusException.class);
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  @Test void ingestionOnlyVetoStopsPeriodicProofWithoutChangingNativeVisibility() throws Exception {
    var base=promoteEmpty();
    var candidate=outcome(2,visible(base));
    empty(candidate);
    fixture.intake.accept(candidate,false,null);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    var deny=fixture.grant("AUTHORIZATION",1,true,"INGESTION_RUNTIME");
    assertThat(status(fixture.deliver("authorization","decisions",deny))).isEqualTo(200);
    assertThatThrownBy(()->tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared)))
        .isInstanceOf(ResponseStatusException.class);
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    assertThat(current()).isOne();
  }

  @Test void anInstallationThatAlreadyFailedAsksForMoreTimeThanOneStillRunning() throws Exception {
    fixture.setupPending(head);
    db.sql("update ouf_udp.lot_install_job set reason='UDP_PUBLICATION_UNAVAILABLE',retry_since=clock_timestamp()").update();
    var waiting=installed("ONBOARDING",fixture.installedQuery);
    assertThat(status(waiting)).isEqualTo(503);
    assertThat(waiting.getHeaders().getFirst("Retry-After")).isEqualTo("5");
  }

  @Test void pendingInstallationIsRetryableOnlyWithCurrentAuthorityAndMatchingPins() throws Exception {
    fixture.setupPending(head);
    for(String reader:List.of("ONBOARDING","AUTHORIZATION")){
      var pending=installed(reader,fixture.installedQuery);
      assertThat(status(pending)).isEqualTo(503);
      assertThat(pending.getHeaders().getFirst("Retry-After")).isEqualTo("1");
      assertThat(pending.getBody()).isNull();
      assertThat(status(installed(reader,fixture.installedQuery.deepCopy().put("candidateHash",hash("other"))))).isEqualTo(403);
    }
    assertThat(db.sql("select attempts from ouf_udp.lot_install_job where state='READY'").query(Integer.class).single()).isZero();
    assertExpiredReceiptDenied();
    fixture.gate.installNext();
    assertThat(proof(installed("ONBOARDING",fixture.installedQuery))).isEqualTo(fixture.installedQuery.deepCopy().put("state","INSTALLED"));
    fixture.setupPending(head);
    assertThat(status(fixture.deliver("authorization","decisions",fixture.grant("AUTHORIZATION",2,true,"UDP")))).isEqualTo(200);
    assertThat(status(installed("AUTHORIZATION",fixture.installedQuery))).isEqualTo(403);
  }

  @Test void nativeApiLookupSurvivesPeriodicFlagChanges() throws Exception {
    head.enabled=false;
    fixture.setupPending(head);
    fixture.gate.installNext();
    for(boolean enabled:List.of(false,true)){
      head.enabled=enabled;
      assertThat(proof(installed("ONBOARDING",fixture.installedQuery)))
          .isEqualTo(fixture.installedQuery.deepCopy().put("state","INSTALLED"));
      assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    }
  }

  private CsvLotFixture csv() throws Exception {
    return installCsv(new CsvLotFixture(fixture,query.path("partitionKey").asText()));
  }

  private CsvLotFixture installCsv(CsvLotFixture csv) throws Exception {
    head.enabled=false;
    csv.checkAndGrant();
    csv.enqueue();
    for(String reader:List.of("ONBOARDING","AUTHORIZATION","INGESTION")){
      var pending=readHead(reader,csv.query);
      assertThat(status(pending)).isEqualTo(503);
      assertThat(pending.getHeaders().getFirst("Retry-After")).isEqualTo("1");
      var wrong=csv.query.deepCopy();
      ((ObjectNode)wrong.get("scope")).put("typeCode","other");
      assertThat(status(readHead(reader,wrong))).isEqualTo(403);
    }
    for(String reader:List.of("ONBOARDING","AUTHORIZATION"))
      assertThat(status(installed(reader,csv.proof))).isEqualTo(503);
    fixture.gate.installNext();
    for(String reader:List.of("ONBOARDING","AUTHORIZATION"))
      assertThat(proof(installed(reader,csv.proof))).isEqualTo(csv.proof.deepCopy().put("state","INSTALLED"));
    return csv;
  }

  private CsvLotFixture ownerCsv() throws Exception {
    return ownerCsv(false);
  }

  private CsvLotFixture ownerCsv(boolean threeRows) throws Exception {
    return ownerCsv(threeRows,null);
  }

  CsvOwnerClient configureOwner() throws Exception {
    head.enabled=false;
    var client=new CsvOwnerClient(fixture.owner);
    fixture.gate.ownerClient=client;
    when(fixture.authorization.ownerBound(any())).thenReturn(true);
    when(fixture.owner.ownerRead(eq("lot-candidates"),any())).thenAnswer(call->{
      var request=call.<ObjectNode>getArgument(1);
      return JSON.writeValueAsBytes(request.deepCopy().put("contract","ouf.lot-candidate.v1")
          .put("state","APPROVED").put("mode","CSV").put("validUntil",System.currentTimeMillis()+25000));
    });
    return client;
  }

  private CsvLotFixture ownerCsv(boolean threeRows,Set<String> opened) throws Exception {
    return installOwner(new CsvLotFixture(fixture,head.partitionKey,threeRows,opened),configureOwner());
  }

  CsvLotFixture installOwner(CsvLotFixture csv,CsvOwnerClient client) throws Exception {
    csv.checkAndGrant();
    var profile=fixture.owner.lotPublication(csv.mapping);
    when(fixture.owner.csvPublication(csv.mapping)).thenReturn(profile);
    csv.enqueue();
    if(CsvLocalKey.present(csv.mapping)){
      try(var pool=Executors.newFixedThreadPool(2)){
        var start=new CountDownLatch(1);
        Callable<Void> install=()->{start.await();fixture.gate.installNext();return null;};
        var a=pool.submit(install);
        var b=pool.submit(install);
        start.countDown();
        a.get(15,TimeUnit.SECONDS);
        b.get(15,TimeUnit.SECONDS);
      }
      verify(fixture.owner,times(2)).ownerRead(eq("lot-candidates"),any());
      assertThat(db.sql("select count(*) from ouf_udp.lot_installation where bundle_ref=:r")
          .param("r",csv.ref).query(Integer.class).single()).isOne();
    }else fixture.gate.installNext();
    csv.prepare(1,null);
    when(fixture.owner.ownerRead(eq("lot-runs"),any())).thenAnswer(ownerRun(csv));
    fixture.intake.runs=new CsvRunAuthority(db,tx,head,client);
    fixture.worker.runs=fixture.intake.runs;
    if(CsvLocalKey.present(csv.mapping))csv.outcome.setAll(pinRaw(csv,"COMPLETE"));
    return csv;
  }

  org.mockito.stubbing.Answer<byte[]> ownerRun(CsvLotFixture csv){
    var lot=csv.outcome.get("lot");
    var pub=db.sql("select event_id from ouf_udp.lot_control where bundle_ref=:r and kind='authority' and producer='ONBOARDING'")
        .param("r",csv.ref).query(UUID.class).single();
    return call->JSON.writeValueAsBytes(
        call.<ObjectNode>getArgument(1).deepCopy().put("contract","ouf.lot-run.v1").put("mode","CSV")
          .put("state","ACTIVE").put("validUntil",System.currentTimeMillis()+25000).put("publicationId",pub.toString())
          .put("lotId",str(lot,"lotId")).put("grantHash",hash("grant "+str(lot,"lotId"))).put("bundleRef",csv.ref));
  }

  CsvLotFixture localCsv(int vector,int revision) throws Exception {
    return localCsv(vector,revision,0);
  }

  CsvLotFixture localCsv(int vector,int revision,int compositeRows) throws Exception {
    fixture.contract=new LotContract(fixture.validator,true);
    fixture.gate=new LotCompatibility(fixture.authorization,fixture.contract,fixture.owner,db,tx);
    fixture.gate.head=head;
    fixture.control=new LotControl(fixture.authorization,fixture.contract,db,tx);
    fixture.control.udpReader="synthetic-u";
    fixture.control.ingestionReader="synthetic-i";
    fixture.intake=new LotIntake(db,tx,fixture.nativeIntake,fixture.contract);
    fixture.intake.head=head;
    fixture.worker=new LotPromotion(db,tx,fixture.contract,fixture.owner,fixture.nativeIntake,fixture.materializer);
    fixture.worker.head=head;
    return installOwner(new CsvLotFixture(fixture,head.partitionKey,vector,revision,compositeRows),configureOwner());
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"1,1","1,2","2,1","2,2"})
  void localKeyReplaysFromDurableRawAndFencesLateWorkers(int vector,int revision) throws Exception {
    var csv=localCsv(vector,revision);
    completeOwner(csv);
    var first=csv.deliveries.getFirst();
    var before=deliverOwner(csv,first);
    restartOwner();
    assertThat(deliverOwner(csv,first)).isEqualTo(new LotIntake.Ack(before.ref(),true));
    var stale=fixture.worker.claim();
    var prepared=fixture.worker.prepare(stale);
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp() where id=:id")
        .param("id",stale.scope().id()).update();
    var restarted=new LotPromotion(db,tx,fixture.contract,fixture.owner,fixture.nativeIntake,fixture.materializer);
    restarted.head=head;
    restarted.runs=fixture.intake.runs;
    var currentClaim=restarted.claim();
    assertThat(currentClaim.fence()).isGreaterThan(stale.fence());
    tx.executeWithoutResult(status->fixture.worker.publish(stale,prepared));
    assertThat(current()).isZero();
    var rebuilt=restarted.prepare(currentClaim);
    assertThat(rebuilt.document().get("bindings")).isEqualTo(prepared.document().get("bindings"));
    tx.executeWithoutResult(status->restarted.publish(currentClaim,rebuilt));
    assertThat(db.sql("""
        select count(*) from ouf_udp.lot_delivery d join ouf_udp.lot_visible_object o on d.urban_id=o.urban_object_id
        where d.candidate_id=:id
        """).param("id",stale.scope().id()).query(Integer.class).single()).isEqualTo(csv.rows.size());
    var service=LotHeadPostgresTest.serving(db);
    var caps=Set.of("urban.object.search","urban.object.read","urban.object.history.read","lineage.object.read");
    var reader=new ServingAuthorizationContext("HUMAN","reader",TENANT,caps,Set.of("OPEN"),"d","r");
    var granted=new ServingAuthorizationContext("HUMAN","reader",TENANT,caps,Set.of("OPEN","RESTRICTED"),"d","r");
    if(revision==1)assertThatThrownBy(()->service.csvReceipt(csv.search,reader)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    else assertThat(service.csvReceipt(csv.search,reader).count()).isEqualTo(csv.rows.size());
    assertThat(service.csvReceipt(csv.search,granted).count()).isEqualTo(csv.rows.size());
    var rows=service.search(str(csv.mapping.get("roots"),"record"),null,10,csv.ref,granted);
    assertThat(rows).hasSize(csv.rows.size());
    for(var row:rows){
      for(var item:List.of(service.project(row,"urban.object.read",granted),
          service.project(row,"urban.object.search",granted),service.history(row,Long.MAX_VALUE,null,10,granted).items().getFirst())){
        for(String key:List.of("properties","propertyDatatypes"))
          assertThat(((Map<?,?>)item.get(key)).keySet()).isEqualTo(Set.of(CsvColumnAccessTest.TITLE));
      }
      assertThat(service.lineage(row,null,granted)).extracting(x->x.get("propertyIri")).containsExactly(CsvColumnAccessTest.TITLE);
    }
    assertThat(csv.decide("ONBOARDING",2,true)).isEqualTo(200);
    assertThatThrownBy(()->service.csvReceipt(csv.search,granted)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
  }

  @Test void localKeyRecoveryKeepsTheSameDeliveriesAndOneHumanSession() throws Exception {
    var csv=localCsv(2,2);
    completeOwner(csv);
    var client=mock(CsvOwnerClient.class);
    when(client.run(any(),any(),any(),any())).thenThrow(PublicationAccessFailure.status(503,"7200",Instant.now()));
    fixture.worker.runs=new CsvRunAuthority(db,tx,head,client);
    fixture.worker.tick();
    String id=LotIntake.Scope.of(csv.outcome.get("lot")).id();
    assertThat(db.sql("""
        select state='READY' and attempts=1 and reason='PUBLICATION_UNAVAILABLE'
           and due>clock_timestamp()+interval '119 minutes' from ouf_udp.lot_candidate where id=:id
        """).param("id",id).query(Boolean.class).single()).isTrue();
    assertThat(current()).isZero();
    restartOwner();
    fixture.worker.runs=fixture.intake.runs;
    assertThat(fixture.worker.claim()).isNull();
    db.sql("""
        update ouf_udp.lot_candidate set due=clock_timestamp(),retry_after=null,state='HELD',reason='EXHAUSTED',fence=fence+1
        where id=:id
        """).param("id",id).update();
    var recovery=new LotRecovery(db,tx,mock(HumanReviewBrowserGuard.class));
    var human=new TrustedHumanContext("HUMAN","reviewer",TENANT,Set.of(MaterializationRecoveryService.CAPABILITY),
        "synthetic:decision","synthetic:request");
    var command=new LotRecovery.Renewal(UUID.randomUUID(),1,"Dependency restored",3,3600);
    recovery.contract=new LotContract(fixture.validator);
    assertThatThrownBy(()->recovery.apply(id,command,human,r->{})).isInstanceOf(FrozenContractValidator.ContractViolation.class);
    recovery.contract=fixture.contract;
    try(var pool=Executors.newFixedThreadPool(2)){
      Callable<Boolean> renew=()->{
        try{
          recovery.apply(id,command,human,r->{});
          return true;
        }catch(ResponseStatusException conflict){
          assertThat(conflict.getStatusCode().value()).isEqualTo(409);
          return false;
        }
      };
      var one=pool.submit(renew);
      var two=pool.submit(renew);
      assertThat(List.of(one.get(15,TimeUnit.SECONDS),two.get(15,TimeUnit.SECONDS))).containsExactlyInAnyOrder(true,false);
    }
    promoteWithTwoWorkers();
    assertThat(db.sql("""
        select session_no=2 and total_attempts=2 and state='PROMOTED'
          and (select count(*) from ouf_udp.lot_renewal where candidate_id=:id)=1
          and (select count(*) from ouf_udp.lot_delivery where candidate_id=:id)=3
        from ouf_udp.lot_candidate where id=:id
        """).param("id",id).query(Boolean.class).single()).isTrue();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"","/item","/payload/sourceIdentity","/payload/contractRefs/mappingRefs"})
  void technicalMetadataCannotReserveManifestSlot(String path) throws Exception {
    var csv=localCsv(1,2);
    var h=csv.deliveries.getFirst();
    if(path.endsWith("mappingRefs")){
      ((com.fasterxml.jackson.databind.node.ArrayNode)h.at(path)).add(str(csv.rows.get(0),"id_sede"));
      assertThat(read(db.sql("select (capabilities->'mappingRefs')::text from ouf_udp.lot_attestation where bundle_ref=:r")
          .param("r",csv.ref).query(String.class).single()))
          .isEqualTo(csv.candidate.at("/publication/extractionProfile/runtime/execution/mappingRefs"));
    }else ((ObjectNode)h.at(path)).put("sourceRevision","another-revision");
    CsvLocalKeyTest.refreshManifest(csv.deliveries,csv.outcome);
    if(path.endsWith("mappingRefs"))fixture.contract.envelope(h,true);
    fixture.contract.envelope(csv.outcome,false);
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
    assertThatThrownBy(()->deliverOwner(csv,h)).isInstanceOfAny(
        FrozenContractValidator.ContractViolation.class,IllegalArgumentException.class);
    assertThat(db.sql("select count(*) from ouf_udp.lot_csv_manifest").query(Integer.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Integer.class).single()).isZero();
  }

  // The lake normally reuses a VERIFIED copy. Seed a second locator with exactly the same bytes,
  // then have the owner API pin that copy under a different run or a different transport key.
  private void swapRaw(CsvLotFixture csv,boolean otherRun) throws Exception {
    var h=csv.deliveries.getFirst();
    var p=(ObjectNode)h.get("payload");
    var original=csv.rawWrite(p);
    UUID id=UUID.randomUUID(),old=UUID.fromString(str(p,"rawObjectRef").substring(7));
    String locator="lake/"+TENANT+"/raw/"+original.contentHash().substring(7)+"/"+id;
    beans.getBean(HandoffLakeCommitRuntimeTest.Storage.class).put(locator,
        Base64.getDecoder().decode(original.contentBase64()),"application/json",original.contentHash());
    assertThat(db.sql("""
        insert into ouf_udp.lake_object(lake_object_id,tenant_id,source_id,type_code,tier,content_hash,media_type,
          logical_size_bytes,locator,state,retention_class,access_label,retention_until,verified_at,copy_no)
        select :id,tenant_id,source_id,type_code,tier,content_hash,media_type,logical_size_bytes,:loc,state,
          retention_class,access_label,retention_until,verified_at,copy_no+1
        from ouf_udp.lake_object where lake_object_id=:old and state='VERIFIED'
        """).param("id",id).param("loc",locator).param("old",old).update()).isOne();
    String run=otherRun?UUID.randomUUID().toString():original.runId();
    if(otherRun){
      var publication=fixture.intake.runs.client.run(TENANT,SOURCE,original.runId(),CsvOwnerClient.Operation.HANDOFF).publication();
      var lot=UUID.randomUUID().toString();
      doAnswer(call->JSON.writeValueAsBytes(call.<ObjectNode>getArgument(1).deepCopy()
          .put("contract","ouf.lot-run.v1").put("mode","CSV").put("state","ACTIVE")
          .put("validUntil",System.currentTimeMillis()+25000).put("publicationId",publication)
          .put("lotId",lot).put("grantHash",hash(run)).put("bundleRef",csv.ref)))
          .when(fixture.owner).ownerRead(eq("lot-runs"),argThat(n->run.equals(n.path("ingestionRunId").asText())));
    }
    String key=otherRun?original.idempotencyKey():"raw:"+hash("different-key").substring(7);
    var write=new RuntimeLakeApi.Write(run,SOURCE,csv.type,original.sourceObjectId(),"RAW",
        original.contentBase64(),original.contentHash(),key);
    var lake=new RuntimeLakeApi(fixture.authorization,fixture.lake,365,"AUDIT","OPEN");
    lake.runs=fixture.intake.runs;
    assertThat(lake.store(write,rawRequest(write)).getBody()).containsEntry("objectRef","lake://"+id);
    p.put("rawObjectRef","lake://"+id);
    CsvLocalKeyTest.refreshManifest(csv.deliveries,csv.outcome);
    fixture.contract.envelope(h,true);
    fixture.contract.envelope(csv.outcome,false);
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void identicalRawMustMatchRunAndKeyAtIntake(boolean otherRun) throws Exception {
    var csv=localCsv(1,2);
    swapRaw(csv,otherRun);
    assertThatThrownBy(()->deliverOwner(csv,csv.deliveries.getFirst())).hasMessage(CsvLocalKey.MISMATCH);
    assertThat(db.sql("select count(*) from ouf_udp.lot_csv_manifest").query(Integer.class).single()).isZero();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void identicalRawMustMatchRunAndKeyAtPromotion(boolean otherRun) throws Exception {
    var csv=localCsv(1,2);
    swapRaw(csv,otherRun);
    var claim=storedClaim(csv);
    assertThatThrownBy(()->fixture.worker.prepare(claim)).hasMessage(CsvLocalKey.MISMATCH);
    assertThat(current()).isZero();
  }

  @Test void promotionRejectsExtraStoredItemMetadata() throws Exception {
    var csv=localCsv(1,2);
    ((ObjectNode)csv.deliveries.getFirst().get("item")).put("extra","unrelated");
    CsvLocalKeyTest.refreshManifest(csv.deliveries,csv.outcome);
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
    var claim=storedClaim(csv);
    assertThatThrownBy(()->fixture.worker.prepare(claim)).isInstanceOf(FrozenContractValidator.ContractViolation.class);
    assertThat(current()).isZero();
  }

  private LotPromotion.Claim storedClaim(CsvLotFixture csv){
    // Reproduce pre-fix deliveries without changing any immutable row or going through today's intake.
    var lot=csv.outcome.get("lot");
    var scope=LotIntake.Scope.of(lot);
    for(var h:csv.deliveries){
      var p=h.get("payload");
      var raw=fixture.nativeIntake.sourceRaw(LotIntake.map(p),LotIntake.map(p.get("sourceIdentity")));
      var proof=LotOccurrence.verify(csv.mapping,lot,p,fixture.nativeIntake.lotRaw(raw),raw);
      var token="handoff:"+proof.key().substring(7);
      db.sql("""
          insert into ouf_udp.lot_delivery(handoff_id,candidate_id,receipt,item,payload,raw_id,idempotency_key,
            key_digest,row_ref,occurrence_key,root_id)
          values(:h,:id,gen_random_uuid(),cast(:item as jsonb),cast(:p as jsonb),:raw,:token,:digest,:row,:key,:root)
          """).param("h",str(p,"handoffId")).param("id",scope.id()).param("item",h.get("item").toString())
          .param("p",p.toString()).param("raw",raw.id()).param("token",token).param("digest",hash(List.of(TENANT,SOURCE,token)))
          .param("row",proof.row()).param("key",proof.key()).param("root",proof.root()).update();
    }
    return new LotPromotion.Claim(scope,1,1,csv.mapping,csv.outcome,true,false);
  }

  @Test void technicalOrMissingCanonicalPropertyCannotReserveManifestSlot() throws Exception {
    var csv=localCsv(1,2);
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
    for(boolean extra:List.of(true,false)){
      var altered=csv.deliveries.getFirst().deepCopy();
      var payload=(ObjectNode)altered.get("payload");
      var values=(ObjectNode)payload.get("canonicalPayload");
      if(extra)values.set(CsvColumnAccessTest.CODE,csv.rows.get(0).get("id_sede"));
      else values.remove(CsvColumnAccessTest.TITLE);
      payload.put("contentHash",hash(values));
      ((ObjectNode)payload.get("changeRepresentation")).put("canonicalContentHash",hash(values));
      ((ObjectNode)altered.get("item")).put("payloadHash",hash(payload));
      assertThatThrownBy(()->deliverOwner(csv,altered)).hasMessage("CSV_LOCAL_KEY_MATERIALIZED");
    }
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Integer.class).single()).isZero();
    reconcile(csv.deliveries,d->deliverOwner(csv,d));
    fixture.worker.tick();
    assertThat(current()).isOne();
  }

  private LotIntake.Ack deliverOwner(CsvLotFixture csv,ObjectNode delivery){
    return fixture.intake.ownerAccept(delivery,true,"handoff:"+delivery.at("/item/sourceObjectId").asText().substring(7),
        str(csv.asset,"fileHash"),null,()->{});
  }

  private PublishedRuntimeConfiguration.Profiles swapped(CsvLotFixture csv){
    var live=fixture.owner.lotPublication(csv.mapping);
    ObjectNode publication=JSON.valueToTree(live.bundle());
    CsvColumnAccessTest.swap(publication);
    return new PublishedRuntimeConfiguration.Profiles(LotIntake.map(publication),null,live.materialization(),null);
  }

  @Test void columnSwapAtCheckDoesNotReserveAnAttestation() throws Exception {
    configureOwner();
    var csv=new CsvLotFixture(fixture,head.partitionKey,false,Set.of("collaudo"));
    var bad=swapped(csv);
    csv.candidate.set("publication",JSON.valueToTree(bad.bundle()));
    when(fixture.owner.lotCandidate(csv.mapping,csv.candidate.get("publication"))).thenReturn(bad);
    assertThatThrownBy(csv::checkAndGrant).hasMessage("UDP_LOT_INVALID");
    assertThat(db.sql("select count(*) from ouf_udp.lot_attestation where bundle_ref=:r")
        .param("r",csv.ref).query(Long.class).single()).isZero();
  }

  @Test @org.junit.jupiter.api.extension.ExtendWith(org.springframework.boot.test.system.OutputCaptureExtension.class)
  void columnSwapAtInstallCannotInstallEvenWithBothReceipts(org.springframework.boot.test.system.CapturedOutput output) throws Exception {
    configureOwner();
    var csv=new CsvLotFixture(fixture,head.partitionKey,false,Set.of("collaudo"));
    csv.checkAndGrant();
    when(fixture.authorization.ownerBound(any())).thenReturn(false);
    assertThatThrownBy(csv::enqueue).isInstanceOf(ResponseStatusException.class);
    when(fixture.authorization.ownerBound(any())).thenReturn(true);
    var changed=csv.install.deepCopy();
    CsvColumnAccessTest.swap(changed.at("/candidate/publication"));
    assertThatThrownBy(()->fixture.deliver("ONBOARDING","install",changed)).hasMessage("UDP_LOT_INVALID");
    csv.enqueue();
    var bad=swapped(csv);
    when(fixture.owner.csvPublication(csv.mapping)).thenReturn(bad);
    for(var pending:List.of(installed("ONBOARDING",csv.proof),readHead("INGESTION",csv.query))){
      assertThat(status(pending)).isEqualTo(503);
      assertThat(pending.getHeaders().getFirst("Retry-After")).isEqualTo("1");
    }
    fixture.gate.installNext();
    verify(fixture.owner).csvPublication(csv.mapping);
    assertThat(output.getAll()).contains("LOT_INSTALL_HELD reason=UDP_LOT_INVALID");
    for(boolean enabled:List.of(false,true)){
      head.enabled=enabled;
      for(String reader:List.of("ONBOARDING","INGESTION")){
        for(var held:List.of(installed("ONBOARDING",csv.proof),readHead(reader,csv.query))){
          assertThat(status(held)).isEqualTo(409);
          assertThat(held.getHeaders().getContentType()).isEqualTo(org.springframework.http.MediaType.APPLICATION_PROBLEM_JSON);
          assertThat(held.getHeaders().getCacheControl()).isEqualTo("no-store");
          assertThat(held.getBody()).isEqualTo(Map.of("code","LOT_INSTALL_HELD","reason","UDP_LOT_INVALID"));
        }
        var wrong=csv.query.deepCopy();
        ((ObjectNode)wrong.get("scope")).put("typeCode","other");
        for(var denied:List.of(installed("ONBOARDING",csv.proof.deepCopy().put("candidateHash",hash("other"))),
            installed("ONBOARDING",csv.proof.deepCopy().put("attestationRef",UUID.randomUUID().toString())),readHead(reader,wrong))){
          assertThat(status(denied)).isEqualTo(403);
          assertThat(denied.getBody()).isNull();
        }
      }
    }
    assertThat(db.sql("""
        select state='HELD' and reason='UDP_LOT_INVALID' from ouf_udp.lot_install_job
        join ouf_udp.lot_attestation using(attestation_ref) where bundle_ref=:r
        """).param("r",csv.ref).query(Boolean.class).single()).isTrue();
    assertThat(db.sql("select count(*) from ouf_udp.lot_installation where bundle_ref=:r")
        .param("r",csv.ref).query(Long.class).single()).isZero();
    var ungranted=compatibility.installed("INGESTION",request("INGESTION",scope("INGESTION","head"),csv.proof));
    assertThat(status(ungranted)).isEqualTo(403);
    assertThat(ungranted.getBody()).isNull();
    db.sql("update ouf_udp.lot_install_job set reason='UDP_UNKNOWN_DATA' where attestation_ref=:id")
        .param("id",UUID.fromString(str(csv.proof,"attestationRef"))).update();
    assertThat(installed("ONBOARDING",csv.proof).getBody()).isEqualTo(Map.of("code","LOT_INSTALL_HELD"));
    assertThat(csv.decide("AUTHORIZATION",2,true)).isEqualTo(200);
    for(var denied:List.of(installed("ONBOARDING",csv.proof),readHead("INGESTION",csv.query))){
      assertThat(status(denied)).isEqualTo(403);
      assertThat(denied.getBody()).isNull();
    }
  }

  @Test void columnSwapAtPromotionCannotMovePointer() throws Exception {
    var csv=ownerCsv(false,Set.of("collaudo"));
    completeOwner(csv);
    var claim=fixture.worker.claim();
    var bad=swapped(csv);
    when(fixture.owner.csvPublication(csv.mapping)).thenReturn(bad);
    assertThatThrownBy(()->fixture.worker.prepare(claim)).hasMessage("UDP_LOT_INVALID");
    assertThat(current()).isZero();
  }

  private static ObjectNode publishedQuery(CsvLotFixture csv){
    var query=csv.search.deepCopy();
    query.remove("limit");
    return query;
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void linkChoiceSurvivesInstallationHandoffPromotionAndRevocation(boolean choice) throws Exception {
    fixture.contract.linksChoice=choice;
    var csv=installOwner(CsvLotFixture.linked(fixture,head.partitionKey,choice),configureOwner());
    assertThat(csv.deliveries).hasSize(4);
    for(var d:csv.deliveries)assertThat(d.at("/payload/dataAccessLabels").size()).isEqualTo(choice?1:2);
    completeOwner(csv);
    fixture.worker.tick();
    var lots=LotHeadPostgresTest.serving(db);
    lots.linksChoice=true;
    var request=publishedQuery(csv).put("contract",CsvLinks.CONTRACT).put("pageSize",1);
    var caps=Set.of("urban.object.search","urban.object.read","urban.relationship.read","urban.object.related_search");
    var reader=new ServingAuthorizationContext("HUMAN","reader",TENANT,caps,Set.of("OPEN"),"d","r");
    var granted=new ServingAuthorizationContext("HUMAN","reader",TENANT,caps,Set.of("OPEN","RESTRICTED"),"d","r");
    var page=lots.publishedV2(request,reader);
    assertThat(page.get("count").asInt()).isEqualTo(2);
    assertThat(page.get("linksRestricted").booleanValue()).isEqualTo(!choice);
    assertThat(page.at("/items/0/groups").size()).isEqualTo(choice?1:0);
    assertThat(lots.relatedCount(csv.search,reader).path("count").asInt()).isEqualTo(choice?2:0);
    assertThat(lots.relatedCount(csv.search,granted).path("count").asInt()).isEqualTo(2);
    var full=lots.publishedV2(request,granted);
    assertThat(full.at("/items/0/groups/0/objects/0/properties/0/node").textValue()).isEqualTo("linked");
    assertThat(csv.decide("ONBOARDING",2,true)).isEqualTo(200);
    request.put("cursor",full.get("nextCursor").asText());
    assertThatThrownBy(()->lots.publishedV2(request,granted)).hasMessageContaining("404");
    assertThatThrownBy(()->lots.relatedCount(csv.search,granted)).hasMessageContaining("404");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void linkChoiceOwnerOutageResumesOnceUnlessWithdrawn(boolean withdraw) throws Exception {
    fixture.contract.linksChoice=true;
    var client=configureOwner();
    var csv=CsvLotFixture.linked(fixture,head.partitionKey,true);
    csv.checkAndGrant();
    var profile=fixture.owner.lotPublication(csv.mapping);
    when(fixture.owner.csvPublication(csv.mapping)).thenReturn(profile);
    csv.enqueue();
    var ref=UUID.fromString(str(csv.proof,"attestationRef"));
    var unavailable=mock(CsvOwnerClient.class);
    when(unavailable.candidate(any(),anyString(),anyString())).thenThrow(PublicationAccessFailure.network());
    fixture.gate.ownerClient=unavailable;
    fixture.gate.installNext();
    for(var pending:List.of(installed("ONBOARDING",csv.proof),readHead("INGESTION",csv.query))){
      assertThat(status(pending)).isEqualTo(503);
      assertThat(pending.getHeaders().getFirst("Retry-After")).isEqualTo("5");
      assertThat(pending.getBody()).isNull();
    }
    db.sql("""
        update ouf_udp.lot_install_job set attempts=127,retry_since=clock_timestamp()-interval '30 hours',
          due=clock_timestamp()-interval '1 second' where attestation_ref=:ref and state='READY'
        """).param("ref",ref).update();
    fixture.gate.installNext();
    assertThat(db.sql("""
        select state='READY' and attempts=128 and retry_since<clock_timestamp()-interval '24 hours'
          and due>clock_timestamp()+interval '14 minutes' from ouf_udp.lot_install_job where attestation_ref=:ref
        """).param("ref",ref).query(Boolean.class).single()).isTrue();
    var opened=db.sql("select issue_opened_at from ouf_udp.lot_install_job where attestation_ref=:ref")
        .param("ref",ref).query(OffsetDateTime.class).single();
    assertThat(opened).isNotNull();
    var restarted=new LotCompatibility(fixture.authorization,fixture.contract,fixture.owner,db,tx);
    restarted.ownerClient=client;
    restarted.head=head;
    restarted.installNext();
    if(withdraw){
      advanceCheckDay();
      assertThat(status(installed("ONBOARDING",csv.proof))).isEqualTo(503);
      assertThat(status(readHead("INGESTION",csv.query))).isEqualTo(503);
      assertThat(csv.decide("AUTHORIZATION",2,true)).isEqualTo(200);
      assertThat(status(installed("ONBOARDING",csv.proof))).isEqualTo(403);
    }
    db.sql("update ouf_udp.lot_install_job set due=clock_timestamp()-interval '1 second' where attestation_ref=:ref")
        .param("ref",ref).update();
    restarted.installNext();
    restarted.installNext();
    assertThat(db.sql("select count(*) from ouf_udp.lot_installation where attestation_ref=:ref")
        .param("ref",ref).query(Integer.class).single()).isEqualTo(withdraw?0:1);
    assertThat(db.sql("""
        select issue_opened_at=:opened and (issue_resolved_at is null)=:withdraw
        from ouf_udp.lot_install_job where attestation_ref=:ref
        """).param("ref",ref).param("opened",opened).param("withdraw",withdraw).query(Boolean.class).single()).isTrue();
    verify(fixture.owner,times(withdraw?1:2)).ownerRead(eq("lot-candidates"),any());
  }

  @Test void publishedDataRestrictsColumnsAgainAfterFirstPageAndWithdrawal() throws Exception {
    var csv=ownerCsv(false,Set.of("titolo"));
    completeOwner(csv);
    fixture.worker.tick();
    var serving=LotHeadPostgresTest.serving(db);
    var request=publishedQuery(csv).put("pageSize",1);
    var grant=new ServingAuthorizationContext("HUMAN","reader",TENANT,Set.of("urban.object.search"),
        Set.of("OPEN","RESTRICTED"),"d","r");
    var first=serving.published(request,grant);
    assertThat(first.items().getFirst().values()).containsKey(CsvColumnAccessTest.CODE);
    request.put("cursor",first.nextCursor());
    var second=serving.published(request,human());
    assertThat(second.count()).isEqualTo(serving.csvReceipt(csv.search,human()).count());
    assertThat(second.items().getFirst().values()).containsOnlyKeys(CsvColumnAccessTest.TITLE);
    assertThat(second.columns()).containsExactly(new LotServing.Column(CsvColumnAccessTest.TITLE));
    assertThat(second.nextCursor()).isNull();
    var foreign=new ServingAuthorizationContext("HUMAN","reader","other",grant.capabilities(),grant.allowedDataLabels(),"d","r");
    assertThatThrownBy(()->serving.published(publishedQuery(csv),foreign)).hasMessageContaining("404");
    assertThat(csv.decide("ONBOARDING",2,true)).isEqualTo(200);
    assertThatThrownBy(()->serving.published(request,grant)).hasMessageContaining("404");
  }

  @Test void publishedDataTraverses240RootsInPostgresOrder() throws Exception {
    var csv=installCsv(CsvLotFixture.manyRows(fixture,query.path("partitionKey").asText(),240));
    csv.prepare(1,null);
    fixture.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash")));
    reconcile(csv.deliveries,csv::accept);
    fixture.worker.tick();
    var serving=LotHeadPostgresTest.serving(db);
    var request=publishedQuery(csv);
    var receipt=serving.csvReceipt(csv.search,human());
    assertThat(receipt.count()).isEqualTo(240);
    var ids=new ArrayList<UUID>();
    for(int size:List.of(50,50,50,50,40)){
      var page=serving.published(request,human());
      assertThat(page.count()).isEqualTo(receipt.count());
      assertThat(page.items()).hasSize(size);
      page.items().forEach(item->ids.add(item.id()));
      if(ids.size()<240)request.put("cursor",page.nextCursor());
      else assertThat(page.nextCursor()).isNull();
    }
    assertThat(ids).containsExactlyElementsOf(db.sql("""
        select urban_object_id from ouf_udp.lot_visible_object where visible_hash=:hash
          and body->>'typeCode'=:type order by urban_object_id
        """).param("hash",visible(csv.outcome)).param("type",csv.type).query(UUID.class).list());
  }

  // Opening the document again for every object and edge makes the cost grow with the square of the lot. Then a
  // publication outlives the 30 seconds of its authorization, is rolled back, and never ends.
  @Test void aPublicationOpensItsDocumentAFixedNumberOfTimes() throws Exception {
    var csv=installCsv(CsvLotFixture.manyRows(fixture,query.path("partitionKey").asText(),600));
    csv.prepare(1,null);
    fixture.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash")));
    reconcile(csv.deliveries,csv::accept);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var prepared=fixture.worker.prepare(claim);
    long before=documentPagesRead();
    tx.executeWithoutResult(status->{
      fixture.worker.publish(claim,prepared);
      db.sql("select pg_stat_force_next_flush()").query().singleRow();
    });
    long read=documentPagesRead()-before;
    long pages=db.sql("""
        select pg_relation_size(reltoastrelid)/8192 from pg_class where oid='ouf_udp.lot_generation'::regclass
        """).query(Long.class).single();
    assertThat(pages).isPositive();
    assertThat(read).isPositive().isLessThan(60*pages);
    assertThat(db.sql("select count(*) from ouf_udp.lot_current where visible_hash=:h").param("h",visible(csv.outcome))
        .query(Integer.class).single()).isOne();
  }
  private long documentPagesRead(){
    return db.sql("""
        select coalesce(toast_blks_hit,0)+coalesce(toast_blks_read,0) from pg_statio_all_tables
        where schemaname='ouf_udp' and relname='lot_generation'
        """).query(Long.class).single();
  }

  @Test void columnAccessSurvivesPromotionAndFiltersEveryRead() throws Exception {
    var csv=ownerCsv(false,Set.of("titolo"));
    completeOwner(csv);
    fixture.worker.tick();
    var service=LotHeadPostgresTest.serving(db);
    var caps=Set.of("urban.object.search","urban.object.read","urban.object.history.read","lineage.object.read","lineage.property.read");
    var reader=new ServingAuthorizationContext("HUMAN","reader",TENANT,caps,Set.of("OPEN"),"d","r");
    var granted=new ServingAuthorizationContext("HUMAN","reader",TENANT,caps,Set.of("OPEN","RESTRICTED"),"d","r");
    String title=CsvColumnAccessTest.TITLE,code=CsvColumnAccessTest.CODE;
    for(var auth:List.of(reader,granted)){
      var receipt=service.csvReceipt(csv.search,auth);
      assertThat(receipt.count()).isEqualTo(2);
      assertThat(JSON.writeValueAsString(receipt)).doesNotContain(title,code,"M01","Luce","collaudo");
      var rows=service.search("urn:fixture:prisma:Modulo",null,3,csv.ref,auth);
      assertThat(rows).hasSize(2);
      for(var row:rows){
        var object=service.current((UUID)row.get("urban_object_id"),auth).orElseThrow();
        var expected=auth==reader?Set.of(title):Set.of(title,code);
        for(var item:List.of(service.project(row,"urban.object.search",auth),service.project(object,"urban.object.read",auth),
            service.history(object,Long.MAX_VALUE,null,10,auth).items().getFirst())){
          for(String field:List.of("properties","propertyDatatypes"))
            assertThat(((Map<?,?>)item.get(field)).keySet()).isEqualTo(expected);
        }
        assertThat(service.lineage(object,null,auth)).extracting(x->x.get("propertyIri")).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(service.lineage(object,code,auth)).hasSize(auth==reader?0:1);
      }
    }
    assertThat(csv.decide("ONBOARDING",2,true)).isEqualTo(200);
    assertThatThrownBy(()->service.csvReceipt(csv.search,granted)).isInstanceOf(ResponseStatusException.class);
  }

  @Test void columnAccessAllRestrictedIsInvisibleWithoutGrant() throws Exception {
    var csv=ownerCsv(false,Set.of());
    completeOwner(csv);
    fixture.worker.tick();
    var service=LotHeadPostgresTest.serving(db);
    var grant=new ServingAuthorizationContext("HUMAN","reader",TENANT,Set.of("urban.object.search"),Set.of("RESTRICTED"),"d","r");
    assertThat(service.csvReceipt(csv.search,grant).count()).isEqualTo(2);
    var page=service.published(publishedQuery(csv).put("pageSize",1),grant);
    assertThatThrownBy(()->service.published(publishedQuery(csv).put("cursor",page.nextCursor()),human()))
        .hasMessageContaining("404");
    assertThatThrownBy(()->service.csvReceipt(csv.search,human())).isInstanceOfSatisfying(ResponseStatusException.class,e->{
      assertThat(e.getStatusCode().value()).isEqualTo(404);
      assertThat(e.getReason()).isEqualTo("UDP_OBJECT_NOT_VISIBLE");
    });
  }

  @Test void columnAccessForcesRestrictedRawEvenWithOnlyOpenProperties() throws Exception {
    var csv=ownerCsv(false,Set.of("sigla","titolo"));
    var api=new RuntimeLakeApi(fixture.authorization,fixture.lake,365,"AUDIT","OPEN");
    api.runs=fixture.intake.runs;
    var body=rawBody(csv,"new","row");
    assertThat(api.store(body,rawRequest(body)).getStatusCode().value()).isEqualTo(201);
    assertThat(db.sql("select access_label from ouf_udp.lake_object where content_hash=:h")
        .param("h",body.contentHash()).query(String.class).single()).isEqualTo("RESTRICTED");
  }

  @Test void columnAccessRejectsOpenRawAndReorderedHandoffBeforeIntake() throws Exception {
    var csv=ownerCsv(false,Set.of("titolo"));
    var changed=csv.deliveries.getFirst().deepCopy();
    var labels=((ObjectNode)changed.get("payload")).withArray("dataAccessLabels");
    labels.add(labels.remove(0));
    ((ObjectNode)changed.get("item")).put("payloadHash",hash(changed.get("payload")));
    assertThatThrownBy(()->deliverOwner(csv,changed)).hasMessage("UDP_LOT_INVALID");
    var open=csv.deliveries.getFirst().deepCopy();
    var bytes=(csv.rows.get(0).toString()+"\n").getBytes(StandardCharsets.UTF_8);
    var raw=fixture.lake.store(bytes,TENANT,SOURCE,csv.type,"RAW","application/json","AUDIT","OPEN",
        OffsetDateTime.now().plusDays(365),str(open.get("payload"),"lineageId"));
    ((ObjectNode)open.get("payload")).put("rawObjectRef","lake://"+raw.id());
    ((ObjectNode)open.get("item")).put("payloadHash",hash(open.get("payload")));
    assertThatThrownBy(()->deliverOwner(csv,open)).hasMessage("UDP_LOT_INVALID");
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Long.class).single()).isZero();
  }

  void completeOwner(CsvLotFixture csv){
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
    reconcile(csv.deliveries,d->deliverOwner(csv,d));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"plain","columns","excluded","local","linked"})
  void aRunWithAGrantDeliversItsGroups(String kind) throws Exception {
    fixture.contract.linksChoice=kind.equals("linked");
    var csv=switch(kind){
      case "plain" -> ownerCsv(true);
      case "columns" -> ownerCsv(false,Set.of("titolo"));
      case "excluded" -> ownerCsv(false,Set.of());
      case "linked" -> installOwner(CsvLotFixture.linked(fixture,head.partitionKey,true),configureOwner());
      default -> localCsv(1,2);
    };
    when(fixture.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    var bulk=new LotGroupApi(fixture.authorization,new LotGroupIntake(db,tx,fixture.intake,fixture.contract,fixture.nativeIntake,
        lakes,BulkLot.originals(fixture),fixture.validator),8);
    var lot=BulkLot.csv(csv);
    if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
    fixture.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var groups=lot.groups(1);
    var manifest=lot.manifest(true,groups);
    var announced=lot.announce(bulk,manifest);
    assertThat(announced.status()).as(announced.toString()).isEqualTo(200);
    for(var g:groups.subList(1,groups.size())){
      var answer=lot.send(bulk,g);
      assertThat(answer.status()).as(answer.toString()).isEqualTo(200);
      assertThat(answer.body().get("rejected")).isEmpty();
    }
    // A caller without the grant, or with another one, does not enter.
    when(fixture.authorization.ownerBound(any())).thenReturn(false);
    assertThat(lot.send(bulk,groups.getFirst()).status()).isEqualTo(403);
    when(fixture.authorization.ownerBound(any())).thenReturn(true);
    var runs=fixture.intake.runs;
    var other=mock(PublishedRuntimeConfiguration.class);
    when(other.ownerRead(eq("lot-runs"),any())).thenAnswer(call->JSON.writeValueAsBytes(((ObjectNode)decode(
        fixture.owner.ownerRead("lot-runs",call.getArgument(1)))).put("grantHash",hash("other"))));
    fixture.intake.runs=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(other));
    assertThat(lot.send(bulk,groups.getFirst()).status()).isEqualTo(403);
    fixture.intake.runs=runs;
    assertThat(lot.send(bulk,groups.getFirst()).status()).isEqualTo(200);
    new LotClosure(db,tx).run();
    assertThat(db.sql("select transport||' '||state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("BULK READY");

    // What it shows is what the same rows show one by one.
    fixture.worker.tick();
    assertThat(db.sql("select state||coalesce(' '||reason,'') from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
    assertThat(db.sql("select state from ouf_udp.lot_build").query(String.class).single()).isEqualTo("PUBLISHED");
    var grouped=LotVisible.of(db,lot.id(),csv.search);
    LotReadings.same(db,tx,csv.search,kind+", grouped");
    LotVisible.forget(db,tx);
    completeOwner(csv);
    fixture.worker.tick();
    var single=LotVisible.of(db,lot.id(),csv.search);
    LotReadings.same(db,tx,csv.search,kind+", single");
    single.forEach((view,rows)->assertThat(grouped.get(view)).as(view).isEqualTo(rows));
    assertThat(single.get("links").toString()).contains(kind.equals("linked")?"\"count\":2":"\"count\":0");
  }

  /** The messages of a real run in their real order, with more elements than the single route accepts. */
  @Test void theHeadNeverRefusesAGroupedLotWhateverItsSizeAndStep() throws Exception {
    when(fixture.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    fixture.contract.linksChoice=true;
    fixture.intake.grouped=true;
    var csv=CsvLotFixture.manyLinked(fixture,head.partitionKey,2_501,3);
    csv.commonRaw=fixture.lake.store("{\"many\":true}".getBytes(),TENANT,SOURCE,"row","RAW","application/json","AUDIT","RESTRICTED",
        java.time.OffsetDateTime.now().plusDays(365),"many");
    installOwner(csv,configureOwner());
    var bulk=new LotGroupApi(fixture.authorization,new LotGroupIntake(db,tx,fixture.intake,fixture.contract,fixture.nativeIntake,
        lakes,BulkLot.originals(fixture),fixture.validator),8);
    var closure=new LotClosure(db,tx);
    JsonNode published=null;
    for(int sequence=1;sequence<=2;sequence++){
      if(sequence>1){
        csv.deliveries.clear();
        csv.prepare(sequence,visible(published));
        when(fixture.owner.ownerRead(eq("lot-runs"),any())).thenAnswer(ownerRun(csv));
      }
      assertCsvHead(csv,published);
      var lot=BulkLot.csv(csv);
      if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
      assertThat(lot.messages).hasSizeGreaterThan(10_000);
      assertCsvHead(csv,published);
      fixture.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
      assertCsvHead(csv,published);
      closure.run();
      assertThat(fixture.worker.claim()).isNull();
      var groups=lot.groups(1_000);
      assertThat(lot.announce(bulk,lot.manifest(true,groups)).status()).isEqualTo(200);
      for(var group:groups){
        assertCsvHead(csv,published);
        assertThat(lot.send(bulk,group).status()).isEqualTo(200);
      }
      assertCsvHead(csv,published);
      closure.run();
      assertThat(candidate(lot)).isEqualTo("READY");
      assertCsvHead(csv,published);
      var claim=fixture.worker.claim();
      var prepared=fixture.worker.prepare(claim);
      assertCsvHead(csv,published);
      tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
      assertThat(candidate(lot)).isEqualTo("PROMOTED");
      published=lot.outcome;
      assertCsvHead(csv,published);
    }
  }
  private String candidate(BulkLot lot){
    return db.sql("select state||coalesce(' '||reason,'') from ouf_udp.lot_candidate where id=:id").param("id",lot.id())
        .query(String.class).single();
  }

  // A proof of the owner lasts 30 seconds, by its contract. The clock below moves by itself, nobody waits.
  private final java.util.concurrent.atomic.AtomicLong ahead=new java.util.concurrent.atomic.AtomicLong();

  private BulkLot closed(boolean active) throws Exception {
    when(fixture.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    configureOwner();
    var clock=new java.time.Clock(){
      @Override public java.time.ZoneId getZone(){return java.time.ZoneOffset.UTC;}
      @Override public java.time.Clock withZone(java.time.ZoneId zone){return this;}
      @Override public java.time.Instant instant(){return java.time.Instant.ofEpochMilli(System.currentTimeMillis()+ahead.get());}
    };
    var client=new CsvOwnerClient(fixture.owner,clock);
    fixture.gate.ownerClient=client;
    var csv=installOwner(new CsvLotFixture(fixture,head.partitionKey,true),client);
    fixture.worker.partSize=1;
    fixture.worker.workers=1;
    var lot=BulkLot.csv(csv);
    var first=csv.outcome.get("lot");
    var publication=db.sql("select event_id::text from ouf_udp.lot_control where bundle_ref=:r and kind='authority' and producer='ONBOARDING'")
        .param("r",csv.ref).query(String.class).single();
    when(fixture.owner.ownerRead(eq("lot-runs"),any())).thenAnswer(call->JSON.writeValueAsBytes(
        call.<ObjectNode>getArgument(1).deepCopy().put("contract","ouf.lot-run.v1").put("mode","CSV")
          .put("state",active || ahead.get()==0?"ACTIVE":"REVOKED").put("validUntil",clock.millis()+30000).put("publicationId",publication)
          .put("lotId",str(first,"lotId")).put("grantHash",hash("grant "+str(first,"lotId"))).put("bundleRef",csv.ref)));
    if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
    var bulk=new LotGroupApi(fixture.authorization,new LotGroupIntake(db,tx,fixture.intake,fixture.contract,fixture.nativeIntake,
        lakes,BulkLot.originals(fixture),fixture.validator),8);
    fixture.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var groups=lot.groups(1);
    assertThat(lot.announce(bulk,lot.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups)assertThat(lot.send(bulk,group).status()).isEqualTo(200);
    new LotClosure(db,tx).run();
    return lot;
  }
  private void beforeEach(String statement,Runnable action){
    org.springframework.test.util.ReflectionTestUtils.setField(fixture.worker,"db",
        BulkLot.tapped(db,sql->{if(sql.contains(statement))action.run();}));
  }
  private String candidate(){
    return db.sql("select state||coalesce(' '||reason,'')||' '||total_attempts from ouf_udp.lot_candidate").query(String.class).single();
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(ints={9_500,40_000})
  void aPreparationLongerThanItsProofIsPublishedAtTheFirstAttempt(int each) throws Exception {
    closed(true);
    // Three parts: at the end the first proof has just a moment left, or has been over for a long time.
    beforeEach("insert into ouf_udp.lot_object",()->ahead.addAndGet(each));
    var moved=new java.util.concurrent.atomic.AtomicBoolean();
    var slow=(JdbcClient)org.springframework.test.util.ReflectionTestUtils.getField(fixture.worker,"db");
    org.springframework.test.util.ReflectionTestUtils.setField(fixture.worker,"db",BulkLot.tapped(slow,sql->{
      if(sql.contains("set state='PUBLISHED'") && moved.compareAndSet(false,true))ahead.addAndGet(10_000);
    }));
    fixture.worker.tick();
    assertThat(moved.get()).isTrue();
    assertThat(ahead.get()).isEqualTo(3*each+10_000);
    assertThat(candidate()).isEqualTo("PROMOTED 1");
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(strings={"OWNER","WITHDRAWAL"})
  void aRevocationDuringThePreparationIsNeverPublished(String who) throws Exception {
    closed(false);
    var once=new java.util.concurrent.atomic.AtomicBoolean();
    beforeEach("insert into ouf_udp.lot_object",()->{
      if(!once.compareAndSet(false,true))return;
      if(who.equals("OWNER"))ahead.set(1);
      else db.sql("update ouf_udp.lot_profile set revoked=true").update();
    });
    for(int i=0;i<3;i++){
      fixture.worker.tick();
      assertThat(db.sql("select count(*) from ouf_udp.lot_current").query(Integer.class).single()).isZero();
      db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()-interval '1 second' where state='READY'").update();
    }
    assertThat(once.get()).isTrue();
    assertThat(candidate()).doesNotStartWith("PROMOTED");
    if(!who.equals("OWNER"))assertThat(candidate()).startsWith("HELD REVOKED");
  }

  /** The first pass only numbers equal rows and places the elements: their proofs are verified once, by the second. */
  @Test void theElementsOfAFileWithAVocabularyAreVerifiedOnlyOnce() throws Exception {
    var statements=new java.util.concurrent.ConcurrentLinkedQueue<String>();
    coded(150,1,statements::add);
    assertThat(statements).filteredOn(sql->sql.contains("d.payload::text")).hasSize(300/50);
    // One proof and one identity of its own for each row.
    assertThat(db.sql("select count(distinct row_key) from ouf_udp.codelist_property_state").query(Integer.class).single()).isEqualTo(150);
  }

  /** Whatever a reader may see, and whatever the objects have: counted by class it is the same as object by object. */
  @Test void theCountsOfAGenerationShowWhatItsObjectsShow() throws Exception {
    var csv=coded(20,3,sql->{});
    String visible=db.sql("select visible_hash from ouf_udp.lot_current").query(String.class).single();
    assertThat(LotReadings.same(db,tx,csv.search,"as written")).isPositive();
    int shown=0;
    for(int seed=0;seed<40;seed++){
      int state=seed;
      shown+=tx.execute(status->{
        status.setRollbackOnly();
        db.sql("set local session_replication_role=replica").update();
        var random=new java.util.Random(state);
        LotReadings.change(db,visible,csv.mapping.get("include"),random);
        if(random.nextInt(3)==0)LotReadings.project(db,visible,csv.mapping.get("include"),random);
        return LotReadings.same(db,nested(),csv.search,"state "+state,random);
      });
    }
    assertThat(shown).isGreaterThan(200);
  }
  private org.springframework.transaction.support.TransactionTemplate nested(){
    var nested=new org.springframework.transaction.support.TransactionTemplate(tx.getTransactionManager());
    nested.setPropagationBehavior(org.springframework.transaction.TransactionDefinition.PROPAGATION_NESTED);
    return nested;
  }

  private CsvLotFixture coded(int rows,int linked,java.util.function.Consumer<String> before) throws Exception {
    var csv=codedReady(rows,linked,true);
    org.springframework.test.util.ReflectionTestUtils.setField(fixture.worker,"db",BulkLot.tapped(db,before));
    fixture.worker.partSize=50;
    fixture.worker.tick();
    assertThat(candidate()).isEqualTo("PROMOTED 1");
    return csv;
  }
  private CsvLotFixture codedReady(int rows,int linked,boolean grouped) throws Exception {
    when(fixture.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    fixture.contract.linksChoice=true;
    var csv=CsvLotFixture.manyCoded(fixture,head.partitionKey,rows,linked);
    installOwner(csv,configureOwner());
    csv.coded(CsvLotFixture.vocabulary(300));
    csv.deliveries.clear();
    csv.prepare(1,null);
    when(fixture.owner.ownerRead(eq("lot-runs"),any())).thenAnswer(ownerRun(csv));
    if(!grouped){
      completeOwner(csv);
      return csv;
    }
    var intake=new LotGroupIntake(db,tx,fixture.intake,fixture.contract,fixture.nativeIntake,lakes,BulkLot.originals(fixture),fixture.validator);
    intake.codelistRecovery=csv.recovery();
    var bulk=new LotGroupApi(fixture.authorization,intake,8);
    var lot=BulkLot.csv(csv);
    if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
    fixture.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var groups=lot.groups(100);
    assertThat(lot.announce(bulk,lot.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups)assertThat(lot.send(bulk,group).status()).isEqualTo(200);
    new LotClosure(db,tx).run();
    return csv;
  }

  private static CodelistIndexCache off(){
    var codes=org.mockito.Mockito.mock(CodelistIndexCache.class,org.mockito.Mockito.withSettings().stubOnly());
    org.mockito.Mockito.doCallRealMethod().when(codes).version(any());
    return codes;
  }

  @org.junit.jupiter.params.ParameterizedTest @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void aVocabularyVersionSwitchedOffStopsNothingForGood(boolean grouped) throws Exception {
    codedReady(6,1,grouped);
    var on=fixture.contract.codes;
    // The module restarts without the variable, and more than once.
    fixture.contract.codes=off();
    for(int restart=1;restart<3;restart++){
      fixture.worker.tick();
      assertThat(candidate()).startsWith("READY").endsWith(" "+restart);
      db.sql("update ouf_udp.lot_candidate set due=clock_timestamp()-interval '1 second'").update();
    }
    fixture.contract.codes=on;
    fixture.worker.tick();
    assertThat(candidate()).isEqualTo("PROMOTED 3");
  }

  @Test void theReadingOfAVocabularyWaitsForItsVersion() throws Exception {
    var csv=codedReady(6,1,true);
    fixture.contract.codes=off();
    var recovery=new CodelistLotRecovery(db,tx,fixture.contract);
    assertThatThrownBy(()->recovery.prepare(csv.mapping,null)).isInstanceOf(RuntimeException.class);
    java.util.function.Supplier<String> operation=()->db.sql("select state from ouf_udp.codelist_recovery_operation").query(String.class).single();
    assertThat(operation.get()).isEqualTo("READY");
    db.sql("update ouf_udp.codelist_recovery_operation set due=clock_timestamp()-interval '1 second'").update();
    new CodelistLotRecovery(db,tx,fixture.contract).tick();
    assertThat(operation.get()).isEqualTo("READY");
  }

  @Test void fromTheOriginalToOneElementWithAStopInBetween() throws Exception {
    when(fixture.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
    var csv=ownerCsv(true);
    var lot=BulkLot.csv(csv);
    var file=lot.parts().getFirst();
    fixture.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var groups=lot.groups(2);
    var manifest=lot.manifest(true,groups);
    java.util.function.Supplier<Integer> references=()->db.sql("select blocking_lineage_refs from ouf_udp.lake_object where lake_object_id=:id")
        .param("id",file.lake()).query(Integer.class).single();
    int before=references.get(); // Other tests store the same bytes, and the same bytes are one object.
    var stopping=new LotGroupApi(fixture.authorization,new LotGroupIntake(BulkLot.tapped(db,sql->{
      if(sql.contains("insert into ouf_udp.lot_group"))throw new IllegalStateException("stop");
    }),tx,fixture.intake,fixture.contract,fixture.nativeIntake,lakes,BulkLot.originals(fixture),fixture.validator),8);
    assertThatThrownBy(()->lot.announce(stopping,manifest)).hasMessage("stop");
    assertThat(references.get()).isEqualTo(before);
    assertThat(db.sql("select count(*) from ouf_udp.lot_original").query(Integer.class).single()).isZero();

    restartOwner();
    var bulk=new LotGroupApi(fixture.authorization,new LotGroupIntake(db,tx,fixture.intake,fixture.contract,fixture.nativeIntake,
        lakes,BulkLot.originals(fixture),fixture.validator),8);
    // The sender starts again from the beginning, with the same bytes and after its own outcome.
    assertThat(lot.receive(BulkLot.originals(fixture),1)).isEqualTo(new LakeOriginals.Receipt(file.lake(),true));
    for(int turn=0;turn<2;turn++){
      var answer=lot.announce(bulk,manifest);
      assertThat(answer.status()).as(answer.toString()).isEqualTo(200);
      assertThat(answer.body().get("duplicate").booleanValue()).isEqualTo(turn>0);
      assertThat(references.get()).isEqualTo(before+1);
      for(var g:groups)assertThat(lot.send(bulk,g).status()).isEqualTo(200);
    }
    new LotClosure(db,tx).run();
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("READY");
    assertThat(references.get()).isEqualTo(before+1);

    // One element: its content is the record of its row, its origin the whole file, which no reader of elements may open.
    var sent=lot.messages.get(1);
    var stored=db.sql("""
        select d.payload::text,r.record from ouf_udp.lot_delivery d join ouf_udp.lot_row r on r.candidate_id=d.candidate_id
          and r.ordinal=d.row_ordinal where d.handoff_id=:h
        """).param("h",str(sent.get("item"),"handoffId")).query().singleRow();
    var payload=read((String)stored.get("payload"));
    assertThat(payload).isEqualTo(read(sent.get("payload").toString()));
    assertThat(read((String)stored.get("record"))).isEqualTo(csv.rows.get(1));
    var raw=fixture.nativeIntake.sourceRaw(LotIntake.map(payload),LotIntake.map(payload.get("sourceIdentity")),true);
    assertThat(raw.id()).isEqualTo(file.lake());
    assertThatThrownBy(()->fixture.nativeIntake.sourceRaw(LotIntake.map(payload),LotIntake.map(payload.get("sourceIdentity"))))
        .hasMessageContaining("UDP_RAW_REFERENCE_NOT_VERIFIED");
    assertThatThrownBy(()->fixture.lake.readSourceRaw(raw,null)).hasMessageContaining("UDP_RAW_ORIGINAL_RESTRICTED");
  }

  private void reconcile(List<ObjectNode> deliveries,java.util.function.Function<ObjectNode,LotIntake.Ack> send){
    var pending=deliveries.stream().filter(d->send.apply(d).pending()).toList();
    for(var d:pending)assertThat(send.apply(d).ref()).isNotBlank();
  }

  @Test void a03A10A11A23FirstGrantIsImmutableAndLocalDenialSurvivesRestart() throws Exception {
    var csv=ownerCsv();
    var one=csv.deliveries.getFirst();
    var lot=one.get("lot");
    var runs=fixture.intake.runs;
    var raw=runs.client.run(TENANT,SOURCE,str(lot,"ingestionRunId"),CsvOwnerClient.Operation.RAW);
    assertThatThrownBy(()->runs.raw(raw,"wrong",()->{},()->true)).isInstanceOf(ResponseStatusException.class);
    assertThat(runs.raw(raw,csv.type,()->{},()->true)).isTrue();
    var changedOwner=mock(PublishedRuntimeConfiguration.class);
    when(changedOwner.ownerRead(eq("lot-runs"),any())).thenAnswer(call->{
      var answer=(ObjectNode)decode(fixture.owner.ownerRead("lot-runs",call.getArgument(1)));
      return JSON.writeValueAsBytes(answer.put("grantHash",hash("other")));
    });
    var restarted=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(changedOwner));
    var changed=restarted.client.run(TENANT,SOURCE,str(lot,"ingestionRunId"),CsvOwnerClient.Operation.RAW);
    assertThatThrownBy(()->restarted.raw(changed,csv.type,()->{},()->true)).isInstanceOf(ResponseStatusException.class);
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
    assertThat(deliverOwner(csv,csv.deliveries.getLast()).pending()).isTrue();
    assertThat(deliverOwner(csv,one).duplicate()).isFalse();
    assertThat(deliverOwner(csv,one).duplicate()).isTrue();
    assertThat(csv.decide("AUTHORIZATION",2,true)).isEqualTo(200);
    assertThatThrownBy(()->runs.raw(raw,csv.type,()->{},()->{throw new AssertionError();})).isInstanceOf(ResponseStatusException.class);
    assertThatThrownBy(()->deliverOwner(csv,one)).isInstanceOf(ResponseStatusException.class);
    fixture.intake.runs=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(fixture.owner));
    assertThatThrownBy(()->deliverOwner(csv,one)).isInstanceOf(ResponseStatusException.class);
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Long.class).single()).isOne();
    assertThat(current()).isZero();
  }

  @Test void a13EarlyWithdrawalCannotBeOverriddenByCheckOrPositiveEvent() throws Exception {
    var csv=new CsvLotFixture(fixture,head.partitionKey);
    when(fixture.authorization.ownerBound(any())).thenReturn(true);
    var veto=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT)
        .put("sourceId",SOURCE).put("bundleRef",csv.ref).put("sequence",1)
        .put("version",csv.practice).put("effectiveAt",Instant.now().toString());
    assertThat(status(fixture.deliver("onboarding","withdrawals",veto))).isEqualTo(200);
    fixture.gate.ownerClient=mock(CsvOwnerClient.class);
    when(fixture.gate.ownerClient.candidate(any(),anyString(),anyString())).thenReturn(System.currentTimeMillis()+25000);
    assertThatThrownBy(csv::checkAndGrant).isInstanceOf(ResponseStatusException.class);
    assertThatThrownBy(()->csv.decide("ONBOARDING",1,false)).isInstanceOf(ResponseStatusException.class);
    assertThat(db.sql("select count(*) from ouf_udp.lot_attestation where bundle_ref=:r")
        .param("r",csv.ref).query(Long.class).single()).isZero();
  }

  private RuntimeLakeApi.Write rawBody(CsvLotFixture csv,String data,String object){
    String run=str(csv.outcome.get("lot"),"ingestionRunId");
    byte[] bytes=(run+data).getBytes(StandardCharsets.UTF_8);
    return new RuntimeLakeApi.Write(run,SOURCE,csv.type,object,"RAW",Base64.getEncoder().encodeToString(bytes),
        RuntimeLakeApi.hash(bytes),"raw:"+hash(run).substring(7));
  }

  private static MockHttpServletRequest rawRequest(RuntimeLakeApi.Write body){
    var request=new MockHttpServletRequest();
    request.addHeader("Idempotency-Key",body.idempotencyKey());
    return request;
  }

  @Test void simultaneousRawKeysPinExactlyOneBodyAcrossRestart() throws Exception {
    var csv=ownerCsv();
    var lakeApi=new RuntimeLakeApi(fixture.authorization,fixture.lake,365,"AUDIT","OPEN");
    lakeApi.runs=fixture.intake.runs;
    var a=rawBody(csv,"a","row");
    var b=rawBody(csv,"b","row");
    var start=new CyclicBarrier(4);
    var attempts=new ArrayList<Future<Integer>>();
    try(var pool=Executors.newFixedThreadPool(4)){
      for(var body:List.of(a,b,b,a))attempts.add(pool.submit(()->{
        start.await(5,TimeUnit.SECONDS);
        try{return lakeApi.store(body,rawRequest(body)).getStatusCode().value();}
        catch(ResponseStatusException failure){return failure.getStatusCode().value();}
      }));
      var codes=new ArrayList<Integer>();
      for(var attempt:attempts)codes.add(attempt.get(20,TimeUnit.SECONDS));
      assertThat(codes).containsExactlyInAnyOrder(201,201,409,409);
      var winner=codes.getFirst()==201?a:b;
      var reference=lakeApi.store(winner,rawRequest(winner)).getBody();
      lakeApi.runs=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(fixture.owner));
      assertThat(lakeApi.store(winner,rawRequest(winner)).getBody()).isEqualTo(reference);
      var drift=rawBody(csv,winner==a?"a":"b","different");
      assertThatThrownBy(()->lakeApi.store(drift,rawRequest(drift))).isInstanceOfSatisfying(
          ResponseStatusException.class,e->assertThat(e.getStatusCode()+" "+e.getReason()).isEqualTo("409 CONFLICT UDP_RAW_KEY_CONFLICT"));
      assertThat(db.sql("select count(*) from ouf_udp.lake_object where content_hash in (:a,:b)")
          .param("a",a.contentHash()).param("b",b.contentHash()).query(Long.class).single()).isOne();
    }
  }

  @Test void ambiguousRawResumesOnSavedLocatorAndRejectsChangedIntentWhilePaused() throws Exception {
    var csv=ownerCsv();
    var body=rawBody(csv,"lost","row");
    var storage=spy(new HandoffLakeCommitRuntimeTest.Storage());
    var provider=mock(org.springframework.beans.factory.ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(storage);
    var lake=new LakeLifecycleService(beans.getBean(LakeCatalogRepository.class),provider);
    var lakeApi=new RuntimeLakeApi(fixture.authorization,lake,365,"AUDIT","OPEN");
    lakeApi.runs=fixture.intake.runs;
    LakeObjectStoragePort.RawPut lost=()->CompletableFuture.failedFuture(new TimeoutException());
    doReturn(lost).when(storage).prepareRaw(any(),any(),any(),any());
    assertThatThrownBy(()->lakeApi.store(body,rawRequest(body))).isInstanceOfSatisfying(
        PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
    var row=db.sql("""
        select lake_object_id,locator,state from ouf_udp.lot_owner_raw join ouf_udp.lake_object using(lake_object_id)
        where run_id=:run and idempotency_key=:key
        """).param("run",UUID.fromString(body.runId())).param("key",body.idempotencyKey()).query().singleRow();
    assertThat(row.get("state")).isEqualTo("STAGED");
    var other=rawBody(csv,"changed","row");
    assertThatThrownBy(()->lakeApi.store(other,rawRequest(other))).isInstanceOfSatisfying(
        ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(409));
    storage.put((String)row.get("locator"),Base64.getDecoder().decode(body.contentBase64()),"application/json",body.contentHash());
    lakeApi.runs=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(fixture.owner));
    assertThat(lakeApi.store(body,rawRequest(body)).getBody()).containsEntry("objectRef","lake://"+row.get("lake_object_id"));
    verify(storage,times(1)).prepareRaw(any(),any(),any(),any());
  }

  @Test void originalPinsTheRunBeforeItsOutcomeAndNeedsTheOwnersGrant() throws Exception {
    var csv=ownerCsv();
    var lot=csv.outcome.get("lot");
    String run=str(lot,"ingestionRunId");
    byte[] file=("sigla;titolo;esclusa\n"+run+"\n").getBytes(java.nio.charset.StandardCharsets.UTF_8);
    var deposit=new LakeOriginalsTest.Deposit();
    var provider=mock(org.springframework.beans.factory.ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(deposit);
    var originals=new LakeOriginals(db,tx,beans.getBean(LakeCatalogRepository.class),provider,365,"AUDIT",60);
    originals.runs=fixture.intake.runs;
    var part=new LakeOriginals.Part(TENANT,SOURCE,run,1,RuntimeLakeApi.hash(file),file.length,"text/csv");
    // Without the owner's binding the same source is closed.
    assertThatThrownBy(()->originals.receive(part,new java.io.ByteArrayInputStream(file),false,()->{}))
        .isInstanceOf(ResponseStatusException.class);
    assertThat(deposit.calls).isEmpty();
    var receipt=originals.receive(part,new java.io.ByteArrayInputStream(file),true,()->{});
    assertThat(db.sql("select count(*) from ouf_udp.lot_owner_run where run_id=:r and lot_id=:l").param("r",UUID.fromString(run))
        .param("l",UUID.fromString(str(lot,"lotId"))).query(Long.class).single()).isOne();
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
    assertThat(originals.receive(part,new java.io.ByteArrayInputStream(file),true,()->{}))
        .isEqualTo(new LakeOriginals.Receipt(receipt.lake(),true));
    var late=new LakeOriginals.Part(TENANT,SOURCE,run,2,part.hash(),part.bytes(),"text/csv");
    assertThatThrownBy(()->originals.receive(late,new java.io.ByteArrayInputStream(file),true,()->{}))
        .isInstanceOfSatisfying(LotBulk.Refused.class,e->assertThat(e.code).isEqualTo("UDP_ORIGINAL_CLOSED"));
    // The permission to upload is still cached: a denial of any other operation withdraws it.
    doThrow(PublicationAccessFailure.status(403,null,Instant.now())).when(fixture.owner).ownerRead(eq("lot-runs"),any());
    assertThatThrownBy(()->originals.runs.client.run(TENANT,SOURCE,run,CsvOwnerClient.Operation.PROMOTE))
        .isInstanceOf(PublicationAccessFailure.class);
    assertThatThrownBy(()->originals.receive(part,new java.io.ByteArrayInputStream(file),true,()->{}))
        .isInstanceOf(PublicationAccessFailure.class);
  }

  private void denyRaw(CsvLotFixture csv){
    var client=fixture.intake.runs.client;
    doThrow(PublicationAccessFailure.status(403,null,Instant.now())).when(fixture.owner).ownerRead(eq("lot-runs"),any());
    assertThatThrownBy(()->client.run(TENANT,SOURCE,str(csv.outcome.get("lot"),"ingestionRunId"),
        CsvOwnerClient.Operation.RAW)).isInstanceOf(PublicationAccessFailure.class);
  }

  @Test void denialAfterHandoffWritesRollsBackBeforeCommit() throws Exception {
    var csv=ownerCsv();
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
    assertThat(deliverOwner(csv,csv.deliveries.getLast()).pending()).isTrue();
    assertThatThrownBy(()->tx.executeWithoutResult(status->{
      assertThat(deliverOwner(csv,csv.deliveries.getFirst()).ref()).isNotBlank();
      denyRaw(csv);
    })).isInstanceOf(ResponseStatusException.class);
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Long.class).single()).isZero();
  }

  @Test void denialFromRawAfterPreparePreventsPromotionWithoutWithdrawalEvent() throws Exception {
    var csv=ownerCsv();
    completeOwner(csv);
    var claim=fixture.worker.claim();
    var prepared=fixture.worker.prepare(claim);
    denyRaw(csv);
    assertThatThrownBy(()->tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared)))
        .isInstanceOf(ResponseStatusException.class);
    assertThat(current()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isZero();
  }

  @Test void a15RawBeforeStoreAndA23ReplayAfterWithdrawal() throws Exception {
    var csv=ownerCsv();
    var lakeApi=new RuntimeLakeApi(fixture.authorization,fixture.lake,365,"AUDIT","OPEN");
    lakeApi.runs=fixture.intake.runs;
    var request=new MockHttpServletRequest();
    String run=str(csv.outcome.get("lot"),"ingestionRunId");
    byte[] bytes=run.getBytes(StandardCharsets.UTF_8);
    var body=new RuntimeLakeApi.Write(run,SOURCE,csv.type,"row","RAW",Base64.getEncoder().encodeToString(bytes),
        RuntimeLakeApi.hash(bytes),"raw:example");
    request.addHeader("Idempotency-Key",body.idempotencyKey());
    var other=new RuntimeLakeApi.Write(run,SOURCE,"wrong","row","RAW",body.contentBase64(),body.contentHash(),"raw:example");
    assertThatThrownBy(()->lakeApi.store(other,request)).isInstanceOf(ResponseStatusException.class);
    String count="select count(*) from ouf_udp.lake_object where content_hash=:h";
    assertThat(db.sql(count).param("h",body.contentHash()).query(Long.class).single()).isZero();
    var ack=lakeApi.store(body,request);
    assertThat(lakeApi.store(body,request).getBody()).isEqualTo(ack.getBody());
    verify(fixture.owner,times(1)).ownerRead(eq("lot-runs"),any());
    var veto=JSON.createObjectNode().put("eventId",UUID.randomUUID().toString()).put("tenant",TENANT)
        .put("sourceId",SOURCE).put("bundleRef",csv.ref).put("sequence",1)
        .put("version",csv.practice).put("effectiveAt",Instant.now().toString());
    assertThat(status(fixture.deliver("onboarding","withdrawals",veto))).isEqualTo(200);
    assertThatThrownBy(()->lakeApi.store(body,request)).isInstanceOf(ResponseStatusException.class);
    lakeApi.runs=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(fixture.owner));
    assertThatThrownBy(()->lakeApi.store(body,request)).isInstanceOf(ResponseStatusException.class);
    assertThat(db.sql(count).param("h",body.contentHash()).query(Long.class).single()).isOne();
  }

  @Test void a21PromotionResumesWithFreshProofAndA19A20StillRequireLiveVisibilityAndHumanRights() throws Exception {
    var csv=ownerCsv();
    completeOwner(csv);
    var remote=fixture.worker.runs;
    var unavailable=mock(CsvOwnerClient.class);
    when(unavailable.run(any(),any(),any(),any())).thenThrow(PublicationAccessFailure.status(503,"7200",Instant.now()));
    fixture.worker.runs=new CsvRunAuthority(db,tx,head,unavailable);
    fixture.worker.tick();
    assertThat(db.sql("""
        select state='READY' and reason='PUBLICATION_UNAVAILABLE' and attempts=1
           and due>clock_timestamp()+interval '119 minutes' from ouf_udp.lot_candidate
        """).query(Boolean.class).single()).isTrue();
    assertThat(current()).isZero();
    db.sql("update ouf_udp.lot_candidate set due=clock_timestamp(),retry_after=null").update();
    fixture.worker.runs=remote;
    fixture.worker.tick();
    var serving=LotHeadPostgresTest.serving(db);
    assertThat(serving.csvReceipt(csv.search,human()).state()).isEqualTo("VISIBLE");
    var denied=new ServingAuthorizationContext("HUMAN","other",TENANT,Set.of("urban.object.search"),Set.of(),"d","r");
    assertThatThrownBy(()->serving.csvReceipt(csv.search,denied)).isInstanceOf(ResponseStatusException.class);
    assertThat(csv.decide("ONBOARDING",2,true)).isEqualTo(200);
    assertThatThrownBy(()->serving.csvReceipt(csv.search,human())).isInstanceOf(ResponseStatusException.class);
  }

  @Test void a11A19VetoAfterPromoteConfirmationPreventsPublication() throws Exception {
    var csv=ownerCsv();
    completeOwner(csv);
    var claim=fixture.worker.claim();
    var prepared=fixture.worker.prepare(claim);
    verify(fixture.owner,times(3)).ownerRead(eq("lot-runs"),any());
    assertThat(csv.decide("ONBOARDING",2,true)).isEqualTo(200);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    assertThat(current()).isZero();
    assertThatThrownBy(()->LotHeadPostgresTest.serving(db).csvReceipt(csv.search,human())).isInstanceOf(ResponseStatusException.class);
  }

  @Test void ownerDenialIsRespectedAndTheLotResumesWhenThePermissionReturns() throws Exception {
    var csv=ownerCsv();
    completeOwner(csv);
    var pub=db.sql("select event_id from ouf_udp.lot_control where bundle_ref=:r and kind='authority' and producer='ONBOARDING'")
        .param("r",csv.ref).query(UUID.class).single();
    for(int status:new int[]{401,403}){
      doThrow(PublicationAccessFailure.status(status,null,Instant.now())).when(fixture.owner).ownerRead(eq("lot-runs"),any());
      fixture.worker.runs=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(fixture.owner));
      fixture.worker.tick();
      assertThat(db.sql("select state||' '||reason from ouf_udp.lot_candidate").query(String.class).single())
          .isEqualTo("READY UDP_PUBLICATION_ACCESS_DENIED");
      assertThat(current()).isZero();
      db.sql("update ouf_udp.lot_candidate set due=clock_timestamp(),retry_after=null").update();
    }
    doAnswer(call->JSON.writeValueAsBytes(call.<ObjectNode>getArgument(1).deepCopy().put("contract","ouf.lot-run.v1")
        .put("mode","CSV").put("state","ACTIVE").put("validUntil",System.currentTimeMillis()+25000)
        .put("publicationId",pub.toString()).put("lotId",str(csv.outcome.get("lot"),"lotId"))
        .put("grantHash",hash("grant "+str(csv.outcome.get("lot"),"lotId")))
        .put("bundleRef",csv.ref))).when(fixture.owner).ownerRead(eq("lot-runs"),any());
    fixture.worker.tick();
    assertThat(LotHeadPostgresTest.serving(db).csvReceipt(csv.search,human()).state()).isEqualTo("VISIBLE");
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  // Both owners must confirm the permission every day. Nothing in this module can extend it.
  @Test void promotedRowsAreHiddenWithoutDailyConfirmationAndReturnWithIt() throws Exception {
    var csv=ownerCsv();
    completeOwner(csv);
    fixture.worker.tick();
    var serving=LotHeadPostgresTest.serving(db);
    var before=serving.csvReceipt(csv.search,human());
    assertThat(before.count()).isEqualTo(csv.rows.size());
    db.sql("alter table ouf_udp.lot_authority_event disable trigger lot_authority_immutable").update();
    try{
      db.sql("""
          update ouf_udp.lot_authority_event set effective_at=effective_at-interval '25 hours',
            fresh_until=fresh_until-interval '25 hours'
          """).update();
    }finally{db.sql("alter table ouf_udp.lot_authority_event enable trigger lot_authority_immutable").update();}
    for(int i=0;i<3;i++)fixture.worker.tick();
    assertThatThrownBy(()->serving.csvReceipt(csv.search,human())).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
    assertThat(csv.decide("AUTHORIZATION",2,false)).isEqualTo(200);
    assertThatThrownBy(()->serving.csvReceipt(csv.search,human())).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    assertThat(csv.decide("ONBOARDING",2,false)).isEqualTo(200);
    assertThat(serving.csvReceipt(csv.search,human())).isEqualTo(before);
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  private static LocalAuthorization healthyPolicy(){
    var engine=mock(LocalAuthorization.class);
    when(engine.health()).thenReturn(new LocalAuthorization.AuthorizationHealth(true,"policy",1,Instant.now(),null));
    return engine;
  }

  static LotServing serving(JdbcClient db){
    var serving=new LotServing(db);
    serving.reader="synthetic-u";
    serving.policy=healthyPolicy();
    when(serving.policy.currentSnapshot()).thenReturn(policy(csvRule(TENANT)));
    return serving;
  }

  private static AuthorizationPolicy.Grant csvRule(String tenant){
    String read="ouf.onboarding.configuration.read";
    var now=Instant.now();
    return new AuthorizationPolicy.Grant("csv-execution-v2:"
        +UUID.nameUUIDFromBytes(tenant.getBytes(StandardCharsets.UTF_8))+":udp:"+read,read,tenant,null,"synthetic-u",null,
        now.minusSeconds(60),now.plusSeconds(600),new AuthorizationPolicy.GrantConstraints(
            "ALLOW",null,"published-configuration",null,Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null));
  }
  private static LocalAuthorization.PolicySnapshot policy(
      AuthorizationPolicy.Grant... grants){
    return new LocalAuthorization.PolicySnapshot(
        new AuthorizationPolicy.PolicyBundle("policy",1,Instant.now(),List.of(new AuthorizationPolicy.CapabilityDescriptor(
            "ouf.onboarding.configuration.read","READ","read",Set.of(PrincipalContext.ActorType.SERVICE)),
            new AuthorizationPolicy.CapabilityDescriptor("urban.object.search","READ","read",Set.of(PrincipalContext.ActorType.HUMAN))),
            List.of(grants)),
        "0".repeat(64),Instant.now());
  }

  @Test void withoutTheCsvRuleTheRowsAreHiddenAtOnceAndReturnWithIt() throws Exception {
    var csv=ownerCsv();
    completeOwner(csv);
    var serving=new LotServing(db);
    serving.reader="synthetic-u";
    serving.policy=healthyPolicy();
    java.util.function.Consumer<LocalAuthorization.PolicySnapshot> active=p->doReturn(p).when(serving.policy).currentSnapshot();
    active.accept(policy());
    // Loading goes on: only what people read depends on the rule.
    fixture.worker.tick();
    assertThat(current()).isOne();
    String type=str(csv.mapping.at("/groups/0"),"classIri");
    active.accept(policy(csvRule(TENANT)));
    var receipt=serving.csvReceipt(csv.search,human());
    var rows=serving.search(type,null,10,csv.ref,human());
    assertThat(receipt.count()).isEqualTo(csv.rows.size()).isEqualTo(rows.size());
    var row=rows.getFirst();
    var id=(UUID)row.get("urban_object_id");
    assertThat(serving.project(row,"urban.object.search",human())).isNotNull();
    var expired=csvRule(TENANT);
    expired=new AuthorizationPolicy.Grant(expired.grantId(),expired.capabilityId(),TENANT,
        null,"synthetic-u",null,Instant.now().minusSeconds(60),Instant.now().minusSeconds(1),expired.constraints());
    for(var removed:List.of(policy(),policy(csvRule("other")),policy(expired))){
      active.accept(removed);
      assertThatThrownBy(()->serving.csvReceipt(csv.search,human())).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
      assertThat(serving.search(type,null,10,csv.ref,human())).isEmpty();
      assertThat(serving.current(id,human())).isEmpty();
      assertThat(serving.project(row,"urban.object.search",human())).as("already being read").isNull();
    }
    active.accept(policy(csvRule(TENANT)));
    assertThat(serving.csvReceipt(csv.search,human())).isEqualTo(receipt);
    assertThat(serving.current(id,human())).isPresent();
    doThrow(new SecurityException("STALE_POLICY_BUNDLE")).when(serving.policy).currentSnapshot();
    assertThatThrownBy(()->serving.csvReceipt(csv.search,human())).isInstanceOfSatisfying(ResponseStatusException.class,
        error->assertThat(error.getStatusCode().value()).isEqualTo(503));
    active.accept(policy(csvRule(TENANT)));
    assertThat(serving.csvReceipt(csv.search,human())).isEqualTo(receipt);
  }

  @Test void rotationKeepsTheSameRowsAndFencesAnInFlightRead() throws Exception {
    var csv=ownerCsv();
    completeOwner(csv);
    fixture.worker.tick();
    var first=new LotServing(db);
    first.reader=fixture.control.udpReader;
    var second=new LotServing(db);
    second.reader="replacement";
    var old=csvRule(TENANT);
    var next=CsvOwnerBoundaryTest.reader(TENANT,"udp",second.reader,":2");
    var active=new java.util.concurrent.atomic.AtomicReference<>(policy(old));
    first.policy=second.policy=healthyPolicy();
    when(first.policy.currentSnapshot()).thenAnswer(call->active.get());
    var receipt=first.csvReceipt(csv.search,human());
    active.set(policy(old,next));
    fixture.control.udpReader=second.reader;
    fixture.control.ingestionReader="replacement-ingestion";
    fixture.control.afterSingletonsInstantiated();
    assertThat(second.csvReceipt(csv.search,human())).isEqualTo(receipt);
    var during=spy(human());
    doAnswer(call->{
      active.set(policy(next));
      return call.callRealMethod();
    }).when(during).permits(anyString(),anyString(),any(),anyString(),anyMap());
    assertThatThrownBy(()->first.csvReceipt(csv.search,during)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    verify(during,atLeastOnce()).permits(anyString(),anyString(),any(),anyString(),anyMap());
    assertThatThrownBy(()->first.csvReceipt(csv.search,human())).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    assertThat(second.csvReceipt(csv.search,human())).isEqualTo(receipt);
    var veto=new Grant("revoked",next.capabilityId(),TENANT,null,second.reader,null,next.validFrom(),next.validUntil(),
        new GrantConstraints("DENY",null,null,null,null,null,null,null,null,null));
    active.set(policy(old,next,veto));
    assertThatThrownBy(()->second.csvReceipt(csv.search,human())).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    assertThat(first.csvReceipt(csv.search,human())).isEqualTo(receipt);
    active.set(policy(CsvOwnerBoundaryTest.reader(TENANT,"ingestion",second.reader,"")));
    assertThatThrownBy(()->second.csvReceipt(csv.search,human())).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    assertThat(current()).isOne();
  }

  @Test void expiredCompatibilityProofStillPreventsPromotion() throws Exception {
    var csv=ownerCsv();
    completeOwner(csv);
    db.sql("alter table ouf_udp.lot_attestation disable trigger lot_attestation_immutable").update();
    try{
      db.sql("update ouf_udp.lot_attestation set expires_at=clock_timestamp() where bundle_ref=:r").param("r",csv.ref).update();
    }finally{db.sql("alter table ouf_udp.lot_attestation enable trigger lot_attestation_immutable").update();}
    fixture.worker.tick();
    assertThat(db.sql("select state||' '||reason from ouf_udp.lot_candidate").query(String.class).single())
        .isEqualTo("READY UDP_LOT_AUTHORIZATION_UNAVAILABLE");
    assertThat(current()).isZero();
  }

  @Test void defectiveInstallationDoesNotStopAHealthyOne() throws Exception {
    configureOwner();
    var practices=List.of(new CsvLotFixture(fixture,head.partitionKey),new CsvLotFixture(fixture,head.partitionKey));
    for(var csv:practices){
      csv.checkAndGrant();
      var profile=fixture.owner.lotPublication(csv.mapping);
      when(fixture.owner.csvPublication(csv.mapping)).thenReturn(profile);
      csv.enqueue();
    }
    String state="select j.state from ouf_udp.lot_install_job j join ouf_udp.lot_attestation using(attestation_ref) where bundle_ref=:r";
    String defective=practices.getFirst().ref;
    db.sql("""
        create function ouf_udp.fixture_failure() returns trigger language plpgsql as $$
        begin raise exception 'fixture' using errcode='23514'; end $$
        """).update();
    db.sql("create trigger fixture_failure before insert on ouf_udp.lot_profile for each row when (new.bundle_ref='"+defective
        +"') execute function ouf_udp.fixture_failure()").update();
    try{
      for(int i=0;i<3;i++)fixture.gate.installNext();
      assertThat(db.sql(state).param("r",practices.getLast().ref).query(String.class).single()).isEqualTo("INSTALLED");
      assertThat(db.sql(state).param("r",defective).query(String.class).single()).isEqualTo("HELD");
    }finally{
      db.sql("drop trigger fixture_failure on ouf_udp.lot_profile").update();
      db.sql("drop function ouf_udp.fixture_failure()").update();
    }
  }

  private static ServingAuthorizationContext human(){
    return new ServingAuthorizationContext("HUMAN","reader",TENANT,Set.of("urban.object.search"),Set.of("OPEN"),"decision","request");
  }

  private void assertCsvHead(CsvLotFixture csv,JsonNode promoted) throws Exception {
    var expected=csv.query.deepCopy().put("sequenceNo",0).putNull("lotId").putNull("ingestionRunId")
        .putNull("outcomeHash").putNull("visibleHash");
    if(promoted!=null){
      var lot=promoted.get("lot");
      expected.put("sequenceNo",lot.path("sequenceNo").asLong()).put("lotId",str(lot,"lotId"))
          .put("ingestionRunId",str(lot,"ingestionRunId")).put("outcomeHash",str(promoted,"outcomeHash"))
          .put("visibleHash",visible(promoted));
    }
    for(String reader:List.of("ONBOARDING","AUTHORIZATION","INGESTION"))
      assertThat(proof(readHead(reader,csv.query))).as(reader).isEqualTo(expected);
  }

  private LotIntake.Ack closeCsv(JsonNode event){
    return fixture.intake.outcome(event,List.of(str(event,"outcomeHash")));
  }

  private static void ingestionRole(LocalAuthorization engine,String client) throws Exception {
    var active=engine.currentSnapshot().bundle();
    TestAuthorization.install(engine,new PolicyBundle(active.bundleId(),active.version()+1,Instant.now(),
        List.of(active.capabilities().getFirst(),CsvOwnerBoundaryTest.configuration()),
        List.of(active.grants().getFirst(),CsvOwnerBoundaryTest.reader(TENANT,"ingestion",client,""))));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void lostPolicyOrRevocationBeforeCommitLeavesNoOutcome(boolean revoked) throws Exception {
    var csv=ownerCsv();
    var r=request("INGESTION",LotApi.WRITE,csv.outcome);
    auth.deferred=true;
    var gateway=certificate("GATEWAY");
    auth.gatewayCertificate=RuntimeIntakeAuthorization.fingerprint(gateway);
    r.addHeader("X-OUF-Source-Binding","OWNER");
    r.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{gateway});
    var engine=(LocalAuthorization)r.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    ingestionRole(engine,client("INGESTION"));
    var security=org.springframework.security.core.context.SecurityContextHolder.getContext();
    var previous=security.getAuthentication();
    var jwt=org.springframework.security.oauth2.jwt.Jwt.withTokenValue("fixture").header("alg","RS256")
        .expiresAt(Instant.now().plusSeconds(120)).build();
    try{
      security.setAuthentication(new UdpIamSecurityConfiguration.TrustedJwtToken(jwt,
          (TrustedPrincipal)r.getUserPrincipal(),List.of()));
      auth.admitIngestion(r,LotApi.WRITE);
      Runnable authorize=()->auth.require(r,LotApi.WRITE,SOURCE,str(csv.outcome.get("lot"),"ingestionRunId"));
      java.util.function.Supplier<LotIntake.Ack> accept=()->fixture.intake.ownerAccept(csv.outcome,false,null,null,
          List.of(str(csv.outcome,"outcomeHash")),authorize);
      var failure=catchThrowable(()->tx.executeWithoutResult(status->{
        // Registered first, just before the real CsvOwnerClient commit checks.
        RuntimeIntakeAuthorization.beforeCommit(()->{
          assertThat(db.sql("select count(*) from ouf_udp.lot_candidate where receipt is not null")
              .query(Integer.class).single()).isOne();
          if(!revoked)engine.refreshFailure("POLICY_REFRESH_FAILURE");
          else try{ingestionRole(engine,"replacement");}catch(Exception error){throw new AssertionError(error);}
        });
        assertThat(accept.get().duplicate()).isFalse();
      }));
      if(revoked)assertThat(failure).isInstanceOfSatisfying(ResponseStatusException.class,
          denied->assertThat(denied.getStatusCode().value()).isEqualTo(403));
      else assertThat(failure).isInstanceOfSatisfying(PublicationAccessFailure.class,
          wait->assertThat(wait.retryable()).isTrue());
      assertThat(db.sql("select count(*) from ouf_udp.lot_candidate").query(Integer.class).single()).isZero();
      if(revoked)assertThatThrownBy(accept::get).isInstanceOf(ResponseStatusException.class);
      else{
        ingestionRole(engine,client("INGESTION"));
        var saved=accept.get();
        assertThat(saved.duplicate()).isFalse();
        assertThat(accept.get()).isEqualTo(new LotIntake.Ack(saved.ref(),true));
      }
    }finally{security.setAuthentication(previous);}
  }

  private void assertOwnerOrigin(CsvLotFixture csv) throws Exception {
    auth.deferred=true;
    var gateway=certificate("GATEWAY");
    auth.gatewayCertificate=RuntimeIntakeAuthorization.fingerprint(gateway);
    var expected=csv.query.deepCopy().put("sequenceNo",0).putNull("lotId").putNull("ingestionRunId")
        .putNull("outcomeHash").putNull("visibleHash");
    var security=org.springframework.security.core.context.SecurityContextHolder.getContext();
    var previous=security.getAuthentication();
    try{
      for(String reader:List.of("ONBOARDING","AUTHORIZATION","INGESTION")){
        var r=request(reader,scope(reader,"head"),csv.query);
        r.addHeader("X-OUF-Source-Binding","OWNER");
        if(!reader.equals("INGESTION"))CsvOwnerBoundaryTest.policy(r,scope(reader,"head"),
            CsvOwnerBoundaryTest.executionGrant(TENANT,reader.toLowerCase(Locale.ROOT),client(reader),scope(reader,"head")));
        else ingestionRole((LocalAuthorization)r.getServletContext().getAttribute(ServletAuthorization.RUNTIME),client(reader));
        r.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{gateway});
        var jwt=org.springframework.security.oauth2.jwt.Jwt.withTokenValue("fixture").header("alg","RS256")
            .expiresAt(Instant.now().plusSeconds(60)).build();
        security.setAuthentication(new UdpIamSecurityConfiguration.TrustedJwtToken(jwt,
            (TrustedPrincipal)r.getUserPrincipal(),List.of()));
        assertThat(proof(api.read(reader,r))).as(reader).isEqualTo(expected);
      }
    }finally{security.setAuthentication(previous);}
  }

  @Test void ownerHeadStaysVirginWhileWaitingAndReady() throws Exception {
    var csv=ownerCsv();
    assertThat(deliverOwner(csv,csv.deliveries.getFirst()).pending()).isTrue();
    assertOwnerOrigin(csv);
    fixture.intake.ownerAccept(csv.outcome,false,null,null,List.of(str(csv.outcome,"outcomeHash")),()->{});
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("WAITING");
    reconcile(csv.deliveries,d->deliverOwner(csv,d));
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("READY");
    assertOwnerOrigin(csv);
    fixture.worker.tick();
    assertCsvHead(csv,csv.outcome);
  }

  private ObjectNode pinRaw(CsvLotFixture csv,String status) throws Exception {
    var api=new RuntimeLakeApi(fixture.authorization,fixture.lake,365,"AUDIT","OPEN");
    api.runs=fixture.intake.runs;
    var manifest=new ArrayList<JsonNode>();
    for(var d:csv.deliveries){
      var p=(ObjectNode)d.get("payload");
      var request=csv.rawWrite(p);
      var response=api.store(request,rawRequest(request));
      p.put("rawObjectRef",response.getBody().get("objectRef").toString());
      manifest.add(((ObjectNode)d.get("item")).put("payloadHash",hash(p)));
      fixture.contract.envelope(d,true);
    }
    manifest.sort(Comparator.comparing(i->str(i,"handoffId")));
    var event=csv.outcome.deepCopy().put("status",status);
    event.put("handoffsHash",hash(manifest));
    if(status.equals("BLOCKED"))event.putArray("blocks").addObject().put("code","QUALITY_FAILED").put("evidenceRef","trace");
    event.put("outcomeHash",unsigned(event,"outcomeHash"));
    fixture.contract.envelope(event,false);
    return event;
  }

  private LotGroupApi ownerGroups(){
    return new LotGroupApi(auth,new LotGroupIntake(db,tx,fixture.intake,fixture.contract,fixture.nativeIntake,
        lakes,BulkLot.originals(fixture),fixture.validator),8);
  }

  // The servlet has already authenticated the JWT. Simulate expiry at UDP's own
  // current-bearer check, without sleeping or extending the owner's grant.
  private BulkLot.Answer deliverGroup(LotGroupApi api,BulkLot lot,ObjectNode message,String leaf,
                                      Jwt token) throws Exception {
    boolean group=message.has("elements");
    var r=lot.request(group?LotBulk.GROUPS:LotBulk.MANIFESTS,message);
    bindIdentity(r,"INGESTION",LotGroupApi.CAPABILITY);
    r.addHeader("X-OUF-Source-Binding","OWNER");
    r.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{RuntimeIntakeAuthorizationTest.leaf(leaf)});
    ingestionRole((LocalAuthorization)r.getServletContext().getAttribute(ServletAuthorization.RUNTIME),client("INGESTION"));
    var security=org.springframework.security.core.context.SecurityContextHolder.getContext();
    var previous=security.getAuthentication();
    try{
      security.setAuthentication(new UdpIamSecurityConfiguration.TrustedJwtToken(token,(TrustedPrincipal)r.getUserPrincipal(),List.of()));
      return BulkLot.send(()->group?api.group(r):api.manifest(r));
    }finally{security.setAuthentication(previous);}
  }

  @Test void ownerGroupsSurviveTokenExpiryLostReplyAndCertificateRenewal() throws Exception {
    var csv=ownerCsv(true);
    var lot=BulkLot.csv(csv);
    fixture.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var groups=lot.groups(1);
    assertThat(groups).hasSize(3);
    auth.deferred=true;
    auth.gatewayCertificate=RuntimeIntakeAuthorization.fingerprint(RuntimeIntakeAuthorizationTest.leaf("primo"));
    var api=ownerGroups();
    var now=Instant.now();
    var initial=Jwt.withTokenValue("first").header("alg","RS256")
        .issuedAt(now.minusSeconds(120)).expiresAt(now.plusSeconds(180)).build();
    assertThat(deliverGroup(api,lot,lot.manifest(true,groups),"primo",initial).status()).isEqualTo(200);
    assertThat(deliverGroup(api,lot,groups.getFirst(),"primo",initial).status()).isEqualTo(200);
    // Advance the delivery clock past reporting. Shift both ends of the
    // original five-minute credential by the same elapsed time.
    db.sql("update ouf_udp.lot_candidate set deadline=clock_timestamp()-interval '6 hours' where id=:id")
        .param("id",lot.id()).update();
    fixture.worker.tick();
    assertThat(db.sql("select reason from ouf_udp.lot_issue where candidate_id=:id and resolved_at is null")
        .param("id",lot.id()).query(String.class).single()).isEqualTo("DELIVERIES_OVERDUE");
    var elapsed=Duration.ofHours(30);
    var expired=Jwt.withTokenValue(initial.getTokenValue()).header("alg","RS256")
        .issuedAt(initial.getIssuedAt().minus(elapsed)).expiresAt(initial.getExpiresAt().minus(elapsed)).build();
    var renewed=Jwt.withTokenValue("second").header("alg","RS256")
        .issuedAt(now).expiresAt(now.plusSeconds(300)).build();
    assertThat(deliverGroup(api,lot,groups.get(1),"primo",expired).status()).isEqualTo(403);
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Integer.class).single()).isOne();
    var lost=deliverGroup(api,lot,groups.get(1),"primo",renewed);
    assertThat(lost.status()).isEqualTo(200);
    assertThat(lost.body().required("duplicate").booleanValue()).isFalse();

    // The sender never saw the reply. Even a receipt lookup needs current credentials.
    restartOwner();
    var restarted=ownerGroups();
    assertThat(deliverGroup(restarted,lot,groups.get(1),"altra-installazione",renewed).status()).isEqualTo(403);
    assertThat(deliverGroup(restarted,lot,groups.get(1),"rinnovato",expired).status()).isEqualTo(403);
    var replay=deliverGroup(restarted,lot,groups.get(1),"rinnovato",renewed);
    assertThat(replay.status()).isEqualTo(200);
    assertThat(replay.body()).isEqualTo(((ObjectNode)lost.body()).deepCopy().put("duplicate",true));
    assertThat(deliverGroup(restarted,lot,groups.getLast(),"rinnovato",renewed).status()).isEqualTo(200);
    new LotClosure(db,tx).run();
    fixture.worker.runs=fixture.intake.runs;
    fixture.worker.tick();
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
    assertThat(db.sql("select resolved_at is not null from ouf_udp.lot_issue where candidate_id=:id")
        .param("id",lot.id()).query(Boolean.class).single()).isTrue();
    assertThat(db.sql("select count(*) from ouf_udp.lot_row where candidate_id=:id")
        .param("id",lot.id()).query(Integer.class).single()).isEqualTo(3);
    assertThat(db.sql("""
        select d.handoff_id from ouf_udp.lot_delivery d join ouf_udp.lot_row r
          on r.candidate_id=d.candidate_id and r.ordinal=d.row_ordinal
        where d.candidate_id=:id and r.ordinal=(d.payload#>>'{lotOccurrence,ordinal}')::bigint
        """).param("id",lot.id()).query(String.class).list())
        .containsExactlyInAnyOrderElementsOf(lot.messages.stream().map(m->str(m.get("item"),"handoffId")).toList());
  }

  private void restartOwner(){
    fixture.intake=new LotIntake(db,tx,fixture.nativeIntake,fixture.contract);
    fixture.intake.head=head;
    fixture.intake.runs=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(fixture.owner));
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"COMPLETE,0","COMPLETE,1","COMPLETE,2","BLOCKED,0","BLOCKED,1","BLOCKED,2"})
  void ownerRejectsAlteredManifestAndReconcilesAllOriginals(String status,int index) throws Exception {
    var csv=ownerCsv(true);
    var event=pinRaw(csv,status);
    var headers=List.of(str(event,"outcomeHash"));
    var outcome=fixture.intake.ownerAccept(event,false,null,null,headers,()->{});
    var changed=csv.altered(index);
    for(int n=0;n<3;n++){
      var d=n==index?changed:csv.deliveries.get(n);
      assertThat(deliverOwner(csv,d).ref()).isNull();
      if(n==0){
        restartOwner();
        assertThat(deliverOwner(csv,d).ref()).isNull();
      }
    }
    assertThat(db.sql("select count(*) from ouf_udp.lot_delivery").query(Integer.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_csv_manifest").query(Integer.class).single()).isZero();
    assertThat(db.sql("select accepted from ouf_udp.lot_candidate").query(Integer.class).single()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.lot_conflict").query(Integer.class).single()).isZero();
    assertThat(fixture.worker.claim()).isNull();
    assertOwnerOrigin(csv);
    restartOwner();
    var replies=csv.deliveries.stream().map(d->deliverOwner(csv,d)).toList();
    var last=replies.getLast();
    assertThat(last.ref()).isNotBlank();
    restartOwner();
    assertThat(deliverOwner(csv,csv.deliveries.getLast())).isEqualTo(new LotIntake.Ack(last.ref(),true));
    for(var d:csv.deliveries){
      var ack=deliverOwner(csv,d);
      assertThat(ack.ref()).isNotBlank();
      assertThat(deliverOwner(csv,d)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
    }
    assertThat(db.sql("select count(distinct receipt) from ouf_udp.lot_delivery").query(Integer.class).single()).isEqualTo(3);
    assertThat(db.sql("select accepted from ouf_udp.lot_candidate").query(Integer.class).single()).isEqualTo(3);
    assertThat(fixture.intake.ownerAccept(event,false,null,null,headers,()->{})).isEqualTo(new LotIntake.Ack(outcome.ref(),true));
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single())
        .isEqualTo(status.equals("BLOCKED")?"HELD":"READY");
    if(status.equals("BLOCKED")){
      assertThat(reason(event)).isEqualTo("BLOCKED");
      assertThat(fixture.worker.claim()).isNull();
    }
  }

  private List<LotIntake.Ack> race(CsvLotFixture csv,ObjectNode a,ObjectNode b) throws Exception {
    try(var pool=Executors.newFixedThreadPool(2)){
      var start=new CyclicBarrier(2);
      var results=List.of(a,b).stream().map(d->pool.submit(()->{
        start.await(10,TimeUnit.SECONDS);
        return deliverOwner(csv,d);
      })).toList();
      return List.of(results.getFirst().get(15,TimeUnit.SECONDS),results.getLast().get(15,TimeUnit.SECONDS));
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings={"COMPLETE","BLOCKED"})
  void concurrentOwnerDeliveriesShareOnlyProvenReceipts(String status) throws Exception {
    var csv=ownerCsv(true);
    var event=pinRaw(csv,status);
    fixture.intake.ownerAccept(event,false,null,null,List.of(str(event,"outcomeHash")),()->{});
    var first=csv.deliveries.getFirst();
    assertThat(race(csv,first,csv.altered(0))).allSatisfy(ack->assertThat(ack.ref()).isNull());
    assertThat(db.sql("select count(*) from ouf_udp.lot_csv_manifest").query(Integer.class).single()).isOne();
    assertThat(deliverOwner(csv,first).ref()).isNull();
    assertThat(deliverOwner(csv,csv.deliveries.get(1)).ref()).isNull();
    var last=csv.deliveries.getLast();
    var receipts=race(csv,last,last);
    assertThat(receipts).extracting(LotIntake.Ack::duplicate).containsExactlyInAnyOrder(false,true);
    assertThat(receipts.getFirst().ref()).isNotBlank().isEqualTo(receipts.getLast().ref());
    csv.deliveries.forEach(d->assertThat(deliverOwner(csv,d).ref()).isNotBlank());
    assertThat(db.sql("select accepted from ouf_udp.lot_candidate").query(Integer.class).single()).isEqualTo(3);
  }

  private Map<String,Object> blockedState(UUID raw){
    return db.sql("""
        select (select to_jsonb(c)::text from ouf_udp.lot_candidate c) as candidate,
          (select count(*) from ouf_udp.lot_csv_manifest) as manifest,
          (select count(*) from ouf_udp.lot_delivery) as deliveries,
          (select count(*) from ouf_udp.lot_conflict) as conflicts,
          (select count(*) from ouf_udp.lot_owner_run) as runs,
          (select count(*) from ouf_udp.lot_owner_raw) as pins,
          state_version,blocking_lineage_refs from ouf_udp.lake_object where lake_object_id=:raw
        """).param("raw",raw).query().singleRow();
  }

  private List<UUID> rawRuns(UUID raw){
    return db.sql("select run_id from ouf_udp.lot_owner_raw where tenant_id=:t and lake_object_id=:raw")
        .param("t",TENANT).param("raw",raw).query(UUID.class).list();
  }

  private void assertForeignRawDenied(CsvLotFixture csv,ObjectNode unrelated,UUID raw,List<UUID> pinnedRuns){
    assertThat(rawRuns(raw)).isEqualTo(pinnedRuns);
    var before=blockedState(raw);
    assertThatThrownBy(()->deliverOwner(csv,unrelated)).isInstanceOfSatisfying(ResponseStatusException.class,
        error->assertThat(error.getStatusCode().value()).isEqualTo(403));
    assertThat(blockedState(raw)).isEqualTo(before);
  }

  @Test void ownerBlockedFirstReconcilesOriginalHandoffsOnlyAndNeverPromotes() throws Exception {
    var csv=ownerCsv();
    var event=pinRaw(csv,"BLOCKED");
    var headers=List.of(str(event,"outcomeHash"));
    var receipt=fixture.intake.ownerAccept(event,false,null,null,headers,()->{});
    assertOwnerOrigin(csv);
    var lot=event.get("lot");
    var runs=fixture.intake.runs;
    // Same row and occurrence, different bytes so the lake cannot reuse the original copy.
    var first=csv.deliveries.getFirst();
    var unrelated=first.deepCopy();
    var payload=(ObjectNode)unrelated.get("payload");
    var bytes=JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(csv.rows.get(0));
    var foreign=fixture.lake.store(bytes,TENANT,SOURCE,csv.type,"RAW","application/json","AUDIT","OPEN",
        OffsetDateTime.now().plusDays(365),str(payload,"lineageId"));
    String ref="lake://"+foreign.id();
    var original=fixture.nativeIntake.sourceRaw(LotIntake.map(payload),LotIntake.map(payload.get("sourceIdentity")));
    assertThat(foreign.id()).isNotEqualTo(original.id());
    assertThat(rawRuns(original.id())).containsExactly(UUID.fromString(str(lot,"ingestionRunId")));
    payload.put("rawObjectRef",ref);
    ((ObjectNode)unrelated.get("item")).put("payloadHash",hash(payload));
    assertThat(unrelated.get("item")).isNotEqualTo(first.get("item"));
    fixture.contract.envelope(unrelated,true);
    var row=fixture.nativeIntake.lotRaw(foreign);
    assertThat(row).isEqualTo(csv.rows.get(0));
    LotOccurrence.verify(csv.mapping,lot,payload,row,foreign);
    LotOccurrence.verifyRow(db,csv.mapping,payload,row,str(csv.asset,"fileHash"));
    assertForeignRawDenied(csv,unrelated,foreign.id(),List.of());

    // Pin that exact same copy through the owner API, exclusively for another run.
    var otherRun=UUID.randomUUID();
    var otherLot=UUID.randomUUID();
    var publication=runs.client.run(TENANT,SOURCE,str(lot,"ingestionRunId"),CsvOwnerClient.Operation.HANDOFF).publication();
    doAnswer(call->JSON.writeValueAsBytes(call.<ObjectNode>getArgument(1).deepCopy()
        .put("contract","ouf.lot-run.v1").put("mode","CSV").put("state","ACTIVE")
        .put("validUntil",System.currentTimeMillis()+25000).put("publicationId",publication)
        .put("lotId",otherLot.toString()).put("grantHash",hash(otherRun.toString())).put("bundleRef",csv.ref)))
        .when(fixture.owner).ownerRead(eq("lot-runs"),argThat(n->otherRun.toString().equals(n.path("ingestionRunId").asText())));
    var lakeApi=new RuntimeLakeApi(fixture.authorization,fixture.lake,365,"AUDIT","OPEN");
    lakeApi.runs=runs;
    String key=str(payload.get("sourceIdentity"),"sourceObjectId");
    var write=new RuntimeLakeApi.Write(otherRun.toString(),SOURCE,csv.type,key,"RAW",
        Base64.getEncoder().encodeToString(bytes),RuntimeLakeApi.hash(bytes),"raw:"+key.substring(7));
    assertThat(lakeApi.store(write,rawRequest(write)).getBody()).containsEntry("objectRef",ref);
    assertForeignRawDenied(csv,unrelated,foreign.id(),List.of(otherRun));

    var raw=runs.client.run(TENANT,SOURCE,str(lot,"ingestionRunId"),CsvOwnerClient.Operation.RAW);
    assertThatThrownBy(()->runs.raw(raw,csv.type,()->{},()->{throw new AssertionError();}))
        .isInstanceOf(ResponseStatusException.class);
    assertThat(deliverOwner(csv,csv.deliveries.getFirst()).pending()).isTrue();
    assertThat(deliverOwner(csv,csv.altered(1)).pending()).isTrue();
    assertThat(deliverOwner(csv,csv.deliveries.getLast()).pending()).isTrue();
    for(var d:csv.deliveries){
      var ack=deliverOwner(csv,d);
      assertThat(ack.ref()).isNotBlank();
      assertThat(ack.duplicate()).isFalse();
      assertOwnerOrigin(csv);
      fixture.intake.runs=new CsvRunAuthority(db,tx,head,new CsvOwnerClient(fixture.owner));
      assertThat(deliverOwner(csv,d)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
      assertThat(fixture.worker.claim()).isNull();
    }
    assertThat(fixture.intake.ownerAccept(event,false,null,null,headers,()->{}))
        .isEqualTo(new LotIntake.Ack(receipt.ref(),true));
    var other=csv.deliveries.getFirst().deepCopy();
    ((ObjectNode)other.get("lot")).put("lotId",UUID.randomUUID().toString());
    assertThatThrownBy(()->deliverOwner(csv,other)).isInstanceOf(ResponseStatusException.class);
    assertThat(reason(event)).isEqualTo("BLOCKED");
    assertThat(db.sql("select accepted from ouf_udp.lot_candidate").query(Integer.class).single())
        .isEqualTo(event.path("handoffCount").asInt());
    verify(fixture.owner,never()).ownerRead(eq("lot-runs"),argThat(n->"PROMOTE".equals(n.path("operation").asText())));
    assertThat(current()).isZero();
  }

  @Test void promotesCsvWithEveryScalarReaderAndLocalLists() throws Exception {
    var csv=installCsv(CsvLotFixture.allReaders(fixture,head.partitionKey));
    csv.prepare(1,null);
    closeCsv(csv.outcome);
    reconcile(csv.deliveries,csv::accept);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var plan=fixture.worker.prepare(claim);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,plan));
    assertCsvHead(csv,csv.outcome);
    var document=read(db.sql("select document::text from ouf_udp.lot_current").query(String.class).single());
    assertThat(document.get("objects").size()).isEqualTo(csv.rows.size());
    for(var object:document.get("objects"))
      csv.expected.fields().forEachRemaining(e->assertThat(object.get("properties").get(e.getKey())).isEqualTo(e.getValue()));

    // allReaders uses the first pair for each reader. Pin both UTC rollovers through lot_object.body.
    var serving=new LotServing(db);
    var reader=human();
    var rows=serving.search(str(csv.mapping.at("/groups/0"),"classIri"),null,10,csv.ref,reader);
    assertThat(rows).hasSize(csv.rows.size());
    for(var row:rows){
      var projected=serving.project(row,"urban.object.search",reader);
      JsonNode properties=JSON.valueToTree(projected.get("properties"));
      assertThat(properties.path("urn:fixture:datetime_local_rome_v1").textValue()).isEqualTo("-0001-12-31T23:10:04Z");
      assertThat(properties.path("urn:fixture:datetime_iso_offset_v1").textValue()).isEqualTo("+10000-01-01T00:59:00Z");
    }
  }

  @Test void csvOutcomeFirstAllowsBothOwnersToRecheckThroughReplayAndPromotion() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    assertCsvHead(csv,null);
    var ack=closeCsv(csv.outcome);
    assertThat(ack.duplicate()).isFalse();
    assertThat(fixture.worker.claim()).isNull();
    assertCsvHead(csv,null);
    assertThat(closeCsv(csv.outcome)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
    assertCsvHead(csv,null);
    var receipts=new ArrayList<LotIntake.Ack>();
    assertThat(csv.accept(csv.deliveries.getLast()).pending()).isTrue();
    for(var delivery:csv.deliveries){
      var item=csv.accept(delivery);
      assertThat(item.ref()).isNotBlank();
      assertThat(item.duplicate()).isFalse();
      receipts.add(new LotIntake.Ack(item.ref(),true));
      assertCsvHead(csv,null);
      assertThat(csv.accept(delivery)).isEqualTo(receipts.getLast());
      assertCsvHead(csv,null);
    }
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var plan=fixture.worker.prepare(claim);
    assertCsvHead(csv,null);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,plan));
    assertCsvHead(csv,csv.outcome);
    assertThat(closeCsv(csv.outcome)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
    assertCsvHead(csv,csv.outcome);
    for(int i=0;i<receipts.size();i++){
      assertThat(csv.accept(csv.deliveries.get(i))).isEqualTo(receipts.get(i));
      assertCsvHead(csv,csv.outcome);
    }
    assertThat(fixture.worker.claim()).isNull();
    assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
  }

  @Test void twoCsvLotsOnTheSameOriginPromoteOnlyTheWinner() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    var first=csv.outcome.deepCopy();
    var deliveries=List.copyOf(csv.deliveries);
    csv.deliveries.clear();
    csv.prepare(1,null);
    var second=csv.outcome;
    assertThat(first.at("/lot/lotId")).isNotEqualTo(second.at("/lot/lotId"));
    var start=new CyclicBarrier(2);
    try(var pool=Executors.newFixedThreadPool(2)){
      var results=List.of(first,second).stream().map(event->pool.submit(()->{
        start.await(10,TimeUnit.SECONDS);
        return closeCsv(event);
      })).toList();
      var a=results.getFirst().get(15,TimeUnit.SECONDS);
      var b=results.getLast().get(15,TimeUnit.SECONDS);
      assertThat(a==null).isNotEqualTo(b==null);
      var winner=a!=null?first:second;
      reconcile(a!=null?deliveries:csv.deliveries,csv::accept);
      assertCsvHead(csv,null);
      promoteWithTwoWorkers();
      assertCsvHead(csv,winner);
      assertThat(closeCsv(a==null?first:second)).isNull();
      assertCsvHead(csv,winner);
      assertThat(db.sql("select count(*) from ouf_udp.lot_generation").query(Long.class).single()).isOne();
    }
  }

  @Test void csvPublishRechecksSequenceAndHashAfterPreparation() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    closeCsv(csv.outcome);
    reconcile(csv.deliveries,csv::accept);
    var claim=Objects.requireNonNull(fixture.worker.claim());
    var plan=fixture.worker.prepare(claim);
    for(String change:List.of("seq=1","visible_hash='"+hash("other")+"'")){
      // Isolate each half of the base check without persisting an inconsistent pointer.
      tx.executeWithoutResult(status->{
        // The pointer names no real generation: lift its foreign key only inside this rolled back transaction.
        db.sql("alter table ouf_udp.lot_partition drop constraint lot_partition_visible_hash_fkey").update();
        db.sql("update ouf_udp.lot_partition set "+change+" where id=:p").param("p",claim.scope().partition()).update();
        fixture.worker.publish(claim,plan);
        assertThat(reason(csv.outcome)).isEqualTo("STALE_BASE");
        assertThat(current()).isZero();
        status.setRollbackOnly();
      });
    }
    assertCsvHead(csv,null);
  }

  @Test void csvCheckInstallThreeReadersRestartAndSwitch() throws Exception {
    var first=csv();
    for(String reader:List.of("ONBOARDING","AUTHORIZATION","INGESTION")){
      assertThat(proof(readHead(reader,first.query))).isEqualTo(first.query.deepCopy().put("sequenceNo",0)
          .putNull("lotId").putNull("ingestionRunId").putNull("outcomeHash").putNull("visibleHash"));
      var other=first.query.deepCopy();
      ((ObjectNode)other.get("scope")).put("sourceId","other-source");
      assertThat(status(readHead(reader,other))).isEqualTo(403);
    }
    var serving=new LotServing(db);
    // These rows are not governed by the rule of the owners.
    serving.policy=mock(LocalAuthorization.class);
    when(serving.policy.currentSnapshot()).thenReturn(policy());
    first.prepare(1,null);
    var one=first.deliveries.getFirst();
    assertThat(first.accept(one).pending()).isTrue();
    fixture.intake=new LotIntake(db,tx,fixture.nativeIntake,fixture.contract);
    fixture.intake.head=head;
    assertThat(first.accept(one).pending()).isTrue();
    fixture.intake.outcome(first.outcome,List.of(str(first.outcome,"outcomeHash")));
    assertCsvHead(first,null);
    assertThatThrownBy(()->serving.csvReceipt(first.search,human())).isInstanceOf(ResponseStatusException.class);
    reconcile(first.deliveries,first::accept);
    promoteWithTwoWorkers();
    String base=visible(first.outcome);
    var receipt=serving.csvReceipt(first.search,human());
    assertThat(JSON.valueToTree(receipt).toString()).doesNotContain("urbanObjectId","properties","lineage");
    assertThat(receipt.publicationRef()).isEqualTo(first.ref);
    assertThat(receipt.lotId()).isEqualTo(first.outcome.at("/lot/lotId").asText());
    assertThat(receipt.sequenceNo()).isOne();
    assertThat(receipt.count()).isEqualTo(first.rows.size());
    assertThat(receipt.state()).isEqualTo("VISIBLE");
    // The key of the rows stays here: readers receive a value that also follows who may see them.
    assertThat(receipt.visibleHash()).matches("sha256:[0-9a-f]{64}").isNotEqualTo(base);
    var partial=mock(ServingAuthorizationContext.class);
    when(partial.tenantId()).thenReturn(TENANT);
    when(partial.principalType()).thenReturn("HUMAN");
    var visibleObject=db.sql("select urban_object_id from ouf_udp.lot_visible_object order by urban_object_id limit 1")
        .query(UUID.class).single();
    when(partial.permits(eq("urban.object.search"),eq("object"),eq(visibleObject),eq("OPEN"),anyMap())).thenReturn(true);
    // The permission of a single object is written in the policy: the objects are then judged one by one.
    when(partial.owner()).thenReturn(mock(OwnerAuthorization.class));
    when(serving.policy.currentSnapshot()).thenReturn(policy(new AuthorizationPolicy.Grant("one-object","urban.object.search",TENANT,null,
        "reader",null,Instant.now().minusSeconds(60),Instant.now().plusSeconds(600),new AuthorizationPolicy.GrantConstraints(
            "ALLOW",null,"object",visibleObject.toString(),Map.of(),null,null,null,null,null))));
    assertThat(serving.csvReceipt(first.search,partial).count()).isOne();
    when(serving.policy.currentSnapshot()).thenReturn(policy());
    var restricted=mock(ServingAuthorizationContext.class);
    when(restricted.tenantId()).thenReturn(TENANT);
    when(restricted.principalType()).thenReturn("HUMAN");
    when(restricted.permits(anyString(),anyString(),any(),anyString(),anyMap())).thenAnswer(call->
        !call.<Map<String,String>>getArgument(4).containsKey("propertyIri"));
    assertThatThrownBy(()->serving.csvReceipt(first.search,restricted)).isInstanceOf(ResponseStatusException.class);
    verify(restricted,atLeastOnce()).permits(eq("urban.object.search"),eq("object"),any(),eq("OPEN"),
        argThat(attrs->attrs.containsKey("propertyIri") && SOURCE.equals(attrs.get("sourceRef"))));
    var unauthorized=new ServingAuthorizationContext("SERVICE","worker",TENANT,Set.of("urban.object.search"),Set.of("OPEN"),"decision","request");
    assertThatThrownBy(()->serving.csvReceipt(first.search,unauthorized)).isInstanceOf(ResponseStatusException.class);
    var wrongSource=first.search.deepCopy().put("sourceId","other-source");
    assertThatThrownBy(()->serving.csvReceipt(wrongSource,human())).isInstanceOf(ResponseStatusException.class);
    assertThat(proof(readHead("INGESTION",first.query.deepCopy().put("partitionKey","independent"))).path("sequenceNo").asInt()).isZero();
    var second=csv();
    // Simulate the passage of time for A alone, preserving both original lifetimes
    // at installation and the current owner decisions.
    tx.executeWithoutResult(status->{
      for(String table:List.of("lot_attestation","lot_installation","lot_install_request"))
        db.sql("alter table ouf_udp."+table+" disable trigger "+table+"_immutable").update();
      db.sql("update ouf_udp.lot_installation set installed_at=clock_timestamp()-interval '2 days' where bundle_ref=:r")
          .param("r",first.ref).update();
      db.sql("update ouf_udp.lot_attestation set expires_at=clock_timestamp()-interval '1 day' where bundle_ref=:r")
          .param("r",first.ref).update();
      db.sql("""
          update ouf_udp.lot_install_request r set attestations=jsonb_set(jsonb_set(r.attestations,
            '{0,expiresAt}',to_jsonb(a.expires_at)),'{1,expiresAt}',to_jsonb(a.expires_at))
          from ouf_udp.lot_attestation a where a.attestation_ref=r.attestation_ref and a.bundle_ref=:r
          """).param("r",first.ref).update();
      for(String table:List.of("lot_attestation","lot_installation","lot_install_request"))
        db.sql("alter table ouf_udp."+table+" enable trigger "+table+"_immutable").update();
    });
    assertThat(status(installed("ONBOARDING",first.proof))).isEqualTo(403);
    assertThat(status(readHead("INGESTION",first.query))).isEqualTo(403);
    assertThatThrownBy(()->serving.csvReceipt(first.search.deepCopy().put("practiceRef",second.practice),human()))
        .isInstanceOf(ResponseStatusException.class);
    head.enabled=true;
    for(String reader:List.of("ONBOARDING","AUTHORIZATION","INGESTION")){
      var predecessor=proof(readHead(reader,second.query));
      assertThat(predecessor.get("sequenceNo").asInt()).isOne();
      assertThat(predecessor.get("visibleHash").asText()).isEqualTo(base);
      assertThat(predecessor.get("scope")).isEqualTo(second.query.get("scope"));
    }
    second.prepare(2,base);
    fixture.intake.outcome(second.outcome,List.of(str(second.outcome,"outcomeHash")));
    reconcile(second.deliveries,second::accept);
    assertThat(serving.csvReceipt(first.search,human())).isEqualTo(receipt);
    var published=publishedQuery(first).put("pageSize",1);
    var before=serving.published(published,human());
    assertThat(first.type).isEqualTo(second.type);
    assertThat(first.ref).isNotEqualTo(second.ref);
    assertThatThrownBy(()->serving.published(publishedQuery(second),human())).hasMessageContaining("404");
    var racing=mock(ServingAuthorizationContext.class);
    when(racing.tenantId()).thenReturn(TENANT);
    when(racing.principalType()).thenReturn("HUMAN");
    var switched=new java.util.concurrent.atomic.AtomicBoolean();
    when(racing.permits(anyString(),anyString(),any(),anyString(),anyMap())).thenAnswer(call->{
      if(switched.compareAndSet(false,true))fixture.worker.tick();
      return true;
    });
    assertThatThrownBy(()->serving.csvReceipt(first.search,racing)).isInstanceOf(ResponseStatusException.class);
    assertThat(switched.get()).isTrue();
    assertThat(serving.csvReceipt(second.search,human()).visibleHash()).isNotEqualTo(receipt.visibleHash());
    assertThatThrownBy(()->serving.published(published.put("cursor",before.nextCursor()),human()))
        .hasMessageContaining("PUBLISHED_DATA_CHANGED");
    assertThatThrownBy(()->serving.published(publishedQuery(first),human())).hasMessageContaining("404");
    assertThat(serving.published(publishedQuery(second),human()).publicationRef()).isEqualTo(second.ref);
    assertThatThrownBy(()->serving.csvReceipt(first.search,human())).isInstanceOf(ResponseStatusException.class);
    assertThat(current()).isOne();
  }

  @Test void csvRejectsFileProofAtInstallAndReorderedRowsAtHandoff() throws Exception {
    head.enabled=false;
    var csv=new CsvLotFixture(fixture,head.partitionKey);
    csv.checkAndGrant();
    var substituted=csv.install.deepCopy();
    substituted.set("fileProof",substituted.remove("asset"));
    assertThatThrownBy(()->fixture.deliver("ONBOARDING","install",substituted)).isInstanceOf(IllegalArgumentException.class);
    var changed=csv.install.deepCopy();
    ((ObjectNode)changed.get("asset")).put("fileHash",hash("another file"));
    assertThatThrownBy(()->fixture.deliver("ONBOARDING","install",changed)).isInstanceOf(IllegalArgumentException.class);
    var extra=csv.install.deepCopy();
    ((ObjectNode)extra.get("asset")).put("extra","untrusted");
    assertThatThrownBy(()->fixture.deliver("ONBOARDING","install",extra)).isInstanceOf(IllegalArgumentException.class);
    assertThat(db.sql("select count(*) from ouf_udp.lot_asset").query(Long.class).single()).isZero();
    var ordered=csv.asset.get("rowHashes");
    csv.asset.putArray("rowHashes").add(ordered.get(1)).add(ordered.get(0));
    assertThatThrownBy(csv::enqueue).isInstanceOf(IllegalArgumentException.class);
    csv.asset.set("rowHashes",ordered);
    csv.enqueue();
    fixture.gate.installNext();
    csv.prepare(1,null);
    var swapped=csv.deliveries.getFirst();
    ((ObjectNode)swapped.get("payload")).set("rawObjectRef",csv.deliveries.getLast().at("/payload/rawObjectRef"));
    ((ObjectNode)swapped.get("item")).put("payloadHash",hash(swapped.get("payload")));
    assertThatThrownBy(()->csv.accept(swapped)).isInstanceOf(IllegalArgumentException.class);
    assertThat(current()).isZero();
  }

  @Test void csvOutcomeHasOneDigestHeaderAndNoInventedObligations() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    var headers=List.of(str(csv.outcome,"outcomeHash"));
    assertThatThrownBy(()->fixture.intake.outcome(csv.outcome,List.of())).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(()->fixture.intake.outcome(csv.outcome,List.of(hash("other")))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(()->fixture.intake.outcome(csv.outcome,List.of(headers.getFirst(),headers.getFirst())))
        .isInstanceOf(IllegalArgumentException.class);
    var injected=csv.outcome.deepCopy();
    injected.putArray("results").addObject().put("ruleHash",hash("absent")).put("status","PASS").put("evidenceRef","synthetic:test");
    injected.put("outcomeHash",unsigned(injected,"outcomeHash"));
    assertThatThrownBy(()->fixture.intake.outcome(injected,List.of(str(injected,"outcomeHash"))))
        .isInstanceOf(IllegalArgumentException.class);
    var ack=fixture.intake.outcome(csv.outcome,headers);
    var changed=csv.outcome.deepCopy();
    ((ObjectNode)changed.get("lot")).put("ingestionRunId",UUID.randomUUID().toString());
    changed.put("outcomeHash",unsigned(changed,"outcomeHash"));
    var state="select state,fence,receipt from ouf_udp.lot_candidate";
    var before=db.sql(state).query().singleRow();
    for(var invalid:List.of(List.<String>of(),headers,List.of(headers.getFirst(),headers.getFirst()))){
      assertThatThrownBy(()->fixture.intake.outcome(changed,invalid)).isInstanceOf(IllegalArgumentException.class);
      assertThat(db.sql(state).query().singleRow()).isEqualTo(before);
      assertThat(db.sql("select count(*) from ouf_udp.lot_conflict").query(Integer.class).single()).isZero();
    }
    assertThat(fixture.intake.outcome(csv.outcome,headers)).isEqualTo(new LotIntake.Ack(ack.ref(),true));
    assertThat(current()).isZero();
  }

  @Test void csvRejectsFileSubstitutionDomainIdAndChangedReplay() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    var delivery=csv.deliveries.getFirst();
    String key="handoff:"+delivery.at("/item/sourceObjectId").asText().substring(7);
    assertThatThrownBy(()->fixture.intake.accept(delivery,true,key,hash("substitution"))).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(()->fixture.intake.accept(delivery,true,key+"0",str(csv.asset,"fileHash"))).isInstanceOf(IllegalArgumentException.class);
    var substituted=delivery.deepCopy();
    ((ObjectNode)substituted.at("/payload/sourceIdentity")).put("sourceObjectId","domain-id");
    ((ObjectNode)substituted.get("item")).put("sourceObjectId","domain-id").put("payloadHash",hash(substituted.get("payload")));
    assertThatThrownBy(()->fixture.intake.accept(substituted,true,key,str(csv.asset,"fileHash"))).isInstanceOf(IllegalArgumentException.class);
    closeCsv(csv.outcome);
    assertThat(csv.accept(delivery).pending()).isTrue();
    assertThat(csv.accept(csv.deliveries.getLast()).ref()).isNotBlank();
    var changed=delivery.deepCopy();
    ((ObjectNode)changed.get("payload")).put("acquiredAt",Instant.EPOCH.toString());
    ((ObjectNode)changed.get("item")).put("payloadHash",hash(changed.get("payload")));
    assertThat(csv.accept(changed)).isNull();
    var receipt=csv.accept(delivery);
    assertThat(receipt.ref()).isNotBlank();
    assertThat(csv.accept(changed)).isNull();
    assertThat(csv.accept(delivery)).isEqualTo(new LotIntake.Ack(receipt.ref(),true));
    assertCsvHead(csv,null);
    assertThat(current()).isZero();
  }

  @Test void csvWithdrawalBeforeEffectFencesThePreparedWorker() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    fixture.intake.outcome(csv.outcome,List.of(str(csv.outcome,"outcomeHash")));
    reconcile(csv.deliveries,csv::accept);
    var claim=fixture.worker.claim();
    var prepared=fixture.worker.prepare(claim);
    assertThat(csv.decide("AUTHORIZATION",2,true)).isEqualTo(200);
    assertThat(csv.decide("AUTHORIZATION",3,false)).isEqualTo(409);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    assertThat(status(installed("AUTHORIZATION",csv.proof))).isEqualTo(403);
    assertThat(current()).isZero();
  }

  @Test void csvBlockedOrFabricatedMeasuresCannotPublish() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    csv.deliveries.forEach(d->assertThat(csv.accept(d).pending()).isTrue());
    var forged=csv.outcome.deepCopy();
    ((ObjectNode)forged.at("/measures/0")).put("missing",1);
    forged.put("outcomeHash",unsigned(forged,"outcomeHash"));
    assertThatThrownBy(()->fixture.intake.outcome(forged,List.of(str(forged,"outcomeHash")))).isInstanceOf(IllegalArgumentException.class);
    var blocked=csv.outcome.deepCopy().put("status","BLOCKED");
    blocked.putArray("blocks").addObject().put("code","QUALITY_FAILED").put("evidenceRef","synthetic:quality");
    blocked.put("outcomeHash",unsigned(blocked,"outcomeHash"));
    assertThat(fixture.intake.outcome(blocked,List.of(str(blocked,"outcomeHash")))).isNotNull();
    reconcile(csv.deliveries,csv::accept);
    assertThat(reason(blocked)).isEqualTo("BLOCKED");
    assertThat(fixture.worker.claim()).isNull();
    assertThat(current()).isZero();
  }

  @Test void csvBlockedPrefixCannotBecomeCompleteOrAdmitRowsOutsideThePrefix() throws Exception {
    var csv=csv();
    csv.prepare(1,null);
    var first=csv.deliveries.getFirst();
    csv.accept(first);
    var prefix=csv.firstRowOutcome();
    assertThatThrownBy(()->fixture.intake.outcome(prefix,List.of(str(prefix,"outcomeHash")))).isInstanceOf(IllegalArgumentException.class);
    prefix.put("status","BLOCKED").putArray("blocks").addObject().put("code","QUALITY_FAILED").put("evidenceRef","trace");
    prefix.put("outcomeHash",unsigned(prefix,"outcomeHash"));
    fixture.contract.envelope(prefix,false);
    assertThat(fixture.intake.outcome(prefix,List.of(str(prefix,"outcomeHash")))).isNotNull();
    assertThat(csv.accept(csv.altered(0))).isNull();
    assertThat(csv.accept(first).ref()).isNotBlank();
    assertThatThrownBy(()->csv.accept(csv.deliveries.getLast())).isInstanceOf(IllegalArgumentException.class);
    assertThat(reason(prefix)).isEqualTo("BLOCKED");
    assertThat(fixture.worker.claim()).isNull();
    assertThat(current()).isZero();
  }

  @Test void installedSeparatesBothOwnersFromExpiredProofAndOffProfile() throws Exception {
    int attempts=db.sql("select attempts from ouf_udp.lot_install_job").query(Integer.class).single();
    for(String reader:List.of("ONBOARDING","AUTHORIZATION")){
      var reply=installed(reader,fixture.installedQuery);
      assertThat(reply.getHeaders().getCacheControl()).isEqualTo("no-store");
      assertThat(proof(reply)).isEqualTo(fixture.installedQuery.deepCopy().put("state","INSTALLED"));
      assertThat(status(installed(reader,fixture.installedQuery.deepCopy().put("candidateHash",hash("other"))))).isEqualTo(403);
    }
    assertThat(db.sql("select attempts from ouf_udp.lot_install_job").query(Integer.class).single()).isEqualTo(attempts);
    assertThat(status(installed("INGESTION",fixture.installedQuery))).isEqualTo(403);
    for(var profile:List.of(CodelistV2.V1,CodelistV2.V2)){
      var mismatch=fixture.installedQuery.deepCopy();
      mismatch.putArray("extensions").add(profile);
      assertThat(status(installed("ONBOARDING",mismatch))).isEqualTo(400);
    }
    var malformed=fixture.installedQuery.deepCopy().put("attestationRef","invalid");
    assertThat(status(installed("INGESTION",malformed))).isEqualTo(403);
    assertThat(status(installed("ONBOARDING",malformed))).isEqualTo(400);
    assertThat(status(installed("ONBOARDING",malformed.deepCopy().put("sourceId","other-source")))).isEqualTo(403);
    var wrongPin=request("ONBOARDING",scope("ONBOARDING","installed"),fixture.installedQuery);
    wrongPin.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{certificate("AUTHORIZATION")});
    assertThat(status(compatibility.installed("ONBOARDING",wrongPin))).isEqualTo(403);
    assertExpiredReceiptDenied();
    // READY alongside an existing installation is inconsistent, unlike a pending INSTALL.
    var readyJobRequest=request("ONBOARDING",scope("ONBOARDING","installed"),fixture.installedQuery);
    tx.executeWithoutResult(status->{
      db.sql("update ouf_udp.lot_install_job set state='READY',due=clock_timestamp()-interval '1 hour'").update();
      assertThat(status(compatibility.installed("ONBOARDING",readyJobRequest))).isEqualTo(403);
      assertThat(db.sql("select attempts from ouf_udp.lot_install_job").query(Integer.class).single()).isEqualTo(attempts);
      status.setRollbackOnly();
    });
    head.enabled=false;
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    assertThat(status(installed("ONBOARDING",fixture.installedQuery))).isEqualTo(403);
    var candidate=outcome(1,null);
    empty(candidate);
    assertThatThrownBy(()->fixture.intake.accept(candidate,false,null)).isInstanceOf(ResponseStatusException.class);
    head.enabled=true;
    head.partitionKey="";
    assertThat(status(readHead("INGESTION",query))).isEqualTo(403);
    assertThat(status(installed("ONBOARDING",fixture.installedQuery))).isEqualTo(403);
  }

  private void assertExpiredReceiptDenied() throws Exception {
    var expired=request("ONBOARDING",scope("ONBOARDING","installed"),fixture.installedQuery);
    tx.executeWithoutResult(status->{
      db.sql("alter table ouf_udp.lot_install_request disable trigger lot_install_request_immutable").update();
      db.sql("""
          update ouf_udp.lot_install_request set attestations=jsonb_set(attestations,'{0,expiresAt}',
            to_jsonb('2000-01-01T00:00:00Z'::text))
          """).update();
      assertThat(status(compatibility.installed("ONBOARDING",expired))).isEqualTo(403);
      status.setRollbackOnly();
    });
  }

  @Test void wrongClientCertificateSourceScopeOrShapeAreRejectedAtOrigin() throws Exception {
    String scope=scope("INGESTION","head");
    assertThat(status(api.read("INGESTION",request("ONBOARDING",scope,query)))).isEqualTo(403);
    var wrongCertificate=request("INGESTION",scope,query);
    wrongCertificate.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{certificate("AUTHORIZATION")});
    assertThat(status(api.read("INGESTION",wrongCertificate))).isEqualTo(403);
    var wrongSource=query.deepCopy();
    ((ObjectNode)wrongSource.get("scope")).put("sourceId","other-source");
    assertThat(status(readHead("INGESTION",wrongSource))).isEqualTo(403);
    assertThat(status(readHead("INGESTION",query.deepCopy().put("partitionKey","other")))).isEqualTo(403);
    assertThat(status(readHead("INGESTION",query.deepCopy().put("sequenceNo",0)))).isEqualTo(400);
    assertThat(status(readHead("INGESTION",query.deepCopy().put("partitionKey","x".repeat(4096))))).isEqualTo(413);
    var keyed=request("INGESTION",scope,query);
    keyed.addHeader("Idempotency-Key",hash(query));
    assertThat(status(api.read("INGESTION",keyed))).isEqualTo(400);
    assertThat(current()).isZero();
  }

  private void promoteWithTwoWorkers() throws Exception {
    var start=new CountDownLatch(1);
    var contenders=Executors.newFixedThreadPool(2);
    try{
      Callable<Boolean> promote=()->{
        start.await();
        var claim=fixture.worker.claim();
        if(claim==null)return false;
        var plan=fixture.worker.prepare(claim);
        tx.executeWithoutResult(status->fixture.worker.publish(claim,plan));
        return true;
      };
      var first=contenders.submit(promote);
      var second=contenders.submit(promote);
      start.countDown();
      assertThat(List.of(first.get(15,TimeUnit.SECONDS),second.get(15,TimeUnit.SECONDS))).containsExactlyInAnyOrder(true,false);
    }finally{
      contenders.shutdownNow();
    }
  }

  private ObjectNode promoteEmpty(){
    var first=outcome(1,null);
    empty(first);
    assertThat(fixture.intake.accept(first,false,null)).isNotNull();
    var claim=fixture.worker.claim();
    assertThat(claim).isNotNull();
    var prepared=fixture.worker.prepare(claim);
    tx.executeWithoutResult(status->fixture.worker.publish(claim,prepared));
    assertThat(current()).isOne();
    return first;
  }

  private ObjectNode outcome(int sequence,String base){
    var result=fixture.event.deepCopy();
    var lot=(ObjectNode)result.get("lot");
    lot.put("sequenceNo",sequence).put("baseVisibleHash",base).put("lotId",UUID.randomUUID().toString())
        .put("ingestionRunId",UUID.randomUUID().toString());
    result.put("outcomeHash",unsigned(result,"outcomeHash"));
    return result;
  }

  private static List<ObjectNode> empty(ObjectNode closing){
    closing.put("handoffCount",0).put("rows",0).put("represented",0).put("handoffsHash",hash(List.of()));
    closing.putArray("anomalies");
    closing.putArray("reviews");
    for(var entry:closing.get("measures")){
      var measure=(ObjectNode)entry;
      measure.put("observations",0).put("missing",0).put("distinct",0).putArray("distribution");
      var coverage=(ObjectNode)measure.get("coverage");
      for(String field:List.of("matched","unmatched","ambiguous","matchedRows","unmatchedRows"))coverage.put(field,0);
    }
    closing.put("outcomeHash",unsigned(closing,"outcomeHash"));
    return List.of();
  }

  private long current(){return db.sql("select count(*) from ouf_udp.lot_current").query(Long.class).single();}
  private String reason(JsonNode closing){
    return db.sql("select reason from ouf_udp.lot_candidate where id=:id")
        .param("id",LotIntake.Scope.of(closing.get("lot")).id()).query(String.class).single();
  }
  private static String visible(JsonNode outcome){return hash(List.of("visible",str(outcome,"outcomeHash")));}
  private static int status(ResponseEntity<?> response){return response.getStatusCode().value();}
  private static JsonNode proof(ResponseEntity<?> response){
    assertThat(status(response)).isEqualTo(200);
    return JSON.valueToTree(response.getBody());
  }
  private ResponseEntity<?> readHead(String reader,JsonNode body) throws Exception {
    return api.read(reader,request(reader,scope(reader,"head"),body));
  }
  private ResponseEntity<?> installed(String reader,JsonNode body) throws Exception {
    return compatibility.installed(reader,request(reader,scope(reader,"installed"),body));
  }
  private static String client(String role){return "client-synthetic-"+role.toLowerCase(Locale.ROOT);}
  private static String scope(String role,String route){return "ouf.udp.lot."+role.toLowerCase(Locale.ROOT)+"."+route+".read";}
  private static X509Certificate certificate(String role) throws Exception {
    var certificate=mock(X509Certificate.class);
    when(certificate.getEncoded()).thenReturn(role.getBytes(StandardCharsets.UTF_8));
    when(certificate.getExtendedKeyUsage()).thenReturn(List.of("1.3.6.1.5.5.7.3.2"));
    return certificate;
  }
  private MockHttpServletRequest request(String reader,String scope,JsonNode body) throws Exception {
    var request=new MockHttpServletRequest();
    request.setContent(JSON.writeValueAsBytes(body));
    bindIdentity(request,reader,scope);
    return request;
  }
  private void bindIdentity(MockHttpServletRequest request,String reader,String scope) throws Exception {
    request.setSecure(true);
    request.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{certificate(reader)});
    var actor=PrincipalContext.ActorType.SERVICE;
    var client=client(reader);
    request.setUserPrincipal(new TrustedPrincipal(new PrincipalContext(client,TENANT,actor,client,"synthetic",auth.issuer,
        auth.audience,Set.of(scope))));
    var now=Instant.now();
    var runtime=new LocalAuthorization(Clock.systemUTC(),Duration.ofHours(1));
    var constraints=new GrantConstraints("ALLOW",null,"ingestion-intake",SOURCE,Map.of("sourceRef",SOURCE),
        Set.of(),Set.of(),null,Set.of(),null);
    TestAuthorization.install(runtime,new PolicyBundle("synthetic",1,now,
        List.of(new CapabilityDescriptor(scope,"EXECUTE",scope,Set.of(actor))),
        List.of(new Grant("grant",scope,TENANT,client,client,null,now.minusSeconds(30),now.plusSeconds(60),constraints))));
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,runtime);
  }
}
