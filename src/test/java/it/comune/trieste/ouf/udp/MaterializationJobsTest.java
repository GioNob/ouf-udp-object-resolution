package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.server.ResponseStatusException;
import org.yaml.snakeyaml.Yaml;

class MaterializationJobsTest {
  private static final String CAP=MaterializationRecoveryService.CAPABILITY;
  private static TrustedHumanContext human(String tenant,String subject){
    return new TrustedHumanContext("HUMAN",subject,tenant,Set.of(CAP),"decision","correlation");
  }
  private final TrustedHumanContext user=human("tenant","subject");
  private final JdbcClient db=mock(JdbcClient.class);
  private final JdbcClient.StatementSpec statement=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
  private final JdbcClient.ResultQuerySpec rows=mock(JdbcClient.ResultQuerySpec.class);
  private final HistoricalContractCatalog catalog=mock(HistoricalContractCatalog.class);
  private final PublicationDependencyRecovery dependencies=mock(PublicationDependencyRecovery.class);
  private final ResolutionRepository jobs=mock(ResolutionRepository.class);
  private final MaterializationRecoveryService service=new MaterializationRecoveryService(db,new ObjectMapper(),catalog,null,"");
  private final ResolutionRepository.Claim claim=new ResolutionRepository.Claim(UUID.randomUUID(),"handoff","ROAD",
      Map.of("contractRefs",Map.of("bundleRef","bundle")),"worker",null,128,300);

  @org.junit.jupiter.api.BeforeEach void setup(){
    when(db.sql(anyString())).thenReturn(statement);
    when(statement.query()).thenReturn(rows);
  }

  @Test void unstableRegistryPausesInsteadOfQuarantining(){
    when(dependencies.beforeAttempt(claim)).thenReturn(true);
    when(catalog.resolve(anyMap())).thenThrow(new SemanticReferenceBatch.Unstable(null));
    var gate=new MaterializationReferenceGate(catalog,jobs,dependencies);
    assertThat(gate.verify(claim)).isFalse();
    verify(dependencies).defer(eq(claim),argThat(PublicationAccessFailure::retryable));
    verifyNoInteractions(jobs);
  }

  @Test void catalogOutageCannotLookLikeAnEmptyPage(){
    var item=candidate();
    item.putAll(Map.of("state","QUARANTINED","state_version",2L,"attempts",1,"integrity_attempts",1,
        "intake_state","DURABLE","lake_state","VERIFIED","handoff_id","handoff",
        "safe_failure_code","UDP_REFERENCE_INTEGRITY_CATALOG_INVALID","binding_snapshot",List.of(),
        "payload","{\"contractRefs\":{\"bundleRef\":\"b\"}}"));
    when(rows.listOfRows()).thenReturn(List.of(item),List.of(item),List.of());
    when(catalog.resolve(anyMap())).thenThrow(PublicationAccessFailure.status(503,"3600",java.time.Instant.now()))
        .thenReturn(new HistoricalContractCatalog.Resolution(List.of(),List.of(),"baseline"));
    assertThatThrownBy(()->service.list(1,null,user,r->true)).isInstanceOfSatisfying(
        ResponseStatusException.class,e->{
          assertThat(e.getStatusCode().value()).isEqualTo(503);
          assertThat(e.getReason()).isEqualTo("UDP_MATERIALIZATION_CATALOG_UNAVAILABLE");
          assertThat(Long.parseLong(e.getHeaders().getFirst("Retry-After"))).isBetween(3599L,3600L);
        });
    when(rows.listOfRows()).thenReturn(List.of(item),List.of(item),List.of());
    assertThat(service.list(1,null,user,r->true).items()).extracting("jobId").containsExactly(item.get("job_id"));
  }

  @Test void aDatabaseTimeoutDuringResolutionDoesNotFailTheHandoff(){
    when(jobs.claim(anyString(),any())).thenReturn(Optional.of(claim));
    when(dependencies.beforeAttempt(claim)).thenReturn(true);
    when(catalog.resolve(anyMap())).thenReturn(new HistoricalContractCatalog.Resolution(List.of(),List.of(),"baseline"));
    var gate=new MaterializationReferenceGate(catalog,jobs,dependencies);
    var worker=new ResolutionWorker(jobs,gate,null,null,(bundle,type)->{
      throw new org.springframework.dao.QueryTimeoutException("temporary");
    },null);
    assertThat(worker.executeOne("worker")).contains(claim.handoffId());
    verify(dependencies).defer(eq(claim),argThat(PublicationAccessFailure::retryable));
    verify(jobs,never()).fail(any(),any());
  }

  @Test void noCapabilityOrWrongActorIsDeniedBeforeQuery(){
    for(var actor:List.of(new TrustedHumanContext("HUMAN","user","tenant",Set.of(),"d","c"),
        new TrustedHumanContext("SERVICE","user","tenant",Set.of(CAP),"d","c"),
        new TrustedHumanContext("AI_AGENT","user","tenant",Set.of(CAP),"d","c"),human("","subject")))
      assertThatThrownBy(()->service.list(1,null,actor,r->true)).isInstanceOf(SecurityException.class);
    verifyNoInteractions(db,catalog);
  }

  @Test void emptyPageIsScopedAndLimitsAreStrict(){
    for(int limit:List.of(0,-1,51))
      assertThatThrownBy(()->service.list(limit,null,user,r->true)).isInstanceOfSatisfying(
          ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(400));
    verifyNoInteractions(db);
    var page=service.list(50,null,user,r->{throw new AssertionError();});
    assertThat(page.items()).isEmpty();assertThat(page.nextCursor()).isNull();
    verify(statement).param("tenant","tenant");
    verifyNoInteractions(catalog);
  }

  @Test void opaqueSeekIsBoundToSubjectAndTenantAndRejectsChangedBytes(){
    String key=Base64.getEncoder().encodeToString(new byte[32]);
    var codec=new MaterializationCursor(key);
    var position=new MaterializationCursor.Position(java.time.Instant.parse("2026-03-01T12:00:00.123456Z"),UUID.randomUUID());
    String token=codec.encode(position,user);
    assertThat(new MaterializationCursor(key).decode(token,user)).isEqualTo(position);
    assertThat(new MaterializationCursor(key).encode(position,user)).isEqualTo(token);
    assertThat(codec.encode(new MaterializationCursor.Position(position.createdAt(),UUID.randomUUID()),user)).isNotEqualTo(token);
    assertThat(codec.encode(new MaterializationCursor.Position(position.createdAt().plusNanos(1000),position.jobId()),user)).isNotEqualTo(token);
    for(var actor:List.of(human("other","subject"),human("tenant","other"))){
      assertThat(codec.encode(position,actor)).isNotEqualTo(token);
      assertThatThrownBy(()->codec.decode(token,actor)).isInstanceOf(ResponseStatusException.class);
    }
    for(String altered:List.of("",token+"=",token.substring(1),(token.startsWith("A")?"B":"A")+token.substring(1),
        token.substring(0,74)+"!"))
      assertThatThrownBy(()->codec.decode(altered,user)).isInstanceOfSatisfying(
          ResponseStatusException.class,e->assertThat(e.getStatusCode().value()).isEqualTo(400));
  }

  private static Map<String,Object> candidate(){
    return new HashMap<>(Map.of("job_id",UUID.randomUUID(),"created_at",java.sql.Timestamp.from(java.time.Instant.now()),
        "source_id","roads","type_code","ROAD","ingestion_run_id","run","access_label","OPEN"));
  }

  @Test void twentyVisibleJobsWithDeniedTailsHaveIdenticalPages(){
    var visible=new ArrayList<Map<String,Object>>();
    for(int i=0;i<20;i++){
      var item=candidate();
      item.putAll(Map.of("state","QUARANTINED","state_version",2L,"attempts",1,"integrity_attempts",1,
          "intake_state","DURABLE","lake_state","VERIFIED","handoff_id","handoff"+i,
          "safe_failure_code","UDP_REFERENCE_INTEGRITY_CATALOG_INVALID","binding_snapshot",List.of(),
          "payload","{\"contractRefs\":{\"bundleRef\":\"b\"}}"));
      visible.add(item);
    }
    when(catalog.resolve(anyMap())).thenReturn(new HistoricalContractCatalog.Resolution(List.of(),List.of(),"baseline"));
    when(rows.listOfRows()).thenReturn(visible,visible,List.of());
    var baseline=service.list(20,null,user,r->true);
    assertThat(baseline.items()).hasSize(20);
    assertThat(baseline.nextCursor()).isNull();
    for(int n:List.of(1,50)){
      var all=new ArrayList<>(visible);
      for(int i=0;i<n;i++)all.add(candidate());
      when(rows.listOfRows()).thenReturn(all.subList(0,Math.min(51,all.size())),visible,List.of(),
          all.subList(Math.min(50,all.size()),all.size()));
      assertThat(service.list(20,null,user,r->visible.stream().anyMatch(v->r.resourceId().equals(v.get("job_id").toString()))))
          .isEqualTo(baseline);
    }
  }

  @Test void equalTimesAndDeniedWindowsPastTenThousandResumeByJobId(){
    var created=java.sql.Timestamp.from(java.time.Instant.parse("2026-03-01T12:00:00.123456Z"));
    var seek=new java.util.concurrent.atomic.AtomicInteger();
    doAnswer(call->{seek.set((int)call.<UUID>getArgument(1).getLeastSignificantBits());return statement;})
        .when(statement).param(eq("job"),any(UUID.class));
    when(rows.listOfRows()).thenAnswer(call->java.util.stream.IntStream.rangeClosed(seek.get()+1,Math.min(10001,seek.get()+51))
        .mapToObj(i->{
          var item=candidate();
          item.put("created_at",created);
          item.put("job_id",new UUID(0,i));
          return item;
        }).toList());
    var checked=new java.util.concurrent.atomic.AtomicInteger();
    var result=service.list(50,null,user,r->{checked.incrementAndGet();return false;});
    assertThat(result).isEqualTo(new MaterializationRecoveryService.Page(List.of(),null,false));
    assertThat(checked.get()).isEqualTo(10001);
    verifyNoInteractions(catalog);
  }

  @Test void deniedWindowDoesNotPublishASentinel(){
    var candidates=java.util.stream.IntStream.range(0,51).mapToObj(i->candidate()).toList();
    when(rows.listOfRows()).thenReturn(candidates,List.of(candidates.getLast()));
    var checked=new ArrayList<String>();
    var page=service.list(1,null,user,r->{checked.add(r.resourceId());return false;});
    assertThat(checked).hasSize(51);assertThat(page.items()).isEmpty();assertThat(page.nextCursor()).isNull();
    verifyNoInteractions(catalog);
  }

  @Test void filtersByLiveReviewAndProjectsOnlySafeFields() throws Exception {
    var denied=candidate();var missing=candidate();var available=candidate();
    for(var row:List.of(missing,available)){
      row.putAll(Map.of("state","QUARANTINED","state_version",2L,"attempts",1,"integrity_attempts",1,
          "intake_state","DURABLE","lake_state","VERIFIED","handoff_id","handoff",
          "safe_failure_code","UDP_REFERENCE_INTEGRITY_CATALOG_INVALID",
          "payload","{\"contractRefs\":{\"bundleRef\":\"private\"},\"canonicalPayload\":{\"cell\":\"secret\"}}"));
    }
    when(rows.listOfRows()).thenReturn(List.of(denied,missing,available),List.of(missing,available),List.of());
    when(catalog.resolve(anyMap())).thenReturn(new HistoricalContractCatalog.Resolution(List.of(),List.of("missing"),null),
        new HistoricalContractCatalog.Resolution(List.of(),List.of(),"sha256:"+"a".repeat(64)));
    var page=service.list(1,null,user,r->!r.resourceId().equals(denied.get("job_id").toString()));
    assertThat(page.items()).singleElement().satisfies(item->{
      assertThat(item.jobId()).isEqualTo(available.get("job_id"));
      assertThat(item.retryEligible()&&item.contractReady()).isTrue();
      assertThat(item.reason()).contains("catalogo");
    });
    assertThat(new ObjectMapper().writeValueAsString(page)).doesNotContain("cell","secret","private","contractRefs","payload");
    verify(catalog,times(2)).resolve(anyMap());
  }

  @Test void missingAfterThresholdStillUsesTheDurableDependencyEpisode(){
    var gate=new MaterializationReferenceGate(catalog,jobs,dependencies);
    when(dependencies.beforeAttempt(claim)).thenReturn(true);
    when(catalog.resolve(anyMap())).thenReturn(new HistoricalContractCatalog.Resolution(List.of(),List.of("hash"),null));
    assertThat(gate.verify(claim)).isFalse();
    verifyNoInteractions(jobs);
    verify(dependencies).missing(claim,List.of("hash"));
  }

  @Test void exhaustedOrDayOldEpisodeKeepsItsClaimFenceAndSchedulesAnotherRead(){
    var now=java.time.OffsetDateTime.parse("2026-03-01T10:00:00Z");
    var recovery=new PublicationDependencyRecovery(db,128,86_400_000);
    for(int count:List.of(2,128)){
      var start=now.minusHours(count==2?48:1);
      when(rows.listOfRows()).thenReturn(List.of(Map.of("dependency_attempts",count,
          "dependency_started_at",start,"observed_at",now)));
      clearInvocations(statement,db);
      recovery.defer(claim,PublicationAccessFailure.network());
      verify(statement).param("v",claim.stateVersion());
      verify(db).sql(contains("PUBLICATION_DEPENDENCY_ISSUE_OPEN"));
      verify(db).sql(contains("state='PAUSED'"));
      var due=org.mockito.ArgumentCaptor.forClass(java.time.OffsetDateTime.class);
      verify(statement).param(eq("due"),due.capture());
      assertThat(due.getValue()).isEqualTo(now.plusSeconds(900));
    }
    when(rows.listOfRows()).thenReturn(List.of());
    clearInvocations(db);
    assertThatThrownBy(()->recovery.defer(claim,PublicationAccessFailure.network()))
        .hasMessage("UDP_RESOLUTION_LEASE_LOST");
    verify(db,never()).sql(contains("state='PAUSED'"));
  }

  @Test void explicitRevocationIsNeverClassifiedAsAnAbsentReference(@TempDir Path temp) throws Exception {
    Path file=temp.resolve("catalog.json");
    Files.writeString(file,"""
        [{"kind":"BUNDLE","ref":"bundle","version":"1","contentHash":"sha256:%s","status":"REVOKED"}]
        """.formatted("b".repeat(64)));
    var local=new HistoricalContractCatalog(new ObjectMapper(),file.toString());
    assertThatThrownBy(()->local.resolve(Map.of("sourceSchemaRef","schema","bundleRef","bundle",
        "semanticPublicationSetRef","semantic","adapterProfileRef","adapter")))
        .hasMessage("UDP_REFERENCE_INTEGRITY_REVOKED");
    for(String invalid:List.of("{broken","null","[null]","[{}]")){
      Files.writeString(file,invalid);
      assertThatThrownBy(()->local.resolve(Map.of("sourceSchemaRef","schema","bundleRef","bundle",
          "semanticPublicationSetRef","semantic","adapterProfileRef","adapter")))
          .hasMessage("UDP_HISTORICAL_CATALOG_INVALID");
    }
  }
  @Test void contractIncludesTheCollectionAndKeepsTheOriginalCommands() throws Exception {
    Map<String,Object> spec=new Yaml().load(Files.readString(Path.of("docs/openapi-ths.yaml")));
    String path="/api/udp/v1/governance/materialization/jobs";
    assertThat(((Map<?,?>)spec.get("paths")).keySet().stream().map(Object::toString).toList())
        .contains(path,path+"/{id}",path+"/{id}/retry","/api/udp/v1/governance/codelist/doubts/read");
  }

  @Test void slowCatalogResumesAtLastCompletedResolution(){
    var all=new ArrayList<Map<String,Object>>();
    for(int n=1;n<=100;n++){
      var item=candidate();
      item.put("job_id",new UUID(0,n));
      item.putAll(Map.of("state","QUARANTINED","state_version",2L,"attempts",1,"integrity_attempts",1,
          "intake_state","DURABLE","lake_state","VERIFIED","handoff_id","key"+n,
          "safe_failure_code","UDP_REFERENCE_INTEGRITY_CATALOG_INVALID","binding_snapshot",List.of(),
          "payload","{\"contractRefs\":{\"bundleRef\":\"b\"}}"));
      if(n<100)item.put("integrity_baseline_hash","old");
      all.add(item);
    }
    var now=new java.util.concurrent.atomic.AtomicLong();
    var calls=new java.util.concurrent.atomic.AtomicInteger();
    when(catalog.resolve(anyMap())).thenAnswer(c->{
      calls.incrementAndGet();
      now.addAndGet(125_000_000L);
      return new HistoricalContractCatalog.Resolution(List.of(),List.of(),"baseline");
    });
    var seek=new java.util.concurrent.atomic.AtomicInteger();
    doAnswer(c->{seek.set((int)c.<UUID>getArgument(1).getLeastSignificantBits());return statement;})
        .when(statement).param(eq("job"),any(UUID.class));
    var phase=new java.util.concurrent.atomic.AtomicInteger();
    when(rows.listOfRows()).thenAnswer(c->switch(phase.getAndIncrement()%3){
      case 0->all.subList(seek.get(),Math.min(100,seek.get()+51));
      case 1->all.subList(seek.get(),Math.min(100,seek.get()+50));
      default->List.of();
    });
    try(var windows=mockStatic(AuthorizedPage.Window.class)){
      windows.when(AuthorizedPage.Window::start).thenAnswer(c->new AuthorizedPage.Window(now::get));
      String cursor=null;
      for(int i=0;i<8;i++){
        long before=now.get();
        var page=service.list(50,cursor,user,r->true);
        assertThat(now.get()-before).isLessThan(10_000_000_000L);
        if(!page.partial()){
          assertThat(page.items()).extracting("jobId").containsExactly(new UUID(0,100));
          assertThat(calls.get()).isEqualTo(100);
          return;
        }
        assertThat(page.nextCursor()).isNotBlank().isNotEqualTo(cursor);
        cursor=page.nextCursor();
      }
      fail("no progress");
    }
  }
}
