package it.comune.trieste.ouf.udp;

import static org.mockito.Mockito.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import static org.assertj.core.api.Assertions.*;
import it.comune.trieste.ouf.authorization.*;
import it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;

class LakeCutoverAuthorityTest {
  private static final String CAP="lake.shadow.cutover";

  static PrincipalContext install(LocalAuthorization policy,String tenant,String subject,boolean revoke){
    var now=Instant.now();
    long next=policy.health().version()+1;
    var grant=new Grant("cutover",CAP,tenant,subject,null,null,now.minusSeconds(60),now.plusSeconds(3600));
    var descriptor=new CapabilityDescriptor(CAP,"COMMAND",CAP,Set.of(PrincipalContext.ActorType.HUMAN));
    try{
      TestAuthorization.install(policy,new PolicyBundle("fixture",next,now,List.of(descriptor),revoke?List.of():List.of(grant)));
    }catch(Exception failure){throw new AssertionError(failure);}
    return new PrincipalContext(subject,tenant,PrincipalContext.ActorType.HUMAN,null,"strong","issuer","udp",
        Set.of(CAP),new PrincipalContext.IdentityClaims(Set.of(),"strong",Set.of(),now));
  }

  @Test void savedDecisionCannotOverrideCurrentAuthority() {
    var policy=new LocalAuthorization(Clock.systemUTC(),Duration.ofHours(1));
    var actor=install(policy,"tenant-a","operator",false);
    LakeShadowRebuildService.authorize(policy,actor,"tenant-a");
    policy.refreshFailure("OFFLINE");
    assertThatThrownBy(()->LakeShadowRebuildService.authorize(policy,actor,"tenant-a"))
        .isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
    install(policy,"tenant-a","operator",true);
    assertThatThrownBy(()->LakeShadowRebuildService.authorize(policy,actor,"tenant-a"))
        .hasMessage("UDP_LAKE_SHADOW_AUTHORITY_REVOKED");
    assertThatThrownBy(()->LakeShadowRebuildService.authorize(policy,actor,"tenant-b"))
        .hasMessage("UDP_LAKE_SHADOW_INTENT_INVALID");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
  void verificationResumesFromDurableIntentAndOnlyPublishesAfterProof(boolean mismatch)throws Exception{
    var db=mock(JdbcClient.class);
    var statement=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    var rows=mock(JdbcClient.ResultQuerySpec.class);
    when(db.sql(anyString())).thenReturn(statement);
    when(statement.query()).thenReturn(rows);
    when(statement.update()).thenReturn(1);
    JdbcClient.MappedQuerySpec<Long> versions=mock();
    when(statement.query(Long.class)).thenReturn(versions);
    when(versions.optional()).thenReturn(Optional.of(10L));
    var policy=new LocalAuthorization(Clock.systemUTC(),Duration.ofHours(1));
    var actor=install(policy,"tenant-a","operator",false);
    var json=new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules();
    var plan=UUID.randomUUID();
    var object=UUID.randomUUID();
    var key="shadow/"+plan+"/"+object;
    var intent=json.writeValueAsString(Map.of("version",4,"principal",actor,
        "decision","authorized","correlation","original","reason","activate"));
    when(rows.singleRow()).thenReturn(Map.of("tenant_id","tenant-a","cutover_intent",intent,"expected_object_count",1));
    when(rows.listOfRows()).thenReturn(List.of(Map.of("lake_object_id",object,"state","VERIFIED",
        "source_locator","old","current_locator","old","source_hash","expected","current_hash","expected",
        "source_size_bytes",5L,"current_size",5L,"shadow_locator",key)));
    var port=mock(LakeObjectStoragePort.class);
    var provider=new org.springframework.beans.factory.support.DefaultListableBeanFactory();
    provider.registerSingleton("storage",port);
    var service=spy(new LakeShadowRebuildService(db,provider.getBeanProvider(LakeObjectStoragePort.class),json));
    var tx=new org.springframework.transaction.support.TransactionTemplate(mock(org.springframework.transaction.PlatformTransactionManager.class));
    org.springframework.test.util.ReflectionTestUtils.setField(service,"transactions",tx);
    org.springframework.test.util.ReflectionTestUtils.setField(service,"policy",policy);
    var result=new LakeShadowRebuildService.Plan(plan,"tenant-a","RAW","CUTOVER",11,1,1,"hash","hash",null);
    doReturn(result).when(service).get(plan,"tenant-a");
    var phase=LakeShadowRebuildService.Phase.VERIFYING;
    var start=Instant.now();
    when(port.prove(key)).thenThrow(PublicationAccessFailure.status(503,"7200",start))
        .thenReturn(Optional.of(new LakeObjectStoragePort.StoredObject(key,mismatch?"different":"expected",5,true)));
    var claim=new LakeShadowRebuildService.BuildClaim(plan,"first",2,"original",300,phase,1);
    assertThatThrownBy(()->service.build(claim)).isInstanceOf(PublicationAccessFailure.class);
    verify(statement).param("due",start.plusSeconds(7200).atOffset(ZoneOffset.UTC));
    verify(db,never()).sql(contains("update ouf_udp.lake_object "));
    var retry=new LakeShadowRebuildService.BuildClaim(plan,"new",3,"original",300,phase,2);
    if(mismatch){
      assertThatThrownBy(()->service.build(retry)).hasMessage("UDP_LAKE_SHADOW_VERIFY_FAILED");
      verify(statement).param("code","UDP_LAKE_SHADOW_VERIFY_FAILED");
      verify(statement).param("type","SHADOW_REBUILD_FAILED");
      verify(db,never()).sql(contains("update ouf_udp.lake_object "));
      verify(port,never()).put(any(),any(),any(),any());
      return;
    }
    assertThat(service.build(retry)).isEqualTo(result);
    verify(statement,times(2)).param("subject","operator");
    verify(statement).param("decision","authorized");
    verify(db).sql(contains("update ouf_udp.lake_object "));
    verify(statement).param("type","SHADOW_REBUILD_CUTOVER");
  }

  @Test void anIdlePollStillChecksReportingBeforeLookingForWork(){
    var service=mock(LakeShadowRebuildService.class);
    var worker=new LakeShadowRebuildWorker(service,mock(),"worker",300);
    assertThat(worker.runOnce()).isFalse();
    var order=inOrder(service);
    order.verify(service).reportOverdue();
    order.verify(service).claim("worker",300);
    verify(service,never()).build(any());
  }
}
