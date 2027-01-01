package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CodelistExchange.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.*;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.mock.web.MockHttpServletRequest;

@EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
@Transactional
class CodelistExchangePostgresTest extends LotPostgresContext {
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;

  @Test void restartRespectsPressureAndQuarterHourProbe()throws Exception{
    var v=CodelistExchangeTest.vectors().get("MANIFEST_U");
    var q=v.at("/request/body");
    var reply=v.at("/response/body");
    var owner=mock(PublishedRuntimeConfiguration.class);
    when(owner.codelist(MANIFEST_U,q)).thenThrow(PublicationAccessFailure.codelist(429,"9000",java.time.Instant.now()))
        .thenReturn(reply);
    assertThrows(PublicationAccessFailure.class,()->new CodelistFetch(db,tx,owner).get(MANIFEST_U,q,null));
    var restart=new CodelistFetch(db,tx,owner);
    assertThrows(PublicationAccessFailure.class,()->restart.get(MANIFEST_U,q,null));
    verify(owner).codelist(MANIFEST_U,q);
    assertEquals(1,db.sql("""
        update ouf_udp.codelist_fetch set attempts=128,total=128,due=clock_timestamp()-interval '1 second'
        where request=cast(:q as jsonb) and state='READY' and due>clock_timestamp()+interval '2 hours'
        """).param("q",q.toString()).update());
    restart.tick();
    verifyNoMoreInteractions(owner);
    assertEquals(1,db.sql("""
        update ouf_udp.codelist_fetch set due=clock_timestamp()-interval '1 second'
        where request=cast(:q as jsonb) and state='PROBE' and due between clock_timestamp()+interval '14 minutes' and clock_timestamp()+interval '15 minutes'
        """).param("q",q.toString()).update());
    restart.tick();
    verify(owner,times(2)).codelist(MANIFEST_U,q);
    assertEquals(1,db.sql("""
        select count(*) from ouf_udp.codelist_fetch f join ouf_udp.codelist_fetch_history h using(id)
        join ouf_udp.codelist_incident i on i.incident_key=f.id
        where f.state='READY' and f.total=128 and f.session_no=2 and h.attempts=128 and i.status='OPEN'
          and f.request=cast(:q as jsonb)
        """).param("q",q.toString()).query(Integer.class).single());
    new CodelistFetch(db,tx,owner).tick();
    assertEquals(reply,restart.get(MANIFEST_U,q,null));
    verify(owner,times(3)).codelist(MANIFEST_U,q);
    assertEquals("RESOLVED",db.sql("""
        select i.status from ouf_udp.codelist_fetch f join ouf_udp.codelist_incident i on i.incident_key=f.id
        where f.request=cast(:q as jsonb)
        """).param("q",q.toString()).query(String.class).single());
  }

  @Test void checkReplaysOneLiveAttestation(@TempDir Path directory)throws Exception{
    var v=CodelistExchangeTest.vectors();
    var candidate=v.at("/CHECK_U/request/body");
    var b=candidate.get("mapping");
    var source=str(b.get("scope"),"sourceId");
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.require(any(),eq(CHECK_U.scope()),eq(source),isNull())).thenReturn(str(b.get("scope"),"tenant"));
    var contract=new LotContract(new FrozenContractValidator(JSON));
    contract.codes=new CodelistIndexCache(directory.toString(),true);
    contract.pending=new CodelistPendingRepository(db,Base64.getEncoder().encodeToString(new byte[32]));
    var client=mock(PublishedRuntimeConfiguration.class);
    var rules=new ArrayList<UdpPorts.PropertyRule>();
    for(var leaf:b.get("include")){
      String iri=str(leaf.get("target"),"propertyIri");
      rules.add(new UdpPorts.PropertyRule(iri,iri,CanonicalValueType.XSD+(leaf.has("codelist")?"anyURI":"string"),"OPEN",List.of(source)));
    }
    when(client.lotCandidate(b,candidate.get("publication"))).thenReturn(new PublishedRuntimeConfiguration.Profiles(
        LotIntake.map(candidate.get("publication")),null,new UdpPorts.MaterializationProfile(str(b,"authorityPolicyRef"),rules),null));
    var gate=new LotCompatibility(auth,contract,client,db,tx);
    gate.artifacts=(route,q,page)->v.get(route.name()).at("/response/body");
    var request=new MockHttpServletRequest("POST",CHECK_U.path());
    request.setContentType("application/json");
    var bytes=CHECK_U.request(candidate);
    var first=gate.checkMapping(bytes,request);
    assertEquals(200,first.getStatusCode().value());
    assertEquals("no-store",first.getHeaders().getCacheControl());
    var result=decode(JSON.writeValueAsBytes(first.getBody()));
    assertEquals(8,result.size());
    CHECK_U.response(candidate,result);
    assertEquals(first.getBody(),gate.checkMapping(bytes,request).getBody());
    assertEquals(1,db.sql("select count(*) from ouf_udp.lot_attestation where candidate_hash=:h")
        .param("h",hash(candidate)).query(Integer.class).single());
  }
}
