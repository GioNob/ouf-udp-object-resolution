package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.ReferenceDoubts.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Real servlet admission, grants, group reconstruction and commit checks. No external IAM or database. */
class ReferenceDecisionTest {
  private static final String CONFIG=ReferenceRules.CONFIG;
  private static final Set<String> SCOPES=Set.of(READ,DECIDE,"urban.object.read","urban.relationship.read");
  private final LocalAuthorization engine=new LocalAuthorization(Clock.systemUTC(),Duration.ofHours(1));
  private final JdbcClient db=mock();
  private final JdbcClient.StatementSpec sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
  private final JdbcClient.ResultQuerySpec rows=mock();
  private final LotServing lots=mock();
  private final LotReferenceFeed feed=mock();
  private final ReferenceApi api=new ReferenceApi(new RuntimeIntakeAuthorization("t1","ingestion"),
      null,lots,null,db,null,feed,null);
  private ObjectNode plan,cmd;
  private LotReferenceReader.Doubt doubt;
  private String source;
  private long version;

  private void policy(String tenant,String assigned,String... rights) throws Exception {
    policyFor(null,tenant,assigned,rights);
  }

  private void policyFor(String restricted,String tenant,String assigned,String... rights) throws Exception {
    var now=Instant.now();
    var caps=new HashSet<>(SCOPES);
    caps.addAll(List.of(CONFIG,"authority.override"));
    var descriptors=caps.stream().map(c->new CapabilityDescriptor(c,"EXECUTE",c,Set.of(PrincipalContext.ActorType.HUMAN))).toList();
    var grants=new ArrayList<Grant>();
    for(String cap:rights){
      boolean limited=restricted==null || restricted.equals(cap);
      String id=limited?assigned:source;
      var attributes=cap.equals(CONFIG)?Map.of("sourceRef",id,"jobRef",plan.at("/binding/practiceRef").asText(),
          "revision","1","sourceMode","CSV","sourceState","APPROVED"):Map.of("sourceRef",id);
      var scope=cap.equals("authority.override")?null:new GrantConstraints("ALLOW",null,"source",id,attributes,null,null,null,null,null);
      grants.add(new Grant(cap,cap,limited?tenant:"t1","person",null,null,now.minusSeconds(5),now.plusSeconds(600),scope));
    }
    TestAuthorization.install(engine,new PolicyBundle("policy",++version,now,descriptors,grants));
  }

  @BeforeEach void page() throws Exception {
    plan=ReferenceIngressTest.translated();
    source=plan.at("/binding/sourceId").asText();
    policy("t1",source,READ,DECIDE);
    var origin=UUID.randomUUID();
    doubt=ReferenceIngressTest.doubt(plan,origin,"\"A\"",List.of(new LotReferences.Obj("b",UUID.randomUUID()),
        new LotReferences.Obj("b",UUID.randomUUID())),0);
    var item=new Group(doubt).item();
    cmd=ReferenceIngressTest.fixture("decision").put("groupId",str(item,"groupId")).put("groupHash",str(item,"groupHash"))
        .put("optionId",item.at("/candidates/0/optionId").asText());
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(rows);
    JdbcClient.MappedQuerySpec<Boolean> lock=mock();
    when(sql.query(Boolean.class)).thenReturn(lock);
    when(lock.single()).thenReturn(true);
    JdbcClient.MappedQuerySpec<OffsetDateTime> expiry=mock();
    when(sql.query(OffsetDateTime.class)).thenReturn(expiry);
    when(expiry.optional()).thenReturn(Optional.of(OffsetDateTime.now().plusMinutes(10)));
    JdbcClient.MappedQuerySpec<String> strings=mock();
    when(sql.query(String.class)).thenReturn(strings);
    var frozen=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    JdbcClient.ResultQuerySpec group=mock();
    when(db.sql(contains("from ouf_udp.reference_group"))).thenReturn(frozen);
    when(frozen.query()).thenReturn(group);
    when(group.listOfRows()).thenReturn(List.of(Map.of("item",item.toString(),"source_id",source)));
    when(strings.list()).thenReturn(List.of(plan.toString()));
    JdbcClient.MappedQuerySpec<UUID> ids=mock();
    when(sql.query(UUID.class)).thenReturn(ids);
    when(ids.list()).thenReturn(List.of(origin));
    when(ids.optional()).thenReturn(Optional.of(UUID.randomUUID()));
    when(sql.update()).thenReturn(1);
    when(lots.linkRows(anyString(),any(),any())).thenReturn(List.of(Map.of("visible_hash","h1","urban_object_id",origin)));
    when(lots.readableAnchor(any(),any())).thenReturn(true);
    when(feed.stable(any(),any())).thenReturn(true);
  }

  @AfterEach void close(){
    if(TransactionSynchronizationManager.isSynchronizationActive())TransactionSynchronizationManager.clearSynchronization();
    SecurityContextHolder.clearContext();
  }

  private ResponseEntity<?> send(String... extra) throws Exception {
    // Each call has its own transaction callbacks, including retries after denial.
    if(TransactionSynchronizationManager.isSynchronizationActive())TransactionSynchronizationManager.clearSynchronization();
    TransactionSynchronizationManager.initSynchronization();
    var scopes=new HashSet<>(SCOPES);
    scopes.addAll(List.of(extra));
    var request=new MockHttpServletRequest("POST",ReferenceApi.DOUBTS+"/decide");
    var principal=new TrustedPrincipal(new PrincipalContext("person","t1",PrincipalContext.ActorType.HUMAN,
        null,"session","issuer","audience",scopes));
    request.setUserPrincipal(principal);
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,engine);
    var jwt=org.springframework.security.oauth2.jwt.Jwt.withTokenValue("fixture")
        .header("alg","RS256").expiresAt(Instant.now().plusSeconds(120)).build();
    SecurityContextHolder.getContext().setAuthentication(new UdpIamSecurityConfiguration.TrustedJwtToken(jwt,principal,List.of()));
    request.setContent(JSON.writeValueAsBytes(cmd));
    try(var readers=mockConstruction(LotReferenceReader.class,(reader,context)->
        when(reader.doubts(any(),isNull())).thenReturn(List.of(doubt)))){
      return api.receive(request);
    }
  }

  private void commit(){
    TransactionSynchronizationManager.getSynchronizations().forEach(check->check.beforeCommit(false));
  }

  @Test void roleAloneDecidesAndRecordsItsActualAuthorization() throws Exception {
    assertEquals(200,send().getStatusCode().value());
    commit();
    verify(sql,times(2)).param("policy","policy:1:"+DECIDE);
    verify(sql).param("cap",DECIDE);
  }

  @Test void readOnlyEvenWithGeneralOverrideCannotDecide() throws Exception {
    policy("t1",source,READ,"authority.override");
    assertEquals(403,send("authority.override").getStatusCode().value());
    verify(sql,never()).update();
  }

  @Test void foreignSourceOrTenantCannotCollectTheGroup() throws Exception {
    policy("t1","other",READ,DECIDE);
    assertEquals(409,send().getStatusCode().value());
    policy("t2",source,READ,DECIDE);
    assertEquals(409,send().getStatusCode().value());
    verify(sql,never()).update();
  }

  @Test void sameReadAccessButDecisionOnlyOnAnotherSourceOrTenant() throws Exception {
    policyFor(DECIDE,"t1","other",READ,DECIDE);
    assertEquals(403,send().getStatusCode().value());
    policyFor(DECIDE,"t2",source,READ,DECIDE);
    assertEquals(403,send().getStatusCode().value());
    verify(sql,never()).update();
  }

  @Test void replayChecksTheOriginalActorBodyAndCurrentGrantsWithoutReapplying() throws Exception {
    var receipt=JSON.createObjectNode().put("decisionRef",UUID.randomUUID().toString()).put("state","DECIDED");
    var row=new HashMap<String,Object>();
    row.put("actor","person");
    row.put("tenant_id","t1");
    row.put("source_id",source);
    row.put("rule_id",str(plan,"id"));
    row.put("body_hash",hash(cmd));
    row.put("receipt",receipt.toString());
    when(rows.listOfRows()).thenReturn(List.of(row));
    assertEquals(receipt,send().getBody());
    commit();
    row.put("actor","other");
    assertEquals(403,send().getStatusCode().value());
    row.put("actor","person");
    policy("t1",source,READ);
    assertEquals(403,send().getStatusCode().value());
    policy("t1",source,DECIDE);
    assertEquals(403,send().getStatusCode().value());
    policy("t1",source,READ,DECIDE);
    cmd.put("reason","CONFIRMED_CONTEXT");
    assertEquals(409,send().getStatusCode().value());
    verify(sql,never()).update();
    verifyNoInteractions(feed);
  }

  @Test void revokedAfterPage() throws Exception {
    policy("t1",source,READ);
    assertEquals(403,send().getStatusCode().value());
    verify(sql,never()).update();
  }

  @Test void revocationBeforeCommitStopsTheDecision() throws Exception {
    assertEquals(200,send().getStatusCode().value());
    policy("t1",source,READ);
    assertThrows(org.springframework.web.server.ResponseStatusException.class,this::commit);
  }

  @Test void lostPolicyWaitsAndSameCommandResumes() throws Exception {
    engine.refreshFailure("TEMPORARY");
    var wait=send();
    assertEquals(503,wait.getStatusCode().value());
    assertEquals("5",wait.getHeaders().getFirst("Retry-After"));
    verify(sql,never()).update();
    policy("t1",source,READ,DECIDE);
    assertEquals(200,send().getStatusCode().value());
    commit();
  }

  @Test void newRevisionOfAnOccurrenceInvalidatesTheFrozenGroup() throws Exception {
    doubt=ReferenceIngressTest.doubt(plan,doubt.proof().origin().id(),"\"A\"",doubt.candidates(),1);
    var response=send();
    assertEquals(409,response.getStatusCode().value());
    assertEquals("REFERENCE_GROUP_CHANGED",((Map<?,?>)response.getBody()).get("code"));
    verify(sql,never()).update();
  }

  @Test void reviewCannotUseAScopeAloneOrAWithdrawalGrantElsewhere() throws Exception {
    cmd.put("choice","REVIEW_RULE").putNull("optionId").put("reason","WRONG_PROFILE");
    assertEquals(403,send().getStatusCode().value());
    assertEquals(403,send(CONFIG).getStatusCode().value());
    policyFor(CONFIG,"t1","other",READ,DECIDE,CONFIG);
    assertEquals(403,send(CONFIG).getStatusCode().value());
    verify(sql,never()).update();
  }

  @Test void reviewReceiptRetainsItsOriginalPracticeAndRevision() throws Exception {
    cmd.put("choice","REVIEW_RULE").putNull("optionId").put("reason","WRONG_PROFILE");
    var binding=plan.withObject("/binding").deepCopy();
    var row=new HashMap<String,Object>();
    row.put("actor","person");
    row.put("tenant_id","t1");
    row.put("source_id",source);
    row.put("rule_id",str(plan,"id"));
    row.put("body_hash",hash(cmd));
    row.put("receipt","{\"state\":\"NEEDS_REVIEW\"}");
    row.put("audit_id",UUID.randomUUID());
    row.put("binding",binding.toString());
    when(rows.listOfRows()).thenReturn(List.of(row));
    assertEquals(403,send(CONFIG).getStatusCode().value());
    policy("t1",source,READ,DECIDE,CONFIG);
    assertEquals(200,send(CONFIG).getStatusCode().value());
    commit();
    row.put("binding",binding.put("revision",2).toString());
    assertEquals(403,send(CONFIG).getStatusCode().value());
    row.remove("binding");
    assertEquals(409,send(CONFIG).getStatusCode().value());
    verify(sql,never()).update();
  }

  @Test void reviewRequiresTheWithdrawalGrantOnTheBinding() throws Exception {
    cmd.put("choice","REVIEW_RULE").putNull("optionId").put("reason","WRONG_PROFILE");
    policy("t1",source,READ,DECIDE,CONFIG);
    assertEquals(200,send(CONFIG).getStatusCode().value());
    verify(sql).param("policy","policy:2:"+DECIDE);
    verify(sql).param("policy","policy:2:"+CONFIG);
    policy("t1",source,READ,DECIDE);
    assertThrows(org.springframework.web.server.ResponseStatusException.class,this::commit);
  }
}
