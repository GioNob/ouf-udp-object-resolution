package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.*;
import java.util.*;
import java.time.Instant;
import java.net.http.HttpHeaders;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.*;
import static it.comune.trieste.ouf.udp.CodelistExchange.*;
import org.junit.jupiter.api.Test;

class CodelistExchangeTest {
  static final Path ROOT=Path.of("contracts/ouf.codelist-exchange.v1");
  static JsonNode vectors() throws Exception {return JSON.readTree(Files.readAllBytes(ROOT.resolve("vectors.json")));}
  @Test void nativeRecovery() throws Exception {
    var v=vectors().get("RECHECK");
    CodelistRecoveryApi.reconcile(v.at("/request/body"),v.at("/response/body"));
    var q=v.at("/request/body");
    var row=new HashMap<String,Object>();
    for(String key:List.of("tenant_id","source_id","occurrence_id","pending_id","source_revision","original_ref"))
      row.put(key,str(q,switch(key){
        case "tenant_id" -> "tenant";
        case "source_id" -> "sourceId";
        case "occurrence_id" -> "occurrenceId";
        case "pending_id" -> "pendingId";
        case "source_revision" -> "expectedSourceRevision";
        default -> "originalRef";
      }));
    row.put("version",1L);
    row.put("bundle_ref",q.at("/origin/bundleRef").asText());
    row.put("target_ref",q.at("/target/bundleRef").asText());
    row.put("generation",q.at("/target/generation").asText());
    row.put("leaf_json",vectors().at("/CHECK_U/request/body/mapping/include/1").toString());
    ObjectNode proof=q.get("origin").deepCopy();
    proof.set("referenceDate",q.get("referenceDate"));
    row.put("proof_json",proof.toString());
    var generated=CodelistRecoveryApi.request(row,Instant.parse(str(q,"createdAt")));
    for(String k:List.of("operationId","eventId"))generated.set(k,q.get(k));
    assertEquals(q,decode(RECHECK.request(generated)));
  }

  @Test void credentialsAreBoundToRoute(@TempDir Path directory)throws Exception{
    var owner=new PublishedRuntimeConfiguration(JSON,"https://gateway.invalid",directory.resolve("general").toString(),
        "tenant",new ReferenceBatchSettings(262144,100,100,2097152,1,1,1));
    owner.csvTokens=directory.toString();
    Files.writeString(directory.resolve("general"),"general");
    Files.writeString(directory.resolve(RECHECK.scope()),"command");
    assertEquals("command",owner.codelistCredential(RECHECK));
    assertTrue(assertThrows(PublicationAccessFailure.class,()->owner.codelistCredential(PROBE_RECHECK)).retryable());
    Files.writeString(directory.resolve(PROBE_RECHECK.scope()),"probe");
    assertEquals("probe",owner.codelistCredential(PROBE_RECHECK));
  }

  @Test void transportUncertaintyAndBrokenQuotaDoNotCloseRecheck(@TempDir Path directory)throws Exception{
    var owner=new PublishedRuntimeConfiguration(JSON,"https://gateway.invalid","unused",
        "tenant",new ReferenceBatchSettings(262144,100,100,2097152,1,1,1));
    owner.csvTokens=directory.toString();
    Files.writeString(directory.resolve(RECHECK.scope()),"command");
    owner.configureCodelistGateway(true,"https://codes.invalid");
    assertEquals(hash(List.of("https://codes.invalid",RECHECK.path())),owner.codelistRouteId(RECHECK.path()));
    assertEquals(hash(List.of("https://gateway.invalid","/ordinary")),owner.routeId("/ordinary"));
    var client=mock(java.net.http.HttpClient.class);
    org.springframework.test.util.ReflectionTestUtils.setField(owner,"http",client);
    java.net.http.HttpResponse<byte[]> response=mock(java.net.http.HttpResponse.class);
    var session=mock(javax.net.ssl.SSLSession.class);
    when(session.getLocalCertificates()).thenReturn(new java.security.cert.Certificate[]{
        mock(java.security.cert.X509Certificate.class)});
    when(response.sslSession()).thenReturn(Optional.of(session));
    when(response.statusCode()).thenReturn(202);
    when(response.body()).thenReturn(new byte[0]);
    when(response.headers()).thenReturn(HttpHeaders.of(Map.of("Cache-Control",List.of("no-store"),
        "Retry-After",List.of("15"),"X-RateLimit-Reset",List.of("bad")),(k,v)->true));
    doReturn(java.util.concurrent.CompletableFuture.completedFuture(response),
        java.util.concurrent.CompletableFuture.failedFuture(new IllegalStateException()))
        .when(client).sendAsync(any(),any());
    var q=vectors().at("/RECHECK/request/body");
    var clock=new java.util.concurrent.atomic.AtomicReference<>(Instant.EPOCH);
    try(var window=GatewayReadPacing.recovery(clock::get,()->{})){
      var wait=assertThrows(PublicationAccessFailure.class,()->owner.codelist(RECHECK,q));
      verify(client).sendAsync(argThat(req->req.uri().toString().equals("https://codes.invalid"+RECHECK.path())),any());
      clock.set(Instant.ofEpochSecond(30));
      var unknown=assertThrows(PublicationAccessFailure.class,()->owner.codelist(RECHECK,q));
      assertAll(()->assertEquals(Instant.ofEpochSecond(15),wait.retryNotBefore()),
          ()->assertTrue(CodelistRetry.temporary(wait)),()->assertTrue(CodelistRetry.temporary(unknown)));
    }
  }

  @Test void waitAndPressureSurviveProbeAndRestart()throws Exception{
    var vectors=vectors();
    var q=vectors.at("/RECHECK/request/body");
    var wait=vectors.at("/RECHECK/waiting");
    var pending=assertThrows(PublicationAccessFailure.class,()->receive(RECHECK,q,wait));
    assertEquals(Instant.ofEpochSecond(15),pending.retryNotBefore());
    ObjectNode malformed=wait.deepCopy();
    ((ObjectNode)malformed.get("headers")).remove("Retry-After");
    assertNull(assertThrows(PublicationAccessFailure.class,()->receive(RECHECK,q,malformed)).retryNotBefore());
    var cause=new CodelistRetry.Cause(hash(q),"RECHECK");
    var now=Instant.EPOCH;
    var last=new CodelistRetry(CodelistRetry.State.RUNNING,1,now,128,128,0,now.plusSeconds(120),cause);
    var delays=HttpHeaders.of(Map.of("Retry-After",List.of("7500")),(k,v)->true);
    for(int status:List.of(429,500,502,503,504,599)){
      var failure=assertThrows(PublicationAccessFailure.class,()->RECHECK.receive(q,status,delays,new byte[0],now));
      var paused=last.failed(now,cause,failure);
      assertSame(paused,paused.reserve(now.plusSeconds(7499)));
      var ticket=paused.reserve(now.plusSeconds(7500));
      assertEquals(CodelistRetry.State.PROBING,ticket.state());
      var pressure=assertThrows(PublicationAccessFailure.class,()->PROBE_RECHECK.receive(probe(q,2),429,delays,new byte[0],paused.due()));
      var delayed=ticket.failed(paused.due(),cause,pressure);
      assertEquals(now.plusSeconds(15000),delayed.due());
      var restarted=delayed.reserve(delayed.due());
      var answer=vectors.at("/PROBE_RECHECK/response");
      assertThrows(IllegalArgumentException.class,()->receive(PROBE_RECHECK,probe(q,2),answer));
      receive(PROBE_RECHECK,probe(q,1),answer);
      var resumed=restarted.positive(delayed.due(),cause);
      assertEquals(2,resumed.number());
      assertEquals(128,resumed.total());
      assertEquals(CodelistRetry.State.RUNNING,resumed.reserve(delayed.due()).state());
    }
    assertEquals(CodelistRetry.State.PROBE,last.reserve(last.due()).state());
  }

  @Test void readersAreBoundAsOneGroupOutsideUdp()throws Exception{
    var v=vectors();
    var args=v.at("/PROPOSE_MIXED/request/body/Arguments");
    var keys=List.of("practiceRef","batchId","analysisId","expectedRevision");
    var routes=decode(Files.readAllBytes(ROOT.resolve("routes.json"))).get("routes");
    for(String name:List.of("VERIFY","VERIFY_PAGE","VERIFY_FINAL","PIN_CSV")){
      String path=name.equals("PIN_CSV")?"/request/query":"/request/body";
      var mixed=v.get(name+"_MIXED").at(path);
      String schema=str(routes.get(name+"_MIXED"),"request");
      CodelistExchange.validate(schema,mixed);
      for(String k:keys){
        assertEquals(args.required(k),mixed.required(k));
        assertFalse(v.get(name).at(path).has(k));
      }
      for(int mask=1;mask<15;mask++){
        ObjectNode partial=mixed.deepCopy();
        for(int i=0;i<4;i++)if((mask&(1<<i))!=0)partial.remove(keys.get(i));
        assertThrows(FrozenContractValidator.ContractViolation.class,()->CodelistExchange.validate(schema,partial));
      }
    }
    for(var route:values()){
      ObjectNode bad=v.get(route.name()).at("/request/body").deepCopy();
      for(String k:keys)bad.set(k,args.get(k));
      assertThrows(FrozenContractValidator.ContractViolation.class,()->route.request(bad));
    }
  }

  static String sha(Path path)throws Exception{
    return HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
  }

  @Test void pinned()throws Exception{
    assertEquals("1f8b1d0ca0c9384190e4e715f1d2481539ac3b1e533a80b1351d2665722cd5db",sha(ROOT.resolve("manifest.json")));
    var files=decode(Files.readAllBytes(ROOT.resolve("manifest.json"))).get("files");
    try(var entries=Files.list(ROOT)){assertEquals(files.size()+1,entries.count());}
    for(var file:files.properties())assertEquals(file.getValue().asText(),"sha256:"+sha(ROOT.resolve(file.getKey())));
    assertEquals(decode(Files.readAllBytes(ROOT.resolve("routes.json"))).get("profileManifest").asText(),
        "sha256:"+sha(CodelistValueVerifierTest.ROOT.resolve("manifest.json")));
  }

  static JsonNode receive(CodelistExchange route,JsonNode q,JsonNode reply){
    var headers=new TreeMap<String,List<String>>();
    for(var e:reply.get("headers").properties())headers.put(e.getKey(),List.of(e.getValue().asText()));
    return route.receive(q,reply.get("status").intValue(),HttpHeaders.of(headers,(k,v)->true),
        reply.get("body").isNull()?new byte[0]:reply.get("body").toString().getBytes(java.nio.charset.StandardCharsets.UTF_8),Instant.EPOCH);
  }

  void exercise(JsonNode vectors,String name,JsonNode v){
    var route=name.equals("READ_CLOSED")?READ:valueOf(name);
    var request=v.get("request");
    var q=request.get("body");
    check(str(request,"method").equals("POST") && str(request,"path").equals(route.path())
        && str(request,"scope").equals(route.scope()) && request.get("headers").equals(JSON.valueToTree(Map.of("Content-Type","application/json"))));
    var sent=decode(route.request(q));
    var reply=receive(route,sent,v.get("response"));
    var bundle=vectors.at("/CHECK_U/request/body/mapping");
    var leaf=bundle.at("/include/1");
    switch(route){
      case READ,PROBE_READ -> {
        var cell=vectors.at("/READ/response/body");
        var input=JSON.createObjectNode();
        input.set("original",cell.get("original"));
        input.set("observedAt",cell.get("observedAt"));
        check(CodelistReadApi.answer(route,sent,name.equals("READ_CLOSED")?"SUPERSEDED":"CURRENT",bundle,leaf,input).equals(reply));
      }
      case RECHECK -> CodelistRecoveryApi.bind(sent,bundle,leaf);
      case PROBE_RECHECK -> check(decode(PROBE_RECHECK.request(probe(vectors.at("/RECHECK/request/body"),1))).equals(sent));
      case PAGE_U -> CodelistArtifacts.page(sent,vectors.at("/MANIFEST_U/response/body/pages/0"),reply);
      default -> {}
    }
  }

  @Test void everyUdpExchangeAndEachMutation()throws Exception{
    var vectors=vectors();
    var routes=decode(Files.readAllBytes(ROOT.resolve("routes.json"))).get("routes");
    int total=0;
    for(var e:routes.properties()){
      if(!"U".equals(str(e.getValue(),"from")) && !"U".equals(str(e.getValue(),"to")))continue;
      String name=e.getKey();
      var v=vectors.get(name);
      assertDoesNotThrow(()->exercise(vectors,name,v),name);
      for(var change:v.get("reject")){
        JsonNode bad=v.deepCopy();
        String path=str(change,"path");
        int split=path.lastIndexOf('/');
        ((ObjectNode)bad.at(path.substring(0,split))).set(path.substring(split+1),change.get("set"));
        assertThrows(RuntimeException.class,()->exercise(vectors,name,bad),name+path);
      }
      total++;
    }
    assertEquals(11,total);
  }

  @Test void authenticatedCallbacksAreReadOnly()throws Exception{
    var vectors=vectors();
    for(String name:List.of("READ","PROBE_READ","READ_CLOSED")){
      var route=name.equals("PROBE_READ")?PROBE_READ:READ;
      var v=vectors.get(name);
      var q=v.at("/request/body");
      var auth=mock(RuntimeIntakeAuthorization.class);
      var db=mock(JdbcClient.class);
      var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
      var query=mock(JdbcClient.ResultQuerySpec.class);
      when(db.sql(anyString())).thenReturn(sql);
      when(sql.query()).thenReturn(query);
      var tx=transaction();
      var controller=new CodelistReadApi(auth,db,tx);
      var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(controller).build();
      var bad=q.deepCopy();
      ((ObjectNode)bad).put("action","APPLY");
      var http=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(route.path()).contentType("application/json");
      assertEquals(422,mvc.perform(http.content(bad.toString())).andReturn().getResponse().getStatus());
      verifyNoInteractions(db);
      when(auth.require(any(),eq(route.scope()),eq(q.at("/request/sourceId").asText()),isNull()))
          .thenReturn(q.at("/request/tenant").asText());
      var live=vectors.at("/READ/response/body");
      var lookup=Map.<String,Object>of("id",UUID.randomUUID(),"fence",9L,"status",v.at("/response/body/status").asText());
      var data=Map.<String,Object>of("bundle",vectors.at("/CHECK_U/request/body/mapping").toString(),
          "leaf",vectors.at("/CHECK_U/request/body/mapping/include/1").toString(),"input",live.toString());
      when(query.listOfRows()).thenReturn(List.of(lookup),List.of(data));
      var result=mvc.perform(http.content(q.toString())).andReturn().getResponse();
      assertEquals(200,result.getStatus());
      assertEquals("no-store",result.getHeader("Cache-Control"));
      assertEquals(v.at("/response/body"),decode(result.getContentAsByteArray()));
      verify(auth,times(3)).require(any(),eq(route.scope()),anyString(),isNull());
      verify(query,times(name.equals("READ")?2:1)).listOfRows();
      verify(sql,never()).update();
      // The policy can become unreadable also after the answer was read, before the commit.
      when(query.listOfRows()).thenReturn(List.of(lookup),List.of(data));
      doNothing().doNothing().doThrow(PublicationAccessFailure.network()).when(auth).admitCodelist(any(),eq(route));
      result=mvc.perform(http.content(q.toString())).andReturn().getResponse();
      assertEquals(503,result.getStatus());
      assertEquals("5",result.getHeader("Retry-After"));
      assertEquals(0,result.getContentAsByteArray().length);
    }
  }

  @Test void onlyAnAuthoritativeClosedReadEndsTheProbe()throws Exception{
    var vector=vectors().get("PROBE_READ");
    ObjectNode body=vector.at("/request/body").deepCopy();
    body.put("fence",4294967297L);
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.require(any(),eq(PROBE_READ.scope()),eq(body.at("/request/sourceId").asText()),isNull()))
        .thenReturn(body.at("/request/tenant").asText());
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    var query=mock(JdbcClient.ResultQuerySpec.class);
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(query);
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(new CodelistReadApi(auth,db,transaction())).build();
    var post=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(PROBE_READ.path())
        .contentType("application/json").content(body.toString());
    var row=new HashMap<String,Object>();
    row.put("fence",9L);
    when(query.listOfRows()).thenReturn(List.of(row));
    var unavailable=mvc.perform(post).andReturn().getResponse();
    assertEquals(503,unavailable.getStatus());
    assertEquals(0,unavailable.getContentAsByteArray().length);
    for(String state:List.of("REVOKED","DELETED","SUPERSEDED","STALE_TARGET")){
      row.put("status",state);
      var response=mvc.perform(post).andReturn().getResponse();
      assertEquals(200,response.getStatus());
      assertEquals("no-store",response.getHeader("Cache-Control"));
      ObjectNode expected=vector.at("/response/body").deepCopy();
      expected.put("contract","ouf.codelist.probe-read-terminal.v1").put("healthy",false).put("status",state)
          .put("fence",4294967297L);
      assertEquals(expected,decode(response.getContentAsByteArray()));
    }
    verify(query,times(5)).listOfRows();
    verify(sql,never()).update();
    when(query.listOfRows()).thenReturn(List.of());
    assertEquals(409,mvc.perform(post).andReturn().getResponse().getStatus());
  }

  @Test void terminalProbeIsClosedAndBoundToTheCall()throws Exception{
    var body=vectors().at("/PROBE_READ/request/body");
    var reply=(ObjectNode)CodelistReadApi.answer(PROBE_READ,body,"REVOKED",null,null,null);
    PROBE_READ.response(body,reply);
    for(var key:reply.properties()){
      var missing=reply.deepCopy();
      missing.remove(key.getKey());
      assertThrows(FrozenContractValidator.ContractViolation.class,()->PROBE_READ.response(body,missing));
    }
    var wrongPin=reply.deepCopy();
    wrongPin.putObject("pin").put("cursor","other");
    for(var bad:List.of(wrongPin,reply.deepCopy().put("healthy",true),reply.deepCopy().put("authorized",false),
        reply.deepCopy().put("status","CURRENT"),reply.deepCopy().put("status","UNKNOWN"),
        reply.deepCopy().put("contract","other"),reply.deepCopy().put("operation","RECHECK"),
        reply.deepCopy().put("dependency","INGESTION"),reply.deepCopy().put("original","synthetic"))){
      assertThrows(FrozenContractValidator.ContractViolation.class,()->PROBE_READ.response(body,bad));
    }
    for(var bad:List.of(reply.deepCopy().put("requestHash",hash("other")),reply.deepCopy().put("generation",hash("other")),
        reply.deepCopy().put("fence",body.get("fence").asLong()+1)))
      assertThrows(IllegalArgumentException.class,()->PROBE_READ.response(body,bad));
    assertThrows(FrozenContractValidator.ContractViolation.class,()->PROBE_RECHECK.response(body,reply));
    assertThrows(FrozenContractValidator.ContractViolation.class,()->READ.response(body,reply));
  }

  private static TransactionTemplate transaction(){
    var tx=mock(TransactionTemplate.class);
    when(tx.execute(any())).thenAnswer(call->{
      TransactionSynchronizationManager.initSynchronization();
      try{
        var result=call.<TransactionCallback<Object>>getArgument(0).doInTransaction(null);
        TransactionSynchronizationManager.getSynchronizations().forEach(sync->sync.beforeCommit(false));
        return result;
      }finally{TransactionSynchronizationManager.clearSynchronization();}
    });
    return tx;
  }

  @Test void disabledProfileHasNoNewEndpointsOrArtifacts(@TempDir Path directory)throws Exception{
    for(var type:List.of(CodelistReadApi.class,CodelistRecoveryOutbox.class,CodelistFetch.class)){
      var condition=type.getAnnotation(org.springframework.boot.autoconfigure.condition.ConditionalOnProperty.class);
      if(type==CodelistRecoveryOutbox.class){
        assertTrue(List.of(condition.name()).contains("ouf.udp.codelist-recovery-enabled"));
        assertEquals("${ouf.udp.codelist-v1-enabled:false} or ${ouf.udp.codelist-v2-enabled:false} or ${ouf.udp.codelist-v3-enabled:false}",
            type.getAnnotation(org.springframework.boot.autoconfigure.condition.ConditionalOnExpression.class).value());
      }else assertTrue(List.of(condition.name()).contains("ouf.udp.codelist-v1-enabled"));
      assertFalse(condition.matchIfMissing());
    }
    var contract=new LotContract(new FrozenContractValidator(JSON));
    contract.codes=new CodelistIndexCache(directory.toString(),false);
    var candidate=vectors().at("/CHECK_U/request/body");
    var fetch=mock(CodelistArtifacts.Fetch.class);
    assertThrows(IllegalArgumentException.class,()->LotCompatibility.verifyCandidate(candidate,contract,fetch));
    verifyNoInteractions(fetch);
    try(var files=Files.list(directory)){assertEquals(0,files.count());}
  }

  @Test void coverageMustAgreeWithFrozenCsv(@TempDir Path directory)throws Exception{
    var v=vectors();
    var candidate=v.at("/CHECK_U/request/body").deepCopy();
    var cache=new CodelistIndexCache(directory.toString(),true);
    CodelistArtifacts.Fetch fetch=(route,q,page)->v.get(route.name()).at("/response/body");
    CodelistArtifacts.prepare(cache,candidate,fetch);
    cache.verifyCachedCsv(candidate.get("mapping"),candidate.at("/evidence/model/source/observed"));
    ((ObjectNode)candidate.at("/evidence/model/source/observed")).put("rowCount",1);
    assertThrows(IllegalArgumentException.class,()->CodelistArtifacts.prepare(cache,candidate,fetch));
    assertThrows(IllegalArgumentException.class,()->cache.verifyCachedCsv(candidate.get("mapping"),
        candidate.at("/evidence/model/source/observed")));
  }

  @Test void frozenColumnCountsOriginalsBeforeNormalization(@TempDir Path directory)throws Exception{
    var v=vectors();
    var candidate=v.at("/CHECK_U/request/body");
    var cache=new CodelistIndexCache(directory.toString(),true);
    CodelistArtifacts.Fetch fetch=(route,q,page)->v.get(route.name()).at("/response/body");
    var receipt=(ObjectNode)v.at("/ARTIFACT_U_receipt/response/body");
    var evidence=(ObjectNode)v.at("/ARTIFACT_U_evidence/response/body");
    var observations=(com.fasterxml.jackson.databind.node.ArrayNode)evidence.at("/content/observations");
    var stats=(ObjectNode)candidate.at("/evidence/model/source/observed/columns/titolo");
    Runnable prepare=()->{
      evidence.put("digest",hash(evidence.get("content")));
      ((ObjectNode)receipt.get("content")).put("evidenceHash",str(evidence,"digest"));
      receipt.put("digest",hash(receipt.get("content")));
      ((ObjectNode)candidate.at("/mapping/include/1/codelist/verification")).put("receiptHash",str(receipt,"digest"));
      CodelistArtifacts.prepare(cache,candidate,fetch);
    };
    ((ObjectNode)observations.get(1)).put("original"," x-a ");
    prepare.run(); // Two originals, one normalized notation.
    observations.remove(1);
    ((ObjectNode)observations.get(0)).put("frequency",2);
    ((ObjectNode)receipt.at("/content/distinct")).put("matched",1).put("total",1);
    assertAll(
        ()->assertFalse(CodelistRetry.temporary(assertThrows(IllegalArgumentException.class,prepare::run))),
        ()->{
          stats.put("distinctCount",1).put("nullCount",1);
          assertThrows(IllegalArgumentException.class,prepare::run);
        },
        ()->{
          stats.put("distinctCount",1).put("nullCount",0);
          prepare.run(); // sigla still has two distinct values.
        });
  }

  @Test void checkFetchesAndIndependentlyResolves(@TempDir Path directory)throws Exception{
    var v=vectors();
    var candidate=v.at("/CHECK_U/request/body");
    var contract=new LotContract(new FrozenContractValidator(JSON));
    contract.codes=new CodelistIndexCache(directory.toString(),true);
    contract.pending=new CodelistPendingRepository(null,Base64.getEncoder().encodeToString(new byte[32]));
    var calls=new ArrayList<CodelistExchange>();
    CodelistArtifacts.Fetch fetch=(route,q,page)->{
      calls.add(route);
      var fixture=v.get(route.name());
      assertEquals(fixture.at("/request/body"),decode(route.request(q)));
      return receive(route,q,fixture.get("response"));
    };
    var owner=new PublishedRuntimeConfiguration(JSON,"https://gateway.invalid","unused",candidate.at("/mapping/scope/tenant").asText(),
        new ReferenceBatchSettings(262144,100,100,2097152,1,1,1)){
      @Override java.net.http.HttpResponse<byte[]> exchange(String path,byte[] body){
        assertEquals(SemanticReferenceBatch.PATH+"-batch",path);
        var page=JSON.createObjectNode().put("contract","ouf.semantic.reference-batch.v1").put("registryVersion","v1");
        var results=page.putArray("results");
        for(var pin:decode(body).get("references")){
          var row=results.addObject();row.setAll((ObjectNode)pin);row.put("index",results.size()-1).put("outcome","RESOLVED");
          row.putObject("resolved").put("semantic_id",str(pin,"semanticId")).put("revision_id",str(pin,"revisionId"))
              .put("publication_set_id",str(pin,"publicationSetId")).put("semantic_version","1.0.0")
              .put("artifact_type","PROPERTY").put("status","ACTIVE").put("content_hash","fixture").put("publication_checksum","fixture");
        }
        java.net.http.HttpResponse<byte[]> response=mock(java.net.http.HttpResponse.class);
        when(response.statusCode()).thenReturn(200);
        when(response.headers()).thenReturn(HttpHeaders.of(Map.of("Content-Type",List.of("application/json")),(k,vv)->true));
        when(response.body()).thenReturn(page.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return response;
      }
    };
    owner.lotContract=contract;
    var db=mock(JdbcClient.class);
    var sql=mock(JdbcClient.StatementSpec.class,RETURNS_SELF);
    var query=mock(JdbcClient.ResultQuerySpec.class);
    when(db.sql(anyString())).thenReturn(sql);
    when(sql.query()).thenReturn(query);
    var attestation=v.at("/CHECK_U/response/body");
    var persisted=LotIntake.map(attestation);
    persisted.remove("extensions");
    when(query.listOfRows()).thenReturn(List.of(persisted));
    var auth=mock(RuntimeIntakeAuthorization.class);
    when(auth.require(any(),eq(CHECK_U.scope()),eq("prisma-csv"),isNull())).thenReturn(candidate.at("/mapping/scope/tenant").asText());
    var gate=new LotCompatibility(auth,contract,owner,db,transaction());
    gate.artifacts=fetch;
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(gate).build();
    var http=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(CHECK_U.path()).contentType("application/json");
    var rejected=candidate.deepCopy();
    ((ObjectNode)rejected.get("publication")).putArray("extensions");
    assertEquals(422,mvc.perform(http.content(rejected.toString())).andReturn().getResponse().getStatus());
    verifyNoInteractions(db);
    verify(auth).admitCodelist(any(),eq(CHECK_U));
    clearInvocations(auth);
    assertTrue(calls.isEmpty());
    var reply=mvc.perform(http.content(CHECK_U.request(candidate))).andReturn().getResponse();
    assertEquals(200,reply.getStatus());
    assertEquals("no-store",reply.getHeader("Cache-Control"));
    assertEquals(attestation,decode(reply.getContentAsByteArray()));
    verify(auth,times(3)).admitCodelist(any(),eq(CHECK_U));
    assertEquals(List.of(ARTIFACT_U_receipt,ARTIFACT_U_evidence,MANIFEST_U,PAGE_U),calls);
    var reader=new CodelistIndexCache(directory.toString(),true).readers(candidate.get("mapping")).get("titolo");
    var proof=v.at("/RECHECK/response/body/value");
    reader.verify(v.at("/READ/response/body"),proof,proof.get("iri"));
    var receipt=v.at("/ARTIFACT_U_receipt/response/body/content");
    var evidence=v.at("/ARTIFACT_U_evidence/response/body/content").deepCopy();
    ((ObjectNode)evidence.at("/observations/0")).put("original","Z");
    assertThrows(IllegalArgumentException.class,()->reader.coverage(receipt,evidence));
    var wrong=candidate.get("mapping").deepCopy();
    ((ObjectNode)wrong).put("generation",hash("different"));
    assertThrows(IllegalArgumentException.class,()->contract.codes.readers(wrong));
    var unresolved=proof.deepCopy();
    ((ObjectNode)unresolved).remove("iri");
    ((ObjectNode)unresolved).put("status","unresolved").put("reason","CODE_NOT_FOUND");
    assertThrows(IllegalArgumentException.class,()->reader.verify(v.at("/READ/response/body"),unresolved,null));
    var forged=proof.deepCopy();
    ((ObjectNode)forged).put("iri","urn:ouf:test:k1");
    assertThrows(IllegalArgumentException.class,()->reader.verify(v.at("/READ/response/body"),forged,forged.get("iri")));
    var local=v.at("/ARTIFACT_U_localMap/request/body");
    var b=JSON.createObjectNode().put("generation",str(local,"generation"));
    b.set("scope",local);
    CodelistArtifacts.data(fetch,b,"localMap",str(local,"digest"));
  }
}
