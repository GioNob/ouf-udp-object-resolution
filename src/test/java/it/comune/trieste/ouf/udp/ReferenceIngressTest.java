package it.comune.trieste.ouf.udp;

import static org.junit.jupiter.api.Assertions.*;
import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import java.time.*;
import com.fasterxml.jackson.databind.JsonNode;
import it.comune.trieste.ouf.authorization.*;
import org.junit.jupiter.api.Test;

class ReferenceIngressTest {
  static ObjectNode fixture(String name) throws Exception {
    return (ObjectNode)JSON.readTree(Files.readAllBytes(Path.of("src/test/resources/e-"+name+".json")));
  }


  @Test void frozenDocumentsAndOriginalEvidence() throws Exception {
    var event=fixture("install");
    var d=fixture("definition");
    var preview=fixture("preview");
    ReferenceWire.event(event);
    assertEquals(fixture("binding"),event.get("binding"));
    var page=fixture("doubt-page");
    assertEquals(fixture("decision").get("groupId"),page.at("/items/0/groupId"));
    assertEquals(fixture("decision").get("optionId"),page.at("/items/0/candidates/0/optionId"));
    ReferenceWire.lookup(fixture("lookup"));
    ReferenceWire.command(fixture("decision"));
    assertThrows(ReferenceWire.Error.class,()->ReferencePreview.validate(preview));
    var spec=event.at("/binding/spec");
    assertEquals("sha256:dba00e16362ea4125dbf66fd1f518ac1783fa83ae72c0d6abe337db4ec933443",hash(d));
    var p=ReferenceWire.profile(spec,d);
    var snapshot=hash(Map.of());
    var result=ReferencePreview.effects(preview,ReferencePreview.comparison(p),Map.of(List.of("A"),1),1,snapshot);
    assertEquals(read("[\"MATCH\",\"OPEN\",\"IGNORED\"]"),result.at("/effects/0/effects"));
    var examples=preview.get("samples").deepCopy();
    ((ObjectNode)examples.get(0)).set("effects",result.at("/effects/0/effects"));
    assertEquals(str(event,"previewHash"),hash(Map.of("binding",preview.get("binding"),"examples",examples,"snapshotHash",snapshot)));
    var audit=read(Files.readString(Path.of("src/test/resources/e-audit-input.json")));
    var origin=new LotReferenceFeed.End(audit.get(2).asText(),UUID.fromString(audit.get(3).asText()));
    var target=new LotReferenceFeed.End(audit.get(6).asText(),UUID.fromString(audit.get(7).asText()));
    assertEquals("sha256:31a1b68dc260c9e4b1755ed853800d64e1bab970bb49113b5112f0ee54d5a1d4",
        LotReferenceFeed.evidence("t1",audit.get(1).asText(),origin,audit.get(4),1,target));
    assertNotEquals(hash(audit),LotReferenceFeed.evidence("t1",audit.get(1).asText(),origin,read("[\"A\"]"),1,target));
  }

  static void closed(ObjectNode doc,java.util.function.Consumer<JsonNode> validate){
    validate.accept(doc);
    assertThrows(RuntimeException.class,()->validate.accept(doc.deepCopy().put("actor","HUMAN")));
    for(var key:doc.properties()){
      if(key.getValue().isNull())continue;
      var missing=doc.deepCopy();
      missing.remove(key.getKey());
      assertThrows(RuntimeException.class,()->validate.accept(missing),key.getKey());
      assertThrows(RuntimeException.class,()->validate.accept(doc.deepCopy().putNull(key.getKey())),key.getKey());
    }
    assertThrows(IllegalArgumentException.class,()->read(doc+"{}"));
    assertThrows(IllegalArgumentException.class,()->read("{\"contract\":1,\"contract\":2,"+doc.toString().substring(1)));
  }

  @Test void closedGrammarAndBounds() throws Exception {
    var event=fixture("install");
    var b=event.withObject("/binding");
    var d=fixture("definition");
    var cmd=fixture("decision");
    closed(event,ReferenceWire::event);
    closed(b,ReferenceWire::binding);
    closed(fixture("lookup"),ReferenceWire::lookup);
    var empty=fixture("preview");
    empty.putArray("samples");
    closed(empty,ReferencePreview::validate);
    closed(cmd,ReferenceWire::command);
    closed(d,x->ReferenceWire.profile(b.get("spec"),x));
    closed((ObjectNode)read("{\"contract\":\"ReferenceDoubtsV1\"}"),ReferenceWire::page);
    for(var n:List.of(read("-1"),read("512"),JSON.valueToTree("1"),JSON.valueToTree(1.0))){
      var wrong=b.deepCopy();
      ((ObjectNode)wrong.at("/spec/components/0")).set("ordinal",n);
      assertThrows(RuntimeException.class,()->ReferenceWire.binding(wrong));
    }
    for(var x:List.of(b.deepCopy().put("revision",0),b.deepCopy().put("revision",2147483648L),
        b.deepCopy().put("expectedVersion",-1),b.deepCopy().put("ruleId","x"),b.deepCopy().put("configurationHash","x")))
      assertThrows(RuntimeException.class,()->ReferenceWire.binding(x));
    var bad=b.deepCopy();
    bad.withObject("/spec").putArray("placeholders").add("a\u0301");
    assertThrows(RuntimeException.class,()->ReferenceWire.binding(bad));
    bad.withObject("/spec").putArray("placeholders");
    bad.withObject("/spec").put("separator","123456789");
    assertThrows(RuntimeException.class,()->ReferenceWire.binding(bad));
    var page=JSON.createObjectNode().put("contract","ReferenceDoubtsV1").put("listId",str(cmd,"listId"));
    for(int n:List.of(0,1000001)){
      assertThrows(RuntimeException.class,()->ReferenceWire.page(page.put("page",n)));
      assertThrows(RuntimeException.class,()->ReferenceWire.command(cmd.deepCopy().put("page",n)));
    }
    for(var wrong:List.of(cmd.deepCopy().put("groupHash","x"),cmd.deepCopy().put("page","1"),
        cmd.deepCopy().put("decisionRef",str(event,"decisionRef")),cmd.deepCopy().put("choice","REJECT"),
        cmd.deepCopy().put("reason","NO_VALID_TARGET"),cmd.deepCopy().put("expectedVersion",0)))
      assertThrows(RuntimeException.class,()->ReferenceWire.command(wrong));
    ReferenceWire.command(cmd.deepCopy().put("choice","REJECT").putNull("optionId").put("reason","NO_VALID_TARGET"));
    ReferenceWire.command(cmd.deepCopy().put("choice","REVIEW_RULE").putNull("optionId").put("reason","WRONG_PROFILE"));
  }

  static ObjectNode translated() throws Exception {
    return translated(false);
  }

  @Test void aColumnOfAnotherClassIsRefusedInsteadOfNeverLinking() {
    assertEquals("REFERENCE_COMPONENT_INVALID",assertThrows(ReferenceWire.Error.class,()->translated(true)).getMessage());
  }

  private static ObjectNode translated(boolean foreign) throws Exception {
    var event=fixture("install");
    var d=fixture("definition");
    var model=new ReferenceKeysTest();
    var bundle=model.bundle;
    String type=str(d,"range");
    bundle.withObject("/projections/0").put("classIri",type);
    model.mapping.put("classIri",type);
    bundle.withObject("/include/0/target").put("propertyIri","https://v.invalid/k");
    bundle.withObject("/include/1/target").put("propertyIri","https://v.invalid/f");
    var from=bundle.deepCopy();
    from.withObject("/projections/0").put("classIri",foreign?"urn:other":str(d,"domain"));
    return ReferenceRules.translate(event,d,new ReferenceRules.Partition("a","h1",from,model.plan,null,null),
        new ReferenceRules.Partition("b","h2",bundle,model.plan,null,null),model.keys().getFirst().id());
  }

  @Test void translationUsesPinnedDefinitionAndDoesNotSplitOversize() throws Exception {
    var spec=translated();
    var plan=LotReferenceIndex.parse(spec).plan();
    assertEquals(1,plan.rule().maxIn());
    assertNull(plan.rule().maxOut());
    var field=plan.rule().columns().getFirst();
    var values=JSON.createObjectNode().put(field," A ;A;A;??;B");
    var citations=plan.citations(values);
    assertEquals(3,citations.size());
    assertEquals(" A ",citations.getFirst().text().getFirst().asText());
    assertEquals(List.of("A"),citations.getFirst().key());
    var overflow=plan.citations(values.put(field,"a;".repeat(1024)+"b"));
    assertEquals(1,overflow.size());
    assertNull(overflow.getFirst().key());
    var s=fixture("install").withObject("/binding/spec");
    var d=fixture("definition").put("range","https://v.invalid/changed");
    assertThrows(RuntimeException.class,()->ReferenceWire.profile(s,d));
    s.put("definitionHash",hash(d));
    assertThrows(RuntimeException.class,()->ReferenceWire.profile(s,d));
    var precise=fixture("definition");
    ((ObjectNode)precise.at("/profiles/0")).put("precise",true);
    s.put("definitionHash",hash(precise));
    assertEquals("REFERENCE_PRECISION_REQUIRED",assertThrows(ReferenceWire.Error.class,()->ReferenceWire.profile(s,precise)).getMessage());
    s.put("precisionConfirmed",true);
    var p=(ObjectNode)ReferenceWire.profile(s,precise);
    p.withArray("aliases").addObject().put("component",0).put("from","ABR").put("to","ESTESO");
    assertEquals(List.of("ESTESO"),ReferencePreview.comparison(p).project(List.of(read("\"ABR\"")),false).key());
    p.withArray("aliases").addObject().put("component",0).put("from","ESTESO").put("to","ABR");
    assertThrows(RuntimeException.class,()->ReferenceWire.aliases(p));
  }

  static LotReferenceReader.Doubt doubt(ObjectNode plan,UUID who,String original,List<LotReferences.Obj> options,long version){
    var proof=new LotReferences.Proof(str(plan,"id"),new LotReferences.Obj("a",who),List.of(read(original)));
    return new LotReferenceReader.Doubt(plan,proof,"MULTIPLE",options,true,version,"h1","h2");
  }

  @Test void frozenGroupRejectsChangedCandidatesAndForeignOptions() throws Exception {
    var plan=translated();
    var who=UUID.randomUUID();
    var options=List.of(new LotReferences.Obj("b",UUID.randomUUID()),new LotReferences.Obj("b",UUID.randomUUID()));
    var g=new ReferenceDoubts.Group(doubt(plan,who,"\" A \"",options,0));
    var original=g.digest();
    assertEquals(original,new ReferenceDoubts.Group(doubt(plan,who,"\" A \"",options.reversed(),0)).digest());
    assertNotEquals(original,new ReferenceDoubts.Group(doubt(plan,who,"\"A\"",options,0)).digest());
    assertNotEquals(original,new ReferenceDoubts.Group(doubt(plan,who,"\" A \"",options,1)).digest());
    assertNotEquals(original,new ReferenceDoubts.Group(doubt(plan,who,"\" A \"",options.subList(1,2),0)).digest());
    var item=g.item();
    var cmd=fixture("decision");
    assertThrows(ReferenceWire.Error.class,()->g.target(cmd,item));
    cmd.set("optionId",item.at("/candidates/0/optionId"));
    assertTrue(options.stream().anyMatch(o->o.id().equals(g.target(cmd,item).id())));
    assertThrows(ReferenceWire.Error.class,()->g.target(cmd,item.put("complete",false)));
    g.add(doubt(plan,UUID.randomUUID(),"\" A \"",options,0));
    assertNotEquals(original,g.digest());
  }

  @Test void partialEvidenceCannotMakeAUniqueMatch() throws Exception {
    var plan=LotReferenceIndex.parse(translated()).plan();
    var value=JSON.createObjectNode().put(plan.rule().columns().getFirst()," A ");
    var token=plan.citations(value).getFirst();
    var selection=new LotReferences.Selection(plan,token,null,false);
    var candidate=new LotReferences.Obj("b",UUID.randomUUID());
    selection.accept(candidate,plan.profile().project(token.text(),true).text());
    assertEquals(LotReferences.State.MATCH,selection.result().state());
    selection.incomplete();
    assertNull(selection.result().target());
    var binding=fixture("install").get("binding");
    var bundle=JSON.createObjectNode().put("configurationHash",str(binding,"configurationHash"))
        .put("onboardingVersionId",str(binding,"practiceRef"));
    bundle.putObject("model").put("revision",1);
    ReferenceRules.checkSource(binding,bundle);
    assertEquals(412,assertThrows(ReferenceWire.Error.class,()->ReferenceRules.checkSource(binding,
        bundle.put("configurationHash",hash(List.of())))).status);
  }

  @Test void onlyExactOverrideIsEvidence() throws Exception {
    var q=fixture("decision");
    var cap=ReferenceDoubts.OVERRIDE;
    var type=PrincipalContext.ActorType.HUMAN;
    var person=new PrincipalContext("person-test","t1",type,null,"human-test","https://iam.invalid","api-test",Set.of(cap));
    var desc=new AuthorizationPolicy.CapabilityDescriptor(cap,"WRITE",cap,Set.of(type));
    var scope=new ResourceContext(ReferenceDoubts.FAMILY,str(q,"groupId"),"t1",null,
        Map.of("ruleId","r","sourceRef","s","groupHash",str(q,"groupHash"),"version","1"));
    for(int i=0;i<5;i++){
      var constraints=new AuthorizationPolicy.GrantConstraints("ALLOW",null,scope.resourceType(),i==1?null:scope.resourceId(),
          i==2?Map.of():scope.attributes(),null,null,null,null,null);
      var grant=new AuthorizationPolicy.Grant("g",cap,i==3?"t2":"t1",i==4?"other":"person-test",null,null,
          Instant.now().minusSeconds(10),Instant.now().plusSeconds(60),constraints);
      var policy=new AuthorizationPolicy.PolicyBundle("policy-test",1,Instant.now(),List.of(desc),List.of(grant));
      if(i==0)assertEquals("policy-test:1:"+cap,ReferenceDoubts.scoped(policy,person,scope));
      else assertThrows(ReferenceWire.Error.class,()->ReferenceDoubts.scoped(policy,person,scope));
    }
  }

  @org.junit.jupiter.api.io.TempDir Path temp;
  @Test void signedBindingAndExpiry() throws Exception {
    verifyProof("keys");
    verifyProof("install");
    verifyProof("revoke");
  }

  static void sign(org.springframework.mock.web.MockHttpServletRequest request,ObjectNode q,boolean preview,
                   String key,Instant issued,String keyId) throws Exception {
    var purpose=preview?"udp-reference-preview-owner":"udp-reference-binding-owner";
    var capability=preview?CsvDifferences.PREPARE:ReferenceRules.CONFIG;
    var bytes=JSON.writeValueAsBytes(q);
    var doc=(ObjectNode)decode(CsvDifferencesTest.sample("b-differences-receipt"));
    doc.put("purpose",purpose).put("path",request.getRequestURI()).put("capability",capability)
        .put("tenant",str(q.get("binding"),"tenant")).put("iat",issued.getEpochSecond()).put("exp",issued.getEpochSecond()+30)
        .put("requestHash",hash(q).substring(7))
        .put("bodyHash",HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256").digest(bytes)));
    if(!preview)doc.put("scope",str(doc,"scope")+" "+capability);
    var binding=doc.putObject("binding");
    for(String k:List.of("sourceId","practiceRef","revision","ruleId",preview?"configurationHash":"expectedVersion"))
      binding.set(k,q.get("binding").required(k));
    if(!preview)for(String k:List.of("decisionRef","previewHash"))binding.set(k,q.required(k));
    if(keyId!=null)binding.put("keyId",keyId);
    var encoder=Base64.getUrlEncoder().withoutPadding();
    var encoded=encoder.encodeToString(JSON.writeValueAsBytes(doc));
    var mac=javax.crypto.Mac.getInstance("HmacSHA256");
    mac.init(new javax.crypto.spec.SecretKeySpec(key.getBytes(),"HmacSHA256"));
    var header=preview?"X-OUF-UDP-Reference-Preview-Receipt":"X-OUF-UDP-Reference-Binding-Receipt";
    request.removeHeader(header);
    request.addHeader(header,encoded+"."+encoder.encodeToString(mac.doFinal(("ouf-"+purpose+"-v1."+encoded).getBytes())));
    request.setContent(bytes);
  }

  private void verifyProof(String operation) throws Exception {
    boolean preview=operation.equals("keys"),install=operation.equals("install");
    var path=ReferenceApi.PATH+(preview?"/preview":"");
    var q=fixture(preview?"keys":"discovery-install");
    if(!preview){
      ReferenceWire.event(q);
      assertEquals("sha256:74877b7062e630607cee9e03f56d1baee700df5a5c1948840114ad2e722781dc",hash(q));
      assertThrows(ReferenceWire.Error.class,()->ReferenceWire.event(q.deepCopy().put("keyId",hash(q))));
      var changed=q.deepCopy();
      changed.withObject("/binding").put("keyId",hash(q));
      assertThrows(ReferenceWire.Error.class,()->ReferenceWire.event(changed));
    }
    if(operation.equals("revoke"))q.put("action","REVOKE");
    var bytes=JSON.writeValueAsBytes(q);
    var key="ab".repeat(32);
    var keyFile=Files.writeString(temp.resolve("key"),key);
    var env=new org.springframework.mock.env.MockEnvironment().withProperty("ouf.udp.search.owner-key-file",keyFile.toString())
        .withProperty("ouf.udp.search.tenant-id","t1").withProperty("ouf.udp.search.issuer","https://iam.invalid")
        .withProperty("ouf.udp.search.audience","api-test").withProperty("ouf.udp.onboarding-workload","onboarding-test");
    var request=new org.springframework.mock.web.MockHttpServletRequest("POST",path);
    var clock=Clock.fixed(Instant.ofEpochSecond(1800000000),ZoneOffset.UTC);
    assertThrows(CsvComparison.Refusal.class,()->ReferenceApi.proof(request,bytes,q,env,clock,preview));
    String id=fixture("keys-page").at("/items/0/keyId").asText();
    for(String wrong:install?Arrays.asList(null,"sha256:"+"A".repeat(64),id.substring(1)):List.of(id)){
      sign(request,q,preview,key,clock.instant(),wrong);
      assertThrows(CsvComparison.Refusal.class,()->ReferenceApi.proof(request,bytes,q,env,clock,preview));
    }
    sign(request,q,preview,key,clock.instant(),install?id:null);
    assertEquals("person-test",ReferenceApi.proof(request,bytes,q,env,clock,preview).principal().subjectId());
    if(install)assertEquals(id,ReferenceApi.proof(request,bytes,q,env,clock,false).binding().path("keyId").asText());
    assertThrows(CsvComparison.Refusal.class,()->ReferenceApi.proof(request,bytes,q,env,Clock.offset(clock,Duration.ofSeconds(30)),preview));
    assertThrows(CsvComparison.Refusal.class,()->ReferenceApi.proof(request,bytes,q.deepCopy().put("decisionRef",UUID.randomUUID().toString()),env,clock,preview));
    assertThrows(CsvComparison.Refusal.class,()->ReferenceApi.proof(request,(q+" ").getBytes(),q,env,clock,preview));
    env.setProperty("ouf.udp.search.tenant-id","t2");
    assertThrows(CsvComparison.Refusal.class,()->ReferenceApi.proof(request,bytes,q,env,clock,preview));
  }

  @Test void onlyDefinitiveHoldsRequireReview(){
    assertEquals(ReferenceRules.State.WAITING,ReferenceRules.State.installation(true,"PAUSED_EXHAUSTED"));
    assertEquals(ReferenceRules.State.WAITING,ReferenceRules.State.installation(false,"PUBLICATION_UNAVAILABLE"));
    assertEquals(ReferenceRules.State.NEEDS_REVIEW,ReferenceRules.State.installation(true,"UDP_LOT_REFERENCE_CHANGED"));
    var now=Instant.now();
    for(int attempts:List.of(128,129,5000)){
      assertEquals(now.plusSeconds(900),LotRetry.next(attempts,PublicationAccessFailure.network(),now).toInstant());
      var limited=PublicationAccessFailure.status(429,"3600",now);
      assertEquals(now.plusSeconds(3600),LotRetry.next(attempts,limited,now).toInstant());
    }
  }

  @Test void disabledAndUnavailable() throws Exception {
    new org.springframework.boot.test.context.runner.ApplicationContextRunner().withUserConfiguration(ReferenceApi.class)
        .withPropertyValues("ouf.udp.references.enabled=true","ouf.udp.deferred-visibility.enabled=true")
        .run(ctx->assertTrue(ctx.getBeansOfType(ReferenceApi.class).isEmpty()));
    var auth=org.mockito.Mockito.mock(RuntimeIntakeAuthorization.class);
    var req=new org.springframework.mock.web.MockHttpServletRequest("POST",ReferenceApi.PATH);
    var api=new ReferenceApi(auth,null,null,null,null,null,null,null);
    assertEquals(403,api.receive(req).getStatusCode().value());
    for(int status:List.of(408,425,429,500,502,503,504)){
      org.mockito.Mockito.doThrow(PublicationAccessFailure.status(status,"31",Instant.now())).when(auth).ownerBound(req);
      var response=api.receive(req);
      assertEquals(503,response.getStatusCode().value());
      assertEquals("WAITING",((Map<?,?>)response.getBody()).get("status"));
      assertEquals("31",response.getHeaders().getFirst("Retry-After"));
      assertEquals(31L,((Map<?,?>)response.getBody()).get("retryAfterSeconds"));
    }
  }

  @Test void approvedEventHasPrivateIngress() throws Exception {
    assertEquals("sha256:10cef465471fee22883a710f6d77f471c5130ad08c1343197eb40979b329c475",hash(fixture("install")));
    var mapping=Class.forName(getClass().getPackageName()+".ReferenceApi")
        .getDeclaredMethod("receive",jakarta.servlet.http.HttpServletRequest.class)
        .getAnnotation(org.springframework.web.bind.annotation.PostMapping.class);
    assertTrue(List.of(mapping.path()).containsAll(List.of(ReferenceApi.PATH,ReferenceApi.PATH+"/lookup",
        ReferenceApi.PATH+"/preview",ReferenceApi.DOUBTS+"/read",ReferenceApi.DOUBTS+"/decide")));
  }
}
