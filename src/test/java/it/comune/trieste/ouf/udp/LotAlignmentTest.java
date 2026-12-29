package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotContractTest.vector;
import static it.comune.trieste.ouf.authorization.AuthorizationPolicy.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import it.comune.trieste.ouf.authorization.*;
import java.security.cert.X509Certificate;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.web.server.ResponseStatusException;

class LotAlignmentTest {
  private static MockHttpServletRequest client(String name,String capability) throws Exception {
    var request=new MockHttpServletRequest();
    request.setSecure(true);
    var certificate=mock(X509Certificate.class);
    when(certificate.getExtendedKeyUsage()).thenReturn(List.of("1.3.6.1.5.5.7.3.2"));
    request.setAttribute("jakarta.servlet.request.X509Certificate",new X509Certificate[]{certificate});
    request.setUserPrincipal(TestAuthorization.principal(name,"SERVICE",Set.of(capability)));
    var now=Instant.now();
    var runtime=new LocalAuthorization(Clock.systemUTC(),Duration.ofHours(1));
    var descriptor=new CapabilityDescriptor(capability,"EXECUTE",capability,Set.of(PrincipalContext.ActorType.SERVICE));
    var constraint=new GrantConstraints("ALLOW",null,"ingestion-intake",null,Map.of("sourceRef","allowed"),
        null,null,null,null,null);
    var grant=new Grant("fixture",capability,"tenant-a",name,null,null,now.minusSeconds(1),now.plusSeconds(60),constraint);
    TestAuthorization.install(runtime,new PolicyBundle("fixture",1,now,List.of(descriptor),List.of(grant)));
    request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,runtime);
    return request;
  }

  @Test void distinctClientScopeSourceAndCertificateAtEachBoundary() throws Exception {
    var auth=new RuntimeIntakeAuthorization("tenant-a","ingestion");
    auth.onboardingWorkload="onboarding";
    auth.deferred=true;
    for(String scope:List.of(LotCompatibility.CHECK,LotApi.WRITE,"udp.candidate.write")){
      boolean mapping=scope.equals(LotCompatibility.CHECK);
      String caller=mapping?"onboarding":"ingestion";
      var valid=client(caller,scope);
      var other=client(mapping?"ingestion":"onboarding",scope);
      var wrong=client(caller,"datalake.write");
      if(mapping)auth.admitMapping(valid);else auth.admitIngestion(valid,scope);
      assertThat(auth.require(valid,scope,"allowed",mapping?null:"run")).isEqualTo("tenant-a");
      assertThatThrownBy(()->auth.require(valid,scope,"other",mapping?null:"run")).isInstanceOf(ResponseStatusException.class);
      valid.removeAttribute("jakarta.servlet.request.X509Certificate");
      for(var denied:List.of(other,wrong,valid)){
        assertThatThrownBy(()->{
          if(mapping)auth.admitMapping(denied);else auth.admitIngestion(denied,scope);
        }).isInstanceOf(ResponseStatusException.class);
      }
    }
  }

  @Test void exactCodelistScopeCertificateAndFreshBearer()throws Exception{
    var auth=new RuntimeIntakeAuthorization("tenant-a","ingestion");
    auth.onboardingWorkload="onboarding";
    var security=org.springframework.security.core.context.SecurityContextHolder.getContext();
    try{
      for(var route:List.of(CodelistExchange.READ,CodelistExchange.PROBE_READ,CodelistExchange.CHECK_U)){
        String caller=route==CodelistExchange.CHECK_U?"onboarding":"ingestion";
        for(String scope:List.of(route.scope(),"ouf.invalid")){
          var request=client(caller,scope);
          var jwt=org.springframework.security.oauth2.jwt.Jwt.withTokenValue("fixture")
              .header("alg","RS256").expiresAt(Instant.now().plusSeconds(120)).build();
          security.setAuthentication(new UdpIamSecurityConfiguration.TrustedJwtToken(jwt,
              (TrustedPrincipal)request.getUserPrincipal(),List.of()));
          if(route.scope().equals(scope)){
            auth.admitCodelist(request,route);
            assertThat(auth.require(request,scope,"allowed",null)).isEqualTo("tenant-a");
            request.removeAttribute("jakarta.servlet.request.X509Certificate");
          }
          assertThatThrownBy(()->auth.admitCodelist(request,route)).isInstanceOf(ResponseStatusException.class);
        }
      }
    }finally{org.springframework.security.core.context.SecurityContextHolder.clearContext();}
  }

  @Test void codelistCallbacksWaitWhileThePolicyCannotBeVerified()throws Exception{
    var security=org.springframework.security.core.context.SecurityContextHolder.getContext();
    try{
      for(boolean owner:List.of(false,true))for(var route:List.of(CodelistExchange.READ,CodelistExchange.PROBE_READ,CodelistExchange.CHECK_U)){
        // The check of a mapping bound to its owner waits already in the ordinary admission.
        boolean mapping=route==CodelistExchange.CHECK_U;
        String caller=mapping?"onboarding":"ingestion";
        var request=client(caller,route.scope());
        var auth=new RuntimeIntakeAuthorization("tenant-a","ingestion");
        auth.onboardingWorkload="onboarding";
        var engine=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
        var policy=engine.currentSnapshot().bundle();
        if(owner){
          var certificate=((X509Certificate[])request.getAttribute("jakarta.servlet.request.X509Certificate"))[0];
          when(certificate.getEncoded()).thenReturn(new byte[]{1,2});
          auth.deferred=true;
          auth.issuer="fixture-issuer";
          auth.audience="fixture-audience";
          auth.gatewayCertificate=RuntimeIntakeAuthorization.fingerprint(certificate);
          request.addHeader("X-OUF-Source-Binding","OWNER");
          policy=new PolicyBundle("fixture",2,Instant.now(),
              List.of(policy.capabilities().getFirst(),CsvOwnerBoundaryTest.configuration()),
              List.of(policy.grants().getFirst(),CsvOwnerBoundaryTest.reader("tenant-a","ingestion","ingestion","")));
          TestAuthorization.install(engine,policy);
        }
        var jwt=org.springframework.security.oauth2.jwt.Jwt.withTokenValue("fixture")
            .header("alg","RS256").expiresAt(Instant.now().plusSeconds(120)).build();
        security.setAuthentication(new UdpIamSecurityConfiguration.TrustedJwtToken(jwt,
            (TrustedPrincipal)request.getUserPrincipal(),List.of()));
        auth.admitCodelist(request,route);
        var api=new CodelistReadApi(auth,mock(org.springframework.jdbc.core.simple.JdbcClient.class),
            mock(org.springframework.transaction.support.TransactionTemplate.class));
        for(boolean missing:List.of(false,true)){
          // One failed refresh leaves an unexpired copy, which cannot prove the role of today.
          if(missing)request.getServletContext().removeAttribute(ServletAuthorization.RUNTIME);
          else engine.refreshFailure("POLICY_REFRESH_FAILURE");
          assertThatThrownBy(()->auth.admitCodelist(request,route)).as(route+" owner "+owner)
              .isInstanceOfSatisfying(PublicationAccessFailure.class,wait->{
                var answer=new CsvOwnerFailures().failure(wait);
                assertThat(answer.getStatusCode().value()).isEqualTo(503);
                assertThat(answer.getHeaders().getFirst("Retry-After")).isEqualTo("5");
              });
          if(!mapping){
            var answer=route==CodelistExchange.READ?api.original(request):api.probe(request);
            assertThat(answer.getStatusCode().value()).isEqualTo(503);
            assertThat(answer.getHeaders().get("Retry-After")).containsExactly("5");
            assertThat(answer.getHeaders().getCacheControl()).isEqualTo("no-store");
          }
          request.getServletContext().setAttribute(ServletAuthorization.RUNTIME,engine);
          TestAuthorization.install(engine,policy);
          auth.admitCodelist(request,route);
          // Admitted again: only the missing content type is left to refuse.
          if(route==CodelistExchange.READ)assertThat(api.original(request).getStatusCode().value()).isEqualTo(415);
        }
      }
    }finally{org.springframework.security.core.context.SecurityContextHolder.clearContext();}
  }

  @Test void exactDecimalsPointAndTextComposition(){
    var amount=read("\"+0012,500\"");
    assertThat(LotValues.decimal("DECIMAL_COMMA_V1",amount)).isEqualTo(read("{\"decimal\":\"12.5\"}"));
    assertThat(LotValues.decimal("DECIMAL_DOT_V1",amount)).isNull();
    assertThat(LotValues.decimal("DECIMAL_DOT_V1",read("\"0.0000000000000000001\""))).isNull();
    var join=vector("esempi/composizione").at("/plan/leaves/3/constructor");
    var row=read("{\"codice\":\"01\",\"nome\":\"Alfa\"}");
    assertThat(LotValues.construct(join,row::at).asText()).isEqualTo("01 Alfa");
    var point=read("""
        {"constructorId":"POINT_FROM_LAT_LON_V1","params":{},"inputs":[
          {"role":"lat","fieldName":"lat","reader":"DECIMAL_DOT_V1"},
          {"role":"lon","fieldName":"lon","reader":"DECIMAL_DOT_V1"}]}
        """);
    var input=JSON.createObjectNode().put("lat","45.6").put("lon","13.800000000000000001");
    var value=LotValues.construct(point,input::get);
    assertThat(value.at("/coordinates/0/decimal").asText()).isEqualTo("13.800000000000000001");
    assertThat(LotValues.nativeValue(value).at("/geoJson/coordinates/0").decimalValue().toPlainString())
        .isEqualTo("13.800000000000000001");
    input.put("lat","91");
    assertThat(LotValues.construct(point,input::get)).isNull();
    input.remove("lat");
    assertThat(LotValues.construct(point,input::get)).isNull();
  }

  @Test void pointCoordinatesFollowIngestionDecimalLengthAfterUnicodeTrim(){
    var point=read("""
        {"constructorId":"POINT_FROM_LAT_LON_V1","params":{},"inputs":[
          {"role":"lat","fieldName":"lat","reader":"DECIMAL_DOT_V1"},
          {"role":"lon","fieldName":"lon","reader":"DECIMAL_COMMA_V1"}]}
        """);
    var input=JSON.createObjectNode().put("lat","45.6").put("lon","13,8");
    for(String field:List.of("lat","lon")){
      String coordinate=input.get(field).textValue();
      String limit="0".repeat(256-coordinate.length())+coordinate;
      input.put(field,"\u0085"+limit+"\u3000");
      var valid=LotValues.evaluate(point,input::get);
      assertThat(valid.formatError()).isFalse();
      assertThat(valid.value().at("/coordinates/0/decimal").asText()).isEqualTo("13.8");
      assertThat(valid.value().at("/coordinates/1/decimal").asText()).isEqualTo("45.6");
      input.put(field,"0"+limit);
      var invalid=LotValues.evaluate(point,input::get);
      assertThat(invalid.formatError()).isTrue();
      assertThat(invalid.value()).isNull();
      input.put(field,coordinate);
    }
  }

  @Test void ownerGrantIsSpecificToProducerRecipientSourceAndCertificate() throws Exception {
    var auth=new RuntimeIntakeAuthorization("tenant-a","ingestion");
    auth.onboardingWorkload="onboarding";
    auth.authorizationWorkload="authorization";
    for(String name:List.of("onboarding","authorization")){
      String cap="ouf.udp."+name+".decisions.write";
      var valid=client(name,cap);
      assertThat(LotControl.admit(auth,valid,name,"decisions")).isEqualTo(cap);
      assertThat(auth.require(valid,cap,"allowed",null)).isEqualTo("tenant-a");
      assertThatThrownBy(()->auth.require(valid,cap,"other",null)).isInstanceOf(ResponseStatusException.class);
      assertThatThrownBy(()->LotControl.admit(auth,valid,name.toUpperCase(Locale.ROOT),"authority"))
          .isInstanceOf(ResponseStatusException.class);
      var certificate=((X509Certificate[])valid.getAttribute("jakarta.servlet.request.X509Certificate"))[0];
      doThrow(new java.security.cert.CertificateExpiredException()).when(certificate).checkValidity();
      assertThatThrownBy(()->LotControl.admit(auth,valid,name,"decisions")).isInstanceOf(ResponseStatusException.class);
      valid.removeAttribute("jakarta.servlet.request.X509Certificate");
      for(var invalid:List.of(valid,client("ingestion",cap),client(name,"ouf.ingestion.lot."+name+".authority")))
        assertThatThrownBy(()->LotControl.admit(auth,invalid,name,"decisions")).isInstanceOf(ResponseStatusException.class);
    }
  }

  private static LotGraph.Contribution item(JsonNode raw,String type,String node,int step,Integer index,JsonNode values){
    var p=JSON.createObjectNode().put("operation","UPSERT").put("handoffId",UUID.randomUUID().toString())
        .put("lineageId",UUID.randomUUID().toString());
    p.putObject("sourceIdentity").put("typeCode",type).put("sourceObjectId",UUID.randomUUID().toString());
    p.putArray("dataAccessLabels").addObject().put("labelId","OPEN");
    var indices=p.putObject("lotOccurrence").put("ordinal",0).put("group","all").put("node",node).put("step",step).putArray("indices");
    if(index!=null)indices.add(index);
    p.set("canonicalPayload",values);
    return new LotGraph.Contribution(UUID.randomUUID(),p,raw);
  }
  private static ObjectNode event(int size){
    var e=LotContractTest.outcome("esito").put("rows",1).put("represented",1).put("handoffCount",size);
    e.putArray("reviews");
    e.putArray("measures");
    return e;
  }
  @Test void rawCoordinatesSeparateRepeatedArrayValuesAndReverseTheSecondHop(){
    var plan=vector("casi-riferimento/array").at("/model/plan");
    var b=vector("esempi/bundle-attesa");
    b.set("nodes",plan.get("nodes"));
    b.set("include",plan.get("leaves"));
    var projections=b.putArray("projections");
    projections.addObject().put("typeCode","MOD").put("node","record").put("step",0).put("resolutionStrategy","SOURCE");
    for(int i=1;i<=2;i++)projections.addObject().put("typeCode","M"+i).put("node","misura").put("step",i)
        .put("resolutionStrategy","OCCURRENCE").put("classIri",str(plan.at("/nodes/0/path/"+(i-1)),"classIri"));
    var raw=read("""
        {"sigla":"M01","letture":[{"ora":"2026-01-02T00:00:00Z"},{"ora":"2026-01-02T00:00:00Z"}]}
        """);
    var items=new ArrayList<LotGraph.Contribution>();
    items.add(item(raw,"MOD","record",0,null,JSON.createObjectNode().put(str(plan.at("/leaves/0/target"),"propertyIri"),"M01")));
    for(int i=0;i<2;i++){
      items.add(item(raw,"M1","misura",1,i,JSON.createObjectNode()));
      items.add(item(raw,"M2","misura",2,i,JSON.createObjectNode()
          .put(str(plan.at("/leaves/1/target"),"propertyIri"),"2026-01-02T00:00:00Z")));
    }
    var graph=LotParts.build(items,Map.of(),b,event(5));
    assertThat(graph.get("objects").size()).isEqualTo(5);
    assertThat(graph.at("/edges/2/0").asText()).isEqualTo(items.get(2).urban().toString());
    assertThat(graph.at("/edges/2/2").asText()).isEqualTo(items.get(1).urban().toString());
    items.removeLast();
    assertThatThrownBy(()->LotParts.build(items,Map.of(),b,event(4))).hasMessage("NO_MATCH");
  }
  // record -> indirizzo -> comune, and record -> nota. No node has a key.
  private static ObjectNode linkedCsv(){
    var b=vector("esempi/bundle-attesa");
    ((ObjectNode)b.get("source")).put("mode","CSV");
    ((ObjectNode)b.at("/groups/0")).putArray("key").add("sigla");
    ObjectNode sample=b.at("/include/0").deepCopy();
    var include=b.putArray("include").add(sample.put("field","sigla"));
    var nodes=b.putArray("nodes");
    var projections=b.putArray("projections");
    projections.addObject().put("typeCode","MOD").put("node","record").put("step",0).put("resolutionStrategy","SOURCE");
    for(var names:List.of(List.of("via","indirizzo","record"),List.of("citta","comune","indirizzo"),List.of("testo","nota","record"))){
      String node=names.get(1);
      ObjectNode leaf=sample.deepCopy().put("field",names.getFirst());
      ((ObjectNode)leaf.get("target")).put("node",node).put("role","PROPERTY").put("propertyIri","urn:"+names.getFirst());
      include.add(leaf);
      nodes.addObject().put("id",node).put("parent",names.getLast()).put("portion","").putArray("path").addObject()
          .put("propertyIri","urn:to:"+node).put("direction","FORWARD").put("classIri","urn:"+node)
          .put("optionalKey",false).putArray("key");
      projections.addObject().put("typeCode",node).put("node",node).put("step",1).put("classIri","urn:"+node)
          .put("resolutionStrategy","OCCURRENCE");
    }
    return b;
  }
  // Each row: sigla, via, citta, testo, and the linked nodes that Ingestion sent.
  private static JsonNode linked(ObjectNode b,List<List<String>> rows,List<List<String>> sent){
    var items=new ArrayList<LotGraph.Contribution>();
    for(int i=0;i<rows.size();i++){
      var raw=JSON.createObjectNode();
      for(int f=0;f<4;f++)raw.put(List.of("sigla","via","citta","testo").get(f),rows.get(i).get(f));
      var present=new ArrayList<>(List.of("record"));
      present.addAll(sent.get(i));
      for(String node:present){
        var values=JSON.createObjectNode();
        for(var leaf:b.get("include"))if(node.equals(str(leaf.get("target"),"node")) && !LotValues.missing(raw.get(str(leaf,"field"))))
          values.set(str(leaf.get("target"),"propertyIri"),raw.get(str(leaf,"field")));
        var item=item(raw,"record".equals(node)?"MOD":node,node,"record".equals(node)?0:1,null,values);
        ((ObjectNode)item.payload().get("lotOccurrence")).put("ordinal",i);
        items.add(item);
      }
    }
    return LotParts.build(items.reversed(),Map.of(),b,event(items.size()).put("rows",rows.size()).put("represented",rows.size()));
  }
  private static void size(JsonNode graph,int objects,int edges){
    assertThat(graph.get("objects").size()).isEqualTo(objects);
    assertThat(graph.get("edges").size()).isEqualTo(edges);
  }

  @Test void emptyLinkedNodeWithoutKeyIsAbsentOnlyForItsRow(){
    var b=linkedCsv();
    var all=List.of("indirizzo","comune","nota");
    size(linked(b,List.of(List.of("A","Roma","TS","x"),Arrays.asList("B"," ",null,"")),List.of(all,List.of())),5,3);
    size(linked(b,List.of(Arrays.asList("A",null,null,null),List.of("B","","\u00a0 ","")),List.of(List.of(),List.of())),2,0);
    // Two nodes of the record, only one is empty.
    size(linked(b,List.of(Arrays.asList("A","Roma","TS",null)),List.of(List.of("indirizzo","comune"))),3,2);
    size(linked(b,List.of(Arrays.asList("A",null,null,"x")),List.of(List.of("nota"))),2,1);
    // An empty intermediate node is sent when the node below it has content.
    size(linked(b,List.of(Arrays.asList("A",null,"TS",null)),List.of(List.of("indirizzo","comune"))),3,2);
  }

  @Test void missingLinkedNodeWithContentIsStillRefused(){
    var b=linkedCsv();
    var full=List.of(List.of("A","Roma","TS","x"));
    var below=List.of(Arrays.asList("A",null,"TS",null));
    for(var sent:List.of(List.of("indirizzo","comune"),List.of("indirizzo","nota"),List.of("comune","nota"),List.<String>of()))
      assertThatThrownBy(()->linked(b,full,List.of(sent))).as(sent.toString()).hasMessage("NO_MATCH");
    for(var sent:List.of(List.of("indirizzo"),List.of("comune"),List.<String>of()))
      assertThatThrownBy(()->linked(b,below,List.of(sent))).as(sent.toString()).hasMessage("NO_MATCH");
  }

  @Test void canonicalOccurrencesShareOneObjectOnlyWhenAllPropertiesAgree(){
    var b=linkedCsv();
    ((ObjectNode)b.at("/nodes/0/path/0")).putArray("key").add("via");
    ((ObjectNode)b.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY");
    ((ObjectNode)b.at("/include/2/target")).put("node","indirizzo");
    var sent=List.of(List.of("indirizzo"),List.of("indirizzo"));
    var first=List.of("A","P1","alfa","");
    var graph=linked(b,List.of(first,List.of("B","P1","alfa","")),sent);
    size(graph,3,2);
    assertThat(graph.get("bindings").size()).isEqualTo(4);
    assertThat(graph.at("/edges/0/2")).isEqualTo(graph.at("/edges/1/2"));
    assertThatThrownBy(()->linked(b,List.of(first,List.of("B","P1","beta","")),sent))
        .isInstanceOf(LotGraph.Unresolved.class).hasMessage("MULTIPLE_MATCHES");
  }

  @Test void linkedNodeWithKeyKeepsItsRules(){
    var b=linkedCsv();
    var hop=(ObjectNode)b.at("/nodes/2/path/0");
    hop.putArray("key").add("testo");
    ((ObjectNode)b.at("/projections/3")).put("resolutionStrategy","CANONICAL_KEY");
    var without=List.of("indirizzo","comune");
    var empty=List.of(Arrays.asList("A","Roma","TS",null));
    var filled=List.of(Arrays.asList("A","Roma","TS","x"));
    assertThatThrownBy(()->linked(b,empty,List.of(without))).hasMessage("UDP_LOT_INVALID");
    assertThatThrownBy(()->linked(b,filled,List.of(without))).hasMessage("NO_MATCH");
    size(linked(b,filled,List.of(List.of("indirizzo","comune","nota"))),4,3);
    hop.put("optionalKey",true);
    size(linked(b,empty,List.of(without)),3,2);
    assertThatThrownBy(()->linked(b,filled,List.of(without))).hasMessage("NO_MATCH");
  }

  @Test void localSchemeIsTechnicalAndConceptPreservesLeadingZero(){
    var b=vector("esempi/bundle-liste");
    var row=read("{\"sigla\":\"M\",\"lista\":\" L \",\"voce\":\" 01 \"}");
    var values=JSON.createObjectNode();
    for(var leaf:b.get("include"))values.put(str(leaf.get("target"),"propertyIri"),row.get(str(leaf,"field")).asText().strip());
    var one=item(row,"MOD","record",0,null,values);
    var graph=LotParts.build(List.of(one),Map.of(),b,event(1));
    assertThat(graph.get("nativeLists").size()).isEqualTo(2);
    assertThat(graph.get("nativeLists").findValuesAsText("notation")).containsExactly("01");
    assertThat(graph.get("objects").toString()).doesNotContain("dcterms:identifier");
    values.putArray(str(b.at("/include/2/target"),"propertyIri")).add("L").add("01");
    assertThatThrownBy(()->LotParts.build(List.of(one),Map.of(),b,event(1))).isInstanceOf(IllegalArgumentException.class);
  }
  @Test void deltaAndDuplicateListTargetsAreDeniedAtPreflight() throws Exception {
    var contract=new LotContract(new FrozenContractValidator(JSON));
    for(String mode:List.of("DELTA_PATCH","PROPERTY_EVENTS")){
      var b=vector("esempi/bundle-attesa").put("changeRepresentationProfile",mode);
      b.put("bundleHash",unsigned(b,"bundleHash"));
      var lot=(ObjectNode)vector("esempi/esito").get("lot");
      lot.set("bundleHash",b.get("bundleHash"));
      assertThatThrownBy(()->contract.binding(b,lot)).isInstanceOf(IllegalArgumentException.class);
      lot.put("baseVisibleHash",hash("base"));
      assertThatThrownBy(()->contract.binding(b,lot)).isInstanceOf(IllegalArgumentException.class);
    }
    var lists=vector("esempi/bundle-liste");
    ((ObjectNode)lists.at("/include/2/target")).put("propertyIri","urn:ns:dcterms:identifier");
    assertThatThrownBy(()->LotCompatibility.plan(lists)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void recordGroupUsesTheTypedRootAndNeverCreatesAnAliasObject(){
    var b=vector("esempi/bundle-attesa");
    var hop=(ObjectNode)b.at("/nodes/0/path/0");
    hop.put("recordGroup","all").put("classIri",str(b.get("roots"),"record")).putArray("key").add("/codice");
    ((ObjectNode)b.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY")
        .put("classIri",str(b.get("roots"),"record")).put("onNoMatch","QUARANTINE_RELATION");
    ((ObjectNode)b.at("/include/2/target")).put("node","record");
    ((ObjectNode)b.at("/include/3/target")).put("node","record");
    LotCompatibility.plan(b);
    var raw=read("{\"sigla\":\"A\",\"codice\":\"B\"}");
    var first=item(raw,"MOD","record",0,null,JSON.createObjectNode()
        .put(str(b.at("/include/0/target"),"propertyIri"),"A").put(str(b.at("/include/2/target"),"propertyIri"),"B"));
    var ref=item(raw,"ente1","ente",1,null,JSON.createObjectNode());
    var second=item(read("{\"sigla\":\"B\"}"),"MOD","record",0,null,
        JSON.createObjectNode().put(str(b.at("/include/0/target"),"propertyIri"),"B"));
    ((ObjectNode)second.payload().get("lotOccurrence")).put("ordinal",1);
    var items=new ArrayList<>(List.of(ref,first,second));
    var graph=new LotGraph(b,event(3).put("rows",2).put("represented",2));
    graph.prepareIdentities(items);
    var built=graph.build(items);
    assertThat(built.get("objects").size()).isEqualTo(2);
    assertThat(built.at("/edges/0/2").asText()).isEqualTo(second.urban().toString());
    ((ObjectNode)b.at("/include/2")).put("reader","INTEGER_V1");
    assertThatThrownBy(()->LotCompatibility.plan(b)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void csvReferenceUsesTheSameNfcKeyAsItsRootAndPreservesBothSpellings(){
    var b=vector("esempi/bundle-attesa");
    ((ObjectNode)b.get("source")).put("mode","CSV");
    ((ObjectNode)b.at("/nodes/0/path/0")).put("recordGroup","all").put("classIri",str(b.get("roots"),"record"))
        .putArray("key").add("/codice");
    ((ObjectNode)b.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY")
        .put("classIri",str(b.get("roots"),"record")).put("onNoMatch","QUARANTINE_RELATION");
    ((ObjectNode)b.at("/include/2/target")).put("node","record");
    ((ObjectNode)b.at("/include/3/target")).put("node","record");
    String key=str(b.at("/include/0/target"),"propertyIri"),link=str(b.at("/include/2/target"),"propertyIri");
    var raw=JSON.createObjectNode().put("/sigla","A").put("/codice","e\u0301");
    var first=item(raw,"MOD","record",0,null,JSON.createObjectNode().put(key,"A").put(link,"e\u0301"));
    var ref=item(raw,"ente1","ente",1,null,JSON.createObjectNode());
    var second=item(JSON.createObjectNode().put("/sigla","\u00e9"),"MOD","record",0,null,
        JSON.createObjectNode().put(key,"\u00e9"));
    ((ObjectNode)second.payload().get("lotOccurrence")).put("ordinal",1);
    var event=event(3).put("rows",2).put("represented",2);
    event.putArray("anomalies");
    var document=LotParts.build(List.of(first,ref,second),Map.of(),b,event);
    assertThat(document.at("/edges/0/2").asText()).isEqualTo(second.urban().toString());
    assertThat(document.has("openLinks")).isFalse();
    assertThat(document.get("objects").get(first.urban().toString()).path("properties").get(link).textValue()).isEqualTo("e\u0301");
    assertThat(document.get("objects").get(second.urban().toString()).path("properties").get(key).textValue()).isEqualTo("\u00e9");

    var index=new LotIndex(id->id,true);
    var graph=new LotGraph(b,event,JSON.createObjectNode(),JSON.createObjectNode(),index);
    var remaining=new ArrayList<>(List.of(first,ref));
    remaining.forEach(graph::identify);
    index.settle(k->null);
    graph.part(remaining,Map.of());
    assertThat(graph.edges()).isEmpty();
    assertThat(graph.openLinks()).hasSize(1);
    var whole=new LotGraph(b,event,JSON.createObjectNode(),JSON.createObjectNode(),index);
    whole.absorb(graph);
    whole.quarantine(1,second.record(),JSON.createArrayNode().add(second.payload()),null,Map.of());
    whole.conclude(2,Map.of(),List.of());
    assertThat(index.objects()).isOne();
  }

  @Test void aReferenceToARowThatIsNotShownStaysOpenWithoutStoppingTheLot(){
    var b=vector("esempi/bundle-attesa");
    var hop=(ObjectNode)b.at("/nodes/0/path/0");
    hop.put("recordGroup","all").put("classIri",str(b.get("roots"),"record")).putArray("key").add("/codice");
    ((ObjectNode)b.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY")
        .put("classIri",str(b.get("roots"),"record")).put("onNoMatch","QUARANTINE_RELATION");
    ((ObjectNode)b.at("/include/2/target")).put("node","record");
    ((ObjectNode)b.at("/include/3/target")).put("node","record");
    var raw=read("{\"sigla\":\"A\",\"codice\":\"B\"}");
    var first=item(raw,"MOD","record",0,null,JSON.createObjectNode()
        .put(str(b.at("/include/0/target"),"propertyIri"),"A").put(str(b.at("/include/2/target"),"propertyIri"),"B"));
    var ref=item(raw,"ente1","ente",1,null,JSON.createObjectNode());
    var second=item(read("{\"sigla\":\"B\"}"),"MOD","record",0,null,
        JSON.createObjectNode().put(str(b.at("/include/0/target"),"propertyIri"),"B"));
    ((ObjectNode)second.payload().get("lotOccurrence")).put("ordinal",1);
    var hidden=new LotGraph.Contribution(second.urban(),second.payload(),second.record(),new LotLifecycle.Decision(second.handoff(),
        second.urban(),second.payload().get("dataAccessLabels"),ApiObservation.Outcome.SUPERSEDED,"OLDER_SOURCE_REVISION",false));
    var items=new ArrayList<>(List.of(ref,first,hidden));
    var graph=new LotGraph(b,event(3).put("rows",2).put("represented",2),JSON.createObjectNode(),JSON.createObjectNode(),null,true);
    graph.prepareIdentities(items);
    var built=graph.build(items);
    assertThat(built.get("objects").size()).isOne();
    assertThat(built.get("edges").size()).isZero();
    assertThat(built.get("openLinks").size()).isOne();
  }

  @Test void csvSpecificBeforeResidualOverlapsAndBadKeysFail() throws Exception {
    var bundle=vector("esempi/bundle-liste");
    var row=LotGiro25Test.exchange("lot-control").at("/csvInclude/0");
    ObjectNode group=bundle.at("/groups/0").deepCopy();
    var key=group.at("/key/0").asText();
    var wrong=bundle.deepCopy();
    ((ObjectNode)wrong.at("/include/0/target")).put("role","PROPERTY");
    wrong.put("bundleHash",unsigned(wrong,"bundleHash"));
    var lot=JSON.createObjectNode();
    lot.set("bundleHash",wrong.get("bundleHash"));
    lot.set("scope",wrong.get("scope"));
    lot.set("revision",wrong.at("/model/revision"));
    var contract=new LotContract(new FrozenContractValidator(JSON));
    assertThatThrownBy(()->contract.binding(wrong,lot)).isInstanceOf(IllegalArgumentException.class);
    group.put("id","specific").putArray("when").addObject().put("field",key).putArray("in").add(row.get(key));
    bundle.withArray("groups").add(group);
    assertThat(LotGraph.group(bundle,row)).isEqualTo(group);
    ObjectNode padded=row.deepCopy();
    padded.put(key," "+row.get(key).textValue()+" ");
    assertThat(LotGraph.group(bundle,padded)).isEqualTo(bundle.at("/groups/0"));
    group.put("action","EXCLUDE");
    assertThat(LotGraph.group(bundle,padded)).isEqualTo(bundle.at("/groups/0"));
    assertThatThrownBy(()->LotGraph.group(bundle,row)).isInstanceOf(IllegalArgumentException.class);
    group.put("action","INCLUDE");
    assertThat(LotGraph.group(bundle,JSON.createObjectNode().put(key,"unmatched"))).isEqualTo(bundle.at("/groups/0"));
    bundle.withArray("groups").add(group.deepCopy().put("id","overlap"));
    assertThatThrownBy(()->LotGraph.group(bundle,row)).isInstanceOf(IllegalArgumentException.class);
    bundle.withArray("groups").remove(2);
    var values=JSON.createObjectNode();
    for(var leaf:bundle.get("include"))values.set(str(leaf.get("target"),"propertyIri"),row.get(str(leaf,"field")));
    var type=str(bundle.get("scope"),"typeCode");
    var a=item(row,type,"record",0,null,values);
    var paddedValues=values.deepCopy().put(str(bundle.at("/include/0/target"),"propertyIri"),padded.get(key).asText());
    ((ObjectNode)group.at("/when/0")).withArray("in").add(padded.get(key));
    var b=item(padded,type,"record",0,null,paddedValues);
    ((ObjectNode)a.payload().get("lotOccurrence")).put("group","specific");
    ((ObjectNode)b.payload().get("lotOccurrence")).put("group","specific").put("ordinal",1);
    ((ObjectNode)b.payload().get("sourceIdentity")).put("sourceObjectId","another");
    var closing=event(2).put("rows",2).put("represented",2);
    assertThatThrownBy(()->LotParts.build(List.of(a,b),Map.of(),bundle,closing))
        .isInstanceOf(LotGraph.Unresolved.class).hasMessage("MULTIPLE_MATCHES");
    ObjectNode missing=row.deepCopy();
    missing.putNull(key);
    var invalid=item(missing,type,"record",0,null,values);
    assertThatThrownBy(()->new LotGraph(bundle,closing).prepareIdentities(new ArrayList<>(List.of(invalid))))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test void csvCompositeKeyMustBeMinimalAfterUnicodeTrim(){
    var bundle=vector("esempi/bundle-liste");
    bundle.withArray("include").remove(2);
    var second=(ObjectNode)bundle.at("/include/1");
    second.remove("nativeList");
    ((ObjectNode)second.get("target")).put("role","IDENTITY");
    ((ObjectNode)bundle.at("/groups/0")).withArray("key").add("lista");
    var items=new ArrayList<LotGraph.Contribution>();
    for(var pair:List.of(List.of("A","X"),List.of("\u0085A\u00a0","Y"),List.of("B","\u2009X\u3000"))){
      var row=JSON.createObjectNode().put("sigla",pair.get(0)).put("lista",pair.get(1));
      var values=JSON.createObjectNode();
      for(var leaf:bundle.get("include"))values.set(str(leaf.get("target"),"propertyIri"),row.get(str(leaf,"field")));
      var c=item(row,str(bundle.get("scope"),"typeCode"),"record",0,null,values);
      ((ObjectNode)c.payload().get("lotOccurrence")).put("ordinal",items.size());
      items.add(c);
    }
    var closing=event(3).put("rows",3).put("represented",3);
    LotParts.build(items,Map.of(),bundle,closing);
    // sigla alone is now unique. The duplicate X still requires Unicode trim.
    ((ObjectNode)items.get(1).record()).put("sigla","C");
    ((ObjectNode)items.get(1).payload().get("canonicalPayload")).put(str(bundle.at("/include/0/target"),"propertyIri"),"C");
    assertThatThrownBy(()->LotParts.build(items,Map.of(),bundle,closing)).hasMessage("UDP_LOT_INVALID");
  }

  private void buildDecimalCsvKey(boolean composite){
    var bundle=vector("esempi/bundle-liste");
    bundle.withArray("include").remove(2);
    var weight=(ObjectNode)bundle.at("/include/1");
    weight.remove("nativeList");
    weight.put("field","peso").put("reader","DECIMAL_DOT_V1");
    ((ObjectNode)weight.get("target")).put("role","IDENTITY");
    var key=((ObjectNode)bundle.at("/groups/0")).putArray("key");
    if(composite)key.add("sigla");
    else ((ObjectNode)bundle.at("/include/0/target")).put("role","PROPERTY");
    key.add("peso");
    var items=new ArrayList<LotGraph.Contribution>();
    record Sample(String sigla,String peso,String canonical){}
    for(var sample:List.of(new Sample("X","1.0","1"),new Sample("Y","1.00","1"),new Sample("X","2","2"))){
      var row=JSON.createObjectNode().put("sigla",sample.sigla()).put("peso",sample.peso());
      var values=JSON.createObjectNode().put(str(bundle.at("/include/0/target"),"propertyIri"),sample.sigla());
      values.putObject(str(weight.get("target"),"propertyIri")).put("decimal",sample.canonical());
      var c=item(row,str(bundle.get("scope"),"typeCode"),"record",0,null,values);
      ((ObjectNode)c.payload().get("lotOccurrence")).put("ordinal",items.size());
      items.add(c);
    }
    var graph=new LotGraph(bundle,event(3).put("rows",3).put("represented",3));
    graph.prepareIdentities(items);
    graph.build(items);
  }

  @Test void decimalSpellingsAloneDoNotDistinguishCsvRows(){
    assertThatThrownBy(()->buildDecimalCsvKey(false)).hasMessage("MULTIPLE_MATCHES");
  }

  @Test void decimalSpellingsKeepCompositeCsvKeyNecessary(){
    buildDecimalCsvKey(true);
  }

  @Test void occurrenceDigestMatchesTheIndependentPythonVector(){
    var lot=vector("esempi/esito").get("lot");
    var b=vector("esempi/bundle-attesa");
    var at=new LotOccurrence(0,"all",List.of(),"ente",1);
    var row=at.row(lot,b);
    assertThat(row).isEqualTo("sha256:8e33edc3f9923217ac8801e699fb7e8e2ad5827142ed60508eaf98732d062fa4");
    assertThat(at.key(row)).isEqualTo("sha256:2db89bf08938db1786c63542b0e0d22cf502904810703f61a2bf2c0caaf3a73a");
    var escaped=read("{\"a/b\":\"flat\",\"a\":{\"b\":\"nested\"},\"/a/b\":\"csv\"}");
    assertThat(LotOccurrence.value(escaped,"/a~1b",List.of(),false).asText()).isEqualTo("flat");
    assertThat(LotOccurrence.value(escaped,"/a/b",List.of(),false).asText()).isEqualTo("nested");
    assertThat(LotOccurrence.value(escaped,"/a/b",List.of(),true).asText()).isEqualTo("csv");
  }

  @Test void visibleScopedReferentResolvesOnlyAUniqueMatch(){
    var b=vector("esempi/bundle-attesa");
    var hop=(ObjectNode)b.at("/nodes/0/path/0");
    hop.put("identityScope","synthetic:authority").putArray("key").add("/codice");
    ((ObjectNode)b.at("/projections/1")).put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
    ((ObjectNode)b.at("/include/2/target")).put("node","record");
    var row=read("{\"sigla\":\"A\",\"codice\":\"01\"}");
    var p=item(row,"MOD","record",0,null,JSON.createObjectNode()
        .put(str(b.at("/include/0/target"),"propertyIri"),"A").put(str(b.at("/include/2/target"),"propertyIri"),"01"));
    var child=item(row,"ente1","ente",1,null,JSON.createObjectNode());
    var source=new LotGraph(b,event(2));
    var all=new ArrayList<>(List.of(p,child));
    source.prepareIdentities(all);
    String digest=source.build(all).get("stableKeys").fieldNames().next();
    assertThatThrownBy(()->LotParts.build(List.of(p),Map.of(),b,event(1))).hasMessage("NO_MATCH");
    var late=new LotGraph(b,event(1));
    late.available(digest,child.urban(),"generation-a");
    assertThat(late.build(List.of(p)).get("dependencies").get(child.urban().toString()).textValue()).isEqualTo("generation-a");
    var ambiguous=new LotGraph(b,event(1));
    ambiguous.available(digest,child.urban(),"generation-a");
    ambiguous.available(digest,UUID.randomUUID(),"generation-b");
    assertThatThrownBy(()->ambiguous.build(List.of(p))).hasMessage("MULTIPLE_MATCHES");
  }
}
