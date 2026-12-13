package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotDeltaFixture.*;
import static it.comune.trieste.ouf.udp.LotDeltaGraph.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.context.NestedTestConfiguration;

class LotDeltaGraphTest {
  private static void held(Receipt receipt){
    assertEquals("HELD",receipt.status());
    assertTrue(receipt.snapshotRequired());
    assertFalse(receipt.differences().isEmpty());
  }

  @Test void updateDeleteRebindsUnchangedRootAndExportsTwoIndependentIndexes() throws Exception {
    for(var schema:List.of("alfa","beta")){
      var f=new LotDeltaFixture(schema);
      var before=hash(f.originals);
      var result=new LotDeltaGraph(f.base,f.profile).compare(f.delta,f.snapshot);
      assertEquals("EQUIVALENT",result.status());
      assertFalse(result.snapshotRequired());
      assertEquals(List.of(),result.differences());
      assertEquals(hash(schema),result.schemaHash());
      assertEquals(before,hash(f.originals));
      assertEquals(2,result.indexes().size());
      var first=result.indexes().getFirst();
      assertEquals(10,first.size());
      assertEquals("REBUILT",str(first,"mode"));
      assertEquals("FULL_SNAPSHOT",str(result.indexes().getLast(),"mode"));
      // Both schemas rebind a -> c. Beta also resolves one concept and retains an unresolved review.
      assertEquals("alfa".equals(schema)
          ?"sha256:7dd8be2085c6e6ff9ac64d0c45ca499c0980193310f2d2c4947671e1cf190699"
          :"sha256:e67867c794cb8e21c8e6d6f0f4dce4def56d2a69504801b889cf41ee511de0f4",str(first,"graphHash"));
      if("alfa".equals(schema))
        assertEquals("sha256:1d6ece440ac19c4350c9df87d9ed8e82ecfa5af6599fa5f3142a94404a38a818",str(first,"rowsHash"));
      assertEquals(hash(List.of(List.of("b",2))),str(first,"tombstonesHash"));
      for(String field:List.of("outcomeHash","handoffsHash","lineageHash"))
        assertNotEquals(str(result.origins().getFirst(),field),str(result.origins().getLast(),field));
      var dir=Files.createDirectories(Path.of("target","lot-exchange","delta"));
      var file=dir.resolve(schema+".json");
      Files.write(file,JSON.writeValueAsBytes(result));
      assertEquals(hash(result),hash(decode(Files.readAllBytes(file))));
    }
  }

  private static Run reissue(LotDeltaFixture f){
    var inputs=f.snapshot.inputs();
    return evidence(f.profile,f.bundle,(ObjectNode)f.snapshot.event(),inputs,inputs,false);
  }

  @Test void snapshotRejectsReissuedEvents() throws Exception {
    var f=new LotDeltaFixture("alfa");
    for(var i:f.snapshot.inputs()){
      ((ObjectNode)i.payload().get("apiObservation")).put("kind","EVENT").putNull("generation").putNull("snapshotAt");
      ((ObjectNode)i.payload().get("changeRepresentation")).remove("eventSequence");
    }
    held(new LotDeltaGraph(f.base,f.profile).compare(f.delta,reissue(f)));
  }

  @Test void snapshotRejectsSupersededGeneration() throws Exception {
    var f=new LotDeltaFixture("alfa");
    for(var i:f.snapshot.inputs()){
      ((ObjectNode)i.payload().get("apiObservation")).put("generation",1);
      ((ObjectNode)i.payload().get("changeRepresentation")).put("eventSequence",1);
    }
    held(new LotDeltaGraph(f.base,f.profile).compare(f.delta,reissue(f)));
    var stale=new Profile(f.profile.profileHash(),f.profile.scopeId(),f.profile.epoch(),f.profile.rendering(),
        1,f.profile.snapshotAt());
    var inputs=f.snapshot.inputs();
    var replay=evidence(stale,f.bundle,(ObjectNode)f.snapshot.event(),inputs,inputs,false);
    held(new LotDeltaGraph(f.base,stale).compare(f.delta,replay));
  }

  @Test void snapshotTimeIsPinnedAndGenerationIsIndependentOfSequence() throws Exception {
    var f=new LotDeltaFixture("alfa");
    var profile=new Profile(f.profile.profileHash(),f.profile.scopeId(),f.profile.epoch(),f.profile.rendering(),
        7,f.profile.snapshotAt());
    var inputs=f.snapshot.inputs();
    for(var i:inputs){
      ((ObjectNode)i.payload().get("apiObservation")).put("generation",7);
      ((ObjectNode)i.payload().get("changeRepresentation")).put("eventSequence",7);
    }
    var graph=new LotDeltaGraph(f.base,profile);
    var snapshot=evidence(profile,f.bundle,(ObjectNode)f.snapshot.event(),inputs,inputs,false);
    assertEquals("EQUIVALENT",graph.compare(f.delta,snapshot).status());
    for(var i:inputs)((ObjectNode)i.payload().get("apiObservation")).put("snapshotAt","2026-01-15T09:02:00Z");
    held(graph.compare(f.delta,evidence(profile,f.bundle,(ObjectNode)f.snapshot.event(),inputs,inputs,false)));
  }

  @Test void candidateCannotChangeInstalledAdapterEvenWithFreshManifest() throws Exception {
    var f=new LotDeltaFixture("alfa");
    ((ObjectNode)f.snapshot.inputs().getFirst().payload().get("contractRefs")).put("adapterProfileRef","other");
    held(new LotDeltaGraph(f.base,f.profile).compare(f.delta,reissue(f)));
  }

  @Test void bothCandidatesRequirePublicationProvenanceAndRelationshipLabels() throws Exception {
    var f=new LotDeltaFixture("alfa");
    var strict=new LotPromotion.PublicationChecks(f.base.publication().bundle(),Set.of("ANONYMOUS"));
    var base=new Base(f.bundle,f.base.head(),f.base.document(),f.base.items(),Set.of(),List.of(),strict);
    held(new LotDeltaGraph(base,f.profile).compare(f.delta,f.snapshot));
    var inputs=f.delta.inputs();
    ((ObjectNode)inputs.getLast().payload()).putObject("propertyProvenance").put("version",1)
        .putObject("row").putObject("consultedOn").put("value","2026-01-15").put("sourceField","/unpublished");
    var all=new ArrayList<>(inputs);
    all.add(f.originals.getFirst());
    var forged=evidence(f.profile,f.bundle,(ObjectNode)f.delta.event(),inputs,all,true);
    held(new LotDeltaGraph(f.base,f.profile).compare(forged,f.snapshot));
  }

  @Test void normalizedRowsUseMappedCellsExactDecimalsAndOmitMissingValues() throws Exception {
    var f=new LotDeltaFixture("beta");
    var receipt=new LotDeltaGraph(f.base,f.profile).compare(f.delta,f.snapshot);
    assertEquals("EQUIVALENT",receipt.status());
    var a=read("""
        {"/code":"A","/lat":"45","/ref":"B","/tono":"urn:test:blue",
         "/lon":{"type":"Point","coordinates":[{"decimal":"13.123456789012345678"},{"decimal":"45"}]}}
        """);
    var c=read("""
        {"/code":"B","/lat":"45",
         "/lon":{"type":"Point","coordinates":[{"decimal":"13.123456789012345678"},{"decimal":"45"}]}}
        """);
    assertEquals(" A ",f.originals.getFirst().raw().at("/properties/code").asText());
    var expected=hash(List.of(List.of("a",1,hash(a)),List.of("c",2,hash(c))));
    for(var index:receipt.indexes())assertEquals(expected,str(index,"rowsHash"));
  }

  @Test void unchangedRowNeedsIndividualObligationEvidence() throws Exception {
    var f=new LotDeltaFixture("alfa");
    var graph=new LotDeltaGraph(f.base,f.profile);
    assertEquals("EQUIVALENT",graph.compare(f.delta,f.snapshot).status());
    var proofs=new ArrayList<>(f.delta.coverage());
    var a=proofs.getFirst();
    assertEquals("a",a.key());
    assertEquals(2,a.refs().size());
    proofs.set(0,new Coverage(a.key(),a.revision(),a.runId(),a.lineageId(),a.itemSha256(),a.refs().subList(1,2)));
    ObjectNode forged=f.delta.evidence().deepCopy();
    forged.put("coverageProofHash",hash(proofs));
    held(graph.compare(new Run(f.delta.event(),f.delta.inputs(),forged,f.delta.rules(),proofs),f.snapshot));
    proofs.set(0,f.snapshot.coverage().getFirst());
    forged.put("coverageProofHash",hash(proofs));
    held(graph.compare(new Run(f.delta.event(),f.delta.inputs(),forged,f.delta.rules(),proofs),f.snapshot));
  }

  @Test void reviewCannotMoveToAnotherValidLineage() throws Exception {
    var f=new LotDeltaFixture("beta");
    var graph=new LotDeltaGraph(f.base,f.profile);
    assertEquals("EQUIVALENT",graph.compare(f.delta,f.snapshot).status());
    var wrong=f.snapshot.inputs().getFirst().payload();
    ((ObjectNode)f.snapshot.event().at("/reviews/0")).set("lineageId",wrong.get("lineageId"));
    held(graph.compare(f.delta,reissue(f)));
  }

  @Test void reviewReferencesMustResolveToTheOwnerEvidence() throws Exception {
    for(String ref:List.of("originalRef","distinctRef")){
      var f=new LotDeltaFixture("beta");
      ((ObjectNode)f.snapshot.event().at("/reviews/0")).put(ref,"synthetic:foreign");
      held(new LotDeltaGraph(f.base,f.profile).compare(f.delta,reissue(f)));
    }
  }

  @Test void ambiguousOrDeletedReferentAndRetryNeverReusePreviousGraph() throws Exception {
    var f=new LotDeltaFixture("alfa");
    var graph=new LotDeltaGraph(f.base,f.profile);
    var success=graph.compare(f.delta,f.snapshot);
    var ambiguous=graph.compare(f.run(true,false,"B"),f.run(false,false,"B"));
    held(ambiguous);
    assertEquals(List.of("MULTIPLE_MATCHES"),ambiguous.differences());
    var missing=graph.compare(f.run(true,true,"C"),f.run(false,true,"C"));
    held(missing);
    assertEquals(List.of("NO_MATCH"),missing.differences());
    assertEquals(success,new LotDeltaGraph(f.base,f.profile).compare(f.delta,f.snapshot));
  }

  @Test void fullSnapshotCannotBeDerivedByOmissionOrByReplayingDelta() throws Exception {
    var f=new LotDeltaFixture("alfa");
    var graph=new LotDeltaGraph(f.base,f.profile);
    held(graph.compare(f.delta,f.delta));
    held(graph.compare(new Run(f.delta.event(),List.of(f.delta.inputs().getLast()),f.delta.evidence(),f.delta.rules(),f.delta.coverage()),f.snapshot));
    held(graph.compare(f.delta,new Run(f.snapshot.event(),f.snapshot.inputs().subList(1,3),f.snapshot.evidence(),f.snapshot.rules(),f.snapshot.coverage())));
    var retired=new Base(f.bundle,f.base.head(),f.base.document(),f.base.items(),Set.of("c"),List.of(),f.base.publication());
    held(new LotDeltaGraph(retired,f.profile).compare(f.delta,f.snapshot));
    var absence=f.run(false,true,"B");
    ((ObjectNode)absence.inputs().get(1).payload().get("apiObservation")).put("kind","ABSENCE");
    held(graph.compare(f.delta,evidence(f.profile,f.bundle,(ObjectNode)absence.event(),absence.inputs(),absence.inputs(),false)));
    ((ObjectNode)f.delta.inputs().getFirst().raw()).put("revision",1);
    held(graph.compare(f.delta,f.snapshot));
  }

  @Test void rawManifestLineageAndQualityAreIndependentBarriers() throws Exception {
    var f=new LotDeltaFixture("beta");
    var graph=new LotDeltaGraph(f.base,f.profile);
    held(graph.compare(f.delta,new Run(f.snapshot.event(),f.snapshot.inputs(),f.snapshot.evidence(),List.of(),f.snapshot.coverage())));
    for(String field:List.of("status","handoffsHash","lineageHash","rowsHash","tombstonesHash",
        "coverageProofHash","reviewSourcesHash","snapshotGeneration","snapshotAt",
        "measuresHash","coverageHash","scopeId","profileHash","outcomeHash")){
      ObjectNode invalid=f.snapshot.evidence().deepCopy();
      invalid.remove(field);
      held(graph.compare(f.delta,new Run(f.snapshot.event(),f.snapshot.inputs(),invalid,f.snapshot.rules(),f.snapshot.coverage())));
    }
    ((ObjectNode)f.snapshot.inputs().getFirst().raw().get("properties")).put("ref","C");
    held(graph.compare(f.delta,f.snapshot));
    var other=f.run(false,true,"B");
    ((ObjectNode)other.inputs().getFirst().payload()).put("lineageId",id("wrong").toString());
    held(graph.compare(f.delta,other));
    other=f.run(false,true,"B");
    ((ObjectNode)other.event().at("/measures/0")).put("missing",7);
    var drift=evidence(f.profile,f.bundle,(ObjectNode)other.event(),other.inputs(),other.inputs(),false);
    var result=graph.compare(f.delta,drift);
    held(result);
    assertTrue(result.differences().contains("measuresHash"));
  }

  @Test void externalTargetsMustBeUniqueAndBoundToTheCurrentVisibleHash() throws Exception {
    var f=new LotDeltaFixture("alfa",true);
    var key=hash(List.of("Reference","urn:test:Office","remote",List.of(List.of("IDENTITY","B"))));
    var target=new External(key,id("remote"),hash("visible-1"));
    var moved=new External(key,id("remote"),hash("visible-2"));
    var duplicate=new External(key,id("other"),hash("visible-3"));
    var missing=new LotDeltaGraph(f.base,f.profile).compare(f.delta,f.snapshot);
    held(missing);
    assertEquals(List.of("NO_MATCH"),missing.differences());
    var ambiguous=withExternal(f,List.of(target,duplicate));
    held(ambiguous);
    assertEquals(List.of("MULTIPLE_MATCHES"),ambiguous.differences());
    for(var version:List.of(target,moved)){
      var result=withExternal(f,List.of(version));
      assertEquals("EQUIVALENT",result.status());
      assertEquals(hash(Map.of(key,version.visible())),result.comparisons().getFirst().get("dependencies"));
    }
  }

  @Test void equalCountsCannotHideGeometryOrAccessLabelDrift() throws Exception {
    var f=new LotDeltaFixture("beta");
    var inputs=f.snapshot.inputs();
    var row=inputs.getLast();
    ((ObjectNode)row.raw().get("properties")).put("lat","46");
    ((ObjectNode)row.payload().get("apiObservation")).put("itemSha256",ApiObservation.itemHash((ObjectNode)row.raw()));
    ((ObjectNode)row.payload().get("canonicalPayload")).put("urn:test:lat","46");
    ((ObjectNode)row.payload().at("/canonicalPayload/urn:test:lon/coordinates/1")).put("decimal","46");
    ((com.fasterxml.jackson.databind.node.ArrayNode)row.payload().get("dataAccessLabels")).addObject().put("labelId","ANONYMOUS");
    var changed=evidence(f.profile,f.bundle,(ObjectNode)f.snapshot.event(),inputs,inputs,false);
    var result=new LotDeltaGraph(f.base,f.profile).compare(f.delta,changed);
    held(result);
    assertTrue(result.differences().containsAll(List.of("graphHash","objects","geometries","visibility","rowsHash")));
    assertFalse(result.differences().contains("aggregates"));
  }

  private static Receipt withExternal(LotDeltaFixture f,List<External> targets){
    var base=new Base(f.bundle,f.base.head(),f.base.document(),f.base.items(),Set.of(),targets,f.base.publication());
    return new LotDeltaGraph(base,f.profile).compare(f.delta,f.snapshot);
  }

  @Test void reversedIndexCorruptionWithSameCountIsRejected() throws Exception {
    var f=new LotDeltaFixture("beta");
    var items=new ArrayList<>(f.base.items());
    var event=read("""
        {"status":"COMPLETE","rows":3,"represented":3,"handoffCount":3,"reviews":[],"measures":[]}
        """);
    ((ObjectNode)event).put("outcomeHash",str(f.base.head(),"outcomeHash")).set("lot",f.lot);
    var graph=new LotGraph(f.bundle,event);
    graph.prepareIdentities(items);
    var doc=graph.build(items);
    doc.set("datatypes",f.base.document().get("datatypes"));
    var roots=Map.of(0L,"a",1L,"b",2L,"c");
    var projection=LotDeltaProjection.project(doc,items,roots,List.of());
    assertNotEquals(hash(List.of()),projection.get("inverse"));
    var inverse=(com.fasterxml.jackson.databind.node.ArrayNode)doc.at("/inverse/0");
    inverse.set(2,JSON.getNodeFactory().textNode(items.getLast().urban().toString()));
    assertEquals(doc.get("edges").size(),doc.get("inverse").size());
    assertThrows(IllegalArgumentException.class,()->LotDeltaProjection.project(doc,items,roots,List.of()));
  }

  @Test void staleBaseIncompatibleSchemaEpochAndUnsupportedModesFailClosed() throws Exception {
    var f=new LotDeltaFixture("alfa");
    var graph=new LotDeltaGraph(f.base,f.profile);
    var epoch=new Profile(PROFILE.profileHash(),f.profile.scopeId(),"other","1",2,f.profile.snapshotAt());
    held(new LotDeltaGraph(f.base,epoch).compare(f.delta,f.snapshot));
    for(String mode:List.of("DELTA_PATCH","PROPERTY_EVENTS")){
      var b=f.bundle.deepCopy().put("changeRepresentationProfile",mode);
      var incompatible=new Base(b,f.base.head(),f.base.document(),f.base.items(),Set.of(),List.of(),f.base.publication());
      held(new LotDeltaGraph(incompatible,f.profile).compare(f.delta,f.snapshot));
    }
    var changed=f.base.head().deepCopy();
    ((ObjectNode)changed).put("sequenceNo",2);
    held(new LotDeltaGraph(new Base(f.bundle,changed,f.base.document(),f.base.items(),Set.of(),List.of(),f.base.publication()),f.profile)
        .compare(f.delta,f.snapshot));
    ((ObjectNode)f.bundle.get("source")).put("mode","CSV");
    held(graph.compare(f.delta,f.snapshot));
  }

  @Test void absentFalseAndIncompleteSwitchesNeverReadTheHead(){
    var head=org.mockito.Mockito.mock(LotHead.class);
    var settings=new MockEnvironment();
    var proof=new LotDeltaProof(null,null,head,null,null,settings);
    for(String flag:List.of("OUF_PERIODIC_V_QUALIFICATION","ouf.udp.deferred-visibility.delta-proof-enabled",
        "ouf.udp.deferred-visibility.periodic-enabled","ouf.udp.deferred-visibility.enabled")){
      held(proof.qualify(null,PROFILE,null,null));
      settings.setProperty(flag,"false");
      held(proof.qualify(null,PROFILE,null,null));
      settings.setProperty(flag,"true");
    }
    org.mockito.Mockito.verifyNoInteractions(head);
    held(proof.qualify(null,PROFILE,null,null));
    org.mockito.Mockito.verify(head).enabled();
    org.mockito.Mockito.verifyNoMoreInteractions(head);
  }

  @Nested
  @NestedTestConfiguration(NestedTestConfiguration.EnclosingConfiguration.OVERRIDE)
  @EnabledIfEnvironmentVariable(named="OUF_UDP_DB_URL",matches=".+")
  class Postgres extends LotDeltaPostgres {}
}
