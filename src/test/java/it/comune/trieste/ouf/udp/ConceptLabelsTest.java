package it.comune.trieste.ouf.udp;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static it.comune.trieste.ouf.udp.LotContract.JSON;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class ConceptLabelsTest {
  @Test void usesOnlyPreferredLabelsWithTheirActualLanguage(){
    var concept=JSON.createObjectNode();
    var labels=concept.putArray("labels");
    labels.addObject().put("kind","ALT").put("language","it").put("text","Alias");
    assertNull(CodelistValueVerifier.preferred(concept,"de"));
    labels.addObject().put("kind","PREF").put("language","en").put("text","Lake");
    labels.addObject().put("kind","PREF").put("language","de").put("text","See");
    assertEquals(Map.of("language","de","text","See"),CodelistValueVerifier.preferred(concept,"de"));
    labels.addObject().put("kind","PREF").put("language","it").put("text","Lago");
    assertEquals(Map.of("language","it","text","Lago"),CodelistValueVerifier.preferred(concept,"de"));
  }

  @Test void localEditionFollowsPropertyAccessOnBothReads(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir)
      throws Exception {
    var bundle=CodelistValueVerifierTest.installed(CodelistValueVerifierTest.vector("10-"),dir);
    var db=CsvColumnAccessTest.database();
    var query=mock(org.springframework.jdbc.core.simple.JdbcClient.MappedQuerySpec.class);
    when(db.sql("query").query(String.class)).thenReturn(query);
    when(query.optional()).thenReturn(Optional.of(bundle.toString()));
    var serving=new LotServing(db);
    var auth=mock(ServingAuthorizationContext.class);
    when(auth.principalType()).thenReturn("HUMAN");
    when(auth.tenantId()).thenReturn("t1");
    var denied=new HashSet<String>();
    when(auth.permits(anyString(),anyString(),any(),anyString(),anyMap())).thenAnswer(call->
        !denied.contains(call.<Map<String,String>>getArgument(4).get("propertyIri")));
    String p="urn:ouf:test:p",iri="urn:ouf:test:k1";
    var body=JSON.createObjectNode().put("handoffId","h");
    body.putArray("labels").addObject().put("labelId","OPEN");
    body.putObject("properties").put(p,iri).put("plain",iri);
    body.putObject("datatypes").put(p,"iri").put("plain","string");
    body.putObject("conceptStatus").put(p,"resolved").put("missing","unresolved");
    var row=CsvColumnAccessTest.row(body);
    row.put("bundle_ref","b");
    row.put("concept_node","record");
    row.put("_policy_source","src1");
    var enabled=new ConceptLabels(db,new CodelistIndexCache(dir.toString(),true));
    for(String cap:List.of("urban.object.read","urban.object.search")){
      denied.clear();
      serving.concepts=null;
      var legacy=serving.project(row,cap,auth);
      assertFalse(legacy.containsKey("conceptLabels"));
      serving.concepts=enabled;
      var response=serving.project(row,cap,auth);
      assertEquals(Map.of(p,Map.of("language","it","text","T1")),response.remove("conceptLabels"));
      assertArrayEquals(JSON.writeValueAsBytes(legacy),JSON.writeValueAsBytes(response));
      assertEquals(Map.of(p,iri,"plain",iri),response.get("properties"));
      denied.add(p);
      var filtered=serving.project(row,cap,auth);
      assertFalse(filtered.containsKey("conceptLabels"));
      assertEquals(Map.of("plain",iri),filtered.get("properties"));
    }
    denied.clear();
    // The label is optional: a missing or damaged index never hides the data.
    var broken=dir.resolve("broken");
    java.nio.file.Files.createDirectory(broken);
    for(int damaged=0;damaged<2;damaged++){
      if(damaged==1)try(var files=java.nio.file.Files.list(dir)){
        for(var file:files.filter(f->f.toString().endsWith(".json")).toList())
          java.nio.file.Files.writeString(broken.resolve(file.getFileName()),"{}");
      }
      serving.concepts=new ConceptLabels(db,new CodelistIndexCache(broken.toString(),true));
      var plain=serving.project(row,"urban.object.read",auth);
      assertFalse(plain.containsKey("conceptLabels"));
      assertEquals(Map.of(p,iri,"plain",iri),plain.get("properties"));
    }
    serving.concepts=enabled;
    body.withObject("/conceptStatus").put(p,"unresolved");
    row.put("lot_body",body.toString());
    when(query.optional()).thenReturn(Optional.empty(),Optional.of("recovered"),Optional.of(bundle.toString()));
    assertFalse(serving.project(row,"urban.object.read",auth).containsKey("conceptLabels"));
    var recovered=serving.project(row,"urban.object.read",auth);
    assertEquals(Map.of(p,Map.of("language","it","text","T1")),recovered.get("conceptLabels"));
    verify(db.sql("query")).param("b","recovered");
  }

  @Test void pageIncludesLabelBytesAndResumesAfterLastReturnedObject() throws Exception {
    var db=CsvColumnAccessTest.database();
    when(db.sql("query").query()).thenReturn(mock(org.springframework.jdbc.core.simple.JdbcClient.ResultQuerySpec.class));
    var service=new GovernedServingService(db,JSON,null);
    var lots=mock(LotServing.class);
    ReflectionTestUtils.setField(service,"lots",lots);
    service.concepts=mock(ConceptLabels.class);
    var auth=mock(ServingAuthorizationContext.class);
    when(auth.tenantId()).thenReturn("tenant");
    var a=new UUID(0,1);
    var b=new UUID(0,2);
    var rows=List.of(Map.<String,Object>of("urban_object_id",a,"lot_body","{}"),
        Map.<String,Object>of("urban_object_id",b,"lot_body","{}"));
    when(lots.search("type",null,4,null,auth)).thenReturn(rows);
    for(var row:rows)when(lots.project(row,"urban.object.search",auth)).thenReturn(Map.of(
        "urbanObjectId",row.get("urban_object_id"),"properties",Map.of("p","urn:x"),
        "conceptLabels",Map.of("p",Map.of("language","it","text","\u00e0".repeat(800000)))));
    var page=service.search("type",2,null,auth);
    assertEquals(1,page.items().size());
    assertTrue(JSON.writeValueAsBytes(page).length<=3*1024*1024);
    assertNotEquals(a.toString(),new String(Base64.getUrlDecoder().decode(page.nextCursor())));
    when(lots.search("type",a,4,null,auth)).thenReturn(rows.subList(1,2));
    var last=service.search("type",2,page.nextCursor(),auth);
    assertEquals(b,last.items().getFirst().get("urbanObjectId"));
    assertNull(last.nextCursor());
    when(lots.project(rows.getFirst(),"urban.object.search",auth)).thenReturn(Map.of(
        "urbanObjectId",a,"properties",Map.of("p","urn:x"),
        "conceptLabels",Map.of("p",Map.of("language","it","text","x".repeat(3*1024*1024)))));
    var error=assertThrows(org.springframework.web.server.ResponseStatusException.class,
        ()->service.search("type",2,null,auth));
    assertEquals(413,error.getStatusCode().value());
  }
}
