package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataFiles.Format;
import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import java.util.*;
import java.io.*;
import java.security.MessageDigest;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

class OpenDataObjectTest extends OpenDataFixture {
  static final String ORIGIN="https://p.invalid/opendata";
  static final UUID ID=UUID.fromString("00000000-0000-4000-8000-000000000010");
  static OpenDataConfig enabled(){
    return config(Map.of("object-url-enabled","true","public-base-url",ORIGIN));
  }
  static ObjectNode request(){
    var draft=draft(TEXT).put("name","gruppo-a");
    ((ObjectNode)draft.at("/columns/0")).put("header","etichetta");
    return draft;
  }
  @Test void csvMatchesContractBytes() throws Exception {
    var csv=new ByteArrayOutputStream();
    var ttl=new ByteArrayOutputStream();
    var json=new ByteArrayOutputStream();
    var files=new OpenDataFiles(enabled(),rule(request()),table(Map.of(TEXT,STRING)));
    files.write(List.of(row(ID,Map.of(TEXT,one("Alfa")))),1,0,
        Map.of(Format.csv,csv,Format.ttl,ttl,Format.jsonld,json));
    try(var in=getClass().getResourceAsStream("/c-object.csv")){
      var expected=in.readAllBytes();
      assertEquals("079d425012310836cd00a8888436496a8feffe230788552ab97a0637abbdba6c",
          HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(expected)));
      assertArrayEquals(expected,csv.toByteArray());
    }
    var off=config(Map.of("public-base-url",ORIGIN));
    var oldCsv=new ByteArrayOutputStream();
    var oldTtl=new ByteArrayOutputStream();
    var oldJson=new ByteArrayOutputStream();
    new OpenDataFiles(off,rule(request()),table(Map.of(TEXT,STRING)))
        .write(List.of(row(ID,Map.of(TEXT,one("Alfa")))),1,0,
            Map.of(Format.csv,oldCsv,Format.ttl,oldTtl,Format.jsonld,oldJson));
    assertArrayEquals(("id,etichetta\r\n"+ID+",Alfa\r\n").getBytes(java.nio.charset.StandardCharsets.UTF_8),oldCsv.toByteArray());
    assertArrayEquals(oldTtl.toByteArray(),ttl.toByteArray());
    assertArrayEquals(oldJson.toByteArray(),json.toByteArray());
    assertTrue(ttl.toString().contains(ORIGIN+"/gruppo-a#"+ID));
  }

  @Test void onlyPublishableRowsReceiveUrlsAndOversizeIsNeverTruncated() throws Exception {
    var config=enabled();
    var schema=table(Map.of(TEXT,STRING,CODE,CONTROLLED));
    var selection=new OpenDataSelection(rule(draft(TEXT,CODE)),schema,config);
    var row=row(ID,Map.of(TEXT,one(TAX)));
    var warned=selection.select(row);
    assertEquals(OpenDataSelection.Part.FILE,warned.part());
    assertEquals(selection.objectPrefix+ID,selection.distribution(ID,warned,List.of(TAX)).getFirst());
    assertEquals(List.of("id","object_url","text","code","code_uri","code_fino_al"),selection.headers);
    var draft=draft(TEXT);
    draft.withArray("rows").addObject().put("id",ID.toString()).put("valueHash",warned.valueHash()).put("publish",false);
    var out=new OpenDataSelection(rule(draft),schema,config).select(row);
    assertEquals(OpenDataSelection.Part.OUT,out.part());
    assertEquals("",selection.distribution(ID,out,List.of(TAX)).getFirst());
    var source=mock(OpenDataSource.class);
    when(source.data()).thenReturn(new Visibility.DataSet("p","r",JSON.createObjectNode()));
    var state=new OpenDataState(new LotServing(null),config);
    var visible=row(ID,Map.of(TEXT,one("Alfa")));
    var result=selection.select(visible);
    try(var projection=new OpenDataProjection(state,source,selection)){
      var cells=List.of(ID.toString(),selection.objectPrefix+ID,"x".repeat(LotServing.PAGE_BYTES),"","","");
      assertEquals(LotServing.ROW_TOO_LARGE,assertThrows(IllegalArgumentException.class,
          ()->projection.add(visible,result,cells)).getMessage());
    }
  }

  @Test void previewAndObjectAreTheSameProjection() throws Exception {
    var config=enabled();
    var schema=table(Map.of(TEXT,STRING,PRIVATE,new OpenDataTable.Field("string",false,null)));
    var rule=rule(request().put("name","gruppo-b"));
    var variant=new OpenDataSelection(rule,schema,config,"gruppo-a");
    var row=row(ID,Map.of(TEXT,one("Alfa"),PRIVATE,one("reserved")));
    var result=variant.select(row);
    var old=new OpenDataSelection(rule,schema,CONFIG);
    assertEquals(old.select(row).valueHash(),result.valueHash());
    var line=OpenDataFiles.line(ID.toString(),result,rule,schema);
    var values=variant.distribution(ID,result,OpenDataParts.line(OpenDataParts.cells(line,rule,schema),rule,schema,variant.chosen));
    var preview=decode(CsvDifferencesTest.sample("c-preview"));
    assertEquals(preview.get("header"),JSON.valueToTree(variant.headers));
    assertEquals(preview.at("/items/0/values"),JSON.valueToTree(values));
    assertEquals("",variant.distribution(ID,null,values).getFirst());
    var link=new OpenDataProjection.LinkUrl("https://v.invalid/r",ORIGIN+"/gruppo-c/oggetti/00000000-0000-4000-8000-000000000011");
    var cells=new ArrayList<>(values);
    cells.addFirst(ID.toString());
    assertEquals(decode(CsvDifferencesTest.sample("c-object")),
        OpenDataProjection.document(ORIGIN+"/gruppo-b",variant.headers,cells,List.of(link,link)));
    var doc=decode(CsvDifferencesTest.sample("c-object"));
    var targets=JSON.createObjectNode().put(link.url(),"edition");
    assertEquals(doc,decode(OpenDataPublic.filtered(doc.deepCopy(),targets,Set.of(link.url()))));
    var withdrawn=decode(OpenDataPublic.filtered(doc.deepCopy(),targets,Set.of()));
    assertTrue(withdrawn.get("links").isEmpty());
    assertEquals(doc.get("fields"),withdrawn.get("fields"));
    var reserved=request();
    ((ObjectNode)reserved.at("/columns/0")).put("header","object_url");
    assertDoesNotThrow(()->new OpenDataSelection(rule(reserved),schema,CONFIG));
    assertEquals("OPEN_DATA_RESERVED_HEADER",assertThrows(IllegalArgumentException.class,
        ()->new OpenDataSelection(rule(reserved),schema,config)).getMessage());
    for(String name:List.of("","catalogo","ente","ufficio","x--y","É","a".repeat(81)))
      assertFalse(OpenDataRule.slug(name));
    for(String origin:List.of("http://p.invalid/opendata",ORIGIN+"/",ORIGIN+"?x",ORIGIN+"#y"))
      assertThrows(RuntimeException.class,()->config(Map.of("object-url-enabled","true","public-base-url",origin)));
    assertThrows(RuntimeException.class,()->config(Map.of("object-url-enabled","true","enabled","false","public-base-url",ORIGIN)));
  }

  @Test void routeChecksHeadAndNeverReturnsCachedContent() throws Exception {
    var config=config(Map.of("tenant","t1","object-url-enabled","true","public-base-url",ORIGIN));
    var state=new OpenDataState(new LotServing(null),config);
    var rows=new OpenDataRows(new TransactionTemplate(mock(PlatformTransactionManager.class)),state,null,null,null);
    var api=spy(new OpenDataPublic(rows,null));
    var expected=CsvDifferencesTest.sample("c-object");
    doReturn(expected).when(api).object("gruppo-a",ID);
    var mvc=MockMvcBuilders.standaloneSetup(api).build();
    var path=OpenDataPublic.PREFIX+"/gruppo-a/oggetti/"+ID;
    for(var method:List.of(get(path),head(path))){
      var res=mvc.perform(method.header("Range","bytes=0-1").header("If-None-Match","*")).andReturn().getResponse();
      assertEquals(200,res.getStatus());
      assertEquals("no-store",res.getHeader("Cache-Control"));
      assertEquals("nosniff",res.getHeader("X-Content-Type-Options"));
      assertEquals("*",res.getHeader("Access-Control-Allow-Origin"));
      assertNull(res.getHeader("ETag"));
      assertNull(res.getHeader("Last-Modified"));
      assertEquals(expected.length,res.getContentLength());
    }
    assertEquals(0,mvc.perform(head(path)).andReturn().getResponse().getContentAsByteArray().length);
    assertArrayEquals(expected,mvc.perform(get(path)).andReturn().getResponse().getContentAsByteArray());
    assertEquals(400,mvc.perform(get(path+"?x=1")).andReturn().getResponse().getStatus());
    assertEquals(400,mvc.perform(get(path).content("x")).andReturn().getResponse().getStatus());
    assertEquals(405,mvc.perform(post(path)).andReturn().getResponse().getStatus());
    doThrow(LotServing.invisible()).when(api).object("gruppo-a",ID);
    for(String bad:List.of(path,path+"/x",path+"0",path.replace("gruppo-a","ente"),path.replace("0000","AAAA"))){
      var res=mvc.perform(get(bad)).andReturn().getResponse();
      assertEquals(404,res.getStatus());
      assertEquals("Pagina o file non trovato.",res.getContentAsString());
    }
    doThrow(PublicationAccessFailure.network()).when(api).object("gruppo-a",ID);
    var wait=mvc.perform(get(path)).andReturn().getResponse();
    assertEquals(503,wait.getStatus());
    assertEquals("5",wait.getHeader("Retry-After"));
    assertEquals(0,wait.getContentAsByteArray().length);
  }
}
