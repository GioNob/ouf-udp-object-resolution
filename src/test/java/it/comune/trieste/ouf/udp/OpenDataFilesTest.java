package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataFiles.*;
import static it.comune.trieste.ouf.udp.OpenDataSelection.Part.*;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import static it.comune.trieste.ouf.udp.LotContract.JSON;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.*;
import java.util.*;
import java.util.stream.*;
import org.apache.commons.csv.CSVFormat;
import org.apache.jena.rdf.model.*;
import org.apache.jena.riot.*;
import org.junit.jupiter.api.Test;

class OpenDataFilesTest extends OpenDataFixture {
  record Output(Report report,String csv,String ttl,String json) {}
  static Output write(ObjectNode draft,OpenDataTable table,List<Row> rows) throws Exception {
    var csv=new ByteArrayOutputStream();
    var ttl=new ByteArrayOutputStream();
    var json=new ByteArrayOutputStream();
    var report=new OpenDataFiles(CONFIG,rule(draft),table).write(rows,rows.size(),1,
        Map.of(Format.csv,csv,Format.ttl,ttl,Format.jsonld,json));
    assertThat(report.files()).extracting(FileInfo::bytes).containsExactly((long)csv.size(),(long)json.size(),(long)ttl.size());
    return new Output(report,csv.toString(UTF_8),ttl.toString(UTF_8),json.toString(UTF_8));
  }

  static Model graph(String source,Lang lang){
    var model=ModelFactory.createDefaultModel();
    RDFDataMgr.read(model,new ByteArrayInputStream(source.getBytes(UTF_8)),lang);
    return model;
  }

  @Test void restrictedAndUnselectedStayOutEvenAfterDecision() throws Exception {
    var draft=draft(TEXT);
    var schema=table(Map.of(TEXT,STRING,PRIVATE,new Field("string",false,null),EXTRA,STRING));
    var other=new Row(id(1),Map.of(TEXT,one("uno"),PRIVATE,one("interno")));
    var suspect=new Row(id(2),Map.of(TEXT,one("due"),PRIVATE,one("Titolare "+TAX),EXTRA,one("omesso")));
    var first=write(draft,schema,List.of(other,suspect));
    assertThat(first.report.rows()).isOne();
    assertThat(first.report.notIncluded()).isEqualTo(2);
    assertThat(first.report.toDecide()).isOne();
    assertThat(first.report.signals()).singleElement().satisfies(s->{
      assertThat(s.open()).isFalse();
      assertThat(s.signal()).isEqualTo(OpenDataSignals.Signal.TAX_CODE);
    });
    assertThat(first.csv+first.ttl+first.json).doesNotContain("due",TAX,"interno","omesso",PRIVATE.iri(),EXTRA.iri());
    assertThat(JSON.writeValueAsString(first.report)).doesNotContain(TAX,"interno","omesso");
    var hash=new OpenDataSelection(rule(draft),schema,CONFIG).select(suspect).valueHash();
    draft.withArray("rows").addObject().put("id",id(2).toString()).put("valueHash",hash).put("publish",true);
    var second=write(draft,schema,List.of(other,suspect));
    assertThat(second.report.rows()).isEqualTo(2);
    assertThat(second.report.contentHash()).isNotEqualTo(first.report.contentHash());
    assertThat(second.csv+second.ttl+second.json).contains("due").doesNotContain(TAX,"interno","omesso","private","extra");
    var changed=new Row(id(2),Map.of(TEXT,one("due"),PRIVATE,one(TAX),EXTRA,one("omesso")));
    assertThat(write(draft,schema,List.of(other,changed)).report.toDecide()).isOne();
    assertThatIllegalArgumentException().isThrownBy(()->new OpenDataFiles(CONFIG,rule(draft(PRIVATE)),schema))
        .withMessage("COLUMN_NOT_OPEN");
  }

  /** Yes was said to those values. No was said to the row. */
  @Test void aRowLeftOutByAPersonStaysOutWhateverItSays() throws Exception {
    var schema=table(Map.of(TEXT,STRING,EXTRA,STRING));
    var before=new Row(id(2),Map.of(TEXT,one("due"),EXTRA,one("prima")));
    var hash=new OpenDataSelection(rule(draft(TEXT)),schema,CONFIG).select(before).valueHash();
    for(boolean publish:List.of(false,true))for(String text:List.of("due","tre",TAX)){
      var d=draft(TEXT);
      d.withArray("rows").addObject().put("id",id(2).toString()).put("valueHash",hash).put("publish",publish);
      var after=new Row(id(2),Map.of(TEXT,one(text),EXTRA,one("dopo")));
      assertThat(new OpenDataSelection(rule(d),schema,CONFIG).select(after).part())
          .isEqualTo(!publish?OUT:text.equals(TAX)?HELD:OpenDataSelection.Part.FILE);
      if(publish)continue;
      var output=write(d,schema,List.of(new Row(id(1),Map.of(TEXT,one("uno"))),after));
      assertThat(output.report.rows()).isOne();
      assertThat(output.csv+output.ttl+output.json).contains("uno").doesNotContain(text,id(2).toString());
    }
  }

  @Test void criterionWinsAndUnknownNeedsDecision(){
    var d=draft(TEXT);
    var person=(ObjectNode)d.get("person");
    var c=person.put("answer","SOME_ROWS").withArray("rowCriteria").addObject()
        .put("node",CODE.node()).put("iri",CODE.iri());
    c.putArray("known").add(NS+"a");
    c.putArray("out").add(NS+"b");
    var schema=table(Map.of(TEXT,STRING,CODE,CONTROLLED));
    var selection=new OpenDataSelection(rule(d),schema,CONFIG);
    var excluded=new Row(id(1),Map.of(CODE,one(NS+"b"),TEXT,one(TAX)));
    var out=selection.select(excluded);
    assertThat(out.part()).isEqualTo(OUT);
    assertThat(out.signals()).isEmpty();
    for(var value:List.of("",NS+"c","unknown")){
      var result=selection.select(new Row(id(2),Map.of(CODE,one(value))));
      assertThat(result.part()).isEqualTo(HELD);
      assertThat(result.signals()).contains(new OpenDataRule.Acceptance(CODE,OpenDataSignals.Signal.NEW_VALUE));
    }
    assertThat(selection.select(new Row(id(3),Map.of(CODE,one(NS+"a")))).part()).isEqualTo(OpenDataSelection.Part.FILE);
    d.withArray("rows").addObject().put("id",id(1).toString()).put("valueHash",out.valueHash()).put("publish",true);
    assertThat(new OpenDataSelection(rule(d),schema,CONFIG).select(excluded).part()).isEqualTo(OUT);
    c.withArray("known").add(NS+"absent");
    assertThatIllegalArgumentException().isThrownBy(()->new OpenDataSelection(rule(d),schema,CONFIG));
  }

  @Test void escapesOfficialNamesAndUnreadCells() throws Exception {
    var schema=table(Map.of(TEXT,STRING,CODE,CONTROLLED,NUMBER,new Field("decimal",true,null),
        DATE,new Field("date",true,null),POSITION,new Field("geometry",true,null)));
    var d=draft(TEXT,CODE,NUMBER,DATE,POSITION);
    accept(d,POSITION,"LOCATION");
    String sample="a,\"b\"\r\n<c> \\ 😀 è";
    var point=JSON.createObjectNode().put("crs","EPSG:4326");
    point.putObject("geoJson").put("type","Point").putArray("coordinates").add(12.5).add(42);
    var rows=List.of(new Row(id(1),Map.of(TEXT,one(sample),CODE,one(NS+"a"),
            NUMBER,List.of(Cell.scalar("DECIMAL_COMMA_V1","12,50")),DATE,List.of(Cell.scalar("DATE_DMY_V1","02/01/2026")),
            POSITION,List.of(new Cell("12.5,42",point)))),
        new Row(id(2),Map.of(TEXT,one(""),CODE,one(NS+"b"))),
        new Row(id(3),Map.of(CODE,one("sconosciuta"),DATE,List.of(Cell.scalar("DATE_ISO_V1","n.d.")),
            NUMBER,List.of(Cell.scalar("DECIMAL_DOT_V1","n.d.")),POSITION,List.of(new Cell("errato",null)))));
    var output=write(d,schema,rows);
    assertThat(output.report.rows()).isEqualTo(3);
    assertThat(output.report.unread()).hasSize(4).allMatch(count->count.rows()==1);
    assertThat(output.toString()).doesNotContain("n.d.","sconosciuta","errato");
    try(var csv=CSVFormat.RFC4180.parse(new StringReader(output.csv))){
      var records=csv.getRecords();
      assertThat(records).hasSize(4);
      assertThat(records.get(0).toList()).containsExactly("id","text","code","code_uri","code_fino_al","number","date","position");
      assertThat(records.get(1).toList()).containsExactly(id(1).toString(),sample,"Attiva",NS+"a","","12.5","2026-01-02","POINT(12.5 42)");
      assertThat(records.get(2).toList()).containsExactly(id(2).toString(),"","Cessata",NS+"b","2025-01-01","","","");
      assertThat(records.get(3).toList()).containsExactly(id(3).toString(),"","","","","","","");
      var ttl=graph(output.ttl,Lang.TURTLE);
      assertThat(ttl.isIsomorphicWith(graph(output.json,Lang.JSONLD))).isTrue();
      var subject=ttl.getResource(BASE+"/items#"+id(1));
      for(var pair:Map.of(TEXT,1,NUMBER,5,DATE,6,POSITION,7).entrySet()){
        var lit=subject.getProperty(ttl.createProperty(pair.getKey().iri())).getLiteral();
        assertThat(lit.getLexicalForm()).isEqualTo(records.get(1).get(pair.getValue()));
        assertThat(lit.getDatatypeURI()).isEqualTo(schema.fields().get(pair.getKey()).datatype());
        assertThat(lit.getDatatype().isValid(lit.getLexicalForm())).isTrue();
      }
      assertThat(subject.getPropertyResourceValue(ttl.createProperty(CODE.iri())).getURI()).isEqualTo(records.get(1).get(3));
      assertThat(ttl.getResource(BASE+"/items#"+id(3)).listProperties().toList()).hasSize(1);
    }
  }

  @Test void twoSectorsAndStableLinkedValues() throws Exception {
    for(var sector:List.of("mobility","economy")){
      var key=key(sector);
      var d=draft(key,LINK).put("name",sector);
      var mapping=JSON.createObjectNode();
      mapping.putArray("projections").addObject().put("node","record").put("step",0).put("classIri",NS+sector);
      mapping.putArray("nodes").addObject().put("id","other").put("parent","record").putArray("path")
          .addObject().put("propertyIri",NS+"relation");
      for(var k:List.of(key,LINK))mapping.withArray("include").addObject().put("reader","IDENTITY")
          .putObject("target").put("node",k.node()).put("propertyIri",k.iri());
      var open=new Visibility.Open(new TreeSet<>(Set.of(key.iri(),LINK.iri())),new TreeSet<>(Set.of(NS+"relation")));
      var schema=OpenDataTable.from(mapping,open,Map.of());
      var a=row(id(1),Map.of(key,one("x"),LINK,List.of(text("z",id(8)),text("a",id(9)))),link(id(1),id(8)),link(id(1),id(9)));
      var b=row(id(1),Map.of(LINK,List.of(text("a",id(9)),text("z",id(8))),key,one("x")),link(id(1),id(9)),link(id(1),id(8)));
      var output=write(d,schema,List.of(a));
      assertThat(write(d,schema,List.of(b))).isEqualTo(output);
      assertThat(output.csv).contains(",x,a|z\r\n");
      var graph=graph(output.ttl,Lang.TURTLE);
      assertThat(graph.isIsomorphicWith(graph(output.json,Lang.JSONLD))).isTrue();
      assertThat(graph.listSubjectsWithProperty(graph.createProperty(LINK.iri())).mapWith(Resource::getURI).toList())
          .containsExactlyInAnyOrder(BASE+"/"+sector+"#"+id(8),BASE+"/"+sector+"#"+id(9));
      open.links().clear();
      var closed=OpenDataTable.from(mapping,open,Map.of());
      assertThatIllegalArgumentException().isThrownBy(()->new OpenDataFiles(CONFIG,rule(d),closed))
          .withMessage("COLUMN_NOT_OPEN");
      var hidden=write(draft(key),closed,List.of(a));
      assertThat(hidden.csv+hidden.ttl+hidden.json).doesNotContain(LINK.iri(),"a|z");
    }
  }

  /** A numeric local key looks like a phone number: the reason is visible and one acceptance is enough. */
  @Test void localKeySignalsAreCountedAndAcceptable() throws Exception {
    var schema=table(Map.of(TEXT,STRING));
    var d=draft(TEXT);
    var rows=List.of(new Row(id(1),Map.of(TEXT,one("uno")),Map.of("k","00012345")),
        new Row(id(2),Map.of(TEXT,one("due")),Map.of("k",TAX)));
    var before=write(d,schema,rows);
    assertThat(before.report.toDecide()).isEqualTo(2);
    assertThat(before.report.signals()).allMatch(s->!s.open() && s.iri().equals(LOCAL_KEY.iri()))
        .extracting(SignalCount::signal).containsExactly(OpenDataSignals.Signal.TAX_CODE,OpenDataSignals.Signal.PHONE);
    assertThat(before.toString()).doesNotContain("00012345",TAX);
    accept(d,LOCAL_KEY,"PHONE");
    var after=write(d,schema,rows);
    assertThat(after.report.rows()).isOne();
    assertThat(after.report.toDecide()).isOne();
    assertThat(after.csv+after.ttl+after.json).doesNotContain(LOCAL_KEY.iri(),"00012345",TAX,"due");
    assertThatIllegalArgumentException().isThrownBy(()->new OpenDataFiles(CONFIG,
        rule(draft().set("columns",JSON.createArrayNode().add(JSON.createObjectNode().put("node",LOCAL_KEY.node())
            .put("iri",LOCAL_KEY.iri()).put("header","k")))),schema)).withMessage("COLUMN_NOT_OPEN");
  }

  @Test void formulasWaitForAPersonOnlyWhereTheyWouldBePublished() throws Exception {
    var schema=table(Map.of(TEXT,STRING,EXTRA,STRING,NUMBER,new Field("decimal",true,null)));
    var number=List.of(Cell.scalar("DECIMAL_COMMA_V1","-1,50"));
    var rows=new ArrayList<Row>();
    int n=0;
    for(String v:List.of("=1+1","\t=1+1","+cmd|' x'!A0","-2+3+cmd|' x'!A0","@SUM(1)"))rows.add(new Row(id(++n),Map.of(TEXT,one(v))));
    for(String v:List.of("-","- nessuna","+39","a=b","-5"))rows.add(new Row(id(++n),Map.of(TEXT,one(v),EXTRA,one("=1"),NUMBER,number)));
    var d=draft(TEXT,NUMBER);
    var report=write(d,schema,rows).report;
    assertThat(report.rows()).isEqualTo(5);
    assertThat(report.signals()).singleElement().satisfies(s->{
      assertThat(s.signal()).isEqualTo(OpenDataSignals.Signal.FORMULA);
      assertThat(s.rows()).isEqualTo(5);
    });
    accept(d,TEXT,"FORMULA");
    assertThat(write(d,schema,rows).csv).contains(",=1+1,");
  }

  /** Equal values appear once in a cell. In RDF each object keeps its own. */
  @Test void equalLinkedValuesAppearOnceInACell() throws Exception {
    var out=write(draft(LINK,CODE),table(Map.of(LINK,STRING,CODE,CONTROLLED)),List.of(row(id(1),
        Map.of(LINK,List.of(text("a",id(7)),text("a",id(8)),text("b",id(9))),CODE,List.of(text(NS+"b"),text(NS+"b"))),
        link(id(1),id(7)),link(id(1),id(8)),link(id(1),id(9)))));
    assertThat(out.csv).endsWith(",a|b,Cessata,"+NS+"b,2025-01-01\r\n");
    assertThat(graph(out.ttl,Lang.TURTLE).size()).isEqualTo(2+3*3);
  }

  @Test void onePassBoundedBuffersAndCrossBlockDuplicates() throws Exception {
    int count=100_000;
    var rows=IntStream.range(0,count).mapToObj(i->new Row(id(i),Map.of(TEXT,one("v"+(i%90000)))));
    var sink=OutputStream.nullOutputStream();
    var files=new OpenDataFiles(CONFIG,rule(draft(TEXT)),table(Map.of(TEXT,STRING)));
    long start=System.nanoTime();
    var report=files.write(rows::iterator,count,0,Map.of(Format.csv,sink,Format.ttl,sink,Format.jsonld,sink));
    System.out.printf("Open data rows=%d elapsedMs=%d bytes=%d files=%s%n",report.rows(),
        (System.nanoTime()-start)/1_000_000,report.files().stream().mapToLong(FileInfo::bytes).sum(),report.files());
    assertThat(report.rows()).isEqualTo(count);
    assertThat(report.unique().getFirst().rows()).isEqualTo(80000);
  }

  @Test void pinnedReadAndRetryDoNotDependOnPhysicalOrder() throws Exception {
    var left=new Row(id(1),Map.of(TEXT,one("uno")));
    var right=new Row(id(2),Map.of(TEXT,one("due")));
    var schema=table(Map.of(TEXT,STRING));
    var d=draft(TEXT);
    var files=new OpenDataFiles(CONFIG,rule(d),schema);
    var sink=OutputStream.nullOutputStream();
    var broken=new OutputStream(){
      @Override public void write(int value) throws IOException {throw new IOException(TAX);}
    };
    var outputs=Map.of(Format.csv,sink,Format.jsonld,sink,Format.ttl,sink);
    assertThatThrownBy(()->files.write(List.of(left),1,0,Map.of(Format.csv,broken,Format.jsonld,sink,Format.ttl,sink)))
        .isInstanceOf(IOException.class).hasMessage("UDP_OPEN_DATA_IO_UNAVAILABLE").hasNoCause();
    assertThatThrownBy(()->files.write(List.of(left),2,0,outputs)).hasMessage("UDP_INCOMPLETE_READ");
    assertThatThrownBy(()->files.write(List.of(left,left),2,0,outputs)).hasMessage("INVALID_ROW_ORDER");
    // Same ordering guarantee as LotServing.roots, irrespective of insertion order.
    var roots=new TreeMap<String,Row>();
    for(var row:List.of(right,left))roots.put(row.id().toString(),row);
    var after=files.write(roots.values(),2,0,outputs);
    assertThat(after.contentHash()).isEqualTo(write(d,schema,List.of(left,right)).report.contentHash());
    var changed=new Row(id(2),Map.of(TEXT,one("tre")));
    assertThat(after.contentHash()).isNotEqualTo(write(d,schema,List.of(left,changed)).report.contentHash());
  }

  @Test void approvalIsScopedAndUnreadTextIsStillScanned() throws Exception {
    var d=draft(TEXT,DATE);
    var schema=table(Map.of(TEXT,STRING,DATE,new Field("date",true,null),PRIVATE,new Field("string",false,null)));
    accept(d,TEXT,"EMAIL");
    var rows=List.of(new Row(id(1),Map.of(TEXT,one("unit@example.invalid"))),
        new Row(id(2),Map.of(PRIVATE,one("unit@example.invalid"))),
        new Row(id(3),Map.of(DATE,List.of(Cell.scalar("DATE_ISO_V1",TAX)))));
    var result=write(d,schema,rows);
    assertThat(result.report.rows()).isOne();
    assertThat(result.report.toDecide()).isEqualTo(2);
    assertThat(result.toString()).doesNotContain(TAX);
    var first=new OpenDataSelection(rule(d),schema,CONFIG).select(rows.getFirst());
    d.withArray("rows").addObject().put("id",id(1).toString()).put("valueHash",first.valueHash()).put("publish",false);
    assertThat(write(d,schema,rows).report.rows()).isZero();
  }
}
