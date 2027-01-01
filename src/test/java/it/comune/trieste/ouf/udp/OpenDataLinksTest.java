package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.JSON;
import static it.comune.trieste.ouf.udp.OpenDataFilesTest.graph;
import static it.comune.trieste.ouf.udp.OpenDataFilesTest.write;
import static it.comune.trieste.ouf.udp.OpenDataTable.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.*;
import it.comune.trieste.ouf.udp.OpenDataFiles.Format;
import it.comune.trieste.ouf.udp.OpenDataRule.Key;
import java.io.*;
import java.lang.management.ManagementFactory;
import java.nio.file.*;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;
import org.apache.commons.csv.CSVFormat;
import org.apache.jena.rdf.model.*;
import org.apache.jena.riot.Lang;
import org.junit.jupiter.api.Test;

/** Every value leaves with the object it belongs to, in the three formats alike. */
class OpenDataLinksTest extends OpenDataFixture {
  /** The same property on the row and on the object linked to it. */
  private static final Key SAME=new Key("other",TEXT.iri());
  private static final LotOverview.Position OTHER=new LotOverview.Position("other",0);

  private static Resource subject(Model graph,UUID id){return graph.getResource(BASE+"/items#"+id);}
  private static List<String> values(Model graph,UUID id,String iri){
    return subject(graph,id).listProperties(graph.createProperty(iri))
        .mapWith(s->s.getObject().isLiteral()?s.getString():s.getResource().getURI()).toList();
  }

  /** The three files read by independent libraries: for each cell the values met by following the links, and nothing else. */
  static Model same(OpenDataFilesTest.Output out,OpenDataTable table,List<Key> columns) throws Exception {
    var ttl=graph(out.ttl(),Lang.TURTLE);
    assertThat(ttl.isIsomorphicWith(graph(out.json(),Lang.JSONLD))).isTrue();
    var met=ModelFactory.createDefaultModel();
    var type=ttl.createProperty(OpenDataRdf.TYPE);
    try(var csv=CSVFormat.RFC4180.builder().setHeader().setSkipHeaderRecord(true).get().parse(new StringReader(out.csv()))){
      for(var line:csv){
        var row=subject(ttl,UUID.fromString(line.get("id")));
        met.add(row.listProperties(type));
        int at=1;
        for(var key:columns){
          boolean code=table.fields().get(key).controlled();
          String cell=line.get(code?at+1:at);
          at+=code?3:1;
          var found=new TreeSet<String>();
          var links="record".equals(key.node())?null:row.listProperties(ttl.createProperty(RELATION)).toList();
          for(var link:links==null?Collections.<Statement>singletonList(null):links){
            var object=link==null?row:link.getResource();
            var statements=object.listProperties(ttl.createProperty(key.iri())).toList();
            if(statements.isEmpty())continue;
            if(link!=null)met.add(link).add(object.listProperties(type));
            met.add(statements);
            for(var s:statements)found.add(s.getObject().isLiteral()?s.getLiteral().getLexicalForm():s.getResource().getURI());
          }
          assertThat(String.join("|",found)).as(key.toString()).isEqualTo(cell);
        }
      }
    }
    assertThat(ttl.isIsomorphicWith(met)).isTrue();
    return ttl;
  }

  @Test void aPlaceAndTheObjectLinkedToItKeepTheirOwnNames() throws Exception {
    var schema=table(Map.of(TEXT,STRING,SAME,STRING));
    var d=draft(TEXT);
    d.withArray("columns").addObject().put("node",SAME.node()).put("iri",SAME.iri()).put("header","other");
    var out=write(d,schema,List.of(
        row(id(1),Map.of(TEXT,one("Lido"),SAME,List.of(text("Costa nord",id(9)))),link(id(1),id(9))),
        row(id(2),Map.of(TEXT,one("Molo"),SAME,List.of(text("Costa nord",id(9)),text("Costa sud",id(8)))),
            link(id(2),id(9)),link(id(2),id(8)))));
    var graph=same(out,schema,List.of(TEXT,SAME));
    assertThat(values(graph,id(1),TEXT.iri())).containsExactly("Lido");
    assertThat(values(graph,id(9),TEXT.iri())).containsExactly("Costa nord");
    assertThat(values(graph,id(9),OpenDataRdf.TYPE)).containsExactly(KIND);
    assertThat(values(graph,id(2),RELATION)).containsExactlyInAnyOrder(BASE+"/items#"+id(8),BASE+"/items#"+id(9));
    assertThat(out.csv()).contains(",Lido,Costa nord\r\n",",Molo,Costa nord|Costa sud\r\n");
    // Described once in both formats, whatever the rows that lead there.
    assertThat(out.ttl().split("\"Costa nord\"",-1)).hasSize(2);
    assertThat(out.json().split("\"Costa nord\"",-1)).hasSize(2);
  }

  /** A value whose object no link reaches: it may hold the row back, and nothing in public says it was there. */
  @Test void whatNoPublicLinkReachesIsNowhere() throws Exception {
    var schema=table(Map.of(TEXT,STRING,LINK,STRING));
    var bare=write(draft(TEXT,LINK),schema,List.of(row(id(1),Map.of(TEXT,one("uno"),LINK,List.of(new Cell("",null))))));
    for(var cell:List.of(text("nascosto",id(9)),new Cell("nascosto",null,id(9)),new Cell("nascosto",null)))
      assertThat(write(draft(TEXT,LINK),schema,List.of(row(id(1),Map.of(TEXT,one("uno"),LINK,List.of(cell)))))).isEqualTo(bare);
    var held=write(draft(TEXT,LINK),schema,List.of(row(id(1),Map.of(TEXT,one("uno"),LINK,List.of(text(TAX,id(9)))))));
    assertThat(held.report().toDecide()).isOne();
    // A link to an object with nothing recognised would only say that something is missing.
    var unread=write(draft(TEXT,LINK),schema,List.of(row(id(1),Map.of(TEXT,one("uno"),LINK,
        List.of(new Cell("n.d.",null,id(9)))),link(id(1),id(9)))));
    assertThat(unread.ttl()).isEqualTo(bare.ttl());
    assertThat(unread.report().unread()).singleElement().satisfies(c->assertThat(c.rows()).isOne());
  }

  /** Two steps, the second one against the arrow, through an object with no column of its own. */
  @Test void thePathIsWrittenInTheApprovedDirection() throws Exception {
    var far=new Key("far",NS+"label");
    var row=row(id(1),Map.of(far,List.of(text("lontano",id(9)))),
        link(id(1),id(8)),link(OTHER,id(8),"far",true,id(9)),link(id(1),id(7)));
    var out=write(draft(far),table(Map.of(far,STRING)),List.of(row));
    var graph=graph(out.ttl(),Lang.TURTLE);
    assertThat(graph.isIsomorphicWith(graph(out.json(),Lang.JSONLD))).isTrue();
    assertThat(values(graph,id(1),RELATION)).containsExactly(BASE+"/items#"+id(8));
    assertThat(values(graph,id(9),RELATION)).containsExactly(BASE+"/items#"+id(8));
    assertThat(values(graph,id(9),far.iri())).containsExactly("lontano");
    assertThat(out.ttl()).doesNotContain(id(7).toString());
    assertThat(graph.size()).isEqualTo(6);
    // The first step against the arrow.
    var inverse=write(draft(LINK),table(Map.of(LINK,STRING)),List.of(row(id(1),Map.of(LINK,List.of(text("x",id(9)))),
        link(LotOverview.START,id(1),"other",true,id(9)))));
    graph=graph(inverse.ttl(),Lang.TURTLE);
    assertThat(graph.isIsomorphicWith(graph(inverse.json(),Lang.JSONLD))).isTrue();
    assertThat(values(graph,id(9),RELATION)).containsExactly(BASE+"/items#"+id(1));
    assertThat(values(graph,id(1),RELATION)).isEmpty();
  }

  /** The object at the end of the link is another row: it describes itself. */
  @Test void anotherRowIsNotDescribedTwice() throws Exception {
    var step=new LotOverview.Step("other",1,"ROW",RELATION,false,true);
    var link=new Link(LotOverview.START,id(1),step,id(2),NS+"Item",true);
    var schema=table(Map.of(TEXT,STRING,SAME,STRING,LINK,STRING));
    var d=draft(TEXT,LINK);
    d.withArray("columns").addObject().put("node",SAME.node()).put("iri",SAME.iri()).put("header","other");
    var out=write(d,schema,List.of(row(id(1),Map.of(TEXT,one("uno"),SAME,List.of(text("due",id(2))),
        LINK,List.of(text("solo qui",id(2)))),link),row(id(2),Map.of(TEXT,one("due")))));
    assertThat(out.ttl().split("\"due\"",-1)).hasSize(2);
    assertThat(out.ttl().split(OpenDataRdf.TYPE,-1)).hasSize(3);
    assertThat(values(same(out,schema,List.of(TEXT,LINK,SAME)),id(2),LINK.iri())).containsExactly("solo qui");
  }

  // --- The third table of the review: samples of bathing water ---

  private static final Key WHEN=key("istante"),WARM=key("temperatura"),FINE=key("balneabile"),CLASS=key("classe"),
      NOTE=key("note"),WATER=new Key("other",NS+"tipoCorpo");
  private static final List<Key> COLUMNS=List.of(TEXT,DATE,WHEN,NUMBER,WARM,FINE,CLASS,POSITION,NOTE,SAME,WATER);
  private static final List<String> STRANGE=List.of("a,b;c","\"tutto\" e 'mezzo'","riga1\r\nriga2\rriga3\nriga4","\ttab iniziale ",
      "<b>&amp;</b> \\ \\u0041 \\n","😀 è ẞ é ﷽","\u0001\u000b\u001f\u007f","\u0085\u2028\u2029\ufeffx","=1+1",
      "+cmd|' /C calc'!A0","@SUM(1)","=HYPERLINK(\"http://x.example\",\"y\")","  spazi  ","null","\"","'","^^<x>","@it",
      "{\"@id\":\"x\"}","\ud83d\ude00".repeat(300));

  private static List<Cell> read(String reader,String v){return List.of(Cell.scalar(reader,v));}
  private static Row sample(int i,String note){
    var m=new HashMap<Key,List<Cell>>();
    var point=JSON.createObjectNode().put("crs","EPSG:4326");
    point.putObject("geoJson").put("type","Point").putArray("coordinates").add(13.7+i/1e6).add(45.6);
    m.put(TEXT,one("Spiaggia n. "+i));
    m.put(DATE,read("DATE_DMY_V1","03/07/2026"));
    m.put(WHEN,read("DATETIME_LOCAL_ROME_V1","2026-07-03 09:15:00"));
    m.put(NUMBER,read("INTEGER_V1",""+i%500));
    m.put(WARM,read("DECIMAL_COMMA_V1","-"+i%30+",50"));
    m.put(FINE,read("BOOLEAN_IT_V1",i%2==0?"sì":"no"));
    m.put(CLASS,one(NS+"abc".charAt(i%3)));
    m.put(POSITION,List.of(new Cell("45.6 "+i,point)));
    m.put(NOTE,one(note));
    m.put(PRIVATE,one("codice interno "+i));
    m.put(EXTRA,one("non-scelta-"+i));
    // One stretch of coast for all the rows, one for every four. Both of the same class.
    UUID all=id(900),some=id(901+i/4);
    m.put(SAME,List.of(text("lungo",all),text("breve "+i/4,some)));
    m.put(WATER,List.of(text(NS+"c",all),text(NS+"a",some)));
    return new Row(id(i),m,Map.of("codice","AB-"+i),List.of(link(id(i),all),link(id(i),some)));
  }

  @Test void theThirdTableOfTheReview() throws Exception {
    var fields=new HashMap<Key,Field>();
    for(var key:List.of(TEXT,NOTE,EXTRA,SAME))fields.put(key,STRING);
    Map.of(DATE,"date",WHEN,"datetime",NUMBER,"integer",WARM,"decimal",FINE,"boolean",POSITION,"geometry")
        .forEach((key,type)->fields.put(key,new Field(type,true,null)));
    fields.put(PRIVATE,new Field("string",false,null));
    fields.put(CLASS,CONTROLLED);
    fields.put(WATER,CONTROLLED);
    var schema=table(fields);
    var d=draft();
    int n=0;
    for(var key:COLUMNS)d.withArray("columns").addObject().put("node",key.node()).put("iri",key.iri()).put("header","c"+n++);
    accept(d,POSITION,"LOCATION");
    accept(d,NOTE,"FORMULA");
    var rows=new ArrayList<Row>();
    n=0;
    for(var s:STRANGE)rows.add(sample(++n,s));
    int good=n;
    for(var key:List.of(PRIVATE,NOTE,EXTRA,NUMBER))
      for(var s:List.of("Titolare "+TAX,"persona@ente.example","333 1234567")){
        var held=sample(++n,"ok");
        held.values().put(key,key==NUMBER?read("INTEGER_V1",s):one(s));
        // Its own stretch of coast is of nobody else.
        held.values().put(SAME,List.of(text("solo di una ferma "+n,id(2000+n))));
        rows.add(new Row(held.id(),held.values(),held.localKeys(),List.of(link(held.id(),id(2000+n)))));
      }
    var out=write(d,schema,rows);
    assertThat(out.report().rows()).isEqualTo(good);
    assertThat(out.report().toDecide()).isEqualTo(n-good);
    var graph=same(out,schema,COLUMNS);
    for(var row:rows.subList(0,good))assertThat(values(graph,row.id(),TEXT.iri())).hasSize(1);
    var catalogue=new OpenDataCatalog(CONFIG);
    var table=new OpenDataCatalog.Table(rule(d),LocalDate.of(2026,1,1),LocalDate.of(2026,1,2),out.report());
    var described=catalogue.render(List.of(table),LocalDate.of(2026,1,1));
    assertThat(out.csv()+out.ttl()+out.json()+described+catalogue.page(table)).doesNotContain(TAX,"persona@","333 1234567","codice interno",
        "non-scelta","AB-1","solo di una ferma",PRIVATE.iri(),EXTRA.iri());
    // The catalogue is about the table and its files: no object of the rows is one of its subjects.
    assertThat(described.toString()+catalogue.page(table)).doesNotContain(id(900).toString(),id(1).toString(),KIND,RELATION);
    // Same data in another order: same bytes.
    var other=new ArrayList<Row>();
    for(var row:rows){
      var m=new LinkedHashMap<Key,List<Cell>>();
      var keys=new ArrayList<>(row.values().keySet());
      Collections.shuffle(keys,new Random(7));
      for(var key:keys)m.put(key,row.values().get(key).reversed());
      other.add(new Row(row.id(),m,row.localKeys(),row.links().reversed()));
    }
    assertThat(write(d,schema,other)).isEqualTo(out);
  }

  // --- Many rows ---

  private static long[] measured(int count,IntFunction<Row> source) throws Exception {
    var memory=ManagementFactory.getMemoryMXBean();
    var files=new OpenDataFiles(CONFIG,rule(draft(TEXT,LINK)),table(Map.of(TEXT,STRING,LINK,STRING)));
    var peak=new AtomicLong();
    var described=new AtomicLong();
    System.gc();
    long base=memory.getHeapMemoryUsage().getUsed();
    var turtle=new OutputStream(){
      // The description of an object begins with its class.
      final byte[] word=(OpenDataRdf.TYPE+"> <"+KIND+">").getBytes(UTF_8);
      int at;
      @Override public void write(int b){
        at=b==word[at]?at+1:b==word[0]?1:0;
        if(at==word.length){described.incrementAndGet();at=0;}
      }
    };
    var sink=OutputStream.nullOutputStream();
    Iterable<Row> rows=()->new Iterator<>(){
      int i;
      @Override public boolean hasNext(){return i<count;}
      @Override public Row next(){
        if(++i%(count/4)==0){
          System.gc();
          peak.accumulateAndGet(memory.getHeapMemoryUsage().getUsed()-base,Math::max);
        }
        return source.apply(i);
      }
    };
    long start=System.nanoTime();
    var report=files.write(rows,count,0,Map.of(Format.csv,sink,Format.ttl,turtle,Format.jsonld,sink));
    assertThat(report.rows()).isEqualTo(count);
    System.out.printf("Open data linked rows=%d objects=%d elapsedMs=%d liveKb=%d files=%s%n",count,described.get(),
        (System.nanoTime()-start)/1_000_000,peak.get()/1024,report.files());
    return new long[]{described.get(),peak.get()};
  }

  @Test void oneObjectOfAHundredThousandRowsAndAsManyObjects() throws Exception {
    int count=100_000;
    var one=measured(count,i->row(id(i),Map.of(TEXT,one("v"+i),LINK,List.of(text("comune",id(900_000)))),link(id(i),id(900_000))));
    assertThat(one[0]).isOne();
    assertThat(one[1]).isLessThan(32L<<20);
    // Each object for two rows far apart, more than those remembered.
    var many=measured(count,i->row(id(i),Map.of(TEXT,one("v"+i),LINK,List.of(text("o"+i%50_000,id(900_000+i%50_000)))),
        link(id(i),id(900_000+i%50_000))));
    assertThat(many[0]).isEqualTo(50_000);
    assertThat(many[1]).isLessThan(32L<<20);
  }

  @Test void nothingTemporaryRemainsAfterAFailure() throws Exception {
    // Only the files this code creates: other programs write in the same folder.
    var folder=Path.of(System.getProperty("java.io.tmpdir")).toFile();
    java.io.FilenameFilter ours=(ignored,name)->name.endsWith(".tmp");
    var before=List.of(folder.list(ours));
    var sink=OutputStream.nullOutputStream();
    var files=new OpenDataFiles(CONFIG,rule(draft(LINK)),table(Map.of(LINK,STRING)));
    var rows=new ArrayList<Row>();
    for(int i=1;i<=9000;i++)rows.add(row(id(i),Map.of(LINK,List.of(text("o"+i,id(90_000+i)))),link(id(i),id(90_000+i))));
    rows.add(rows.getFirst());
    assertThatThrownBy(()->files.write(rows,rows.size(),0,Map.of(Format.csv,sink,Format.ttl,sink,Format.jsonld,sink)))
        .hasMessage("INVALID_ROW_ORDER");
    assertThat(folder.list(ours)).isSubsetOf(before);
  }
}
