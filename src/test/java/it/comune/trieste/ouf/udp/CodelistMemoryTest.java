package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.VocabularyMemory.*;
import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.lang.ref.Reference;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** One copy of each vocabulary for all the rules, inside a part of the heap that is never exceeded. */
class CodelistMemoryTest {
  private static Path file(Path directory,String digest){return directory.resolve(digest.substring(7)+".json");}

  @Test void sourcesShareTheVocabularyAndKeepTheirOwnProofs(@TempDir Path directory)throws Exception{
    var f=rich(600,"x",true);
    var mine=install(directory,f,12);
    var read=new HashMap<String,Integer>();
    var files=counting(directory,read);
    var first=reader(files,mine.getFirst(),f);
    var expected=first.resolveV2(cell(f,name(5,"x")));
    assertTrue(expected.has("iri"));
    long one=files.memory.bytes();
    // Receipt, evidence, manifest and three pages, once each.
    assertEquals(6,read.size());
    for(var other:mine.subList(1,12)){
      var reader=reader(files,other,f);
      assertNotSame(first,reader);
      assertEquals(expected.get("iri"),reader.resolveV2(cell(f,name(5,"x"))).get("iri"));
    }
    // Only its receipt and its evidence for each other source.
    assertEquals(6+2*11,read.size());
    assertEquals(Set.of(1),Set.copyOf(read.values()));
    assertTrue(files.memory.bytes()<one+11*60_000,"one "+one+" twelve "+files.memory.bytes());
    for(var each:mine)assertTrue(files.compiled(each.get("mapping")));
  }

  @Test void columnsWithOtherNamesShareTheSearchAndSignTheirOwnProof(@TempDir Path directory)throws Exception{
    var f=rich(300,"x",true);
    var text=source(f,"renamed").toString().replace("\"field\":"+f.at("/published/rule/field"),"\"field\":\"/COMUNE_NASCITA\"");
    var renamed=(ObjectNode)decode(text.getBytes(StandardCharsets.UTF_8));
    seal(renamed);
    var a=install(directory,f,1).getFirst();
    var b=install(directory,renamed,1).getFirst();
    var files=cache(directory,536870912);
    var first=reader(files,a,f).resolveV2(cell(f,name(6,"x")));
    long before=files.memory.bytes();
    var second=reader(files,b,renamed).resolveV2(cell(renamed,name(6,"x")));
    assertTrue(files.memory.bytes()-before<60_000);
    assertTrue(first.has("iri"));
    assertEquals(first.get("iri"),second.get("iri"));
    assertEquals("/COMUNE_NASCITA",second.at("/routesUsed/0/field").textValue());
    assertEquals(f.at("/published/rule/field"),first.at("/routesUsed/0/field"));
  }

  /** What was approved is not wrong because a file cannot be read again now. The start of the work tells the file. */
  @Test void aVocabularyThatLeftMemoryComesBackFromItsFiles(@TempDir Path directory)throws Exception{
    var f=rich(300,"x",true);
    var mine=install(directory,f,1).getFirst();
    var files=cache(directory,536870912);
    var reader=reader(files,mine,f);
    var input=cell(f,name(9,"x"));
    var expected=reader.resolveV2(input);
    files.memory.clear();
    assertFalse(files.compiled(mine.get("mapping")));
    assertEquals(expected,reader.resolveV2(input));
    String digest=f.at("/manifest/pages/1/pageHash").textValue();
    var page=file(directory,digest);
    var bytes=Files.readAllBytes(page);

    files.memory.clear();
    Files.delete(page);
    var missing=assertThrows(CodelistIndexCache.Unavailable.class,()->reader.resolveV2(input));
    assertEquals(digest,missing.digest);
    assertEquals(digest,assertThrows(CodelistIndexCache.Unavailable.class,()->reader(files,mine,f)).digest);
    assertThrows(CodelistIndexCache.Unavailable.class,()->files.probe(digest));
    assertFalse(files.compiled(mine.get("mapping")));

    Files.writeString(page,"{\"damaged\":true}");
    var damaged=assertThrows(CodelistIndexCache.Unavailable.class,()->reader.resolveV2(input));
    assertTrue(LotRetry.of(damaged).temporary());
    assertThrows(IllegalArgumentException.class,()->reader(files,mine,f));
    assertThrows(IllegalArgumentException.class,()->files.probe(digest));

    Files.write(page,bytes);
    files.probe(digest);
    assertNotNull(reader(files,mine,f));
    assertTrue(files.compiled(mine.get("mapping")));
    assertEquals(expected,reader.resolveV2(input));
  }

  @Test void whatNeverFitsHasItsReasonBeforeTheApprovalAndWaitsAfter(@TempDir Path directory)throws Exception{
    var f=rich(600,"x",true);
    var one=source(f,"one");
    var candidate=CodelistV2FlowTest.candidate(one);
    var semantic=new CodelistV2FlowTest.Source(one);
    var files=cache(directory,536870912);
    files.v2.prepare(candidate,semantic);
    long enough=files.memory.peak();
    // The vocabulary fits, its search does not fit beside it.
    var small=cache(directory,enough*9/10);
    for(int i=0;i<2;i++){
      long start=System.nanoTime();
      var refused=assertThrows(CodelistV2.MemoryLimit.class,()->small.v2.prepare(candidate,semantic));
      assertTrue(Duration.ofNanos(System.nanoTime()-start).toSeconds()<5);
      assertEquals("UDP_CODELIST_MEMORY_LIMIT",refused.getMessage());
      var wait=assertThrows(CodelistWait.class,()->small.v2.prepare(candidate,null));
      assertEquals(new LotRetry.Verdict(true,"UDP_CODELIST_MEMORY_LIMIT"),LotRetry.of(wait));
      assertTrue(CodelistRetry.temporary(wait));
      assertThrows(CodelistWait.class,()->small.readers(candidate.get("mapping")));
    }
    // A larger limit is enough, without Semantic.
    int pages=semantic.pages;
    var larger=cache(directory,2*enough);
    larger.v2.prepare(candidate,null);
    assertEquals(pages,semantic.pages);
    assertNotNull(reader(larger,candidate,f));
  }

  @Test void theCheckAnswersWithTheReasonAndTheWaitWithItsTime()throws Exception{
    var auth=org.mockito.Mockito.mock(RuntimeIntakeAuthorization.class);
    var mvc=org.springframework.test.web.servlet.setup.MockMvcBuilders
        .standaloneSetup(new LotCompatibility(auth,null,null,null,null)).build();
    var call=org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(LotCompatibility.PATH)
        .contentType("application/json").content("{}");
    org.mockito.Mockito.doThrow(new CodelistV2.MemoryLimit()).when(auth).admitMapping(org.mockito.ArgumentMatchers.any());
    var refused=mvc.perform(call).andReturn().getResponse();
    assertEquals(422,refused.getStatus());
    assertEquals("{\"code\":\"UDP_CODELIST_MEMORY_LIMIT\"}",refused.getContentAsString());
    org.mockito.Mockito.doThrow(new CodelistWait(Duration.ofSeconds(900),new CodelistMemory.TooLarge()))
        .when(auth).admitMapping(org.mockito.ArgumentMatchers.any());
    var waiting=mvc.perform(call).andReturn().getResponse();
    assertEquals(503,waiting.getStatus());
    assertEquals("900",waiting.getHeader("Retry-After"));
  }

  @Test void theLimitFollowsTheHeapAndTheInstallationOnlyLowersIt(@TempDir Path directory){
    var files=cache(directory,Long.MAX_VALUE);
    assertEquals((long)(Runtime.getRuntime().maxMemory()*files.heapFraction),files.limit());
    files.configureV2(true,1000);
    assertEquals(1000,files.limit());
    for(double wrong:new double[]{0,1,-1,Double.NaN}){
      files.heapFraction=wrong;
      assertThrows(IllegalArgumentException.class,()->files.configureV2(true,1000));
    }
  }

  private static CodelistMemory memory(long limit,Duration turn){return new CodelistMemory(()->limit,turn);}

  @Test void concurrentLoadsNeverExceedTheLimitAndAllEnd()throws Exception{
    var memory=memory(1000,Duration.ofMillis(5));
    var alive=new AtomicInteger();
    var loads=new AtomicInteger();
    var random=new Random(450);
    try(var pool=Executors.newFixedThreadPool(8)){
      var all=new ArrayList<Future<?>>();
      for(int i=0;i<400;i++){
        int key=random.nextInt(12),weight=100+key*40;
        all.add(pool.submit(()->memory.use(key,charge->{
          loads.incrementAndGet();
          charge.expect(5000);
          for(int part=1;part<=4;part++)charge.upTo(weight*part/4);
          assertTrue(memory.bytes()<=1000);
          return weight;
        },value->{
          assertEquals(weight,(int)value);
          alive.incrementAndGet();
          return value;
        })));
      }
      for(var one:all)one.get(60,TimeUnit.SECONDS);
    }
    assertEquals(400,alive.get());
    assertTrue(loads.get()>12);
    assertTrue(memory.peak()<=1000,"peak "+memory.peak());
  }

  @Test void whatIsBeingReadLeavesOnlyAtTheEndOfTheCall()throws Exception{
    var memory=memory(100,Duration.ofMillis(1));
    var reading=new CountDownLatch(1);
    var release=new CountDownLatch(1);
    try(var pool=Executors.newFixedThreadPool(2)){
      var first=pool.submit(()->memory.use("a",charge->{charge.upTo(80);return "a";},value->{
        reading.countDown();
        try{release.await();}catch(InterruptedException stopped){throw new IllegalStateException();}
        return value;
      }));
      reading.await();
      Thread.sleep(5);
      var second=pool.submit(()->memory.use("b",charge->{charge.upTo(60);return "b";},value->value));
      Thread.sleep(100);
      assertFalse(second.isDone());
      assertEquals(80,memory.bytes());
      release.countDown();
      assertEquals("a",first.get(5,TimeUnit.SECONDS));
      assertEquals("b",second.get(5,TimeUnit.SECONDS));
    }
    assertEquals(60,memory.bytes());
    assertEquals(80,memory.peak());
  }

  @Test void twoVocabulariesThatDoNotFitTogetherTakeTurns(){
    var memory=memory(100,Duration.ofMillis(300));
    var loads=new AtomicInteger();
    long end=System.nanoTime()+Duration.ofMillis(1500).toNanos();
    int cells=0;
    while(System.nanoTime()<end){
      String key=cells++%2==0?"a":"b";
      memory.use(key,charge->{charge.upTo(60);loads.incrementAndGet();return key;},value->value);
    }
    assertTrue(loads.get()>=3 && loads.get()<=7,"loads "+loads.get());
  }

  @Test void aFailedLoadGivesEverythingBack(){
    var memory=memory(100,Duration.ofMillis(1));
    for(int i=0;i<3;i++)assertThrows(IllegalStateException.class,()->memory.use("a",charge->{
      charge.expect(90);
      charge.upTo(50);
      throw new IllegalStateException();
    },value->value));
    assertEquals(0,memory.bytes());
    // A forecast is not a weight, and does not refuse what fits.
    memory.use("a",charge->{charge.expect(1000);charge.upTo(50);return "a";},value->value);
    assertEquals(50,memory.bytes());
    // What a loader borrows must fit with what it makes.
    var refused=assertThrows(CodelistWait.class,()->memory.use("b",charge->memory.use("a",none->"a",value->{
      charge.upTo(60);
      return "b";
    }),value->value));
    assertTrue(CodelistMemory.tooLarge(refused));
    assertEquals("b",memory.use("b",charge->memory.use("a",none->"a",value->{charge.upTo(50);return "b";}),value->value));
    assertEquals(100,memory.bytes());
  }

  @Test void lightValuesNeverPushTheLimit(){
    var memory=memory(100,Duration.ofMillis(300));
    memory.use("heavy",charge->{charge.upTo(80);return "a";},value->value);
    for(int i=0;i<50;i++)memory.keep(i,"light "+i,10);
    assertEquals(100,memory.bytes());
    assertTrue(memory.resident("heavy"));
    assertEquals("light 49",memory.get(49));
    assertNull(memory.get(0));
  }

  private static ObjectNode shape(int size,String kind)throws Exception{
    var f=rich(size,"x",!Set.of("codes","version 2").contains(kind),!"version 2".equals(kind));
    if("long".equals(kind)){
      for(var page:f.get("pages"))for(var c:page.get("concepts"))for(var label:c.get("labels"))
        ((ObjectNode)label).put("value",label.get("value").textValue()+" dichiarazione \u00e0 "+c.get("iri").textValue().hashCode()+" attivit\u00e0 di servizio");
      reseal(f);
    }
    return f;
  }
  /** The engine fills itself cell by cell: here with every interval, every decision and the bounds of long cells. */
  @Test void theWeightCoversTheHeapReallyTaken()throws Exception{
    for(String kind:List.of("names","codes","long","version 2"))for(int size:new int[]{700,4000}){
      var f=shape(size,kind);
      long json=0;
      for(var page:f.get("pages"))json+=JSON.writeValueAsBytes(page).length;
      index(f);
      var weights=new long[2];
      long base=heap();
      var index=new CodelistV2Index(f.get("manifest"),(n,d)->decode(f.get("pages").get(n).toString().getBytes(StandardCharsets.UTF_8)),
          b->weights[0]=b);
      long vocabulary=heap()-base,engine=0;
      CodelistV3.Search search=null;
      if(!"version 2".equals(kind)){
        search=new CodelistV3.Search(new CodelistV2(f.get("published"),held(index)).engine.request,index,b->weights[1]=b);
        for(int year=1860;year<1964;year+=3)for(int n=0;n<100;n++)
          search.lookup(List.of(name(n*7+year,"x")+" "+year),java.time.LocalDate.of(year,6,1));
        search.lookup(List.of("x".repeat(5000)),java.time.LocalDate.of(1990,6,1));
        engine=heap()-base-vocabulary;
      }
      System.out.printf("CODELIST_MEMORY %s concepts=%d json=%d index=%d weight=%d search=%d weight=%d%n",
          kind,size,json,vocabulary,weights[0],engine,weights[1]);
      Reference.reachabilityFence(search);
      Reference.reachabilityFence(index);
      Reference.reachabilityFence(f);
      long noise=1<<20;
      assertTrue(vocabulary<=weights[0]+noise && engine<=weights[1]+noise,kind+" "+size);
      assertTrue(weights[0]<=2*vocabulary+noise && weights[1]<=2*engine+8*noise,kind+" "+size);
    }
  }

  /** A small heap, many sources, one vocabulary. Before, the nineteenth source found no room. */
  @Test void aSmallHeapServesAHundredSources(@TempDir Path dir)throws Exception{
    var options=dir.resolve("options");
    Files.writeString(options,"-cp \""+System.getProperty("java.class.path").replace("\\","/")+"\"\n");
    var process=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),"-Xmx320m",
        "-XX:+UseSerialGC","-XX:+ExitOnOutOfMemoryError","-Djava.io.tmpdir="+dir,"@"+options,
        VocabularyMemory.class.getName(),"6000","100","1","50")
        .redirectErrorStream(true).redirectOutput(dir.resolve("out").toFile()).start();
    try{
      assertTrue(process.waitFor(150,TimeUnit.SECONDS),"stuck");
      var out=Files.readString(dir.resolve("out"));
      assertEquals(0,process.exitValue(),out);
      assertTrue(out.contains("DONE sources=100"),out);
    }finally{process.destroyForcibly().waitFor();}
  }
}
