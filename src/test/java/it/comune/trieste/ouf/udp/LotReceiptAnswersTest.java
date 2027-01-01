package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.nio.file.*;
import java.util.*;
import java.util.stream.LongStream;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Real elements changed in one place, coherent in every hash: which ones are refused, with which code, and what is stored
 * of the others. The answers are also written in target/lot-receipt-answers-*.txt, without what changes from one run to the
 * next: two versions of the code that receive in the same way write the same files.
 */
class LotReceiptAnswersTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  private LotBuildBenchmark bench;
  private record Case(BulkLot lot,LotGroupApi api,JsonNode bundle){}

  @BeforeEach void setup() throws Exception {
    bench=new LotBuildBenchmark();
    beans.autowireBean(bench);
    bench.setup();
    when(bench.fixture.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(TENANT);
  }

  private LotGroupApi api(LotRuntimeTest runtime){
    return new LotGroupApi(runtime.authorization,new LotGroupIntake(db,bench.tx,runtime.intake,runtime.contract,runtime.nativeIntake,
        bench.lakes,BulkLot.originals(runtime),runtime.validator),16);
  }

  private Case lot(String kind) throws Exception {
    var runtime=bench.fixture;
    switch(kind){
      case "FILE","VOCABULARY" -> {
        var file=bench.arriving(kind.equals("FILE")?60:90,kind.equals("VOCABULARY"),300,1_000,7);
        return new Case(file.lot(),file.api(),file.csv().mapping);
      }
      case "FILE_KEY" -> {
        var csv=bench.localCsv(1,1);
        var lot=BulkLot.csv(csv);
        if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
        return new Case(lot,api(runtime),csv.mapping);
      }
      default -> {
        var outcome=runtime.event.deepCopy();
        var deliveries=runtime.deliveries(outcome);
        long last=deliveries.stream().mapToLong(d->d.at("/payload/lotOccurrence/ordinal").longValue()).max().orElseThrow();
        return new Case(BulkLot.api(runtime,outcome,deliveries,List.of(LongStream.rangeClosed(0,last).boxed().toList())),api(runtime),BUNDLE);
      }
    }
  }

  @ParameterizedTest @ValueSource(strings={"FILE","VOCABULARY","FILE_KEY","API"})
  void whatIsStoredAndWhatIsRefused(String kind) throws Exception {
    var c=lot(kind);
    var lot=c.lot();
    var random=new Random(481);
    // A few elements as they are, all the others with a change.
    var all=new ArrayList<>(lot.messages);
    int wanted=kind.equals("VOCABULARY") || kind.equals("FILE")?all.size():4*all.size();
    var changes=new ArrayList<String>();
    if(all.size()<wanted){
      // Small lots: the same elements come again under another name.
      for(int n=0;lot.messages.size()<Math.max(200,wanted);n++){
        var copy=all.get(n%all.size()).deepCopy();
        String id=UUID.nameUUIDFromBytes((kind+n).getBytes()).toString();
        ((ObjectNode)copy.get("payload")).put("handoffId",id);
        ((ObjectNode)copy.get("item")).put("handoffId",id);
        lot.messages.add(copy);
      }
    }
    for(int n=0;n<lot.messages.size();n++)
      changes.add(n%(all.size()<20?3:8)==0?"as it is"
          :change((ObjectNode)lot.messages.get(n).get("payload"),(ObjectNode)lot.messages.get(n).get("item"),lot.csv,random));
    lot.refresh();
    var groups=new ArrayList<ObjectNode>();
    for(var message:lot.messages)groups.add(lot.group(List.of(message)));
    // The outcome of the lot is received before, or it is not there: an incomplete manifest does not need it.
    if(kind.equals("API"))assertThat(lot.announce(c.api(),lot.manifest(false,groups)).status()).isEqualTo(200);
    else{
      bench.fixture.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
      var announced=lot.announce(c.api(),lot.manifest(true,groups));
      assertThat(announced.status()).as(announced.toString()).isEqualTo(200);
    }
    var answers=new ArrayList<String>();
    int stored=0,refused=0;
    for(int n=0;n<groups.size();n++){
      BulkLot.Answer answer;
      try{answer=lot.send(c.api(),groups.get(n));}
      catch(PublicationAccessFailure expired){answer=lot.send(c.api(),groups.get(n));}
      String text=answer.status()+" ";
      if(answer.status()!=200)text+=answer.code();
      else{
        boolean accepted=answer.body().get("received").intValue()==1;
        text+=accepted?"stored":"refused "+answer.body().at("/rejected/0/code").textValue();
        if(accepted){
          stored++;
          stored(c,lot.messages.get(n));
        }else{
          refused++;
          var item=lot.messages.get(n).get("item");
          assertThat(db.sql("select code from ouf_udp.lot_rejection where handoff_id=:h and item=cast(:i as jsonb)")
              .param("h",str(item,"handoffId")).param("i",item.toString()).query(String.class).single())
              .isEqualTo(answer.body().at("/rejected/0/code").textValue());
        }
      }
      answers.add(n+" "+changes.get(n)+" -> "+text);
    }
    Files.write(Path.of("target","lot-receipt-answers-"+kind+".txt"),answers);
    assertThat(stored).isPositive();
    assertThat(refused).isPositive();
  }

  /** Every column, computed one step at a time by the reference of the hashes. */
  private void stored(Case c,JsonNode message){
    var payload=message.get("payload");
    var item=message.get("item");
    var at=LotOccurrence.parse(payload);
    var lot=c.lot().lot();
    String row=LotHashTest.reference(Arrays.asList(lot,c.bundle().at("/source/unitProfileRef"),at.group(),at.ordinal()));
    String key=(c.lot().csv?"handoff:"+str(item,"sourceObjectId").substring(7):str(item,"handoffId"));
    var found=db.sql("""
        select d.item=cast(:i as jsonb) as item,d.payload=cast(:p as jsonb) as payload,d.raw_id::text as raw,d.idempotency_key as key,
          d.key_digest as digest,d.row_ref as row,d.occurrence_key as occurrence,d.root_id as root,d.row_ordinal as ordinal
        from ouf_udp.lot_delivery d where d.handoff_id=:h and d.candidate_id=:id
        """).param("i",item.toString()).param("p",payload.toString()).param("h",str(item,"handoffId")).param("id",c.lot().id())
        .query().singleRow();
    assertThat(found.get("item")).isEqualTo(true);
    assertThat(found.get("payload")).isEqualTo(true);
    assertThat(found.get("raw")).isEqualTo(str(payload,"rawObjectRef").substring(7));
    assertThat(found.get("key")).isEqualTo(key);
    assertThat(found.get("digest")).isEqualTo(LotHashTest.reference(List.of(TENANT,str(lot.get("scope"),"sourceId"),key)));
    assertThat(found.get("row")).isEqualTo(row);
    assertThat(found.get("occurrence")).isEqualTo(LotHashTest.reference(List.of(row,at.node(),at.step(),at.indices())));
    assertThat(found.get("ordinal")).isEqualTo(at.ordinal());
  }

  /** @return what changed, without the values that are different in each run */
  private static String change(ObjectNode payload,ObjectNode item,boolean csv,Random random){
    var places=new ArrayList<Map.Entry<String,JsonNode>>();
    places(payload,"",places);
    // The manifest of a file has no withdrawals.
    if(csv)places.removeIf(p->p.getKey().equals("/operation"));
    var place=places.get(random.nextInt(places.size()));
    var owner=place.getValue();
    String name=place.getKey().substring(place.getKey().lastIndexOf('/')+1);
    var old=owner.isArray()?owner.get(Integer.parseInt(name)):owner.get(name);
    int kind=random.nextInt(8);
    JsonNode value=switch(kind){
      case 0 -> null;
      case 1 -> NullNode.getInstance();
      case 2 -> TextNode.valueOf("other");
      case 3 -> LongNode.valueOf(random.nextInt(4));
      case 4 -> JSON.createObjectNode().put("other","x");
      case 5 -> old.isTextual()?TextNode.valueOf(old.textValue()+"\u0000"):JSON.createArrayNode();
      case 6 -> old.isTextual()?TextNode.valueOf(HistoricalContractCatalog.hash(old.textValue())):BooleanNode.TRUE;
      default -> old.isIntegralNumber()?LongNode.valueOf(old.longValue()+1):TextNode.valueOf("");
    };
    if(owner instanceof ArrayNode array){
      if(value==null)array.remove(Integer.parseInt(name));else array.set(Integer.parseInt(name),value);
    }else if(value==null)((ObjectNode)owner).remove(name);
    else ((ObjectNode)owner).set(name,value);
    boolean extra=random.nextInt(10)==0;
    if(extra)payload.put("added","x");
    // The identity is also in the item: changed in both, or only in one.
    if(random.nextBoolean())for(String same:List.of("lineageId","operation"))
      if(item.has(same) && payload.path(same).isTextual())item.set(same,payload.get(same));
    boolean content=random.nextInt(4)>0 && payload.path("canonicalPayload").isObject() && payload.path("changeRepresentation").isObject();
    if(content)try{
      String digest=contentHash(payload);
      payload.put("contentHash",digest);
      ((ObjectNode)payload.get("changeRepresentation")).put("canonicalContentHash",digest);
    }catch(IllegalArgumentException without){content=false;}
    // A name can be an identifier that is different in each run.
    return place.getKey().replaceAll("[0-9a-f]{16,}|[0-9a-f-]{36}","*")+" "+kind+(extra?" added":"")+(content?" content":"");
  }
  private static void places(JsonNode node,String path,List<Map.Entry<String,JsonNode>> out){
    if(node.isArray())for(int i=0;i<node.size();i++){
      out.add(Map.entry(path+"/"+i,node));
      places(node.get(i),path+"/"+i,out);
    }
    if(node.isObject())for(var member:new TreeMap<>(LotIntake.map(node)).keySet()){
      // The message is built from these.
      if(path.isEmpty() && Set.of("handoffId","rawObjectRef","ingestionRunId","contractRefs","dataAccessLabels").contains(member)
          || path.equals("/lotOccurrence") && Set.of("ordinal","group").contains(member))continue;
      out.add(Map.entry(path+"/"+member,node));
      places(node.get(member),path+"/"+member,out);
    }
  }
}
