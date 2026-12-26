package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

/** A file whose rows have no code: ouf gives each one a number that never leaves UDP. */
class LotCsvRowNumberTest extends LotPostgresContext {
  @Autowired AutowireCapableBeanFactory beans;
  @Autowired JdbcClient db;
  private final LotHeadPostgresTest owner=new LotHeadPostgresTest();
  private LotRuntimeTest runtime;
  private LotServing lots;

  @BeforeEach void setup() throws Exception {
    beans.autowireBean(owner);
    owner.setup();
    runtime=owner.fixture;
    runtime.contract.linksChoice=true;
    lots=LotHeadPostgresTest.serving(db);
    lots.linksChoice=true;
    db.sql("truncate ouf_udp.csv_source cascade").update();
    runtime.gate.rowNumbers=true;
  }

  static void keyless(ObjectNode mapping,ObjectNode plan,JsonNode rows){
    for(var group:List.of(mapping.at("/groups/0"),plan.at("/groups/0")))((ObjectNode)group).putArray("key");
    for(var target:List.of(mapping.at("/include/0/target"),plan.at("/leaves/0/target")))((ObjectNode)target).put("role","PROPERTY");
    // Three equal rows. The others differ.
    for(int i=0;i<rows.size();i++){
      ((ObjectNode)rows.get(i)).put(str(mapping.at("/include/0"),"field"),i<3?"A":"B"+i)
          .put(str(mapping.at("/include/1"),"field"),"same");
    }
  }

  private CsvLotFixture numbered(int rows,boolean links) throws Exception {
    return new CsvLotFixture(runtime,owner.head.partitionKey,rows,links,LotCsvRowNumberTest::keyless);
  }

  private void receive(CsvLotFixture csv,boolean grouped) throws Exception {
    if(!grouped){
      owner.completeOwner(csv);
      return;
    }
    when(runtime.authorization.require(any(),anyString(),anyString(),nullable(String.class))).thenReturn(LotRuntimeTest.TENANT);
    var api=new LotGroupApi(runtime.authorization,new LotGroupIntake(db,owner.tx,runtime.intake,runtime.contract,
        runtime.nativeIntake,owner.lakes,BulkLot.originals(runtime),runtime.validator),16);
    var lot=BulkLot.csv(csv);
    if(!lot.parts().getFirst().hash().equals(str(csv.asset,"fileHash")))lot.certified(str(csv.asset,"fileHash"));
    runtime.intake.ownerAccept(lot.outcome,false,null,null,List.of(str(lot.outcome,"outcomeHash")),()->{});
    var groups=lot.groups(37);
    assertThat(lot.announce(api,lot.manifest(true,groups)).status()).isEqualTo(200);
    for(var group:groups)assertThat(lot.send(api,group).status()).isEqualTo(200);
    new LotClosure(db,owner.tx).run();
    runtime.worker.partSize=1;
  }

  private void publish(){
    var claim=Objects.requireNonNull(runtime.worker.claim());
    var prepared=runtime.worker.prepare(claim);
    owner.tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
  }

  @ParameterizedTest @CsvSource({"false,false","false,true","true,false","true,true"})
  void everyRowEntersAlsoWhenEqualToAnother(boolean grouped,boolean links) throws Exception {
    var csv=numbered(6,links);
    csv.codes(Map.of(3,"!COLUMN_COUNT"));
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,grouped);
    publish();
    var pinned=lots.generation(csv.search,LotVisible.READER.tenantId());
    assertThat(pinned.heldRows()).isOne();
    assertThat(LotOverview.of(lots,csv.search,pinned,LotVisible.READER).rows("urban.object.search")).isEqualTo(5);
    assertThat(db.sql("select count(distinct urban_object_id) from ouf_udp.lot_object").query(Integer.class).single())
        .isEqualTo(links?10:5);
    assertThat(numbers()).containsExactly("0 1","1 2","2 3","4 4","5 5");
  }

  /** Place in the file and number of every numbered row. */
  private List<String> numbers(){
    return db.sql("""
        select d.payload#>>'{lotOccurrence,ordinal}'||' '||n.number from ouf_udp.csv_row_number n
        join ouf_udp.lot_delivery d on d.urban_id=n.object_id and d.payload#>>'{lotOccurrence,step}'='0'
        join ouf_udp.lot_object o on o.urban_object_id=n.object_id order by n.number
        """).query(String.class).list();
  }
  private int count(){return db.sql("select count(*) from ouf_udp.csv_row_number").query(Integer.class).single();}

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aRolledBackPublicationLeavesNoNumberAndTheNextOneStartsFromTheSame(boolean grouped) throws Exception {
    var csv=numbered(5,true);
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,grouped);
    var claim=Objects.requireNonNull(runtime.worker.claim());
    var prepared=runtime.worker.prepare(claim);
    assertThatThrownBy(()->owner.tx.executeWithoutResult(status->{
      runtime.worker.publish(claim,prepared);
      assertThat(count()).isEqualTo(5);
      throw new IllegalStateException("stop");
    })).hasMessage("stop");
    assertThat(count()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.csv_source").query(Integer.class).single()).isZero();
    try(var pool=java.util.concurrent.Executors.newFixedThreadPool(2)){
      Runnable publish=()->owner.tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
      for(var done:List.of(pool.submit(publish),pool.submit(publish)))done.get(60,java.util.concurrent.TimeUnit.SECONDS);
    }
    assertThat(numbers()).containsExactly("0 1","1 2","2 3","3 4","4 5");
    owner.tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(count()).isEqualTo(5);
  }

  private static final long HIGH=987_654_321_000L;
  /** Another lot of the source used the numbers up to this one a long time ago. */
  static void taken(JdbcClient db,org.springframework.transaction.support.TransactionTemplate tx){
    tx.executeWithoutResult(status->{
      // That lot is not here.
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          with s as (insert into ouf_udp.csv_source(tenant,source_id) values(:t,:s) returning id)
          insert into ouf_udp.csv_row_range(candidate_id,source,last) select 'old',id,:n from s
          """).param("t",LotRuntimeTest.TENANT).param("s",LotRuntimeTest.SOURCE).param("n",HIGH).update();
    });
  }
  /** What no text may contain once the numbers start after it. */
  static final String TRACE="987654321";

  @Test void theNumberFollowsTheHighestEverUsedAndNobodyReadsIt() throws Exception {
    taken(db,owner.tx);
    var csv=numbered(5,true);
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,false);
    publish();
    assertThat(numbers()).containsExactly("0 "+(HIGH+1),"1 "+(HIGH+2),"2 "+(HIGH+3),"3 "+(HIGH+4),"4 "+(HIGH+5));
    assertThat(LotReadings.of(db,csv.search,LotVisible.READER).toString()).contains("same").doesNotContain(TRACE);
    assertThat(LotReadings.same(db,owner.tx,csv.search,"numbered rows")).isPositive();
    for(String change:List.of("update ouf_udp.csv_row_range set last=last+100","delete from ouf_udp.csv_row_range"))
      assertThatThrownBy(()->db.sql(change).update()).isInstanceOf(org.springframework.dao.DataAccessException.class);
    // No other lot can start from the same place, or from the middle of a range.
    for(var place:Map.of("null","csv_row_range_source_previous_key",HIGH+"","csv_row_range_source_previous_key",
        HIGH+3+"","csv_row_range_source_previous_fkey").entrySet())
      assertThatThrownBy(()->owner.tx.executeWithoutResult(status->{
        db.sql("alter table ouf_udp.csv_row_range drop constraint csv_row_range_candidate_id_fkey").update();
        db.sql("""
            insert into ouf_udp.csv_row_range(candidate_id,source,previous,last)
            select 'other',source,%s,%d from ouf_udp.csv_row_range limit 1
            """.formatted(place.getKey(),HIGH+50)).update();
      })).isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class).hasMessageContaining(place.getValue());
  }

  /** What the caller of the CHECK receives. */
  private String refusal(CsvLotFixture csv) throws Exception {
    owner.configureOwner();
    int before=attested();
    var response=org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(runtime.gate)
        .setControllerAdvice(new OwnerAuthorizationErrors(),new CsvOwnerFailures()).build()
        .perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post(LotCompatibility.PATH)
            .contentType("application/json").content(JSON.writeValueAsBytes(csv.candidate))).andReturn().getResponse();
    String answer=response.getStatus()+" "+(response.getStatus()==200?"":response.getContentAsString());
    assertThat(attested()-before).as(answer).isEqualTo(response.getStatus()==200?1:0);
    return answer;
  }
  private int attested(){return db.sql("select count(*) from ouf_udp.lot_attestation").query(Integer.class).single();}
  private static String code(String code){return "422 {\"code\":\""+code+"\"}";}

  @ParameterizedTest @ValueSource(booleans={false,true})
  void switchedOffNoFileWithoutCodesEnters(boolean lookup) throws Exception {
    runtime.gate.rowNumbers=false;
    var csv=numbered(5,true);
    // Whatever the profile says about how to look the rows up.
    if(lookup)((ObjectNode)csv.candidate.at("/publication/extractionProfile/runtime/udp/resolution"))
        .put("canonicalKeyProperty","urn:key").put("matchProperty","urn:key");
    assertThat(refusal(csv)).isEqualTo(code("CSV_ROW_NUMBER_DISABLED"));
  }

  @ParameterizedTest @CsvSource({"mixed,CSV_ROW_NUMBER_MIXED","identity,CSV_ROW_NUMBER_USAGE","local,CSV_ROW_NUMBER_USAGE",
      "reference,CSV_ROW_NUMBER_USAGE","lookup,UDP_RESOLUTION_PROFILE_UNSUPPORTED"})
  void theCallerReadsWhatToCorrect(String kind,String code) throws Exception {
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,5,true,(mapping,plan,rows)->{
      keyless(mapping,plan,rows);
      for(var part:List.of(mapping,plan))switch(kind){
        case "mixed" -> {
          var other=(ObjectNode)part.at("/groups/0").deepCopy();
          other.put("id","other").putArray("key").add(str(mapping.at("/include/0"),"field"));
          part.withArray("groups").add(other);
        }
        case "identity","local" -> ((ObjectNode)part.at(part==plan?"/leaves/0/target":"/include/0/target"))
            .put("role",kind.equals("local")?"LOCAL_KEY":"IDENTITY");
        case "reference" -> ((ObjectNode)part.at("/nodes/0/path/0")).set("recordGroup",part.at("/groups/0/id"));
        default -> {}
      }
    });
    if(kind.equals("lookup"))((ObjectNode)csv.candidate.at("/publication/extractionProfile/runtime/udp/resolution"))
        .put("canonicalKeyProperty","urn:key").put("matchProperty","urn:key");
    assertThat(refusal(csv)).isEqualTo(code(code));
  }

  @Test void noRowWithoutACodeIsTheCopyOfAnother() throws Exception {
    var csv=numbered(6,true);
    csv.codes(Map.of(1,"!IDENTICAL_COPY",2,"!IDENTICAL_COPY"));
    assertThat(refusal(csv)).isEqualTo(code("CSV_ROW_NUMBER_COPY"));
    // Rows that are really held stay out, and the others enter.
    csv=numbered(6,true);
    csv.codes(Map.of(1,"!COLUMN_COUNT",2,"!NOT_A_RECORD"));
    assertThat(refusal(csv)).isEqualTo("200 ");
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void theSameRowsAreNeverNumberedAgain(boolean between) throws Exception {
    var first=numbered(5,true);
    owner.installOwner(first,owner.configureOwner());
    receive(first,false);
    publish();
    var before=numbers();
    int sequence=2;
    // Also when a file with codes came in between.
    if(between)assertThat(version(CsvLotFixture.manyLinked(runtime,owner.head.partitionKey,5,1),sequence++)).isEqualTo("PROMOTED");
    assertThat(version(numbered(5,true),sequence)).isEqualTo("HELD CSV_ROW_NUMBER_REPLACEMENT");
    assertThat(numbers()).isEqualTo(before);
    assertThat(db.sql("select seq from ouf_udp.lot_partition where visible_hash is not null").query(Long.class).single())
        .isEqualTo(sequence-1);
  }
  private String version(CsvLotFixture csv,int sequence) throws Exception {
    owner.installOwner(csv,owner.configureOwner());
    csv.deliveries.clear();
    csv.prepare(sequence,db.sql("select visible_hash from ouf_udp.lot_partition where visible_hash is not null").query(String.class).single());
    when(runtime.owner.ownerRead(eq("lot-runs"),any())).thenAnswer(owner.ownerRun(csv));
    owner.completeOwner(csv);
    var claim=Objects.requireNonNull(runtime.worker.claim());
    var prepared=runtime.worker.prepare(claim);
    owner.tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    return db.sql("select state||coalesce(' '||reason,'') from ouf_udp.lot_candidate where id=:id")
        .param("id",claim.scope().id()).query(String.class).single();
  }

  /** The linked object has a code, the second column, and a description, the third. */
  private static void codedLink(ObjectNode mapping,ObjectNode plan,JsonNode rows){
    keyless(mapping,plan,rows);
    String code=str(mapping.at("/include/1"),"field");
    ObjectNode third=mapping.at("/include/1").deepCopy();
    ((ObjectNode)third.put("field","collaudo").get("target")).put("propertyIri","urn:fixture:prisma:collaudo");
    mapping.withArray("include").add(third);
    plan.withArray("leaves").set(2,third.deepCopy());
    for(int i=0;i<rows.size();i++)((ObjectNode)rows.get(i)).put(code,i<3?"L1":"L"+i).put("collaudo","same");
    for(var hop:List.of(mapping.at("/nodes/0/path/0"),plan.at("/nodes/0/path/0")))((ObjectNode)hop).putArray("key").add(code);
    for(var p:mapping.get("projections"))if("linked".equals(str(p,"node")))
      ((ObjectNode)p).put("resolutionStrategy","CANONICAL_KEY").put("onNoMatch","QUARANTINE_RELATION");
  }

  @ParameterizedTest @CsvSource({"false,false","false,true","true,false","true,true"})
  void rowsThatContradictEachOtherOnALinkedObjectStopTheLotOnce(boolean grouped,boolean contradiction) throws Exception {
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,5,true,(mapping,plan,rows)->{
      codedLink(mapping,plan,rows);
      if(contradiction)((ObjectNode)rows.get(1)).put("collaudo","other");
    });
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,grouped);
    for(int i=0;i<3;i++)runtime.worker.tick();
    var lot=db.sql("select state||coalesce(' '||reason,'') result,attempts from ouf_udp.lot_candidate").query().singleRow();
    assertThat(lot.get("result")).isEqualTo(contradiction?"HELD MULTIPLE_MATCHES":"PROMOTED");
    assertThat(lot.get("attempts")).isEqualTo(1);
    // The three equal rows share one object.
    assertThat(db.sql("select count(*) from ouf_udp.lot_object join ouf_udp.lot_current using(visible_hash)")
        .query(Integer.class).single()).isEqualTo(contradiction?0:5+3);
    assertThat(count()).isEqualTo(contradiction?0:5);
    assertThat(db.sql("select reason from ouf_udp.lot_issue where resolved_at is null").query(String.class).list())
        .isEqualTo(contradiction?List.of("MULTIPLE_MATCHES"):List.of());
  }

  @Test void aFileWithACodeIsNotNumbered() throws Exception {
    var csv=CsvLotFixture.manyLinked(runtime,owner.head.partitionKey,5,1);
    owner.installOwner(csv,owner.configureOwner());
    receive(csv,false);
    publish();
    assertThat(count()).isZero();
    assertThat(db.sql("select count(*) from ouf_udp.csv_source").query(Integer.class).single()).isZero();
  }

  @Test void switchingOffRefusesNewFilesButNotTheOnesAccepted() throws Exception {
    var csv=numbered(5,true);
    owner.installOwner(csv,owner.configureOwner());
    runtime.gate.rowNumbers=false;
    receive(csv,false);
    publish();
    assertThat(count()).isEqualTo(5);
    var late=numbered(5,true);
    assertThatThrownBy(late::checkAndGrant).hasMessage(CsvRowNumber.DISABLED);
  }

  @Test void onlyAWholeFileWithoutCodesIsNumbered() throws Exception {
    var csv=numbered(5,true);
    assertThat(CsvRowNumber.admit(csv.candidate,true)).isTrue();
    var other=JSON.createObjectNode().put("id","other").put("action","INCLUDE");
    other.putArray("key");
    csv.mapping.withArray("groups").add(other);
    assertThat(CsvRowNumber.admit(csv.candidate,true)).isTrue();
    other.put("action","EXCLUDE").putArray("key").add("sigla");
    assertThat(CsvRowNumber.admit(csv.candidate,true)).isTrue();
    // An object described by the rows can still have a code.
    ((ObjectNode)csv.mapping.at("/nodes/0/path/0")).putArray("key").add("titolo");
    assertThat(CsvRowNumber.admit(csv.candidate,true)).isTrue();
    // Records and calls that say nothing about rows are none of its business.
    assertThat(CsvRowNumber.admit(JSON.createObjectNode(),false)).isFalse();
  }
}
