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
import org.springframework.web.server.ResponseStatusException;

/** A row is there for whoever may read one of its own columns, also where that column is empty. */
class LotCsvEmptyCellsTest extends LotPostgresContext {
  static final String THIRD="urn:fixture:prisma:collaudo";
  private static final String SEARCH="urban.object.search",READ="urban.object.read";
  private static final int ROWS=12;
  private static final ServingAuthorizationContext PUBLIC=reader("OPEN"),INNER=reader("OPEN","RESTRICTED");
  private static ServingAuthorizationContext reader(String... labels){
    return new ServingAuthorizationContext("HUMAN","reader",LotRuntimeTest.TENANT,Set.of(SEARCH,READ,"urban.object.history.read",
        "lineage.object.read","urban.relationship.read","urban.object.related_search"),Set.of(labels),"d","r");
  }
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

  /** One more public column of the row. */
  private static void third(ObjectNode mapping,ObjectNode plan){
    ObjectNode leaf=mapping.at("/include/0").deepCopy();
    ((ObjectNode)leaf.put("field","collaudo").get("target")).put("role","PROPERTY").put("propertyIri",THIRD);
    CsvLotFixture.classify(leaf,true);
    mapping.withArray("include").add(leaf);
    plan.withArray("leaves").set(2,leaf.deepCopy());
  }
  private static void reserved(ObjectNode mapping,ObjectNode plan){
    for(var leaf:List.of(mapping.at("/include/0"),plan.at("/leaves/0")))CsvLotFixture.classify((ObjectNode)leaf,false);
  }
  private static void cell(JsonNode row,String field,String value){((ObjectNode)row).put(field,value);}
  static boolean empty(int row){return row%3==0;}

  /** The only column of the row is empty in one row out of three. In the fourth row every cell is. */
  static void numbered(ObjectNode mapping,ObjectNode plan,JsonNode rows){
    LotCsvRowNumberTest.keyless(mapping,plan,rows);
    for(int i=0;i<rows.size();i++){
      cell(rows.get(i),str(mapping.at("/include/0"),"field"),empty(i)?null:"N"+i);
      cell(rows.get(i),str(mapping.at("/include/1"),"field"),i==3?null:"T"+i);
    }
  }
  /** The same with a reserved code that tells the rows apart. */
  static void coded(ObjectNode mapping,ObjectNode plan,JsonNode rows){
    third(mapping,plan);
    reserved(mapping,plan);
    for(int i=0;i<rows.size();i++){
      cell(rows.get(i),str(mapping.at("/include/0"),"field"),"C"+i);
      cell(rows.get(i),str(mapping.at("/include/1"),"field"),i==3?null:"T"+i);
      cell(rows.get(i),"collaudo",empty(i)?null:"N"+i);
    }
  }
  /** Two columns of the row, one reserved, empty in every combination. */
  private static void mixed(ObjectNode mapping,ObjectNode plan,JsonNode rows){
    LotCsvRowNumberTest.keyless(mapping,plan,rows);
    third(mapping,plan);
    reserved(mapping,plan);
    for(int i=0;i<rows.size();i++){
      cell(rows.get(i),str(mapping.at("/include/0"),"field"),i%2==0?null:"SECRET"+i);
      cell(rows.get(i),str(mapping.at("/include/1"),"field"),"T"+i);
      cell(rows.get(i),"collaudo",i%4<2?null:"N"+i);
    }
  }

  private CsvLotFixture published(boolean grouped,CsvLotFixture.Example example) throws Exception {
    var csv=new CsvLotFixture(runtime,owner.head.partitionKey,ROWS,true,example);
    owner.installOwner(csv,owner.configureOwner());
    if(grouped){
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
      runtime.worker.partSize=5;
    }else owner.completeOwner(csv);
    var claim=Objects.requireNonNull(runtime.worker.claim());
    var prepared=runtime.worker.prepare(claim);
    owner.tx.executeWithoutResult(status->runtime.worker.publish(claim,prepared));
    assertThat(db.sql("select state from ouf_udp.lot_candidate").query(String.class).single()).isEqualTo("PROMOTED");
    return csv;
  }

  /** Every item of the table, a small page at a time. */
  private List<JsonNode> pages(CsvLotFixture csv,String contract,ServingAuthorizationContext auth){
    var items=new ArrayList<JsonNode>();
    ObjectNode request=csv.search.deepCopy().put("contract",contract).put("pageSize",2);
    request.remove("limit");
    for(;;){
      JsonNode page=CsvLinks.CONTRACT.equals(contract)?lots.publishedV2(request,auth):JSON.valueToTree(lots.published(request,auth));
      assertThat(page.get("count").asInt()).isEqualTo(ROWS);
      page.get("items").forEach(items::add);
      if(!page.path("nextCursor").isTextual())break;
      assertThat(page.get("items")).hasSize(2);
      request.set("cursor",page.get("nextCursor"));
    }
    return items;
  }
  private List<UUID> roots(CsvLotFixture csv){
    return db.sql("""
        select o.urban_object_id from ouf_udp.lot_object o join ouf_udp.lot_current g using(visible_hash)
        where o.body->>'typeCode'=:type order by 1
        """).param("type",csv.type).query(UUID.class).list();
  }
  private GovernedServingService serving(){
    var serving=new GovernedServingService(db,JSON,mock(AcquisitionEvidenceService.class));
    org.springframework.test.util.ReflectionTestUtils.setField(serving,"lots",lots);
    return serving;
  }

  private void everyRow(CsvLotFixture csv,ServingAuthorizationContext auth){
    var roots=roots(csv);
    assertThat(roots).hasSize(ROWS);
    var names=roots.stream().map(UUID::toString).toList();
    var pinned=lots.generation(csv.search,auth.tenantId());
    assertThat(LotOverview.of(lots,csv.search,pinned,auth).rows(SEARCH)).isEqualTo(ROWS);
    assertThat(lots.csvReceipt(csv.search,auth).count()).isEqualTo(ROWS);
    for(String contract:List.of("ouf.published-data.v1",CsvLinks.CONTRACT))
      assertThat(pages(csv,contract,auth)).extracting(item->str(item,"id")).as(contract).isEqualTo(names);
    var type=db.sql("select canonical_type from ouf_udp.lot_object where urban_object_id=:id limit 1").param("id",roots.getFirst())
        .query(String.class).single();
    var found=serving().search(type,ROWS+5,null,auth);
    assertThat(found.items()).extracting(item->item.get("urbanObjectId")).isEqualTo(roots);
    int links=0;
    for(var id:roots){
      var row=lots.current(id,auth).orElseThrow();
      assertThat(lots.project(row,READ,auth)).as("object").isNotNull().containsEntry("urbanObjectId",id);
      assertThat(lots.history(row,Long.MAX_VALUE,null,5,auth).items()).hasSize(1);
      assertThatCode(()->lots.lineage(row,null,auth)).doesNotThrowAnyException();
      for(boolean inbound:List.of(false,true))links+=lots.relationships(row,inbound,null,50,auth).items().size();
    }
    int expected=db.sql("select count(*) from ouf_udp.lot_edge join ouf_udp.lot_current using(visible_hash)").query(Integer.class).single();
    assertThat(links).isEqualTo(expected);
    assertThat(lots.relatedCount(csv.search,auth).get("count").asInt()).isEqualTo(expected);
  }

  @Test void csvCountIsOnlyTheInstalledPublicationPaths() throws Exception {
    var csv=published(false,LotCsvEmptyCellsTest::coded);
    var before=lots.relatedCount(csv.search,INNER);
    var pinned=lots.generation(csv.search,INNER.tenantId());
    var list=db.sql("select partition_id from ouf_udp.lot_current where visible_hash=:h")
        .param("h",pinned.visibleHash()).query(String.class).single();
    var rule=(com.fasterxml.jackson.databind.node.ObjectNode)LotReferencesIndexTest.spec().get("rule");
    rule.put("da",list);
    ((com.fasterxml.jackson.databind.node.ObjectNode)rule.path("a")).put("elenco",list);
    db.sql("""
        insert into ouf_udp.lot_reference_definition(tenant_id,kind,name,version,definition,decision_ref)
        values(:t,'regola','outside',1,cast(:rule as jsonb),'fixture')
        """).param("t",INNER.tenantId()).param("rule",rule.toString()).update();
    new LotReferenceInstallation(db,owner.tx).advance();
    assertThat(LotReferenceIndex.active(db,INNER.tenantId(),list)).hasSize(1);
    assertThat(lots.relatedCount(csv.search,INNER)).isEqualTo(before);
  }

  @ParameterizedTest @CsvSource({"false,false","false,true","true,false","true,true"})
  void aRowWithAnEmptyColumnIsInEveryReading(boolean grouped,boolean code) throws Exception {
    var csv=published(grouped,code?LotCsvEmptyCellsTest::coded:LotCsvEmptyCellsTest::numbered);
    everyRow(csv,PUBLIC);
    everyRow(csv,INNER);
    // An empty cell stays empty.
    String iri=code?THIRD:str(csv.mapping.at("/include/0/target"),"propertyIri");
    assertThat(pages(csv,"ouf.published-data.v1",PUBLIC)).filteredOn(item->!item.get("values").has(iri)).hasSize(4);
    assertThat(pages(csv,CsvLinks.CONTRACT,PUBLIC)).filteredOn(item->item.get("properties").isEmpty()).hasSize(4)
        .filteredOn(item->item.get("groups").isEmpty()).hasSize(1);
    // Counted by class it is the same as object by object, for every reader.
    assertThat(LotReadings.same(db,owner.tx,csv.search,"empty cells")).isPositive();
  }

  @ParameterizedTest @ValueSource(booleans={false,true})
  void aReservedColumnDoesNotTellWhetherItIsEmpty(boolean grouped) throws Exception {
    var csv=published(grouped,LotCsvEmptyCellsTest::mixed);
    everyRow(csv,PUBLIC);
    everyRow(csv,INNER);
    String secret=str(csv.mapping.at("/include/0/target"),"propertyIri");
    var shapes=new HashMap<Boolean,List<String>>(Map.of(false,new ArrayList<>(),true,new ArrayList<>()));
    var full=new HashSet<>(db.sql("""
        select o.urban_object_id::text from ouf_udp.lot_object o join ouf_udp.lot_current using(visible_hash)
        where jsonb_exists(o.body->'properties',:iri)
        """).param("iri",secret).query(String.class).list());
    assertThat(full).hasSize(ROWS/2);
    for(var item:pages(csv,CsvLinks.CONTRACT,PUBLIC)){
      assertThat(item.toString()).doesNotContain("SECRET",secret);
      var row=lots.current(UUID.fromString(str(item,"id")),PUBLIC).orElseThrow();
      var object=lots.project(row,READ,PUBLIC);
      assertThat(object.toString()).doesNotContain("SECRET",secret);
      shapes.get(full.contains(str(item,"id"))).add(item.get("properties").size()+" "+item.get("groups").size()+" "+object.keySet());
    }
    shapes.values().forEach(Collections::sort);
    assertThat(shapes.get(true)).isEqualTo(shapes.get(false));
    assertThat(LotReadings.same(db,owner.tx,csv.search,"reserved and empty")).isPositive();
  }

  /** The rule closes the links together with the last public column of the row. */
  @ParameterizedTest @ValueSource(booleans={false,true})
  void whoMayReadNoColumnOfTheRowDoesNotKnowThatItIsThere(boolean everything) throws Exception {
    var csv=published(true,LotCsvEmptyCellsTest::numbered);
    var approved=Visibility.approved(csv.mapping);
    var columns=new TreeSet<>(approved.columns());
    columns.remove(str(csv.mapping.at("/include/0/target"),"propertyIri"));
    if(everything)columns.clear();
    var now=Visibility.next(csv.mapping,approved,new Visibility.Open(columns,new TreeSet<>(approved.links())),
        new Visibility.Open(new TreeSet<>(),new TreeSet<>()));
    assertThat(now.columns()).hasSize(everything?0:1);
    assertThat(now.links()).isEmpty();
    db.sql("""
        insert into ouf_udp.publication_visibility(partition_id,number,origin,bundle_ref,columns,links,state_hash)
        select id,1,'VERSION',:r,cast(:c as jsonb),'[]','x' from ouf_udp.lot_partition where visible_hash is not null
        """).param("r",csv.ref).param("c",now.json().get("columns").toString()).update();
    var request=csv.search.deepCopy().put("pageSize",2);
    request.remove("limit");
    for(var reading:List.<Runnable>of(()->lots.csvReceipt(csv.search,PUBLIC),
        ()->lots.published(request.deepCopy().put("contract","ouf.published-data.v1"),PUBLIC),
        ()->lots.publishedV2(request.deepCopy().put("contract",CsvLinks.CONTRACT),PUBLIC)))
      assertThatThrownBy(reading::run).isInstanceOf(ResponseStatusException.class).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE")
          .hasMessageNotContaining("12");
    for(var id:roots(csv)){
      var row=lots.current(id,PUBLIC).orElseThrow();
      assertThat(lots.project(row,READ,PUBLIC)).isNull();
      assertThatThrownBy(()->lots.relationships(row,true,null,50,PUBLIC)).hasMessageContaining("UDP_OBJECT_NOT_VISIBLE");
    }
    everyRow(csv,INNER);
    assertThat(LotReadings.same(db,owner.tx,csv.search,"closed")).isPositive();
  }

  private long objectsRead(){
    return db.sql("""
        select sum(coalesce(seq_tup_read,0)+coalesce(idx_tup_fetch,0))::bigint from pg_stat_xact_user_tables
        where schemaname='ouf_udp' and relname like 'lot\\_object%'
        """).query(Long.class).single();
  }

  /** The count comes from the classes: a page reads the objects of the page, however many rows the file has. */
  @Test void theRowsOfALargeFileAreCountedWithoutReadingThem() throws Exception {
    var csv=published(true,LotCsvEmptyCellsTest::numbered);
    int times=Integer.getInteger("csv.rows",3_000)/ROWS,rows=ROWS*times;
    owner.tx.executeWithoutResult(status->{
      status.setRollbackOnly();
      db.sql("set local session_replication_role=replica").update();
      db.sql("""
          insert into ouf_udp.lot_object select (jsonb_populate_record(o,jsonb_build_object('urban_object_id',gen_random_uuid(),
            'revision_id',gen_random_uuid()))).* from ouf_udp.lot_object o cross join generate_series(2,:n) where o.body->>'typeCode'=:type
          """).param("n",times).param("type",csv.type).update();
      db.sql("update ouf_udp.lot_presence set objects=objects*:n where class in (select class from ouf_udp.lot_class where type_code=:type)")
          .param("n",times).param("type",csv.type).update();
      db.sql("update ouf_udp.lot_class set objects=objects*:n where type_code=:type").param("n",times).param("type",csv.type).update();
      db.sql("update ouf_udp.lot_candidate set outcome=jsonb_set(outcome,'{represented}',to_jsonb(:rows))").param("rows",rows).update();
      db.sql("analyze ouf_udp.lot_object").update();
      lots.csvMaxRows=1_000_000;
      ObjectNode request=csv.search.deepCopy().put("contract",CsvLinks.CONTRACT).put("pageSize",50);
      request.remove("limit");
      var readings=new LinkedHashMap<String,java.util.function.Supplier<Integer>>();
      readings.put("receipt",()->lots.csvReceipt(csv.search,PUBLIC).count());
      readings.put("page",()->lots.publishedV2(request,PUBLIC).get("count").asInt());
      readings.put("links",()->{lots.relatedCount(csv.search,PUBLIC);return rows;});
      for(int turn=0;turn<2;turn++)readings.forEach((name,reading)->{
        long before=objectsRead(),began=System.nanoTime();
        int count=reading.get();
        long read=objectsRead()-before,ms=(System.nanoTime()-began)/1_000_000;
        System.out.printf("overview %s rows=%d count=%d read=%d ms=%d%n",name,rows,count,read,ms);
        assertThat(count).isEqualTo(rows);
        assertThat(read).as(name).isLessThan(1_000);
      });
    });
  }
}
