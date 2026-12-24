package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotRuntimeTest.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.AutowireCapableBeanFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/** One original per run and part, on the real catalog. Every stop is followed by the same request or by the cleanup. */
class LakeOriginalsTest extends LotPostgresContext {
  /** The machine stops here: nothing after this point runs. */
  static final class Crash extends Error {}

  /** Same promises as S3: the object appears only with its last byte and is never overwritten. */
  static final class Deposit implements LakeObjectStoragePort {
    final Map<String,byte[]> objects=new ConcurrentHashMap<>();
    final List<String> calls=Collections.synchronizedList(new ArrayList<>());
    volatile boolean down;
    volatile Runnable before=()->{},after=()->{};

    private void call(String name){
      calls.add(name);
      if(down)throw PublicationAccessFailure.network();
    }
    @Override public void putOriginal(String key,InputStream body,long size,String media,String hash){
      call("PUT");
      before.run();
      var received=new ByteArrayOutputStream();
      try{
        var buffer=new byte[7];
        for(int n;(n=body.read(buffer))>=0;)received.write(buffer,0,n);
      }catch(IOException stopped){throw PublicationAccessFailure.network();}
      assertThat(received.size()).isEqualTo((int)size);
      objects.putIfAbsent(key,received.toByteArray());
      after.run();
    }
    @Override public Optional<StoredObject> head(String key){
      call("HEAD");
      return Optional.ofNullable(objects.get(key)).map(b->new StoredObject(key,RuntimeLakeApi.hash(b),b.length,true));
    }
    @Override public Optional<StoredObject> prove(String key){return head(key);}
    @Override public byte[] read(String key){call("GET");return objects.get(key).clone();}
    @Override public void delete(String key){call("DELETE");objects.remove(key);}
    @Override public StoredObject put(String k,byte[] c,String m,String h){throw new AssertionError();}
    @Override public Collection<StoredObject> inventory(){throw new AssertionError();}
  }

  private static final byte[] FILE="sigla;titolo;segreto\nM01;Luce;riservato\n".getBytes(StandardCharsets.UTF_8);
  @Autowired JdbcClient db;
  @Autowired TransactionTemplate tx;
  @Autowired LakeCatalogRepository catalog;
  @Autowired HandoffIntakeService intake;
  @Autowired AutowireCapableBeanFactory beans;
  private final Deposit deposit=new Deposit();
  private final String run=UUID.randomUUID().toString();
  private LakeOriginals originals;

  @BeforeEach void setup(){
    // The scheduled cleanup must see only the rows of this test.
    db.sql("truncate ouf_udp.lake_original,ouf_udp.lot_attestation cascade").update();
    originals=restarted();
  }

  @SuppressWarnings("unchecked") private LakeOriginals restarted(){
    ObjectProvider<LakeObjectStoragePort> provider=mock(ObjectProvider.class);
    when(provider.getIfAvailable()).thenReturn(deposit);
    return new LakeOriginals(db,tx,catalog,provider,365,"AUDIT",60);
  }

  private LakeOriginals.Part part(int number,byte[] bytes){return part(run,number,bytes,"text/csv");}
  private static LakeOriginals.Part part(String run,int number,byte[] bytes,String media){
    return new LakeOriginals.Part(TENANT,SOURCE,run,number,RuntimeLakeApi.hash(bytes),bytes.length,media);
  }
  private LakeOriginals.Receipt send(int number,byte[] bytes){
    return originals.receive(part(number,bytes),new ByteArrayInputStream(bytes),false,()->{});
  }
  private static byte[] bytes(String text){return text.getBytes(StandardCharsets.UTF_8);}
  private static byte[] unique(){return bytes("id\n"+UUID.randomUUID()+"\n");}

  private List<String> states(){
    return db.sql("""
        select o.state||' '||l.state from ouf_udp.lake_original o join ouf_udp.lake_object l using(lake_object_id)
        where o.run_id=:run order by o.touched_at,o.state
        """).param("run",UUID.fromString(run)).query(String.class).list();
  }
  private void age(){
    db.sql("update ouf_udp.lake_original set touched_at=touched_at-interval '61 minutes' where run_id=:run")
        .param("run",UUID.fromString(run)).update();
  }
  private void refused(int status,String code,org.assertj.core.api.ThrowableAssert.ThrowingCallable call){
    assertThatThrownBy(call).isInstanceOfSatisfying(LotBulk.Refused.class,e->
        assertThat(e.status+" "+e.code).isEqualTo(status+" "+code));
  }
  private void waits(org.assertj.core.api.ThrowableAssert.ThrowingCallable call){
    assertThatThrownBy(call).isInstanceOfSatisfying(PublicationAccessFailure.class,e->assertThat(e.retryable()).isTrue());
  }

  @Test void oneOriginalOneObjectAndTheSameReceipt(){
    byte[] file=unique();
    var first=send(1,file);
    assertThat(first.duplicate()).isFalse();
    assertThat(deposit.calls).containsExactly("PUT","HEAD");
    var stored=catalog.get(first.lake());
    assertThat(stored.state()).isEqualTo("VERIFIED");
    assertThat(stored.accessLabel()).isEqualTo("RESTRICTED");
    assertThat(stored.type()).isEqualTo(LakeOriginals.TYPE);
    assertThat(deposit.objects.get(stored.locator())).isEqualTo(file);
    originals=restarted();
    assertThat(send(1,file)).isEqualTo(new LakeOriginals.Receipt(first.lake(),true));
    assertThat(deposit.calls).doesNotContain("DELETE","GET").containsOnlyOnce("PUT");
    assertThat(states()).containsExactly("STORED VERIFIED");
  }

  @Test void differentContentIsAConflictAndChangesNothing(){
    byte[] file=unique();
    var first=send(1,file);
    refused(409,"UDP_ORIGINAL_CONFLICT",()->send(1,unique()));
    refused(409,"UDP_ORIGINAL_CONFLICT",()->originals.receive(part(run,1,file,"application/json"),
        new ByteArrayInputStream(file),false,()->{}));
    assertThat(send(1,file).lake()).isEqualTo(first.lake());
    assertThat(deposit.objects).hasSize(1);
    refused(422,"UDP_LOT_SCOPE_MISMATCH",()->originals.receive(new LakeOriginals.Part(TENANT,"other",run,1,
        RuntimeLakeApi.hash(file),file.length,"text/csv"),new ByteArrayInputStream(file),false,()->{}));
  }

  @Test void alteredBodyLeavesNoObjectAndTheRightOnePasses(){
    byte[] file=unique(),altered=file.clone();
    altered[altered.length-1]^=1;
    refused(422,"UDP_LOT_HASH_MISMATCH",()->originals.receive(part(1,file),new ByteArrayInputStream(altered),false,()->{}));
    assertThat(deposit.objects).isEmpty();
    var stored=send(1,file);
    // A repetition is read and checked too: a hash in a header proves nothing.
    refused(422,"UDP_LOT_HASH_MISMATCH",()->originals.receive(part(1,file),new ByteArrayInputStream(altered),false,()->{}));
    assertThat(send(1,file).lake()).isEqualTo(stored.lake());
  }

  @Test void interruptedBodyIsAWait(){
    byte[] file=unique();
    waits(()->originals.receive(part(1,file),new ByteArrayInputStream(file,0,file.length-3),false,()->{}));
    assertThat(deposit.objects).isEmpty();
    assertThat(states()).containsExactly("RECEIVING STAGED");
    waits(()->originals.receive(part(1,file),new SequenceInputStream(new ByteArrayInputStream(file,0,5),new InputStream(){
      @Override public int read()throws IOException{throw new IOException("connection lost");}
    }),false,()->{}));
    assertThat(send(1,file).duplicate()).isFalse();
    assertThat(states()).containsExactly("STORED VERIFIED");
  }

  @Test void unreachableDepositIsAWait(){
    byte[] file=unique();
    deposit.down=true;
    waits(()->send(1,file));
    waits(()->send(1,file));
    deposit.down=false;
    assertThat(send(1,file).duplicate()).isFalse();
    assertThat(states()).containsExactly("STORED VERIFIED");
  }

  @Test void stopBeforeTheWriteResumes(){
    byte[] file=unique();
    deposit.before=()->{throw new Crash();};
    assertThatThrownBy(()->send(1,file)).isInstanceOf(Crash.class);
    deposit.before=()->{};
    originals=restarted();
    assertThat(send(1,file).duplicate()).isFalse();
    assertThat(states()).containsExactly("STORED VERIFIED");
  }

  @Test void stopBetweenTheWriteAndTheCatalogResumesWithoutWritingAgain(){
    byte[] file=unique();
    deposit.after=()->{throw new Crash();};
    assertThatThrownBy(()->send(1,file)).isInstanceOf(Crash.class);
    assertThat(states()).containsExactly("RECEIVING STAGED");
    originals=restarted();
    assertThat(send(1,file).duplicate()).isFalse();
    assertThat(deposit.calls).containsExactly("PUT","HEAD");
    assertThat(states()).containsExactly("STORED VERIFIED");
  }

  @Test void bytesNobodyComesBackForAreRemovedAlone(){
    byte[] file=unique(),kept=unique();
    deposit.after=()->{throw new Crash();};
    assertThatThrownBy(()->send(1,file)).isInstanceOf(Crash.class);
    deposit.after=()->{};
    send(2,kept);
    originals=restarted();
    originals.sweep();
    assertThat(states()).containsExactlyInAnyOrder("RECEIVING STAGED","STORED VERIFIED");
    age();
    originals.sweep();
    assertThat(states()).containsExactlyInAnyOrder("ABANDONED FAILED","STORED VERIFIED");
    // A write of the last attempt may still be arriving: the bytes go only after another interval.
    assertThat(deposit.objects).hasSize(2);
    age();
    deposit.down=true;
    originals.poll();
    assertThat(states()).containsExactlyInAnyOrder("ABANDONED FAILED","STORED VERIFIED");
    deposit.down=false;
    originals=restarted();
    originals.sweep();
    assertThat(states()).containsExactlyInAnyOrder("CLEANED FAILED","STORED VERIFIED");
    assertThat(deposit.objects.values()).containsExactly(kept);
    assertThat(send(1,file).duplicate()).isFalse();
    assertThat(states()).containsExactlyInAnyOrder("CLEANED FAILED","STORED VERIFIED","STORED VERIFIED");
  }

  @Test void aPageReadAgainReplacesTheOneNeverConfirmed(){
    byte[] first=unique(),second=unique();
    deposit.after=()->{throw new Crash();};
    assertThatThrownBy(()->send(1,first)).isInstanceOf(Crash.class);
    deposit.after=()->{};
    var stored=send(1,second);
    assertThat(states()).containsExactly("ABANDONED FAILED","STORED VERIFIED");
    age();
    originals.sweep();
    assertThat(deposit.objects.values()).containsExactly(second);
    assertThat(deposit.objects).containsKey(catalog.get(stored.lake()).locator());
    refused(409,"UDP_ORIGINAL_CONFLICT",()->send(1,first));
  }

  @Test void simultaneousRequestsAgree() throws Exception {
    byte[] file=unique(),other=unique();
    for(var contents:List.of(List.of(file,file,file,file),List.of(other,unique(),other,unique()))){
      int number=contents.getFirst()==file?1:2;
      var start=new CyclicBarrier(4);
      var answers=new ArrayList<Future<Object>>();
      try(var pool=Executors.newFixedThreadPool(4)){
        for(var content:contents)answers.add(pool.submit(()->{
          start.await(5,TimeUnit.SECONDS);
          for(;;)try{return send(number,content).lake();}
          catch(LotBulk.Refused refused){return refused.code;}
          catch(PublicationAccessFailure again){assertThat(again.retryable()).isTrue();}
        }));
        var seen=new HashSet<Object>();
        for(var answer:answers)seen.add(answer.get(30,TimeUnit.SECONDS));
        assertThat(seen.stream().filter(UUID.class::isInstance)).hasSize(1);
        assertThat(seen).hasSize(number);
        assertThat(db.sql("select count(*) from ouf_udp.lake_original where run_id=:run and part=:n and state='STORED'")
            .param("run",UUID.fromString(run)).param("n",number).query(Long.class).single()).isOne();
      }
    }
  }

  @Test void partsWithoutByteRangesAndIdenticalPages(){
    byte[] sheet=unique(),page=unique();
    originals.receive(part(run,1,sheet,"application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        new ByteArrayInputStream(sheet),false,()->{});
    var second=originals.receive(part(run,2,page,"application/json"),new ByteArrayInputStream(page),false,()->{});
    deposit.calls.clear();
    var third=originals.receive(part(run,3,page,"application/json"),new ByteArrayInputStream(page),false,()->{});
    assertThat(third).isEqualTo(new LakeOriginals.Receipt(second.lake(),false));
    assertThat(deposit.calls).containsExactly("HEAD");
    var empty=new byte[0];
    assertThat(originals.receive(part(run,4,empty,"application/json"),new ByteArrayInputStream(empty),false,()->{}).duplicate()).isFalse();
  }

  @Test void lostSharedBytesAreWrittenAgain(){
    byte[] page=unique();
    var first=send(1,page);
    deposit.objects.clear();
    waits(()->send(2,page));
    assertThat(catalog.get(first.lake()).state()).isEqualTo("QUARANTINED");
    assertThat(send(2,page).lake()).isNotEqualTo(first.lake());
    // No lot uses the first part yet, so the sender can still repair it.
    assertThat(send(1,page).duplicate()).isFalse();
    assertThat(states()).containsExactlyInAnyOrder("ABANDONED QUARANTINED","ABANDONED QUARANTINED","STORED VERIFIED","STORED VERIFIED");
    age();
    originals.sweep();
    assertThat(deposit.objects).hasSize(1);
  }

  private LotRuntimeTest closedLot() throws Exception {
    var fixture=new LotRuntimeTest();
    beans.autowireBean(fixture);
    fixture.setup();
    ((com.fasterxml.jackson.databind.node.ObjectNode)fixture.event.get("lot")).put("ingestionRunId",run)
        .put("lotId",UUID.randomUUID().toString());
    fixture.event.put("outcomeHash",unsigned(fixture.event,"outcomeHash"));
    return fixture;
  }
  private String candidate(JsonNode lot){return LotIntake.Scope.of(lot).id();}

  @Test void afterTheOutcomeOnlyKnownPartsCanFinish() throws Exception {
    var fixture=closedLot();
    byte[] file=unique(),page=unique();
    send(1,file);
    deposit.after=()->{throw new Crash();};
    assertThatThrownBy(()->send(2,page)).isInstanceOf(Crash.class);
    deposit.after=()->{};
    fixture.intake.accept(fixture.event,false,null);
    assertThat(send(1,file).duplicate()).isTrue();
    refused(409,"UDP_ORIGINAL_CLOSED",()->send(2,unique()));
    assertThat(send(2,page).duplicate()).isFalse();
    refused(409,"UDP_ORIGINAL_CLOSED",()->send(3,unique()));
  }

  @Test void oneReferencePerLotAndSafeOnlyThen() throws Exception {
    var fixture=closedLot();
    byte[] file=unique(),page=unique();
    var a=new LotBulk.Original(1,send(1,file).lake(),RuntimeLakeApi.hash(file),file.length);
    fixture.intake.accept(fixture.event,false,null);
    String candidate=candidate(fixture.event.get("lot"));
    java.util.function.Consumer<List<LotBulk.Original>> retain=list->tx.executeWithoutResult(
        s->originals.retain(candidate,TENANT,SOURCE,run,list));
    assertThat(originals.custody(TENANT,SOURCE,run).safe()).isFalse();
    refused(409,"UDP_LOT_ORIGINAL_REQUIRED",()->retain.accept(List.of(a,new LotBulk.Original(2,a.lake(),a.hash(),a.bytes()))));
    refused(409,"UDP_LOT_CONFLICT",()->retain.accept(List.of(new LotBulk.Original(1,a.lake(),RuntimeLakeApi.hash(page),a.bytes()))));
    refused(409,"UDP_LOT_CONFLICT",()->retain.accept(List.of(new LotBulk.Original(1,UUID.randomUUID(),a.hash(),a.bytes()))));
    assertThat(catalog.get(a.lake()).blockingLineageRefs()).isZero();
    for(int i=0;i<3;i++)retain.accept(List.of(a));
    assertThat(catalog.get(a.lake()).blockingLineageRefs()).isOne();
    assertThat(originals.custody(TENANT,SOURCE,run)).isEqualTo(new LakeOriginals.Custody(true,
        List.of(new LakeOriginals.Held(1,a.hash(),a.bytes(),true))));
    assertThat(originals.custody(TENANT,"other",run)).isEqualTo(new LakeOriginals.Custody(false,List.of()));
    deposit.objects.replaceAll((k,v)->page);
    assertThat(originals.custody(TENANT,SOURCE,run).safe()).isFalse();
    deposit.down=true;
    waits(()->originals.custody(TENANT,SOURCE,run));
  }

  @Test void readersOfAnElementNeverGetTheOriginal() throws Exception {
    var fixture=closedLot();
    var receipt=send(1,FILE);
    var storage=beans.getBean(HandoffLakeCommitRuntimeTest.Storage.class);
    var raw=catalog.get(receipt.lake());
    storage.objects.put(raw.locator(),new HandoffLakeCommitRuntimeTest.Storage.Entry(bytes("{\"segreto\":\"riservato\"}"),raw.hash()));
    var payload=new HashMap<String,Object>(Map.of("rawObjectRef","lake://"+receipt.lake(),"ingestionRunId",run));
    var identity=new HashMap<String,Object>(Map.of("sourceId",SOURCE,"typeCode","record"));
    java.util.function.Consumer<Boolean> denied=bulk->assertThatThrownBy(()->intake.sourceRaw(payload,identity,bulk))
        .isInstanceOf(ResponseStatusException.class).hasMessageContaining("UDP_RAW_REFERENCE_NOT_VERIFIED");
    // The element says it is the original itself: still not a way in.
    for(String type:List.of("record",LakeOriginals.TYPE)){
      identity.put("typeCode",type);
      denied.accept(false);
      denied.accept(true);
    }
    identity.put("typeCode","record");
    fixture.intake.accept(fixture.event,false,null);
    tx.executeWithoutResult(s->originals.retain(candidate(fixture.event.get("lot")),TENANT,SOURCE,run,
        List.of(new LotBulk.Original(1,receipt.lake(),RuntimeLakeApi.hash(FILE),FILE.length))));
    denied.accept(false);
    assertThat(intake.sourceRaw(payload,identity,true)).isEqualTo(catalog.get(receipt.lake()));
    var original=catalog.get(receipt.lake());
    for(var read:List.<org.assertj.core.api.ThrowableAssert.ThrowingCallable>of(()->intake.lotRaw(original),
        ()->intake.readRaw(original,null),()->fixture.lake.proveRaw(original.id(),TENANT,SOURCE,LakeOriginals.TYPE,original.hash())))
      assertThatThrownBy(read).isInstanceOf(ResponseStatusException.class).hasMessageContaining("UDP_RAW_ORIGINAL_RESTRICTED");
    payload.put("ingestionRunId",UUID.randomUUID().toString());
    denied.accept(true);
    // In a grouped lot a RAW per element does not exist.
    payload.put("ingestionRunId",run);
    var single=fixture.lake.store(unique(),TENANT,SOURCE,"record","RAW","application/json","AUDIT","OPEN",
        java.time.OffsetDateTime.now().plusDays(1),run);
    payload.put("rawObjectRef","lake://"+single.id());
    denied.accept(true);
    assertThat(intake.sourceRaw(payload,identity)).isEqualTo(single);
  }

  @Test void withdrawnPermissionStopsTheReceiptAndTheCleanupTakesTheBytes(){
    byte[] file=unique();
    var revoked=new java.util.concurrent.atomic.AtomicBoolean();
    deposit.after=()->revoked.set(true);
    Runnable authorize=()->{if(revoked.get())throw LotHead.denied();};
    assertThatThrownBy(()->originals.receive(part(1,file),new ByteArrayInputStream(file),false,authorize))
        .isInstanceOf(ResponseStatusException.class);
    assertThat(states()).containsExactly("RECEIVING STAGED");
    age();
    originals.sweep();
    age();
    originals.sweep();
    assertThat(deposit.objects).isEmpty();
  }

  @Test void theDatabaseRefusesEveryOtherTransition(){
    send(1,unique());
    for(String change:List.of("state='RECEIVING'","state='CLEANED'","content_hash='sha256:"+"0".repeat(64)+"'","part=9"))
      assertThatThrownBy(()->db.sql("update ouf_udp.lake_original set "+change).update()).hasMessageContaining("UDP_ORIGINAL_");
    assertThatThrownBy(()->db.sql("delete from ouf_udp.lake_original").update()).hasMessageContaining("UDP_ORIGINAL_IMMUTABLE");
  }
}
