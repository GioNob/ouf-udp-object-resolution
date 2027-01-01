package it.comune.trieste.ouf.udp;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/**
 * The original of an acquisition, kept once and RESTRICTED (D-197). States and transitions are in V66.
 * No transaction is open while bytes travel: register, write and prove, then complete.
 * The switch of the routes closes LakeOriginalApi only: what was already accepted is still finished and cleaned.
 */
@Service
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LakeOriginals {
  /** Never the type of an element, so a reader of one element cannot match the whole acquisition. */
  static final String TYPE="ouf.acquisition-original.v1";

  record Part(String tenant,String source,String run,int number,String hash,long bytes,String media){}
  record Receipt(UUID lake,boolean duplicate){}
  record Held(int part,String hash,long bytes,boolean safe){}
  record Custody(boolean safe,List<Held> parts){}
  private record Lake(UUID id,String state,long version,String locator){}
  private record Copy(UUID id,String state,String candidate,Lake lake,Part part){
    boolean is(String expected){return expected.equals(state);}
    boolean verified(){return "VERIFIED".equals(lake.state());}
  }
  private record Attempt(Copy copy,boolean fresh){}

  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final LakeCatalogRepository catalog;
  private final ObjectProvider<LakeObjectStoragePort> storage;
  private final int retentionDays,abandonMinutes;
  private final String retentionClass;
  private final LotWorkerCycle cycle=new LotWorkerCycle(LakeOriginals.class);
  @Autowired CsvRunAuthority runs;

  LakeOriginals(JdbcClient db,TransactionTemplate tx,LakeCatalogRepository catalog,ObjectProvider<LakeObjectStoragePort> storage,
      @Value("${ouf.udp.lake.raw-retention-days:0}") int retentionDays,
      @Value("${ouf.udp.lake.raw-retention-class:}") String retentionClass,
      @Value("${ouf.udp.lot-bulk.abandon-minutes:60}") int abandonMinutes){
    // One write lasts at most S3LakeConfiguration.ORIGINAL_SECONDS. The cleanup must never meet it.
    if(abandonMinutes<5)throw new IllegalArgumentException("ouf.udp.lot-bulk.abandon-minutes");
    this.db=db;
    this.tx=tx;
    this.catalog=catalog;
    this.storage=storage;
    this.retentionDays=retentionDays;
    this.retentionClass=retentionClass;
    this.abandonMinutes=abandonMinutes;
  }

  /** The body on its way to storage. Its last bytes are withheld unless the whole matches the declared hash. */
  private static final class Body extends InputStream {
    private final InputStream in;
    private final String expected;
    private final MessageDigest digest;
    private long left;
    private boolean altered;

    Body(InputStream in,Part part){
      this.in=in;
      expected=part.hash();
      left=part.bytes();
      try{digest=MessageDigest.getInstance("SHA-256");}
      catch(java.security.NoSuchAlgorithmException unavailable){throw new IllegalStateException(unavailable);}
      if(left==0)finish();
    }

    private void finish(){
      altered=!expected.equals("sha256:"+HexFormat.of().formatHex(digest.digest()));
    }
    @Override public int read(byte[] target,int offset,int length) throws IOException {
      if(length==0)return 0;
      if(left>0){
        int n=in.read(target,offset,(int)Math.min(length,left));
        if(n<0)throw new EOFException("UDP_ORIGINAL_INTERRUPTED");
        digest.update(target,offset,n);
        left-=n;
        if(left==0)finish();
        if(!altered)return n;
      }
      if(altered)throw new IOException("UDP_ORIGINAL_ALTERED");
      return -1;
    }
    @Override public int read() throws IOException {
      var one=new byte[1];
      return read(one,0,1)<0?-1:one[0]&0xff;
    }
    /** Reads what storage did not need: a repetition is checked like the first delivery. */
    void drain(){
      try{
        var buffer=new byte[8192];
        while(read(buffer,0,buffer.length)>=0){}
      }catch(IOException stopped){
        verify();
        throw PublicationAccessFailure.network();
      }
    }
    void verify(){
      if(altered)throw new LotBulk.Refused(422,"UDP_LOT_HASH_MISMATCH");
    }
  }

  Receipt receive(Part part,InputStream input,boolean owner,Runnable authorize){
    if(retentionDays<1 || retentionDays>36500 || retentionClass.isBlank())
      throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"UDP_LAKE_POLICY_REQUIRED");
    if(owner && runs==null)throw LotHead.denied();
    var body=new Body(input,part);
    var proof=owner?runs.client.run(part.tenant(),part.source(),part.run(),CsvOwnerClient.Operation.RAW):null;
    var attempt=write(part,proof,authorize,()->register(part));
    var copy=attempt.copy();
    if(copy.is("STORED")){
      body.drain();
      if(!copy.part().equals(part))throw new LotBulk.Refused(409,"UDP_ORIGINAL_CONFLICT");
      return new Receipt(copy.lake().id(),true);
    }
    var port=storage();
    boolean present=!attempt.fresh() && proven(port,copy);
    if(!present)try{
      port.putOriginal(copy.lake().locator(),body,part.bytes(),part.media(),part.hash());
    }catch(RuntimeException failure){
      body.verify();
      throw failure;
    }
    body.drain();
    if(!present && !proven(port,copy))throw PublicationAccessFailure.network();
    return write(part,proof==null?null:runs.renew(proof),authorize,()->complete(copy.id()));
  }

  private <T> T write(Part part,CsvOwnerClient.Proof proof,Runnable authorize,Supplier<T> effect){
    if(proof!=null)return runs.original(proof,authorize,effect);
    return OwnerDeadline.limit(tx).execute(status->{
      ApiQuarantineService.lockSource(db,part.tenant(),part.source());
      // The runs of an owner's source need the owner's live grant.
      if(db.sql("""
          select exists(select from ouf_udp.lot_attestation where tenant_id=:t and source_id=:s
            and capabilities->>'sourceBinding'='OWNER')
          """).param("t",part.tenant()).param("s",part.source()).query(Boolean.class).single())throw LotHead.denied();
      authorize.run();
      T result=effect.get();
      OwnerDeadline.check();
      return result;
    });
  }

  private Attempt register(Part part){
    var live=copies("o.tenant_id=:t and o.run_id=cast(:run as uuid) and o.part=:n and o.state in ('RECEIVING','STORED')",
        Map.of("t",part.tenant(),"run",part.run(),"n",part.number())).stream().findFirst().orElse(null);
    if(live!=null){
      if(!live.part().source().equals(part.source()))throw new LotBulk.Refused(422,"UDP_LOT_SCOPE_MISMATCH");
      boolean same=live.part().equals(part);
      // Bytes lost before any lot used them can still be sent again.
      boolean broken=same && live.is("STORED") && live.candidate()==null && !live.verified();
      if(live.is("STORED") && !broken)return new Attempt(live,false);
      if(same && !broken){
        db.sql("update ouf_udp.lake_original set touched_at=clock_timestamp() where id=:id").param("id",live.id()).update();
        return new Attempt(live,false);
      }
    }
    if(db.sql("""
        select exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
          where p.tenant_id=:t and p.source_id=:s and c.lot->>'ingestionRunId'=:run and c.outcome is not null)
        """).param("t",part.tenant()).param("s",part.source()).param("run",part.run()).query(Boolean.class).single())
      throw new LotBulk.Refused(409,"UDP_ORIGINAL_CLOSED");
    // Nobody holds a receipt for those bytes: a page read again after a stop may differ.
    if(live!=null)abandon(live,false);
    var object=catalog.stageOriginal(part,retentionClass,OffsetDateTime.now().plusDays(retentionDays));
    var id=UUID.randomUUID();
    db.sql("""
        insert into ouf_udp.lake_original(id,tenant_id,source_id,run_id,part,content_hash,size_bytes,media_type,lake_object_id)
        values(:id,:t,:s,cast(:run as uuid),:n,:hash,:bytes,:media,:lake)
        """).param("id",id).param("t",part.tenant()).param("s",part.source()).param("run",part.run()).param("n",part.number())
        .param("hash",part.hash()).param("bytes",part.bytes()).param("media",part.media()).param("lake",object.id()).update();
    return new Attempt(new Copy(id,"RECEIVING",null,new Lake(object.id(),object.state(),object.version(),object.locator()),part),
        "STAGED".equals(object.state()));
  }

  private boolean proven(LakeObjectStoragePort port,Copy copy){
    var found=port.prove(copy.lake().locator());
    if(found.isPresent() && holds(found.get(),copy))return true;
    // A write not arrived yet is normal. A verified object without its bytes, or other bytes in its place, is lost.
    if(found.isEmpty() && !copy.verified())return false;
    tx.executeWithoutResult(status->copies("o.id=:id",Map.of("id",copy.id())).stream()
        .filter(c->c.is("RECEIVING")).forEach(c->abandon(c,true)));
    throw PublicationAccessFailure.network();
  }

  private static boolean holds(LakeObjectStoragePort.StoredObject found,Copy copy){
    return found.durable() && found.contentHash().equals(copy.part().hash()) && found.sizeBytes()==copy.part().bytes();
  }

  private Receipt complete(UUID id){
    var copy=copies("o.id=:id",Map.of("id",id)).getFirst();
    if(copy.is("STORED"))return new Receipt(copy.lake().id(),true);
    // Replaced or given up while its bytes were travelling.
    if(!copy.is("RECEIVING"))throw PublicationAccessFailure.network();
    if("STAGED".equals(copy.lake().state()))move(copy,move(copy,"DURABLE"),"VERIFIED");
    else if(!copy.verified())throw PublicationAccessFailure.network();
    state(id,"STORED");
    return new Receipt(copy.lake().id(),false);
  }

  private void abandon(Copy copy,boolean lost){
    if("STAGED".equals(copy.lake().state()))move(copy,"FAILED");
    else if(lost && copy.verified())move(copy,"QUARANTINED");
    state(copy.id(),"ABANDONED");
  }

  private void state(UUID id,String to){
    db.sql("update ouf_udp.lake_original set state=:to,touched_at=clock_timestamp() where id=:id")
        .param("to",to).param("id",id).update();
  }

  private Lake move(Copy copy,String to){return move(copy,copy.lake(),to);}
  private Lake move(Copy copy,Lake lake,String to){
    catalog.transition(lake.id(),lake.version(),lake.state(),to,"SYSTEM","",copy.part().run(),
        Map.of("originalPart",copy.part().number()));
    return new Lake(lake.id(),to,lake.version()+1,lake.locator());
  }

  private List<Copy> copies(String where,Map<String,?> params){
    return db.sql("""
        select o.*,l.state lake_state,l.state_version,l.locator
        from ouf_udp.lake_original o join ouf_udp.lake_object l using(lake_object_id) where
        """+where+" order by o.part,o.id for update of o,l").params(params).query((rs,n)->new Copy(
            rs.getObject("id",UUID.class),rs.getString("state"),rs.getString("candidate_id"),
            new Lake(rs.getObject("lake_object_id",UUID.class),rs.getString("lake_state"),rs.getLong("state_version"),rs.getString("locator")),
            new Part(rs.getString("tenant_id"),rs.getString("source_id"),rs.getString("run_id"),rs.getInt("part"),
                rs.getString("content_hash"),rs.getLong("size_bytes"),rs.getString("media_type")))).list();
  }

  /**
   * For the announcement, inside its transaction and under the source lock: every listed original is stored, and the
   * lot takes one reference to each. Repeating the announcement adds nothing. Elements never touch the counter.
   */
  void retain(String candidate,String tenant,String source,String run,List<LotBulk.Original> listed){
    var stored=copies("o.tenant_id=:t and o.source_id=:s and o.run_id=cast(:run as uuid) and o.state='STORED'",
        Map.of("t",tenant,"s",source,"run",run)).stream().collect(Collectors.toMap(c->c.part().number(),c->c));
    var added=new TreeMap<UUID,Integer>();
    var ids=new ArrayList<UUID>();
    for(var original:listed){
      var copy=stored.get(original.part());
      if(copy==null || copy.candidate()==null && !copy.verified())throw new LotBulk.Refused(409,"UDP_LOT_ORIGINAL_REQUIRED");
      if(!copy.lake().id().equals(original.lake()) || !copy.part().hash().equals(original.hash())
          || copy.part().bytes()!=original.bytes() || copy.candidate()!=null && !copy.candidate().equals(candidate))
        throw new LotBulk.Refused(409,LotBulk.CONFLICT);
      if(copy.candidate()!=null)continue;
      ids.add(copy.id());
      added.merge(copy.lake().id(),1,Integer::sum);
    }
    if(ids.isEmpty())return;
    db.sql("update ouf_udp.lake_original set candidate_id=:c where id in (:ids)").param("c",candidate).param("ids",ids).update();
    added.forEach((lake,n)->db.sql("""
        update ouf_udp.lake_object set blocking_lineage_refs=blocking_lineage_refs+:n,state_version=state_version+1
        where lake_object_id=:id
        """).param("n",n).param("id",lake).update());
  }

  /** The reference of an element in a grouped lot: the whole acquisition, as evidence of origin only. */
  static boolean referenced(JdbcClient db,LakeCatalogRepository.LakeObject raw,String run){
    return CsvColumnAccess.RESTRICTED.equals(raw.accessLabel()) && db.sql("""
        select exists(select from ouf_udp.lake_original where lake_object_id=:id and tenant_id=:t and source_id=:s
          and run_id::text=:run and state='STORED' and candidate_id is not null)
        """).param("id",raw.id()).param("t",raw.tenant()).param("s",raw.source()).param("run",run)
        .query(Boolean.class).single();
  }

  /**
   * Whether another copy of the acquisition can be deleted. Safe means referenced by its lot, so no deletion can pass,
   * and read again from storage now: the answer precedes an irreversible action and must not rest on the catalog alone.
   */
  Custody custody(String tenant,String source,String run){
    var copies=tx.execute(status->copies("o.tenant_id=:t and o.source_id=:s and o.run_id=cast(:run as uuid) "
        +"and o.state in ('RECEIVING','STORED')",Map.of("t",tenant,"s",source,"run",run)));
    var held=copies.stream().map(copy->new Held(copy.part().number(),
        copy.part().hash(),copy.part().bytes(),copy.is("STORED") && copy.candidate()!=null && copy.verified()
            && storage().prove(copy.lake().locator()).filter(found->holds(found,copy)).isPresent())).toList();
    return new Custody(!held.isEmpty() && held.stream().allMatch(Held::safe),held);
  }

  @Scheduled(fixedDelayString="${ouf.udp.lot-bulk.cleanup-ms:60000}",initialDelayString="${ouf.udp.lot-bulk.cleanup-ms:60000}")
  void poll(){cycle.run(this::sweep);}

  // Each copy stops only itself. The next cycle finds again whatever remains.
  void sweep(){
    var failure=new RuntimeException[1];
    for(var id:due("RECEIVING"))attempt(failure,()->tx.executeWithoutResult(status->
        copies("o.id=:id and o.state='RECEIVING' and o.touched_at<=clock_timestamp()-:m*interval '1 minute'",
            Map.of("id",id,"m",abandonMinutes)).forEach(copy->abandon(copy,false))));
    for(var id:due("ABANDONED"))attempt(failure,()->{
      var object=catalog.get(db.sql("select lake_object_id from ouf_udp.lake_original where id=:id")
          .param("id",id).query(UUID.class).single());
      // Any other state means that the object is shared, or kept as evidence.
      if("FAILED".equals(object.state()))storage().delete(object.locator());
      db.sql("update ouf_udp.lake_original set state='CLEANED',touched_at=clock_timestamp() where id=:id and state='ABANDONED'")
          .param("id",id).update();
    });
    if(failure[0]!=null)throw failure[0];
  }

  private static void attempt(RuntimeException[] failure,Runnable step){
    try{step.run();}
    catch(RuntimeException failed){failure[0]=failed;}
  }

  private List<UUID> due(String state){
    return db.sql("""
        select id from ouf_udp.lake_original where state=:state and touched_at<=clock_timestamp()-:m*interval '1 minute'
        order by touched_at
        """).param("state",state).param("m",abandonMinutes).query(UUID.class).list();
  }

  private LakeObjectStoragePort storage(){
    var port=storage.getIfAvailable();
    if(port==null)throw PublicationAccessFailure.network();
    return port;
  }
}
