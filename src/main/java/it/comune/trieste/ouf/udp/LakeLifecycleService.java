package it.comune.trieste.ouf.udp;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

@Service
public class LakeLifecycleService {
  @org.springframework.beans.factory.annotation.Autowired(required=false) OpenDataExports exports;
  private final LakeCatalogRepository catalog;private final ObjectProvider<LakeObjectStoragePort> storageProvider;
  public LakeLifecycleService(LakeCatalogRepository catalog,ObjectProvider<LakeObjectStoragePort> storageProvider){this.catalog=catalog;this.storageProvider=storageProvider;}

  public LakeCatalogRepository.LakeObject store(byte[] content,String tenant,String source,String type,String tier,
      String mediaType,String retentionClass,String accessLabel,OffsetDateTime retentionUntil,String correlation){
    validate(tier,retentionClass,retentionUntil);
    String hash=hash(content);UUID id=UUID.randomUUID();
    String locator="lake/"+tenant+"/"+tier.toLowerCase(Locale.ROOT)+"/"+hash.substring(7)+("RAW".equals(tier)?"/"+id:"");
    boolean recoverInPlace="NORMALIZED".equals(tier)||"CURATED".equals(tier);
    LakeCatalogRepository.LakeObject object;
    try{
      object=catalog.stage(id,tenant,source,type,tier,hash,mediaType,content.length,locator,retentionClass,
          accessLabel,retentionUntil,correlation);
    }catch(LakeCatalogRepository.CopyPolicyConflict conflict){
      if(!recoverInPlace)throw conflict;
      throw new StoreRejected(HttpStatus.CONFLICT,conflict.getMessage());
    }
    if("VERIFIED".equals(object.state()))return object;
    if(!recoverInPlace)return storeCopy(object,content,correlation);
    return storeWithLease(object,content,id.toString(),correlation,false);
  }

  LakeCatalogRepository.LakeObject receive(String key,String fingerprint,byte[] content,String tenant,String source,
      String type,String tier,String retention,String label,OffsetDateTime until,String correlation){
    validate(tier,retention,until);
    var digest=hash(content);
    var object=catalog.reserve(key,fingerprint,correlation,()->{
      UUID id=UUID.randomUUID();
      String locator="lake/"+tenant+"/"+tier.toLowerCase(Locale.ROOT)+"/"+digest.substring(7)+("RAW".equals(tier)?"/"+id:"");
      return catalog.stage(id,tenant,source,type,tier,digest,"application/json",content.length,locator,
          retention,label,until,correlation);
    });
    if(!object.accessLabel().equals(label) || !object.retentionClass().equals(retention))
      throw new StoreRejected(HttpStatus.CONFLICT,"UDP_RAW_PIN_DRIFT");
    if(Set.of("VERIFIED","COMPACTED").contains(object.state()))return object;
    if(!"RAW".equals(tier))return storeWithLease(object,content,UUID.randomUUID().toString(),correlation,true);
    if(!Set.of("STAGED","DURABLE").contains(object.state()))throw new StoreRejected(HttpStatus.CONFLICT,"UDP_RAW_REFERENCE_CHANGED");
    var port=storage();
    if("STAGED".equals(object.state()))putOnce(port,object,content);
    if(invalidProof(port,object,content)!=null)
      throw new StoreRejected(HttpStatus.SERVICE_UNAVAILABLE,"UDP_LAKE_DURABILITY_PROOF_INVALID");
    if("STAGED".equals(object.state()))object=advanceCopy(object,"DURABLE",correlation);
    return "VERIFIED".equals(object.state())?object:advanceCopy(object,"VERIFIED",correlation);
  }

  private static void putOnce(LakeObjectStoragePort port,LakeCatalogRepository.LakeObject object,byte[] content){
    if(port.head(object.locator()).isPresent())return;
    try{
      var request=port.prepareRaw(object.locator(),content,object.mediaType(),object.hash());
      OwnerDeadline.check();
      request.start().get(OwnerDeadline.nanos(16),TimeUnit.NANOSECONDS);
    }catch(InterruptedException stopped){
      Thread.currentThread().interrupt();
      throw PublicationAccessFailure.network();
    }catch(ExecutionException | TimeoutException lost){
      if(lost.getCause() instanceof PublicationAccessFailure failure)throw failure;
      throw PublicationAccessFailure.network();
    }
  }
  // OWNER only. Commit the locator before dispatch so a crash can be reconciled against
  // the same copy. No HTTP wait, backoff or verification read runs under the source lock.
  LakeCatalogRepository.LakeObject store(CsvOwnerClient.Proof proof,RuntimeLakeApi.Write body,String fingerprint,
      long size,String retentionClass,String label,OffsetDateTime until){
    validate("RAW",retentionClass,until);
    var key=proof.key();
    String digest=body.contentHash();
    var row=catalog.ownerRaw(key,body.idempotencyKey(),fingerprint,()->{
      var id=UUID.randomUUID();
      return catalog.stage(id,key.tenant(),key.source(),body.typeCode(),"RAW",digest,"application/json",size,
          "lake/"+key.tenant()+"/raw/"+digest.substring(7)+"/"+id,retentionClass,label,until,key.run());
    });
    if(!row.tenant().equals(key.tenant()) || !row.source().equals(key.source()) || !row.type().equals(body.typeCode())
        || !"RAW".equals(row.tier()) || !row.hash().equals(digest) || row.size()!=size
        || !label.equals(row.accessLabel()) || !retentionClass.equals(row.retentionClass())
        || !"application/json".equals(row.mediaType()))throw new StoreRejected(HttpStatus.CONFLICT,"UDP_RAW_PIN_DRIFT");
    return row;
  }

  LakeCatalogRepository.LakeObject finishRaw(LakeCatalogRepository.LakeObject staged,byte[] content,
      CsvRunAuthority runs,CsvOwnerClient.Proof proof,Runnable authorize){
    if(Set.of("VERIFIED","COMPACTED").contains(staged.state())){
      authorize.run();
      runs.client.checkCurrent(proof);
      var verified=proveRaw(staged.id(),staged.tenant(),staged.source(),staged.type(),staged.hash());
      return runs.raw(proof,staged.type(),authorize,()->{
        if(!verified.equals(catalog.get(staged.id())))throw new StoreRejected(HttpStatus.CONFLICT,"UDP_RAW_REFERENCE_CHANGED");
        return verified;
      });
    }
    if(!Set.of("STAGED","DURABLE").contains(staged.state()))throw LotHead.denied();
    var port=storage();
    authorize.run();
    runs.client.checkCurrent(proof);
    // Reconcile first, including on the very first call after a process restart.
    var head=port.head(staged.locator());
    if(head.isEmpty() && "STAGED".equals(staged.state())){
      var uncertain=putRaw(port,staged,content,runs,proof,authorize);
      if(uncertain!=null && !uncertain.retryable())throw uncertain;
      authorize.run();
      runs.client.checkCurrent(proof,uncertain);
      // Respect storage pacing even if the proof is still valid. The next
      // submission starts with HEAD on the committed locator.
      if(uncertain!=null && uncertain.retryNotBefore()!=null)throw uncertain;
      head=S3LakeObjectStorageAdapter.ownerStorage(()->port.head(staged.locator()));
      if(head.isEmpty())throw uncertain!=null?uncertain:PublicationAccessFailure.network();
    }
    var metadata=head.orElseThrow(()->new StoreRejected(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_RAW_MISSING"));
    authorize.run();
    runs.client.checkCurrent(proof);
    if(!metadata.durable() || !staged.locator().equals(metadata.locator()) || !staged.hash().equals(metadata.contentHash())
        || metadata.sizeBytes()!=content.length || !Arrays.equals(content,port.read(staged.locator())))
      throw new StoreRejected(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_LAKE_CHECKSUM_MISMATCH");
    return runs.raw(proof,staged.type(),authorize,()->{
      // A simultaneous identical request may have finished while storage was being read.
      // Avoid a losing transactional CAS, which would mark the enclosing transaction rollback-only.
      var current=catalog.get(staged.id());
      if("VERIFIED".equals(current.state()) && staged.locator().equals(current.locator())
          && staged.hash().equals(current.hash()))return current;
      if(!staged.equals(current))throw new StoreRejected(HttpStatus.CONFLICT,"UDP_RAW_REFERENCE_CHANGED");
      var durable="STAGED".equals(staged.state())?advanceCopy(staged,"DURABLE",proof.key().run()):staged;
      return "VERIFIED".equals(durable.state())?durable:advanceCopy(durable,"VERIFIED",proof.key().run());
    });
  }

  // A transient failure can still mean the conditional write reached storage.
  private PublicationAccessFailure putRaw(LakeObjectStoragePort port,LakeCatalogRepository.LakeObject staged,
      byte[] content,CsvRunAuthority runs,CsvOwnerClient.Proof proof,Runnable authorize){
    var request=port.prepareRaw(staged.locator(),content,staged.mediaType(),staged.hash());
    try{
      var pending=runs.dispatchRaw(proof,staged.type(),authorize,()->{
        var current=catalog.get(staged.id());
        if(!staged.equals(current)){
          if("VERIFIED".equals(current.state()))return CompletableFuture.<Void>completedFuture(null);
          throw LotHead.denied();
        }
        return runs.client.dispatch(proof,authorize,request::start);
      });
      pending.get(OwnerDeadline.nanos(16),TimeUnit.NANOSECONDS);
      return null;
    }catch(InterruptedException interrupted){
      Thread.currentThread().interrupt();
      throw new IllegalStateException("UDP_RAW_PUT_INTERRUPTED");
    }catch(TimeoutException timeout){
      return PublicationAccessFailure.network();
    }catch(ExecutionException failed){
      if(failed.getCause() instanceof PublicationAccessFailure f)return f;
      else if(failed.getCause() instanceof TimeoutException)return PublicationAccessFailure.network();
      else throw new IllegalStateException("UDP_RAW_PUT_UNCONFIRMED");
    }catch(PublicationAccessFailure failed){return failed;}
  }

  private LakeCatalogRepository.LakeObject storeWithLease(LakeCatalogRepository.LakeObject object,byte[] content,
      String owner,String correlation,boolean keyed){
    requireWritable(object);
    var storage=storage();
    var claim=catalog.claimWrite(object,owner,correlation);
    if(claim.isEmpty())return currentOrRetry(object.id());
    object=claim.get();
    if("STAGED".equals(object.state())){
      try{
        if(keyed)putOnce(storage,object,content);
        else put(storage,object,content);
      }catch(RuntimeException failure){
        if(catalog.advanceWrite(object,"FAILED",correlation,Map.of("safeErrorCode","UDP_LAKE_WRITE_FAILED")).isEmpty())
          return currentOrRetry(object.id());
        throw failure;
      }
      var durable=catalog.advanceWrite(object,"DURABLE",correlation,Map.of("locatorFingerprint",fingerprint(object.locator())));
      if(durable.isEmpty())return currentOrRetry(object.id());
      object=durable.get();
    }
    String proofError;
    try{
      proofError=invalidProof(storage,object,content);
    }catch(RuntimeException failure){
      if(catalog.advanceWrite(object,"DURABLE",correlation,Map.of("safeErrorCode","UDP_LAKE_VERIFICATION_INTERRUPTED")).isEmpty())
        return currentOrRetry(object.id());
      throw failure;
    }
    if(proofError!=null){
      if(catalog.advanceWrite(object,"QUARANTINED",correlation,Map.of("safeErrorCode",proofError)).isEmpty())
        return currentOrRetry(object.id());
      throw quarantined();
    }
    var verified=catalog.advanceWrite(object,"VERIFIED",correlation,Map.of("locatorFingerprint",fingerprint(object.locator())));
    return verified.isPresent()?verified.get():currentOrRetry(object.id());
  }

  private LakeCatalogRepository.LakeObject storeCopy(LakeCatalogRepository.LakeObject object,byte[] content,String correlation){
    if("STAGED".equals(object.state())){
      try{
        put(storage(),object,content);
      }catch(RuntimeException failure){
        catalog.transition(object.id(),object.version(),"STAGED","FAILED","SYSTEM","",correlation,
            Map.of("safeErrorCode","UDP_LAKE_WRITE_FAILED"));
        throw failure;
      }
      object=advanceCopy(object,"DURABLE",correlation);
    }
    if("VERIFIED".equals(object.state()))return object;
    if(!"DURABLE".equals(object.state()))throw new IllegalStateException("UDP_LAKE_DUPLICATE_NOT_USABLE");
    try{
      String proofError=invalidProof(storage(),object,content);
      if(proofError!=null)throw new IllegalStateException(proofError);
    }catch(RuntimeException failure){
      catalog.transition(object.id(),object.version(),"DURABLE","QUARANTINED","SYSTEM","",correlation,
          Map.of("safeErrorCode","UDP_LAKE_VERIFY_FAILED"));
      throw failure;
    }
    return advanceCopy(object,"VERIFIED",correlation);
  }

  private static void put(LakeObjectStoragePort storage,LakeCatalogRepository.LakeObject object,byte[] content){
    var receipt=storage.put(object.locator(),content,object.mediaType(),object.hash());
    if(!receipt.durable()||!object.locator().equals(receipt.locator())||!object.hash().equals(receipt.contentHash())
        ||receipt.sizeBytes()!=content.length)throw new IllegalStateException("UDP_LAKE_DURABILITY_PROOF_INVALID");
  }

  private static String invalidProof(LakeObjectStoragePort storage,LakeCatalogRepository.LakeObject object,byte[] content){
    var head=storage.head(object.locator()).orElse(null);
    if(head==null)return "UDP_LAKE_OBJECT_MISSING_AFTER_PUT";
    if(!head.durable()||!object.hash().equals(head.contentHash())||head.sizeBytes()!=content.length
        ||("RAW".equals(object.tier())&&!Arrays.equals(content,storage.read(object.locator()))))return "UDP_LAKE_CHECKSUM_MISMATCH";
    return null;
  }
  LakeCatalogRepository.LakeObject proveRaw(UUID id,String tenant,String source,String type,String digest){
    var stored=catalog.get(id);
    if(!id.equals(stored.id()) || !tenant.equals(stored.tenant()) || !source.equals(stored.source())
        || !type.equals(stored.type()) || !"RAW".equals(stored.tier()) || !digest.equals(stored.hash())
        || !Set.of("VERIFIED","COMPACTED").contains(stored.state()))
      throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_RAW_REFERENCE_NOT_VERIFIED");
    if("COMPACTED".equals(stored.state()))verifyCompacted(stored);
    else readSourceRaw(stored,null);
    if(!stored.equals(catalog.get(id)))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_RAW_REFERENCE_CHANGED");
    return stored;
  }

  LakeCatalogRepository.Segment verifyCompacted(LakeCatalogRepository.LakeObject input){
    var segment=catalog.compactedSegment(input);
    readCompacted(input,segment);
    if(!segment.equals(catalog.compactedSegment(input)))throw new IllegalStateException("UDP_LAKE_MANIFEST_UNVERIFIED");
    return segment;
  }

  byte[] readSourceRaw(LakeCatalogRepository.LakeObject input,LakeCatalogRepository.Segment segment){
    refuseOriginal(input);
    if(segment!=null)return readCompacted(input,segment);
    byte[] content=storage().read(input.locator());
    if(content.length!=input.size()||!hash(content).equals(input.hash()))
      throw new IllegalStateException("UDP_LAKE_CHECKSUM_MISMATCH");
    return content;
  }

  // Every reader of one element passes here. The original also holds the rows and columns left out.
  private static void refuseOriginal(LakeCatalogRepository.LakeObject input){
    if(LakeOriginals.TYPE.equals(input.type()))throw new StoreRejected(HttpStatus.FORBIDDEN,"UDP_RAW_ORIGINAL_RESTRICTED");
  }

  private byte[] readCompacted(LakeCatalogRepository.LakeObject input,LakeCatalogRepository.Segment segment){
    refuseOriginal(input);
    if(!"COMPACTED".equals(input.state()) || segment.offset()<0 || segment.length()<0 || segment.packSize()<0
        || segment.packSize()>67_108_864L || segment.length()!=input.size()
        || segment.offset()>segment.packSize()-segment.length())
      throw new IllegalStateException("UDP_LAKE_MANIFEST_UNVERIFIED");
    byte[] pack=storage().read(segment.locator());
    if(pack.length!=segment.packSize()||!hash(pack).equals(segment.hash()))
      throw new IllegalStateException("UDP_LAKE_CHECKSUM_MISMATCH");
    byte[] content=Arrays.copyOfRange(pack,(int)segment.offset(),(int)(segment.offset()+segment.length()));
    if(!hash(content).equals(input.hash()))throw new IllegalStateException("UDP_LAKE_CHECKSUM_MISMATCH");
    return content;
  }
  private LakeCatalogRepository.LakeObject advanceCopy(LakeCatalogRepository.LakeObject object,String to,String correlation){
    try{return catalog.transition(object.id(),object.version(),object.state(),to,"SYSTEM","",correlation,
        Map.of("locatorFingerprint",fingerprint(object.locator())));}
    catch(IllegalStateException conflict){
      if(!"UDP_LAKE_STATE_CONFLICT".equals(conflict.getMessage()))throw conflict;
      var current=catalog.get(object.id());
      if(to.equals(current.state())||"VERIFIED".equals(current.state()))return current;
      throw conflict;
    }
  }

  private LakeCatalogRepository.LakeObject currentOrRetry(UUID id){
    var current=catalog.get(id);
    if("VERIFIED".equals(current.state()))return current;
    requireWritable(current);
    throw new StoreRejected(HttpStatus.SERVICE_UNAVAILABLE,"UDP_LAKE_WRITE_CONTENDED");
  }

  private static void requireWritable(LakeCatalogRepository.LakeObject object){
    switch(object.state()){
      case "FAILED", "STAGED", "DURABLE" -> { }
      case "QUARANTINED" -> throw quarantined();
      default -> throw new StoreRejected(HttpStatus.CONFLICT,"UDP_LAKE_OBJECT_NOT_WRITABLE");
    }
  }

  private static StoreRejected quarantined(){
    return new StoreRejected(HttpStatus.CONFLICT,"UDP_LAKE_OBJECT_QUARANTINED");
  }

  static final class StoreRejected extends ResponseStatusException {
    StoreRejected(HttpStatus status,String code){super(status,code);}
  }

  public LakeCatalogRepository.LakeObject authorizeDeletion(UUID id,long expected,String reason,TrustedHumanContext actor){if(reason==null||reason.isBlank())throw new IllegalArgumentException("UDP_LAKE_DELETION_REASON_REQUIRED");return catalog.requestDeletion(id,expected,OffsetDateTime.now().plusHours(1),reason,actor);}

  public int purge(String worker,int limit,String correlation){int completed=0;for(var object:catalog.claimPurge(worker,Math.min(Math.max(limit,1),100))){String locator=object.previousLocator()!=null?object.previousLocator():object.locator();storage().delete(locator);catalog.completePurge(object.id(),worker,object.leaseGeneration(),object.version(),correlation);completed++;}return completed;}

  public UUID compact(List<UUID> inputIds,String correlation){if(inputIds==null||inputIds.size()<2||inputIds.size()>100)throw new IllegalArgumentException("UDP_COMPACTION_INPUT_LIMIT");List<LakeCatalogRepository.LakeObject> inputs=inputIds.stream().distinct().map(catalog::get).toList();if(inputs.size()!=inputIds.size())throw new IllegalArgumentException("UDP_COMPACTION_DUPLICATE_INPUT");var first=inputs.getFirst();if(inputs.stream().anyMatch(x->!"VERIFIED".equals(x.state())||!x.tenant().equals(first.tenant())||!x.tier().equals(first.tier())||!x.retentionClass().equals(first.retentionClass())||!x.accessLabel().equals(first.accessLabel())))throw new IllegalArgumentException("UDP_COMPACTION_BOUNDARY_VIOLATION");long total=inputs.stream().mapToLong(LakeCatalogRepository.LakeObject::size).sum();if(total>67_108_864L)throw new IllegalArgumentException("UDP_COMPACTION_SIZE_LIMIT");ByteArrayOutputStream packed=new ByteArrayOutputStream((int)total);for(var input:inputs)packed.writeBytes(storage().read(input.locator()));var output=store(packed.toByteArray(),first.tenant(),"compaction",first.type(),first.tier(),"application/vnd.ouf.compaction-pack",first.retentionClass(),first.accessLabel(),inputs.stream().map(LakeCatalogRepository.LakeObject::retentionUntil).max(Comparator.naturalOrder()).orElseThrow(),correlation);UUID manifest=UUID.randomUUID();catalog.finalizeCompaction(manifest,first.tenant(),output.id(),output.hash(),inputs,correlation);return manifest;}

  /**
   * Compares the catalogue with the storage. The catalogue is read first: a copy stored while the storage is being listed
   * is not in it yet, so it cannot look lost. What still looks wrong is asked again alone before the quarantine, because
   * a quarantined original hides its lot. A quarantine decided here ends here, once the storage proves the same bytes.
   */
  public ScanResult reconcile(){
    var scan=UUID.randomUUID();
    var objects=catalog.active();
    var inventory=new HashMap<String,LakeObjectStoragePort.StoredObject>();
    for(var stored:storage().inventory())inventory.put(stored.locator(),stored);
    int missing=0,mismatch=0,orphan=0;
    for(var object:objects){
      if("COMPACTED".equals(object.state()))continue;
      var found=inventory.get(object.locator());
      if(holds(object,found)){
        if("QUARANTINED".equals(object.state()))release(object,scan.toString());
        continue;
      }
      found=storage().head(object.locator()).orElse(null);
      // Read again last: a copy that changed state in the meantime belongs to the next scan.
      if(holds(object,found) || catalog.get(object.id()).version()!=object.version())continue;
      boolean lost=found==null;
      catalog.finding(scan,lost?"MISSING_OBJECT":"CHECKSUM_MISMATCH","CRITICAL",object.id(),fingerprint(object.locator()),
          Map.of("state",object.state()));
      quarantine(object,lost?"UDP_LAKE_MISSING":"UDP_LAKE_CHECKSUM_MISMATCH",scan.toString());
      if(lost)missing++;
      else mismatch++;
    }
    inventory.keySet().removeAll(locators(objects));
    if(!inventory.isEmpty())inventory.keySet().removeAll(locators(catalog.active()));
    if(exports!=null && !inventory.isEmpty())exports.excludeRegistered(inventory.keySet());
    for(var stored:inventory.values()){
      catalog.finding(scan,"ORPHAN_STORAGE","HIGH",null,fingerprint(stored.locator()),Map.of("sizeBytes",stored.sizeBytes()));
      orphan++;
    }
    return new ScanResult(scan,missing,mismatch,orphan);
  }

  private static Set<String> locators(List<LakeCatalogRepository.LakeObject> objects){
    var locators=new HashSet<String>();
    for(var object:objects)locators.add("COMPACTED".equals(object.state())?object.previousLocator():object.locator());
    return locators;
  }

  private static boolean holds(LakeCatalogRepository.LakeObject object,LakeObjectStoragePort.StoredObject found){
    return found!=null && object.hash().equals(found.contentHash()) && object.size()==found.sizeBytes();
  }

  private void release(LakeCatalogRepository.LakeObject object,String correlation){
    if(!catalog.quarantinedByScan(object.id())
        || storage().prove(object.locator()).filter(proof->proof.durable() && holds(object,proof)).isEmpty())return;
    catalog.transition(object.id(),object.version(),"QUARANTINED","VERIFIED","SYSTEM","",correlation,Map.of("reason","UDP_LAKE_COPY_RETURNED"));
  }

  private void quarantine(LakeCatalogRepository.LakeObject object,String code,String correlation){if(Set.of("DURABLE","VERIFIED","COMPACTED","COLD").contains(object.state()))catalog.transition(object.id(),object.version(),object.state(),"QUARANTINED","SYSTEM","",correlation,Map.of("safeErrorCode",code));}
  private LakeObjectStoragePort storage(){LakeObjectStoragePort port=storageProvider.getIfAvailable();if(port==null)throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"UDP_LAKE_STORAGE_UNAVAILABLE");return port;}
  private static void validate(String tier,String retention,OffsetDateTime until){if(!Set.of("RAW","NORMALIZED","CURATED","EXPORT").contains(tier)||!Set.of("OPERATIONAL","AUDIT","ARCHIVAL","LEGAL_HOLD","DERIVED_REBUILDABLE").contains(retention)||until==null)throw new IllegalArgumentException("UDP_LAKE_POLICY_INVALID");}
  private static String hash(byte[] bytes){try{return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));}catch(Exception e){throw new IllegalStateException(e);}}
  private static String fingerprint(String locator){return hash(locator.getBytes(StandardCharsets.UTF_8));}
  public record ScanResult(UUID scanId,int missing,int checksumMismatch,int orphan){}
}
