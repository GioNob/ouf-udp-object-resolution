package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.function.Supplier;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class LakeCatalogRepository {
  private final JdbcClient db;private final ObjectMapper json;
  public LakeCatalogRepository(JdbcClient db,ObjectMapper json){this.db=db;this.json=json;}

  // The caller holds the transaction-scoped source lock and has pinned the run to that source.
  // Never look up a replay by content: another copy may now be the latest one.
  @Transactional(propagation=Propagation.MANDATORY)
  public LakeObject ownerRaw(CsvOwnerClient.Key key,String token,String fingerprint,
                             Supplier<LakeObject> stage){
    var run=UUID.fromString(key.run());
    var prior=db.sql("""
        select request_hash,lake_object_id from ouf_udp.lot_owner_raw
        where tenant_id=:t and run_id=:run and idempotency_key=:key
        """).param("t",key.tenant()).param("run",run).param("key",token).query().listOfRows().stream().findFirst();
    if(prior.isPresent()){
      if(!fingerprint.equals(prior.get().get("request_hash")))throw rawConflict();
      return get((UUID)prior.get().get("lake_object_id"));
    }
    var object=stage.get();
    if(db.sql("""
        insert into ouf_udp.lot_owner_raw(tenant_id,run_id,idempotency_key,request_hash,lake_object_id)
        values(:t,:run,:key,:hash,:id) on conflict do nothing
        """).param("t",key.tenant()).param("run",run).param("key",token)
        .param("hash",fingerprint).param("id",object.id()).update()!=1)throw rawConflict();
    return object;
  }

  private static ResponseStatusException rawConflict(){
    return new ResponseStatusException(HttpStatus.CONFLICT,"UDP_RAW_KEY_CONFLICT");
  }

  // Bind the logical write and its staged locator in the same commit, before any storage I/O.
  // The event PK indexes the digest prefix. Verify both full digests before reusing a copy.
  @Transactional
  public LakeObject reserve(String key,String request,String correlation,Supplier<LakeObject> stage){
    var prefix=java.nio.ByteBuffer.wrap(HexFormat.of().parseHex(key.substring(7,39)));
    var event=new UUID(prefix.getLong(),prefix.getLong());
    db.sql("select pg_advisory_xact_lock(:key)").param("key",event.getMostSignificantBits()).query().singleRow();
    var prior=db.sql("""
        select lake_object_id,event_type,safe_detail->>'key' as token,safe_detail->>'request' as fingerprint
        from ouf_udp.lake_object_event where event_id=:event
        """).param("event",event).query().listOfRows();
    if(!prior.isEmpty()){
      var row=prior.getFirst();
      if(!"LAKE_WRITE_RESERVED".equals(row.get("event_type")) || !key.equals(row.get("token"))
          || !request.equals(row.get("fingerprint")))throw rawConflict();
      return get((UUID)row.get("lake_object_id"));
    }
    var object=stage.get();
    db.sql("""
        insert into ouf_udp.lake_object_event(event_id,lake_object_id,event_type,actor_subject,correlation_id,safe_detail)
        values(:event,:id,'LAKE_WRITE_RESERVED','SYSTEM',:correlation,cast(:detail as jsonb))
        """).param("event",event).param("id",object.id()).param("correlation",correlation)
        .param("detail",write(Map.of("key",key,"request",request))).update();
    return object;
  }

  @Transactional public LakeObject stage(UUID id,String tenant,String source,String type,String tier,String hash,
      String mediaType,long size,String locator,String retentionClass,String label,OffsetDateTime retentionUntil,String correlation){
    db.sql("select pg_advisory_xact_lock(hashtextextended(:key,0))")
        .param("key",write(List.of("lake-copy",tenant,tier,source,type,hash))).query().singleRow();
    var latest=db.sql("""
        select * from ouf_udp.lake_object where tenant_id=:tenant and tier=:tier and content_hash=:hash
          and source_id=:source and type_code=:type order by copy_no desc limit 1 for update
        """).param("tenant",tenant).param("tier",tier).param("hash",hash).param("source",source).param("type",type)
        .query((rs,n)->new Copy(map(rs),rs.getLong("copy_no"))).optional();
    long copyNo=0;
    if(latest.isPresent()){
      var previous=latest.get();
      var object=previous.object();
      if(!label.equals(object.accessLabel())||!retentionClass.equals(object.retentionClass())
          ||!mediaType.equals(object.mediaType())||size!=object.size())throw new CopyPolicyConflict();
      if(!"RAW".equals(tier)||!Set.of("COMPACTED","FAILED","QUARANTINED").contains(object.state()))return object;
      copyNo=Math.incrementExact(previous.number());
    }
    return add(id,tenant,source,type,tier,hash,mediaType,size,locator,retentionClass,label,retentionUntil,correlation,copyNo);
  }

  /** A copy still being written belongs to one run. A verified one is shared and keeps the longest retention. */
  @Transactional(propagation=Propagation.MANDATORY)
  LakeObject stageOriginal(LakeOriginals.Part part,String retentionClass,OffsetDateTime until){
    db.sql("select pg_advisory_xact_lock(hashtextextended(:key,0))")
        .param("key",write(List.of("lake-copy",part.tenant(),"RAW",part.source(),LakeOriginals.TYPE,part.hash()))).query().singleRow();
    var copies=db.sql("""
        select * from ouf_udp.lake_object where tenant_id=:tenant and tier='RAW' and content_hash=:hash
          and source_id=:source and type_code=:type order by copy_no desc for update
        """).param("tenant",part.tenant()).param("hash",part.hash()).param("source",part.source()).param("type",LakeOriginals.TYPE)
        .query((rs,n)->new Copy(map(rs),rs.getLong("copy_no"))).list();
    for(var copy:copies){
      var object=copy.object();
      if(!"VERIFIED".equals(object.state()) || !CsvColumnAccess.RESTRICTED.equals(object.accessLabel())
          || !retentionClass.equals(object.retentionClass()) || !part.media().equals(object.mediaType())
          || object.size()!=part.bytes())continue;
      if(object.retentionUntil().isBefore(until))db.sql("""
          update ouf_udp.lake_object set retention_until=:until,state_version=state_version+1 where lake_object_id=:id
          """).param("until",until).param("id",object.id()).update();
      return get(object.id());
    }
    var id=UUID.randomUUID();
    return add(id,part.tenant(),part.source(),LakeOriginals.TYPE,"RAW",part.hash(),part.media(),part.bytes(),
        "lake/"+part.tenant()+"/raw/"+part.hash().substring(7)+"/"+id,retentionClass,CsvColumnAccess.RESTRICTED,until,
        part.run(),copies.isEmpty()?0:Math.incrementExact(copies.getFirst().number()));
  }

  private LakeObject add(UUID id,String tenant,String source,String type,String tier,String hash,String mediaType,long size,
      String locator,String retentionClass,String label,OffsetDateTime retentionUntil,String correlation,long copyNo){
    db.sql("""
        insert into ouf_udp.lake_object(lake_object_id,tenant_id,source_id,type_code,tier,content_hash,
          media_type,logical_size_bytes,locator,state,retention_class,access_label,retention_until,copy_no)
        values(:id,:tenant,:source,:type,:tier,:hash,:media,:size,:locator,'STAGED',:retention,:label,:until,:copy)
        """)
        .param("id",id).param("tenant",tenant).param("source",source).param("type",type).param("tier",tier)
        .param("hash",hash).param("media",mediaType).param("size",size).param("locator",locator)
        .param("retention",retentionClass).param("label",label).param("until",retentionUntil).param("copy",copyNo).update();
    event(id,null,"STAGED","SYSTEM","",correlation,"LAKE_OBJECT_STAGED",Map.of("copy",copyNo));
    return get(id);
  }
  private record Copy(LakeObject object,long number){}
  static final class CopyPolicyConflict extends IllegalStateException {
    CopyPolicyConflict(){super("UDP_LAKE_COPY_POLICY_CONFLICT");}
  }

  @Transactional public Optional<LakeObject> claimWrite(LakeObject object,String owner,String correlation){
    var claimed=db.sql("""
        update ouf_udp.lake_object
        set state=case when state='FAILED' then 'STAGED' else state end,
            lease_owner=:owner,lease_until=clock_timestamp()+interval '5 minutes',
            lease_generation=lease_generation+1,state_version=state_version+1
        where lake_object_id=:id and tier in ('NORMALIZED','CURATED') and state=:state and state_version=:version
          and state in ('FAILED','STAGED','DURABLE') and (lease_until is null or lease_until<=clock_timestamp())
        returning *
        """).param("owner",owner).param("id",object.id()).param("state",object.state()).param("version",object.version())
        .query((rs,n)->map(rs)).optional();
    if(claimed.isPresent()&&"FAILED".equals(object.state())){
      event(object.id(),"FAILED","STAGED","SYSTEM","",correlation,"LAKE_OBJECT_STATE_CHANGED",
          Map.of("reason","UDP_LAKE_IDENTICAL_CONTENT_RETRY"));
    }
    return claimed;
  }

  @Transactional public Optional<LakeObject> advanceWrite(LakeObject object,String to,String correlation,Map<String,Object> detail){
    boolean keepLease="STAGED".equals(object.state())&&"DURABLE".equals(to);
    var updated=db.sql("""
        update ouf_udp.lake_object
        set state=:to,state_version=state_version+1,
            verified_at=case when :to='VERIFIED' then transaction_timestamp() else verified_at end,
            lease_owner=case when :keepLease then lease_owner else null end,
            lease_until=case when :keepLease then lease_until else null end
        where lake_object_id=:id and tier in ('NORMALIZED','CURATED') and state=:from and state_version=:version
          and lease_owner=:owner and lease_generation=:generation and lease_until>clock_timestamp()
        returning *
        """).param("to",to).param("keepLease",keepLease).param("id",object.id()).param("from",object.state())
        .param("version",object.version()).param("owner",object.leaseOwner()).param("generation",object.leaseGeneration())
        .query((rs,n)->map(rs)).optional();
    if(updated.isPresent()){
      String eventType=to.equals(object.state())?"LAKE_OBJECT_VERIFICATION_INTERRUPTED":"LAKE_OBJECT_STATE_CHANGED";
      event(object.id(),object.state(),to,"SYSTEM","",correlation,eventType,detail);
    }
    return updated;
  }

  public record Segment(UUID pack,String locator,String hash,long packSize,long offset,long length,String state,String catalogLocator){}
  /** The single-delivery path needs one original per handoff, even after compaction. Read their pins together. */
  Map<UUID,LakeObject> originals(UUID[] ids,Map<UUID,Segment> segments){
    var result=new HashMap<UUID,LakeObject>();
    db.sql("""
        select i.*,p.lake_object_id pack,case when p.state='COMPACTED' then p.previous_locator else p.locator end pack_uri,
          p.content_hash pack_hash,p.logical_size_bytes pack_size,e.logical_offset,e.logical_length,p.state pack_state,p.locator pack_locator
        from ouf_udp.lake_object i
        left join ouf_udp.compaction_manifest_entry e on i.state='COMPACTED' and e.input_lake_object_id=i.lake_object_id
          and 'manifest://'||e.manifest_id::text=i.locator
        left join ouf_udp.compaction_manifest m on m.manifest_id=e.manifest_id and m.state='VERIFIED' and m.tenant_id=i.tenant_id
        left join ouf_udp.lake_object p on p.lake_object_id=m.output_lake_object_id and p.tenant_id=m.tenant_id
          and (p.state='VERIFIED' or (p.state='COMPACTED' and p.previous_locator is not null))
          and p.content_hash=m.output_content_hash and p.tier=i.tier and p.access_label=i.access_label
        where i.lake_object_id=any(:ids)
        """).param("ids",ids).query((org.springframework.jdbc.core.RowCallbackHandler)rs->{
      var input=map(rs);
      if("COMPACTED".equals(input.state())){
        var pack=rs.getObject("pack",UUID.class);
        if(pack==null)throw new IllegalStateException("UDP_LAKE_MANIFEST_UNVERIFIED");
        segments.put(input.id(),new Segment(pack,rs.getString("pack_uri"),rs.getString("pack_hash"),rs.getLong("pack_size"),
            rs.getLong("logical_offset"),rs.getLong("logical_length"),rs.getString("pack_state"),rs.getString("pack_locator")));
      }
      result.put(input.id(),input);
    });
    return result;
  }

  public Segment compactedSegment(LakeObject input){
    return db.sql("""
        select p.lake_object_id,case when p.state='COMPACTED' then p.previous_locator else p.locator end,p.content_hash,
               p.logical_size_bytes,e.logical_offset,e.logical_length,p.state,p.locator
        from ouf_udp.compaction_manifest m join ouf_udp.compaction_manifest_entry e using(manifest_id)
        join ouf_udp.lake_object p on p.lake_object_id=m.output_lake_object_id
        where 'manifest://'||m.manifest_id::text=:manifest and m.state='VERIFIED' and m.tenant_id=:tenant
          and e.input_lake_object_id=:input and p.tenant_id=m.tenant_id and (p.state='VERIFIED' or (p.state='COMPACTED' and p.previous_locator is not null))
          and p.content_hash=m.output_content_hash and p.tier=:tier and p.access_label=:label
        """).param("manifest",input.locator()).param("tenant",input.tenant()).param("input",input.id())
        .param("tier",input.tier()).param("label",input.accessLabel()).query((rs,n)->new Segment(
            rs.getObject(1,UUID.class),rs.getString(2),rs.getString(3),rs.getLong(4),rs.getLong(5),rs.getLong(6),rs.getString(7),rs.getString(8)))
        .optional().orElseThrow(()->new IllegalStateException("UDP_LAKE_MANIFEST_UNVERIFIED"));
  }
  @Transactional public LakeObject transition(UUID id,long expected,String from,String to,String actor,String decision,String correlation,Map<String,Object> detail){int n=db.sql("update ouf_udp.lake_object set state=:to,state_version=state_version+1,verified_at=case when :to='VERIFIED' then transaction_timestamp() else verified_at end,deleted_at=case when :to='DELETED' then transaction_timestamp() else deleted_at end where lake_object_id=:id and state=:from and state_version=:version").param("to",to).param("id",id).param("from",from).param("version",expected).update();if(n!=1)throw new IllegalStateException("UDP_LAKE_STATE_CONFLICT");event(id,from,to,actor,decision,correlation,"LAKE_OBJECT_STATE_CHANGED",detail);return get(id);}
  @Transactional public LakeObject requestDeletion(UUID id,long expected,OffsetDateTime purgeAfter,String reason,TrustedHumanContext actor){actor.require("lake.object.delete");int n=db.sql("update ouf_udp.lake_object set state='DELETION_PENDING',purge_after=:purge,state_version=state_version+1 where lake_object_id=:id and tenant_id=:tenant and state in('VERIFIED','COMPACTED','COLD','QUARANTINED') and state_version=:version and retention_until<=transaction_timestamp() and legal_hold=false and retention_class<>'LEGAL_HOLD' and blocking_lineage_refs=0 and historical_replay_required=false and active_export_refs=0").param("purge",purgeAfter).param("id",id).param("tenant",actor.tenantId()).param("version",expected).update();if(n!=1)throw new IllegalStateException("UDP_LAKE_DELETION_GUARD_DENIED");event(id,null,"DELETION_PENDING",actor.subject(),actor.authorizationDecisionRef(),actor.correlationId(),"LAKE_OBJECT_DELETION_AUTHORIZED",Map.of("purgeAfter",purgeAfter.toString(),"reason",reason));return get(id);}
  @Transactional public LakeObject markCompacted(UUID id,long expected,String newLocator,UUID manifest,String correlation){LakeObject before=get(id);int n=db.sql("update ouf_udp.lake_object set state='COMPACTED',previous_locator=locator,locator=:locator,state_version=state_version+1 where lake_object_id=:id and state='VERIFIED' and state_version=:version").param("locator",newLocator).param("id",id).param("version",expected).update();if(n!=1)throw new IllegalStateException("UDP_LAKE_COMPACTION_CONFLICT");event(id,before.state(),"COMPACTED","SYSTEM","",correlation,"LAKE_OBJECT_COMPACTED",Map.of("manifestId",manifest.toString()));return get(id);}
  @Transactional public void manifest(UUID manifest,String tenant,UUID output,String hash,List<LakeObject> inputs,String correlation){db.sql("insert into ouf_udp.compaction_manifest(manifest_id,tenant_id,output_lake_object_id,output_content_hash,state,verified_at) values(:id,:tenant,:output,:hash,'VERIFIED',transaction_timestamp())").param("id",manifest).param("tenant",tenant).param("output",output).param("hash",hash).update();long offset=0;for(LakeObject input:inputs){db.sql("insert into ouf_udp.compaction_manifest_entry(manifest_id,input_lake_object_id,logical_offset,logical_length) values(:m,:i,:o,:l)").param("m",manifest).param("i",input.id()).param("o",offset).param("l",input.size()).update();offset+=input.size();}}
  @Transactional public void finalizeCompaction(UUID manifest,String tenant,UUID output,String hash,List<LakeObject> inputs,String correlation){manifest(manifest,tenant,output,hash,inputs,correlation);String logical="manifest://"+manifest;for(LakeObject input:inputs){int n=db.sql("update ouf_udp.lake_object set state='COMPACTED',previous_locator=locator,locator=:locator,state_version=state_version+1 where lake_object_id=:id and state='VERIFIED' and state_version=:version").param("locator",logical).param("id",input.id()).param("version",input.version()).update();if(n!=1)throw new IllegalStateException("UDP_LAKE_COMPACTION_CONFLICT");event(input.id(),"VERIFIED","COMPACTED","SYSTEM","",correlation,"LAKE_OBJECT_COMPACTED",Map.of("manifestId",manifest.toString()));}}
  @Transactional public UUID finding(UUID scan,String type,String severity,UUID lakeObject,String fingerprint,Map<String,Object> evidence){UUID id=UUID.randomUUID();db.sql("insert into ouf_udp.storage_reconciliation_finding(finding_id,finding_type,severity,lake_object_id,locator_fingerprint,safe_evidence,scan_id) values(:id,:type,:severity,:object,:fingerprint,cast(:e as jsonb),:scan)").param("id",id).param("type",type).param("severity",severity).param("object",lakeObject).param("fingerprint",fingerprint).param("e",write(evidence)).param("scan",scan).update();return id;}
  boolean quarantinedByScan(UUID id){return db.sql("""
      select safe_detail->>'safeErrorCode' in ('UDP_LAKE_MISSING','UDP_LAKE_CHECKSUM_MISMATCH') from ouf_udp.lake_object_event
      where lake_object_id=:id and to_state='QUARANTINED' order by occurred_at desc limit 1
      """).param("id",id).query(Boolean.class).optional().orElse(false);}
  public LakeObject get(UUID id){return db.sql("select * from ouf_udp.lake_object where lake_object_id=:id").param("id",id).query((rs,n)->map(rs)).single();}
  public List<LakeObject> active(){return db.sql("select * from ouf_udp.lake_object where state in('DURABLE','VERIFIED','COMPACTED','COLD','QUARANTINED','DELETION_PENDING') order by lake_object_id").query((rs,n)->map(rs)).list();}
  @Transactional public List<LakeObject> claimPurge(String owner,int limit){return db.sql("with candidates as(select lake_object_id from ouf_udp.lake_object where state='DELETION_PENDING' and purge_after<=transaction_timestamp() and (lease_until is null or lease_until<transaction_timestamp()) order by purge_after,lake_object_id limit :limit for update skip locked) update ouf_udp.lake_object o set lease_owner=:owner,lease_until=transaction_timestamp()+interval '5 minutes',lease_generation=lease_generation+1,state_version=state_version+1 from candidates c where o.lake_object_id=c.lake_object_id returning o.*").param("owner",owner).param("limit",limit).query((rs,n)->map(rs)).list();}
  @Transactional public LakeObject completePurge(UUID id,String owner,long generation,long expected,String correlation){int n=db.sql("update ouf_udp.lake_object set state='DELETED',deleted_at=transaction_timestamp(),lease_owner=null,lease_until=null,state_version=state_version+1 where lake_object_id=:id and state='DELETION_PENDING' and lease_owner=:owner and lease_generation=:generation and state_version=:version").param("id",id).param("owner",owner).param("generation",generation).param("version",expected).update();if(n!=1)throw new IllegalStateException("UDP_LAKE_PURGE_LEASE_LOST");event(id,"DELETION_PENDING","DELETED","SYSTEM","",correlation,"LAKE_OBJECT_PURGED",Map.of());return get(id);}
  private LakeObject map(java.sql.ResultSet rs)throws java.sql.SQLException{return new LakeObject(rs.getObject("lake_object_id",UUID.class),rs.getString("tenant_id"),rs.getString("source_id"),rs.getString("type_code"),rs.getString("tier"),rs.getString("content_hash"),rs.getString("media_type"),rs.getLong("logical_size_bytes"),rs.getString("locator"),rs.getString("previous_locator"),rs.getString("state"),rs.getString("retention_class"),rs.getString("access_label"),rs.getObject("retention_until",OffsetDateTime.class),rs.getBoolean("legal_hold"),rs.getInt("blocking_lineage_refs"),rs.getBoolean("historical_replay_required"),rs.getInt("active_export_refs"),rs.getObject("purge_after",OffsetDateTime.class),rs.getString("lease_owner"),rs.getLong("lease_generation"),rs.getLong("state_version"));}
  private void event(UUID id,String from,String to,String actor,String decision,String correlation,String type,Map<String,Object> detail){db.sql("insert into ouf_udp.lake_object_event(event_id,lake_object_id,event_type,from_state,to_state,actor_subject,authorization_decision_ref,correlation_id,safe_detail) values(gen_random_uuid(),:id,:type,:from,:to,:actor,:decision,:correlation,cast(:detail as jsonb))").param("id",id).param("type",type).param("from",from).param("to",to).param("actor",actor).param("decision",decision).param("correlation",correlation).param("detail",write(detail)).update();}
  private String write(Object value){try{return json.writeValueAsString(value);}catch(JsonProcessingException e){throw new IllegalArgumentException("UDP_JSON_INVALID",e);}}
  public record LakeObject(UUID id,String tenant,String source,String type,String tier,String hash,String mediaType,long size,String locator,String previousLocator,String state,String retentionClass,String accessLabel,OffsetDateTime retentionUntil,boolean legalHold,int blockingLineageRefs,boolean historicalReplayRequired,int activeExportRefs,OffsetDateTime purgeAfter,String leaseOwner,long leaseGeneration,long version){}
}
