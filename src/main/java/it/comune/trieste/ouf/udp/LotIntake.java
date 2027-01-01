package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Service
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotIntake {
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.deferred-visibility.draining:false}") boolean draining;
  /** The groups are accepted too: only the manifest, after the outcome, says how the elements of a lot travel. */
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.lot-bulk.enabled:false}") boolean grouped;
  @org.springframework.beans.factory.annotation.Autowired LotHead head;
  @org.springframework.beans.factory.annotation.Autowired CodelistLotRecovery codelistRecovery;
  @org.springframework.beans.factory.annotation.Autowired CsvRunAuthority runs;
  record Ack(String ref,boolean duplicate){
    static final Ack PENDING=new Ack(null,false);
    boolean pending(){return ref==null;}
  }
  record Scope(String tenant,String source,String partition,String id,String ref){
    static Scope of(JsonNode lot){
      var s=lot.get("scope");
      String tenant=str(s,"tenant"),source=str(s,"sourceId");
      var keys=new ArrayList<>(keys(lot));
      String partition=hash(keys);
      keys.add(str(lot,"lotId"));
      return new Scope(tenant,source,partition,hash(keys),str(s,"bundleRef"));
    }
    static String partition(JsonNode lotOrQuery){return hash(keys(lotOrQuery));}
    private static List<String> keys(JsonNode lotOrQuery){
      var scope=lotOrQuery.get("scope");
      return List.of(str(scope,"tenant"),str(scope,"sourceId"),str(scope,"typeCode"),str(lotOrQuery,"partitionKey"));
    }
  }
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final HandoffIntakeService nativeIntake;
  private final LotContract contract;

  LotIntake(JdbcClient db,TransactionTemplate tx,HandoffIntakeService nativeIntake,LotContract contract){
    this.db=db;
    this.tx=tx;
    this.nativeIntake=nativeIntake;
    this.contract=contract;
  }

  static Map<String,Object> map(JsonNode n){return JSON.convertValue(n,new TypeReference<>(){});}

  Ack accept(JsonNode body,boolean delivery,String idempotencyKey){
    return accept(body,delivery,idempotencyKey,null);
  }

  Ack accept(JsonNode body,boolean delivery,String idempotencyKey,String fileHash){
    return accept(body,delivery,idempotencyKey,fileHash,null,null,null);
  }

  Ack outcome(JsonNode body,List<String> headers){
    return accept(body,false,null,null,headers,null,null);
  }

  Ack ownerAccept(JsonNode body,boolean delivery,String key,String fileHash,List<String> headers,Runnable authorize){
    if(runs==null)throw LotHead.denied();
    var proof=runs.confirm(body.get("lot"),delivery?CsvOwnerClient.Operation.HANDOFF:CsvOwnerClient.Operation.OUTCOME,authorize);
    authorize.run();
    runs.client.checkCurrent(proof);
    return accept(body,delivery,key,fileHash,headers,proof,authorize);
  }

  private Ack accept(JsonNode body,boolean delivery,String idempotencyKey,String fileHash,List<String> outcomeHeaders,
                     CsvOwnerClient.Proof owner,Runnable authorize){
    check(delivery==(idempotencyKey!=null));
    if(delivery)check(!idempotencyKey.isBlank() && idempotencyKey.length()<=512);
    var lot=body.get("lot");
    var key=Scope.of(lot);
    String handoff=delivery?str(body.get("item"),"handoffId"):null;
    String token=delivery?hash(List.of(key.tenant(),key.source(),idempotencyKey)):null;
    // Recheck the original bytes and position even on replay, outside the write transaction.
    var pin=profile(key);
    if(CodelistValueVerifier.present(pin))codelistRecovery.binding(pin,lot);
    else contract.binding(pin,lot);
    if(!delivery && "CSV".equals(pin.at("/source/mode").asText()))
      check(List.of(str(body,"outcomeHash")).equals(outcomeHeaders));
    LotOccurrence.Proof evidence=null;
    LakeCatalogRepository.LakeObject stored=null;
    LakeCatalogRepository.Segment packed=null;
    if(delivery){
      var p=body.get("payload");
      boolean columns=CsvColumnAccess.enabled(pin);
      if(columns && owner==null)throw LotHead.denied();
      check("CSV".equals(pin.at("/source/mode").asText())==(fileHash!=null));
      boolean technical=CsvLocalKey.present(pin);
      if(technical || CodelistValueVerifier.present(pin))contract.envelope(body,true);
      if(technical){
        var at=LotOccurrence.parse(p);
        LotOccurrence.rowPin(pin,at.key(at.row(lot,pin)).equals(p.at("/sourceIdentity/sourceObjectId").textValue()));
      }
      LotContract.payload(pin,p);
      var projection=technical?technicalPins(key,lot,p):null;
      check(db.sql("""
          select exists(select from ouf_udp.lot_installation i join ouf_udp.lot_attestation a using(attestation_ref)
            where i.bundle_ref=:r and a.capabilities->>'adapterProfileRef'=:adapter
              and (not :columns or a.capabilities->'columnLabels'=cast(:labels as jsonb)))
          """).param("r",key.ref()).param("adapter",str(p.get("contractRefs"),"adapterProfileRef"))
          .param("columns",columns).param("labels",p.path("dataAccessLabels").toString())
          .query(Boolean.class).single());
      var payload=map(p);
      if(p.has("apiObservation"))nativeIntake.validateApiEnvelope(payload);
      var raw=nativeIntake.sourceRaw(payload,map(p.get("sourceIdentity")));
      check(CsvColumnAccess.rawAllowed(pin,raw.accessLabel()) && raw.size()<=67108864L);
      stored=raw;
      var location=nativeIntake.compactedSegment(raw);
      packed=location;
      if(owner!=null){
        authorize.run();
        runs.client.checkCurrent(owner);
      }
      var original=owner==null?nativeIntake.lotRaw(raw,location):
          S3LakeObjectStorageAdapter.ownerStorage(()->nativeIntake.lotRaw(raw,location));
      evidence=LotOccurrence.verify(pin,lot,p,original,raw);
      if(CodelistValueVerifier.present(pin))
        CodelistPendingService.verify(pin,p,evidence.properties(),contract.readers(pin));
      if(fileHash!=null){
        LotOccurrence.verifyRow(db,pin,p,original,fileHash);
        if(projection!=null){
          check(projection.isObject() && projection.size()==pin.path("include").size());
          LotGraph.verifyProjection(pin,lot,p,original,projection,contract.readers(pin));
        }
      }
    }
    final var proof=evidence;
    final var verifiedRaw=stored;
    final var segment=packed;
    // Duplicate receipts are read under the same fence as new writes. No second RAW reservation.
    return admit(key,lot,()->tx.execute(status->{
      ApiQuarantineService.lockSource(db,key.tenant(),key.source());
      if(owner!=null)runs.client.protectCommit(owner,authorize);
      var previous=db.sql("""
          select lot::text,outcome::text,receipt,state,reason,accepted,bytes,csv_manifest_verified,refused_hash,transport
          from ouf_udp.lot_candidate where id=:id for update
          """).param("id",key.id()).query().listOfRows().stream().findFirst();
      var bundle=profile(key);
      check(pin.equals(bundle));
      // Retirements need the immutable CHECK key even when periodic admissions are off or expired.
      var partition=LotHead.periodicPartition(db,key.tenant(),key.source(),key.ref());
      boolean periodic=partition.isPresent();
      if(periodic && !partition.get().equals(str(lot,"partitionKey")))throw LotHead.denied();
      boolean csv="CSV".equals(bundle.at("/source/mode").asText());
      var closing=previous.map(row->(String)row.get("outcome")).map(LotContract::read).orElse(null);
      if(delivery)check(csv==(fileHash!=null));
      if(csv){
        if(owner==null && CsvRunAuthority.ownerProfile(db,key.tenant(),key.source(),key.ref()))throw LotHead.denied();
        if(!delivery && CsvLocalKey.present(bundle)){
          contract.envelope(body,false);
          technicalPins(key,lot,null);
        }
        head.csvInstalled(key.tenant(),key.source(),key.ref(),null,null);
        if(owner!=null)runs.verify(owner,lot,delivery?CsvOwnerClient.Operation.HANDOFF:CsvOwnerClient.Operation.OUTCOME);
        if(delivery){
          var at=LotOccurrence.parse(body.get("payload"));
          LotOccurrence.rowPin(bundle,db.sql("""
              select exists(select from ouf_udp.lot_attestation a join ouf_udp.lot_installation i using(attestation_ref)
                where i.bundle_ref=:r and a.capabilities->'rowGroups'->> :n = :g)
              """).param("r",key.ref()).param("n",(int)at.ordinal()).param("g",at.group()).query(Boolean.class).single());
          if(closing!=null){
            check(at.ordinal()<closing.path("rows").asLong());
            // After BLOCKED only reconcile RAW copies already pinned to this run.
            // New RAW pins are excluded under this same source lock.
            if(owner!=null && "BLOCKED".equals(str(closing,"status")) && !db.sql("""
                select exists(select from ouf_udp.lot_owner_raw where tenant_id=:t and run_id=:run
                  and lake_object_id=:raw)
                """).param("t",key.tenant()).param("run",UUID.fromString(owner.key().run()))
                .param("raw",verifiedRaw.id()).query(Boolean.class).single())throw LotHead.denied();
          }
        }else{
          LotContract.report(bundle,body);
          LotOccurrence.verifyOutcome(bundle,LotOccurrence.installedGroups(db,key.ref()),body);
          check(!db.sql("""
              select exists(select from ouf_udp.lot_delivery where candidate_id=:id
                and (payload#>>'{lotOccurrence,ordinal}')::bigint>=:n)
              """).param("id",key.id()).param("n",body.get("rows").asLong()).query(Boolean.class).single());
        }
      }
      if(owner!=null){
        authorize.run();
        if(!csv)throw LotHead.denied();
        runs.client.checkCurrent(owner);
      }
      if(delivery && !idempotencyKey.equals(csv?"handoff:"+proof.key().substring(7):handoff)){
        // A malformed first key is invalid. A receipt already issued for it belongs to another delivery.
        if(db.sql("""
            select exists(select from ouf_udp.lot_delivery where candidate_id=:id and idempotency_key=:token
              and (handoff_id=:token or occurrence_key=:occ))
            """).param("id",key.id()).param("token",idempotencyKey)
            .param("occ",idempotencyKey.replaceFirst("^handoff:","sha256:")).query(Boolean.class).single())return null;
        throw invalid();
      }
      if(previous.isPresent() && !lot.equals(read((String)previous.get().get("lot"))))
        return csv && delivery?null:conflict(key,body);
      // An announced lot takes its elements only in groups, from its first message to its last.
      boolean bulk=previous.isPresent() && "BULK".equals(previous.get().get("transport"));
      if(bulk && delivery)return null;
      // Ingestion already retries 202 independently of the outcome and sibling jobs.
      // An early CSV handoff cannot reserve the sequence or issue a receipt.
      if(csv && delivery && closing==null)return Ack.PENDING;
      // A refused closing message cannot turn into a successful ACK on a lost 409.
      if(previous.isPresent() && previous.get().get("refused_hash")!=null
          && hash(body).equals(previous.get().get("refused_hash")))return null;
      if(previous.isPresent()){
        var row=previous.get();
        if(!delivery && row.get("receipt")!=null)
          return body.equals(closing)?new Ack(row.get("receipt").toString(),true):conflict(key,body);
      }
      if(delivery){
        var prior=db.sql("""
            select receipt,candidate_id,item::text,payload::text,idempotency_key,raw_id,row_ref,occurrence_key,root_id from ouf_udp.lot_delivery
            where handoff_id=:h
              -- The same observation may have come with another lot. The handoff of a file is a name of its own lot.
              and candidate_id=coalesce((select candidate_id from ouf_udp.lot_observation where handoff_id=:h),:id)
            """).param("h",handoff).param("id",key.id()).query().listOfRows().stream().findFirst();
        if(prior.isPresent()){
          var row=prior.get();
          if(idempotencyKey.equals(row.get("idempotency_key")) && key.id().equals(row.get("candidate_id"))
              && body.get("item").equals(read((String)row.get("item")))
              && body.get("payload").equals(read((String)row.get("payload")))){
            check(verifiedRaw.id().equals(row.get("raw_id")) && proof.key().equals(row.get("occurrence_key"))
                && proof.root().equals(row.get("root_id")) && proof.row().equals(row.get("row_ref")));
            nativeIntake.lockEvidenceRaw(verifiedRaw,segment);
            if(!db.sql("select exists(select from ouf_udp.lot_readable_delivery where candidate_id=:id and handoff_id=:h)")
                .param("id",key.id()).param("h",handoff).query(Boolean.class).single())throw new ResponseStatusException(HttpStatus.FORBIDDEN);
            if(csv && !Boolean.TRUE.equals(previous.orElseThrow().get("csv_manifest_verified"))){
              // A pre-V52 receipt alone does not establish membership.
              var old=previous.get();
              if(old.get("refused_hash")!=null)return null;
              if((Integer)old.get("accepted")<closing.path("handoffCount").asLong())return Ack.PENDING;
              if(!matchesManifest(key,closing,false))return null;
            }
            return new Ack(row.get("receipt").toString(),true);
          }
          if(csv)return null;
          if(previous.isPresent())return conflict(key,body);
          throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_CONFLICT");
        }
        if(closing!=null && (Integer)previous.orElseThrow().get("accepted")>=closing.get("handoffCount").longValue()
            && "UPSERT".equals(body.at("/payload/operation").asText()))return csv?null:conflict(key,body);
        check(db.sql("select 1 from ouf_udp.handoff_intake where handoff_id=:h")
            .param("h",handoff).query(Integer.class).optional().isEmpty());
        check(proof!=null);
        if(previous.isPresent() && db.sql("""
            select exists(select from ouf_udp.lot_delivery where candidate_id=:id and
              (occurrence_key=:occ or (row_ref=:row and root_id<>:root)))
            """).param("id",key.id()).param("occ",proof.key()).param("row",proof.row())
            .param("root",proof.root()).query(Boolean.class).single())return csv?null:conflict(key,body);
        LotContract.payload(bundle,body.get("payload"));
        if(csv){
          var candidate=previous.orElseThrow();
          var item=body.get("item");
          check(str(item,"payloadHash").equals(hash(body.get("payload"))));
          if(Boolean.TRUE.equals(candidate.get("csv_manifest_verified"))){
            var proven=db.sql("""
                select item::text from ouf_udp.lot_csv_manifest where candidate_id=:id and occurrence_key=:occ
                """).param("id",key.id()).param("occ",proof.key()).query(String.class).optional();
            if(proven.isEmpty() || !item.equals(read(proven.get())))return null;
          }else if(closing.get("handoffCount").longValue()==1){
            // Only a singleton digest identifies the offending delivery directly.
            if(!hash(List.of(item)).equals(str(closing,"handoffsHash")))return null;
          }else if(!proveCsvManifest(key,proof.key(),item,closing,(Integer)candidate.get("accepted")))return Ack.PENDING;
        }
      }else if(!csv)LotContract.report(bundle,body);

      boolean retirement=delivery && "TOMBSTONE".equals(body.at("/payload/operation").asText());
      boolean positive=delivery?"UPSERT".equals(body.at("/payload/operation").asText()):"COMPLETE".equals(str(body,"status"));
      if(positive && previous.isPresent() && "DRAINING".equals(previous.get().get("reason")))
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_DRAINING");
      if(periodic && !retirement && (previous.isEmpty() || positive))periodicHead(key,lot);
      if(previous.isEmpty()){
        var refusal=open(key,lot,csv,periodic,retirement);
        if(refusal!=null)return refusal.candidate()==null?null:conflict(refusal.candidate(),body);
      }else if("PROMOTED".equals(previous.get().get("state")))return conflict(key,body);

      UUID receipt=UUID.randomUUID();
      if(delivery){
        var p=body.get("payload");
        var payload=map(p);
        if(p.has("apiObservation"))nativeIntake.validateApiEnvelope(payload);
        else if(p.has(RowPropertyProvenance.KEY))check(!RowPropertyProvenance.read(payload).isEmpty());
        var raw=nativeIntake.sourceRaw(payload,map(p.get("sourceIdentity")));
        check(CsvColumnAccess.rawAllowed(bundle,raw.accessLabel()));
        check(raw.id().equals(verifiedRaw.id()));
        nativeIntake.retainEvidenceRaw(verifiedRaw,segment);
        db.sql("""
            insert into ouf_udp.lot_delivery(handoff_id,candidate_id,receipt,item,payload,raw_id,idempotency_key,key_digest,row_ref,occurrence_key,root_id,source_clock)
            values(:h,:id,:r,cast(:item as jsonb),cast(:payload as jsonb),:raw,:original,:k,:row,:occ,:root,:clock)
            """).param("h",handoff).param("id",key.id()).param("r",receipt).param("item",body.get("item").toString())
            .param("payload",p.toString()).param("raw",raw.id()).param("original",idempotencyKey).param("k",token).param("row",proof.row())
            .param("occ",proof.key()).param("root",proof.root()).param("clock",proof.clock(),java.sql.Types.VARCHAR).update();
        if(!"UPSERT".equals(str(p,"operation"))){
          verifyWithdrawal(p,ApiQuarantineService.currentEpoch(db,key.tenant(),key.source()));
          withdraw(key,lot,List.of(handoff));
        }
      }
      var state=db.sql("""
          update ouf_udp.lot_candidate set accepted=accepted+:n,bytes=bytes+:bytes,
            csv_manifest_verified=csv_manifest_verified or :verified,
            outcome=coalesce(outcome,cast(:outcome as jsonb)),receipt=coalesce(receipt,cast(:receipt as uuid))
          where id=:id and (transport='BULK' or accepted+:n<=10000 and bytes+:bytes<=67108864)
          returning accepted,outcome::text,state
          """).param("n",delivery?1:0).param("bytes",body.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length)
          .param("verified",csv && delivery).param("outcome",delivery?null:body.toString(),java.sql.Types.VARCHAR)
          .param("receipt",delivery?null:receipt.toString(),java.sql.Types.VARCHAR).param("id",key.id())
          .query().listOfRows().stream().findFirst().orElseThrow(()->new ResponseStatusException(HttpStatus.INSUFFICIENT_STORAGE));
      if(periodic && !delivery)LotModel.observe(db,key,body);
      if(bulk){
        // LotClosure counts the groups once, after the last one.
        if("BLOCKED".equals(str(body,"status")))hold(db,key.id(),"BLOCKED");
      }else if(state.get("outcome")!=null){
        JsonNode event=read((String)state.get("outcome"));
        int count=(Integer)state.get("accepted");
        long expected=event.get("handoffCount").longValue();
        if(count>expected)return refused(key,body);
        if(count==expected){
          if(!matchesManifest(key,event,false)){
            if(csv && delivery)
              throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_MANIFEST_MISMATCH");
            return refused(key,body);
          }
          if(csv && delivery)clearManifest(key);
        }
        // Too many for this route. An outcome that comes alone does not yet say that it is the route of the lot.
        boolean excess=expected>10000 && (!grouped || count>0);
        if("BLOCKED".equals(str(event,"status")) || excess){
          hold(db,key.id(),excess?"CAPACITY":"BLOCKED");
        }else if(count==expected){
          db.sql("update ouf_udp.lot_candidate set state='READY' where id=:id and state='WAITING'")
              .param("id",key.id()).update();
        }
      }
      return new Ack(receipt.toString(),false);
    }));
  }

  private Ack admit(Scope key,JsonNode lot,java.util.function.Supplier<Ack> action){
    try{return action.get();}
    catch(ResponseStatusException wait){
      if("UDP_LOT_PREDECESSOR_PENDING".equals(wait.getReason())){
        // The rejected transaction cannot retain this observation. Do not retain
        // its authority, payload or a receipt. The sender must redeliver.
        tx.executeWithoutResult(status->{
          ApiQuarantineService.lockSource(db,key.tenant(),key.source());
          db.sql("""
              insert into ouf_udp.lot_predecessor_wait(partition_id,seq,candidate_id,bundle_ref,lot_hash)
              select :p,:n,:id,:ref,:hash where not exists(select from ouf_udp.lot_candidate where id=:id)
                and not exists(select from ouf_udp.lot_partition where id=:p and seq>=:n)
                and (select count(*) from ouf_udp.lot_predecessor_wait where partition_id=:p)<128
              on conflict do nothing
              """).param("p",key.partition()).param("n",lot.path("sequenceNo").asLong())
              .param("id",key.id()).param("ref",key.ref()).param("hash",hash(lot)).update();
        });
      }
      throw wait;
    }
  }

  /** A null candidate means a refusal without evidence against the lot already admitted. */
  record Refusal(String candidate){}

  void periodicHead(Scope key,JsonNode lot){
    if(head==null || !head.partitionKey.equals(str(lot,"partitionKey")))throw LotHead.denied();
    head.installed(key.tenant(),key.source(),key.ref(),null,null);
  }

  // Under the exclusive source lock, for a lot not present yet. Returns null when admitted.
  Refusal open(Scope key,JsonNode lot,boolean csv,boolean periodic,boolean retirement){
    if(draining && !retirement)throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    var existing=db.sql("""
        select id from ouf_udp.lot_candidate where partition_id=:p and (lot->>'sequenceNo')::bigint=:seq and state<>'HELD'
        """).param("p",key.partition()).param("seq",lot.get("sequenceNo").longValue()).query(String.class).optional();
    if(existing.isPresent()){
      // A different CSV lot lost the sequence race. Its 409 must not quarantine
      // the admitted lot. Changed replays of the same lot are fenced above.
      if(csv && db.sql("""
          select exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
            where c.id=:id and p.bundle#>>'{source,mode}'='CSV'
              and c.lot->>'ingestionRunId'<>:run)
          """).param("id",existing.get()).param("run",LotCompatibility.uuid(lot,"ingestionRunId"))
          .query(Boolean.class).single())return new Refusal(null);
      return new Refusal(existing.get());
    }
    if(periodic || csv){
      String run=LotCompatibility.uuid(lot,"ingestionRunId");
      if(LotCompatibility.uuid(lot,"lotId").equals(run))throw invalid();
      // The final-outcomes feed is scoped to tenant, source and run, across bundle versions.
      if(db.sql("""
          select exists(select from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
            where p.tenant_id=:t and p.source_id=:s and c.lot->>'ingestionRunId'=:run)
          """).param("t",key.tenant()).param("s",key.source()).param("run",run).query(Boolean.class).single())
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_RUN_REUSED");
      var current=db.sql("select seq,visible_hash from ouf_udp.lot_partition where id=:p for update")
          .param("p",key.partition()).query().listOfRows();
      if(current.isEmpty() && periodic && head.hasHistory(lot.get("scope")))throw LotHead.denied();
      long previousSequence=0;
      String previousHash=null;
      if(!current.isEmpty()){
        var pointer=current.getFirst();
        previousSequence=(Long)pointer.get("seq");
        previousHash=(String)pointer.get("visible_hash");
        // Nothing published yet: the partition is there because of a lot that has been stopped.
        boolean unpublished=previousSequence==0 && previousHash==null && LotPlace.released(db,key.partition());
        if(previousSequence<=0 && !unpublished
            || csv && previousHash==null && !unpublished)
          throw LotHead.denied();
      }
      // The predecessor can still be promoted. Anything else never fits this sequence again.
      if(lot.path("sequenceNo").asLong()>previousSequence+1)
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_PREDECESSOR_PENDING");
      if(lot.path("sequenceNo").asLong()!=previousSequence+1
          || csv && !Objects.equals(previousHash,lot.path("baseVisibleHash").textValue()))
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_LOT_STALE_BASE");
    }
    if(!retirement){
      boolean full=db.sql("""
          select count(*)>=128 or coalesce(sum(c.bytes),0)>=1073741824
          from ouf_udp.lot_candidate c join ouf_udp.lot_profile p using(bundle_ref)
          where p.tenant_id=:t and p.source_id=:s and c.state in ('WAITING','READY')
          """).param("t",key.tenant()).param("s",key.source()).query(Boolean.class).single();
      if(full)throw new ResponseStatusException(HttpStatus.INSUFFICIENT_STORAGE);
    }
    db.sql("insert into ouf_udp.lot_partition(id) values(:p) on conflict do nothing")
        .param("p",key.partition()).update();
    // A stopped lot may be taken up again without the lock of the source: whoever comes second finds the place taken.
    if(db.sql("""
        insert into ouf_udp.lot_candidate(id,partition_id,bundle_ref,lot) values(:id,:p,:r,cast(:lot as jsonb)) on conflict do nothing
        """).param("id",key.id()).param("p",key.partition()).param("r",key.ref()).param("lot",lot.toString()).update()==0)
      throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
    if(csv || periodic)db.sql("delete from ouf_udp.lot_predecessor_wait where partition_id=:p and seq<=:n")
        .param("p",key.partition()).param("n",lot.path("sequenceNo").asLong()).update();
    // Keep the withdrawal and its ACK without opening a slot for later positives.
    if(draining)hold(db,key.id(),"DRAINING");
    return null;
  }

  // Called under the source lock and candidate FOR UPDATE. Only the transaction
  // proving the entire set may freeze slots and write the first durable receipt.
  private boolean proveCsvManifest(Scope key,String occurrence,JsonNode item,JsonNode event,int accepted){
    long expected=event.get("handoffCount").longValue();
    if(expected>10000)throw new ResponseStatusException(HttpStatus.INSUFFICIENT_STORAGE);
    int changed=db.sql("""
        insert into ouf_udp.lot_csv_manifest as m(candidate_id,occurrence_key,item)
        values(:id,:occ,cast(:item as jsonb))
        on conflict(candidate_id,occurrence_key) do update set item=excluded.item
          where m.item<>excluded.item
        """).param("id",key.id()).param("occ",occurrence).param("item",item.toString()).update();
    if(changed==0)return false;
    int pending=db.sql("select count(*) from ouf_udp.lot_csv_manifest where candidate_id=:id")
        .param("id",key.id()).query(Integer.class).single();
    if(pending+accepted<expected)return false;
    if(!matchesManifest(key,event,true)){
      // The digest cannot identify the offender. A 409 would permanently stop
      // the last job even if it was genuine. Commit the reset and keep all retryable.
      clearManifest(key);
      return false;
    }
    return true;
  }

  private boolean matchesManifest(Scope key,JsonNode event,boolean includePending){
    // Include immutable deliveries from before the migration, if any.
    String sql="select item::text from ouf_udp.lot_delivery where candidate_id=:id";
    if(includePending)sql+=" union all select item::text from ouf_udp.lot_csv_manifest where candidate_id=:id";
    var items=db.sql(sql).param("id",key.id()).query(String.class).list().stream().map(LotContract::read)
        .sorted(Comparator.comparing(i->str(i,"handoffId"))).toList();
    return items.size()==event.path("handoffCount").asLong() && hash(items).equals(str(event,"handoffsHash"));
  }

  private void clearManifest(Scope key){
    db.sql("delete from ouf_udp.lot_csv_manifest where candidate_id=:id").param("id",key.id()).update();
  }

  // Only the installed CHECK can supply these values. Older attestations fail closed.
  JsonNode technicalPins(Scope key,JsonNode lot,JsonNode payload){
    var pins=db.sql("""
        select a.capabilities->>'csvPartitionKey' as partition_key,
               (a.capabilities->'mappingRefs')::text as mapping_refs,
               (a.capabilities->'csvColumns')::text as columns
        from ouf_udp.lot_installation i join ouf_udp.lot_attestation a using(attestation_ref)
        where i.bundle_ref=:r
        """).param("r",key.ref()).query().singleRow();
    check(str(lot,"partitionKey").equals(pins.get("partition_key")) && pins.get("mapping_refs")!=null);
    var refs=read((String)pins.get("mapping_refs"));
    check(refs.isArray());
    if(payload==null)return null;
    check(refs.equals(payload.at("/contractRefs/mappingRefs")) && pins.get("columns")!=null);
    return read((String)pins.get("columns"));
  }

  private final LotRowCache profiles=new LotRowCache();

  /** The permission is asked every time. Only the text already read from the same row is not read again. */
  JsonNode profile(Scope key){
    var name=List.of(key.tenant(),key.source(),key.ref());
    var known=profiles.get(name);
    var row=db.sql("""
        select v.version,case when v.version is distinct from :known then p.bundle::text end as bundle from ouf_udp.lot_profile p
        cross join lateral (select p.xmin::text||p.ctid::text as version) v
        where p.bundle_ref=:r and p.tenant_id=:t and p.source_id=:s and p.enabled and not p.revoked
          and exists(select from ouf_udp.lot_authorized a where a.bundle_ref=p.bundle_ref) for share of p
        """).param("r",key.ref()).param("t",key.tenant()).param("s",key.source())
        .param("known",known==null?null:known.version(),java.sql.Types.VARCHAR).query().listOfRows().stream().findFirst()
        .orElseThrow(()->new ResponseStatusException(HttpStatus.FORBIDDEN));
    if(row.get("bundle")==null)return known.document();
    var read=new LotRowCache.Known((String)row.get("version"),read((String)row.get("bundle")));
    profiles.put(name,read);
    return read.document();
  }

  private Ack refused(Scope key,JsonNode body){
    db.sql("update ouf_udp.lot_candidate set refused_hash=:hash where id=:id")
        .param("id",key.id()).param("hash",hash(body)).update();
    return conflict(key,body);
  }

  private Ack conflict(Scope key,JsonNode body){return conflict(key.id(),body);}
  Ack conflict(String id,JsonNode body){
    db.sql("""
        insert into ouf_udp.lot_conflict(candidate_id,digest) values(:id,:hash)
        on conflict(candidate_id) do update set occurrences=ouf_udp.lot_conflict.occurrences+1
        """).param("id",id).param("hash",hash(body)).update();
    hold(db,id,"CONFLICT");
    return null; // commit evidence before HTTP 409
  }

  static void hold(JdbcClient db,String id,String reason){
    db.sql("""
        update ouf_udp.lot_candidate set state='HELD',reason=:reason,fence=fence+1
        where id=:id and state in ('READY','WAITING')
        """).param("id",id).param("reason",reason).update();
  }

  static void verifyWithdrawal(JsonNode payload,String epoch){
    var obs=ApiObservation.parse(map(payload));
    check("TOMBSTONE".equals(obs.operation()) && !"ABSENCE".equals(obs.kind())
        && (epoch==null || epoch.equals(obs.epoch())));
  }

  // Register each binding once per group. Final ordering requires all groups, including the positive ones. The objects
  // are hidden now, whatever becomes of this lot: the states are in V85.
  void withdraw(Scope key,JsonNode lot,List<String> handoffs){
    long sequence=lot.get("sequenceNo").longValue();
    if(sequence<=db.sql("select seq from ouf_udp.lot_partition where id=:p for update")
        .param("p",key.partition()).query(Long.class).single())return;
    int changed=db.sql("""
        with incoming as materialized (
          select item->>'typeCode' as type,root_id,handoff_id,source_clock,payload#>>'{apiObservation,epoch}' as epoch,
            (payload#>>'{sourceIdentity,sourceRevision}')::bigint as revision
          from ouf_udp.lot_delivery where candidate_id=:id and handoff_id=any(:h)
            and source_clock is not null and payload->>'operation'='TOMBSTONE')
        insert into ouf_udp.lot_tombstone(partition_id,type_code,object_id,seq,candidate_id,handoff_id,origin)
        select :p,i.type,i.root_id,:seq,:id,min(i.handoff_id),'SOURCE' from incoming i
        where not exists(
          select from ouf_udp.lot_eligible_delivery d join ouf_udp.lot_candidate c on c.id=d.candidate_id
          left join ouf_udp.lot_source_event e on e.candidate_id=d.candidate_id and e.handoff_id=d.handoff_id
          where (e.outcome is null or e.outcome not in ('SUPERSEDED','CONFLICT'))
            and d.source_clock is not null and d.root_id=i.root_id and d.item->>'typeCode'=i.type
            and c.partition_id=:p and c.state='PROMOTED'
            and (d.source_clock<>i.source_clock or d.payload#>>'{apiObservation,epoch}' is distinct from i.epoch
              or (d.payload#>>'{sourceIdentity,sourceRevision}')::bigint>=i.revision))
        group by i.type,i.root_id
        on conflict(partition_id,type_code,object_id) do update
          set seq=excluded.seq,candidate_id=excluded.candidate_id,handoff_id=excluded.handoff_id
        -- A marker already at this place belongs to a stopped lot: the lot that replaces it takes it over.
        where ouf_udp.lot_tombstone.origin='SOURCE' and (excluded.seq>ouf_udp.lot_tombstone.seq
          or excluded.seq=ouf_udp.lot_tombstone.seq and excluded.candidate_id<>ouf_udp.lot_tombstone.candidate_id)
        """).param("p",key.partition()).param("seq",sequence).param("id",key.id()).param("h",handoffs.toArray(String[]::new)).update();
    if(changed==0)return;
    db.sql("""
        select ouf_udp.hide_withdrawn(:p,array(select root_id from ouf_udp.lot_delivery where candidate_id=:id and handoff_id=any(:h)))
        """).param("p",key.partition()).param("id",key.id()).param("h",handoffs.toArray(String[]::new)).query(rs->{});
    db.sql("update ouf_udp.lot_partition set read_number=read_number+1 where id=:p").param("p",key.partition()).update();
  }
}
