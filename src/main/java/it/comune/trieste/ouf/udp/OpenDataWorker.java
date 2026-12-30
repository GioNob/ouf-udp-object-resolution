package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.OpenDataState.*;
import static it.comune.trieste.ouf.udp.OpenDataFiles.Format;
import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.security.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/** No lock during storage operations. A lost lease can leave bytes, never a public pointer. */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class OpenDataWorker {
  private final OpenDataState state;
  private final OpenDataRows rows;
  private final JdbcClient db;
  private final TransactionTemplate tx;
  private final ObjectProvider<LakeObjectStoragePort> storage;
  private final LotWorkerCycle builds=new LotWorkerCycle(OpenDataWorker.class);
  private final LotWorkerCycle deletes=new LotWorkerCycle(OpenDataWorker.class);
  private final Set<Job> running=ConcurrentHashMap.newKeySet();
  private final AtomicBoolean polling=new AtomicBoolean(),cleaning=new AtomicBoolean();
  private final AtomicInteger admissions=new AtomicInteger();

  OpenDataWorker(OpenDataRows rows,TransactionTemplate tx,ObjectProvider<LakeObjectStoragePort> storage){
    this.rows=rows;
    state=rows.state;
    db=state.db;
    this.tx=tx;
    this.storage=storage;
  }
  record Job(String partition,UUID id,long fence,int attempts){}
  private record File(UUID edition,String locator,Format format,long bytes,String digest){}
  private record Computed(OpenDataSource source,JsonNode report,String meaning,OpenDataParts parts){}
  private static final class Lost extends RuntimeException {}

  @Scheduled(fixedDelay=2000)
  void tick(){
    if(!OpenDataConfig.plain(state.config.tenant()))return;
    if(polling.compareAndSet(false,true))Thread.startVirtualThread(()->{
      try{builds.run(()->{
        for(var job:running)db.sql("""
            update ouf_udp.open_data_job set renew_at=clock_timestamp()+interval '5 minutes'
            where edition_id=:id and fence=:f and leased and renew_at>clock_timestamp()
              and renew_at<clock_timestamp()+interval '3 minutes'
            """).param("id",job.id()).param("f",job.fence()).update();
        expire();
        if(!state.enabled())return;
        // Fast failures can leave running before the next iteration. Bound admissions per tick too.
        for(int slots=state.config.maxWorkers()-running.size();slots>0;slots--){
          var job=claim();
          if(job==null)break;
          running.add(job);
          Thread.startVirtualThread(()->{
            try{execute(job);}
            catch(RuntimeException unavailable){/* The durable lease expires even if the failure could not be saved. */}
            finally{running.remove(job);}
          });
        }
      });}finally{polling.set(false);}
    });
    if(cleaning.compareAndSet(false,true))Thread.startVirtualThread(()->{
      try{deletes.run(()->{for(int i=0;i<16 && clean();i++){} });}finally{cleaning.set(false);}
    });
  }

  void expire(){
    // Explicit, durable denial only. Missing or expired evidence remains retryable.
    tx.executeWithoutResult(status->{
      var revoked=db.sql("""
          select s.id from ouf_udp.open_data d join ouf_udp.lot_partition s on s.id=d.partition_id
          join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash
          join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p using(bundle_ref)
          where d.tenant_id=:t and p.tenant_id=:t and (p.revoked or %s)
            and (d.status in ('ACTIVE','HELD') or exists(select from ouf_udp.open_data_edition e
                 where e.partition_id=s.id and e.state in ('COMPUTING','READY')))
          order by s.id limit 16 for update of s skip locked
          """.formatted(LotRetry.REVOKED.formatted("p"))).param("t",state.config.tenant()).query(String.class).list();
      for(var p:revoked)OpenDataState.revoke(db,p);
    });
    tx.executeWithoutResult(status->{
      // A server floor may be days away. Lock the job through insertion so finish cannot miss it.
      var opened=db.sql("""
          with overdue as (
            select j.edition_id,j.reason from ouf_udp.open_data_job j
            join ouf_udp.open_data d using(partition_id)
            where d.tenant_id=:t and j.retry_since<=statement_timestamp()-interval '24 hours'
              and not exists(select from ouf_udp.open_data_issue i where i.scope=j.edition_id::text)
            order by j.retry_since,j.edition_id limit 64 for update of j skip locked)
          insert into ouf_udp.open_data_issue(scope,reason)
            select edition_id::text,coalesce(reason,'EDITION_FAILED') from overdue
            on conflict(scope) do nothing returning scope
          """).param("t",state.config.tenant()).query(String.class).list();
      if(!opened.isEmpty())org.slf4j.LoggerFactory.getLogger(OpenDataWorker.class)
          .warn("UDP_OPEN_DATA_WAITING editions={}",opened.size());
    });
    tx.executeWithoutResult(status->{
      var due=db.sql("""
          select s.id from ouf_udp.lot_partition s join ouf_udp.open_data d on d.partition_id=s.id
          where d.tenant_id=:t and exists(select from ouf_udp.open_data_edition e where e.partition_id=s.id
            and draft and state='READY' and expires_at<=clock_timestamp())
          order by s.id limit 16 for update of s skip locked
          """).param("t",state.config.tenant()).query(String.class).list();
      for(var p:due)cancel(db,p,true);
      db.sql("""
          delete from ouf_udp.open_data_edition where id in (
            select e.id from ouf_udp.open_data_edition e join ouf_udp.open_data d using(partition_id)
            where d.tenant_id=:t and e.state='CANCELLED' and e.draft and e.expires_at<=clock_timestamp()
            and not exists(select from ouf_udp.open_data_file f where f.edition_id=e.id)
            limit 32 for update of e skip locked)
          """).param("t",state.config.tenant()).update();
    });
  }

  Job claim(){
    return tx.execute(status->{
      // Serialize just slot allocation across replicas, never the work itself.
      if(!db.sql("select pg_try_advisory_xact_lock(hashtextextended('ouf_udp.open_data_job',0))")
          .query(Boolean.class).single())return null;
      db.sql("update ouf_udp.open_data_job set leased=false where leased and renew_at<=clock_timestamp()").update();
      if(db.sql("select count(*) from ouf_udp.open_data_job where leased").query(Integer.class).single()
          >=state.config.maxWorkers())return null;
      var next=db.sql("""
          select s.id from ouf_udp.open_data d join ouf_udp.lot_partition s on s.id=d.partition_id
          where d.tenant_id=:tenant and d.status in ('ACTIVE','HELD') and d.observed<>s.read_number
            and d.object_origin is not distinct from cast(:origin as text)
            and jsonb_array_length(d.effective_rule->'columns')>0
            and (d.urgent or d.last_publication is null or d.last_publication+:ms*interval '1 millisecond'<=clock_timestamp())
            and not exists(select from ouf_udp.open_data_edition e where e.partition_id=s.id and not e.draft
                           and e.state in ('COMPUTING','READY'))
          order by d.urgent desc,d.last_publication nulls first,s.id limit 1 for update of s skip locked
          """).param("tenant",state.config.tenant()).param("origin",state.origin(),java.sql.Types.VARCHAR)
          .param("ms",state.config.minInterval().toMillis()).query(String.class).optional();
      next.ifPresent(p->{
        var now=head(db,p);
        state.enqueue(p,now.number(),now.effective(),null);
      });
      // Give retries a turn under continuous intake, even with just one slot.
      boolean retryTurn=(admissions.get() & 3)==3;
      var claimed=db.sql("""
          with picked as (
            select j.edition_id from ouf_udp.open_data_job j join ouf_udp.open_data_edition e on e.id=j.edition_id
            join ouf_udp.open_data d on d.partition_id=j.partition_id
            where d.tenant_id=:tenant and j.renew_at<=statement_timestamp() and not j.leased
              and (not e.draft or e.state='COMPUTING' or e.expires_at>clock_timestamp())
              and not exists(select from ouf_udp.open_data_job busy where busy.partition_id=j.partition_id and busy.leased)
            order by (d.urgent and not e.draft and j.attempts=0) desc,
              ((j.attempts>0)=:retry) desc,j.renew_at,j.edition_id
            limit 1 for update of j skip locked)
          update ouf_udp.open_data_job j set leased=true,fence=fence+1,renew_at=clock_timestamp()+interval '5 minutes'
            from picked where j.edition_id=picked.edition_id returning partition_id,j.edition_id,fence,attempts
          """).param("tenant",state.config.tenant()).param("retry",retryTurn).query((r,i)->new Job(r.getString(1),r.getObject(2,UUID.class),
              r.getLong(3),r.getInt(4))).optional().orElse(null);
      if(claimed!=null)admissions.incrementAndGet();
      return claimed;
    });
  }

  private Edition edition(Job job){
    return editions(db,job.partition()).stream().filter(e->e.id().equals(job.id())).findFirst().orElseThrow(Lost::new);
  }
  private Edition locked(Job job){
    OpenDataSource.lock(db,job.partition());
    if(db.sql("""
        select edition_id from ouf_udp.open_data_job where edition_id=:id and leased and fence=:f
          and renew_at>clock_timestamp() for update
        """).param("id",job.id()).param("f",job.fence()).query(UUID.class).optional().isEmpty())throw new Lost();
    return edition(job);
  }

  void execute(Job job){
    try{
      var current=tx.execute(status->locked(job));
      if(!current.ready())prepare(job);
      else verifyReady(job);
      if(!current.draft())publish(job);
    }catch(Lost superseded){
      // A newer command owns the partition. No late results.
    }catch(RuntimeException failure){
      try{tx.executeWithoutResult(status->failed(job,failure));}catch(Lost superseded){}
    }
  }

  private static final class Spool implements AutoCloseable {
    OpenDataProjection projection;
    String slug;
    final Map<Format,FileChannel> channels=new EnumMap<>(Format.class);
    final Map<Format,OutputStream> outputs=new EnumMap<>(Format.class);
    void open() throws IOException {
      for(var f:Format.values()){
        Path path=Files.createTempFile(null,null);
        try{
          var channel=FileChannel.open(path,StandardOpenOption.READ,StandardOpenOption.WRITE,StandardOpenOption.DELETE_ON_CLOSE);
          channels.put(f,channel);
          outputs.put(f,Channels.newOutputStream(channel));
        }catch(IOException failure){
          Files.deleteIfExists(path);
          throw failure;
        }
      }
    }
    InputStream rewind(Format format) throws IOException {
      return Channels.newInputStream(channels.get(format).position(0));
    }
    @Override public void close(){
      if(projection!=null)try{projection.close();}catch(IOException unavailable){
        org.slf4j.LoggerFactory.getLogger(OpenDataWorker.class).warn("UDP_OPEN_DATA_TEMP_DELETE_FAILED");
      }
      for(var channel:channels.values())try{channel.close();}catch(IOException failure){
        org.slf4j.LoggerFactory.getLogger(OpenDataWorker.class).warn("UDP_OPEN_DATA_TEMP_DELETE_FAILED");
      }
    }
  }

  private Computed compute(Job job,Spool spool){
    var e=edition(job);
    var source=OpenDataSource.current(state.lots,job.partition(),state.config.tenant());
    var meaning=OpenDataSource.meaning(source.data().mapping(),e.rule());
    if(!e.draft() && !meaning.equals(head(db,job.partition()).meaning()))throw new IllegalArgumentException("COLUMNS_CHANGED");
    var rule=state.rule(e.rule());
    var table=rows.table(source,rule);
    spool.slug=state.slug(e);
    var files=new OpenDataFiles(state.config,rule,table,spool.slug);
    var parts=new OpenDataParts(rule,table,e.draft());
    files.seen=parts::add;
    try{
      if(state.config.objectUrlEnabled()){
        if(source.generation().comparison()==null || !db.sql("""
            select exists(select from ouf_udp.csv_comparison j join ouf_udp.csv_source s on j.source=s.id
              where s.tenant=:tenant and s.source_id=:source and s.head=j.generation and j.state='APPLIED'
              and j.ref=:ref and j.lot=:lot and j.publication=:publication)
            """).param("tenant",source.tenant()).param("source",str(source.selector(),"sourceId"))
            .param("ref",source.generation().comparison()).param("lot",UUID.fromString(source.generation().lotId()))
            .param("publication",source.data().ref()).query(Boolean.class).single())
          throw new IllegalArgumentException("INVALID_OPEN_DATA_RULE");
        spool.projection=new OpenDataProjection(state,source,files.selection);
        files.projection=spool.projection;
      }
      var report=files.write(rows.rows(source,files.selection,parts),source.generation().roots(),
          source.generation().heldRows(),spool.outputs);
      return new Computed(source,JSON.valueToTree(report),meaning,parts);
    }catch(IOException failure){throw new UncheckedIOException(failure);}
  }

  void prepare(Job job){
    try(var spool=new Spool()){
      spool.open();
      var computed=rows.snapshot.execute(status->compute(job,spool));
      var digests=new EnumMap<Format,String>(Format.class);
      for(var format:Format.values())digests.put(format,digest(spool.rewind(format)));
      var files=tx.execute(status->reserve(job,computed,digests,spool));
      if(files.isEmpty())return;
      for(var file:files)upload(job,file,spool.rewind(file.format()));
      tx.executeWithoutResult(status->{
        var e=locked(job);
        // A random edition is sealed once. Its external selector must not be a
        // digest of private file contents, counts or generation fingerprints.
        String draftHash=hash(List.of("open-data-edition-v1",e.id().toString()));
        if(spool.projection!=null){
          var source=computed.source();
          String projection=db.sql("select projection_hash from ouf_udp.open_data_edition where id=:id")
              .param("id",e.id()).query(String.class).single();
          draftHash=hash(List.of("open-data-edition-v2",e.id().toString(),state.origin(),spool.slug,e.rule(),
              source.visibility().hash(),source.generation().visibleHash(),source.readNumber(),source.permit(),
              computed.meaning(),projection,str(computed.report(),"contentHash")));
        }
        db.sql("""
            update ouf_udp.open_data_edition set state='READY',draft_hash=:hash,
              expires_at=case when draft then clock_timestamp()+:hours*interval '1 hour' end
            where id=:id and state='COMPUTING'
            """).param("id",e.id()).param("hash",draftHash).param("hours",state.config.draftHours()).update();
        if(e.draft()){
          var ready=edition(job);
          if(!state.matches(ready,OpenDataSource.current(state.lots,job.partition(),state.config.tenant())))
            discard(db,e.id());
          else if(LotServing.jsonBytes(state.state(computed.source().data(),false))>Visibility.EVENT_BYTES-512)
            refused(ready,"REPORT_TOO_LARGE");
          else finish(db,e.id());
        }
      });
    }catch(IOException failure){throw new UncheckedIOException(failure);}
  }

  private List<File> reserve(Job job,Computed computed,Map<Format,String> digests,Spool spool){
    var e=locked(job);
    var source=computed.source();
    var report=computed.report();
    String projection=spool.projection==null?null:spool.projection.save(db,e.id(),report.path("rows").longValue());
    db.sql("""
        update ouf_udp.open_data_edition set report=cast(:report as jsonb),read_number=:read,visibility_number=:v,
          object_origin=:origin,object_slug=:slug,object_generation=:generation,projection_hash=:projection,
          permit=:permit,meaning=:meaning where id=:id
        """).param("report",report.toString()).param("read",source.readNumber()).param("v",source.visibility().number())
        .param("origin",state.origin(),java.sql.Types.VARCHAR)
        .param("slug",projection==null?null:spool.slug,java.sql.Types.VARCHAR)
        .param("generation",projection==null?null:source.generation().visibleHash(),java.sql.Types.VARCHAR)
        .param("projection",projection,java.sql.Types.VARCHAR)
        .param("permit",source.permit()).param("meaning",computed.meaning()).param("id",e.id()).update();
    computed.parts().save(db,e.partition(),e.id());
    if(!e.draft()){
      var measured=edition(job);
      if(state.hold(measured)!=null || state.unchanged(measured)){
        var current=OpenDataSource.current(state.lots,job.partition(),state.config.tenant());
        if(state.matches(measured,current))state.publish(measured);
        else discard(db,e.id());
        return List.of();
      }
    }
    var files=new ArrayList<File>();
    for(var info:report.get("files")){
      var f=Format.valueOf(str(info,"format"));
      String digest=digests.get(f);
      db.sql("""
          update ouf_udp.open_data_file set obsolete=true where edition_id=:id and format=:f and digest<>:digest
          """).param("id",e.id()).param("f",f.name()).param("digest",digest).update();
      String locator=db.sql("""
          insert into ouf_udp.open_data_file(edition_id,format,locator,digest,bytes) values(:id,:f,:key,:digest,:bytes)
          on conflict (edition_id,format) where not obsolete do update set digest=excluded.digest returning locator
          """).param("id",e.id()).param("f",f.name()).param("key",UUID.randomUUID().toString()).param("digest",digest)
          .param("bytes",info.get("bytes").asLong()).query(String.class).single();
      files.add(new File(e.id(),locator,f,info.get("bytes").asLong(),digest));
    }
    return files;
  }

  private static String digest(InputStream in) throws IOException {
    try{
      var sha=MessageDigest.getInstance("SHA-256");
      new DigestInputStream(in,sha).transferTo(OutputStream.nullOutputStream());
      return "sha256:"+HexFormat.of().formatHex(sha.digest());
    }catch(NoSuchAlgorithmException unavailable){throw new IllegalStateException(unavailable);}
  }

  static String media(Format f){
    return switch(f){
      case csv -> "text/csv;charset=UTF-8";
      case jsonld -> "application/ld+json";
      case ttl -> "text/turtle;charset=UTF-8";
    };
  }
  private void upload(Job job,File file,InputStream input) throws IOException {
    // A crash between an ambiguous PUT and recording its completion leaves a bounded cleanup delay.
    tx.executeWithoutResult(status->{
      locked(job);
      db.sql("""
          update ouf_udp.open_data_file set renew_at=clock_timestamp()+interval '5 minutes'
          where locator=:k and not obsolete
          """).param("k",file.locator()).update();
    });
    var lake=storage.getObject();
    try(input){
      lake.putOriginal(file.locator(),input,file.bytes(),media(file.format()),file.digest());
    }
    verify(file);
    db.sql("update ouf_udp.open_data_file set renew_at=clock_timestamp() where locator=:key and attempts=0")
        .param("key",file.locator()).update();
  }

  private void verify(File file) throws IOException {
    try(var body=storage.getObject().open(file.locator(),null)){
      if(!digest(body).equals(file.digest()))throw new IllegalArgumentException("UDP_LAKE_CHECKSUM_MISMATCH");
    }
  }

  // READY may be recovered on another replica after the upload transaction committed.
  private void verifyReady(Job job){
    var files=db.sql("""
        select locator,format,bytes,digest from ouf_udp.open_data_file where edition_id=:id and not obsolete
        """).param("id",job.id()).query((r,i)->new File(job.id(),r.getString(1),Format.valueOf(r.getString(2)),
            r.getLong(3),r.getString(4))).list();
    check(files.size()==Format.values().length);
    try{for(var file:files)verify(file);}
    catch(IOException failure){throw new UncheckedIOException(failure);}
  }

  void publish(Job job){
    tx.executeWithoutResult(status->{
      var source=db.sql("""
          select p.source_id from ouf_udp.lot_partition s join ouf_udp.lot_generation g on g.visible_hash=s.visible_hash
          join ouf_udp.lot_candidate c on c.id=g.candidate_id join ouf_udp.lot_profile p using(bundle_ref)
          where s.id=:p and p.tenant_id=:t
          """).param("p",job.partition()).param("t",state.config.tenant()).query(String.class).single();
      ApiQuarantineService.lockSource(db,state.config.tenant(),source);
      var e=locked(job);
      if(!e.ready() || e.draft())return;
      var now=head(db,e.partition());
      var current=OpenDataSource.current(state.lots,e.partition(),state.config.tenant());
      if(e.number()!=now.number() || !state.matches(e,current) || !now.effective().equals(e.rule())
          || state.config.objectUrlEnabled() && !state.targetsCurrent(e.id())
          || !Set.of("ACTIVE","HELD").contains(now.status())){
        discard(db,e.id());
        return;
      }
      state.publish(e);
    });
  }

  private void refused(Edition e,String code){
    db.sql("""
        update ouf_udp.open_data_edition set state='READY',code=:code,report='{}',draft_hash=null,
          expires_at=case when state='COMPUTING' then clock_timestamp()+:hours*interval '1 hour' else expires_at end
        where id=:id
        """).param("id",e.id()).param("code",code).param("hours",state.config.draftHours()).update();
    db.sql("update ouf_udp.open_data_file set obsolete=true where edition_id=:id").param("id",e.id()).update();
    finish(db,e.id());
  }

  /** Only what a person can put right in the rule has a code of its own. */
  static String cause(RuntimeException failure){
    String message=String.valueOf(failure.getMessage());
    if(!(failure instanceof IllegalArgumentException))return "EDITION_FAILED";
    return switch(message){
      case "COLUMN_NOT_OPEN","LOCATION_NOT_ACCEPTED","COLUMNS_CHANGED","INVALID_OPEN_DATA_RULE" -> message;
      case "TAX_CODE_NOT_ACCEPTABLE","UNKNOWN_VOCABULARY_ENTRY" -> "INVALID_OPEN_DATA_RULE";
      default -> "EDITION_FAILED";
    };
  }

  private void failed(Job job,RuntimeException failure){
    var e=locked(job);
    var verdict=LotRetry.of(failure);
    if(!verdict.temporary()){
      String code=cause(failure);
      // The person reads the code. Whoever looks after the service also needs the reason, never a value.
      org.slf4j.LoggerFactory.getLogger(OpenDataWorker.class).warn(
          "UDP_OPEN_DATA_EDITION_REFUSED edition={} code={} reason={} Verificare dati e regola e preparare una nuova bozza",
          e.id(),code,verdict.reason());
      if(e.draft())refused(e,code);
      else{
        // Not again by itself on the same rows. A new draft can be asked for at any time.
        discard(db,e.id());
        db.sql("""
            update ouf_udp.open_data set status='HELD',urgent=false,waiting=cast(:waiting as jsonb),
              observed=(select read_number from ouf_udp.lot_partition where id=:p) where partition_id=:p
            """).param("p",e.partition()).param("waiting",waiting(code,0).toString()).update();
      }
      return;
    }
    var next=db.sql("select retry_since,clock_timestamp() from ouf_udp.open_data_job where edition_id=:id")
        .param("id",job.id()).query((r,i)->LotRetry.publication(job.attempts(),r.getTimestamp(1)==null?null:
            r.getTimestamp(1).toInstant(),failure,r.getTimestamp(2).toInstant(),ThreadLocalRandom.current())).single();
    db.sql("""
        update ouf_udp.open_data_job set leased=false,attempts=least(attempts,2147483646)+1,retry_since=coalesce(retry_since,clock_timestamp()),
          reason=:reason,renew_at=:next where edition_id=:id
        """).param("id",job.id()).param("reason",verdict.reason()).param("next",next).update();
    issue(job.id().toString(),verdict.reason(),true);
  }

  private void issue(String scope,String reason,boolean job){
    int opened=db.sql("""
        insert into ouf_udp.open_data_issue(scope,reason)
          select :scope,:reason from ouf_udp.%s where %s=:scope
            and (attempts>=128 or retry_since<=clock_timestamp()-interval '24 hours')
          on conflict(scope) do nothing
        """.formatted(job?"open_data_job":"open_data_file",job?"edition_id::text":"locator"))
        .param("scope",scope).param("reason",reason).update();
    // Still waiting after a day: nothing else tells whoever looks after the service.
    if(opened==1)org.slf4j.LoggerFactory.getLogger(OpenDataWorker.class).warn("UDP_OPEN_DATA_WAITING {}={} reason={}",
        job?"edition":"file",scope,reason);
  }

  /** Deleting a missing object also succeeds. Each deletion has its own persistent due date. */
  boolean clean(){
    var files=db.sql("""
        with picked as (
          select f.locator from ouf_udp.open_data_file f join ouf_udp.open_data_edition e on e.id=f.edition_id
          join ouf_udp.open_data d on d.partition_id=e.partition_id
          where d.tenant_id=:tenant and f.obsolete and f.renew_at<=clock_timestamp()
          order by f.renew_at,f.locator limit 1 for update of f skip locked)
        update ouf_udp.open_data_file f set fence=fence+1,renew_at=clock_timestamp()+interval '5 minutes'
          from picked where f.locator=picked.locator returning f.locator,fence,attempts
        """).param("tenant",state.config.tenant()).query().listOfRows();
    if(files.isEmpty())return false;
    var file=files.getFirst();
    var key=(String)file.get("locator");
    try{S3LakeObjectStorageAdapter.ownerStorage(()->{storage.getObject().delete(key);return null;});}
    catch(RuntimeException failure){
      tx.executeWithoutResult(status->{
        var next=LotRetry.next((int)file.get("attempts")+1,failure);
        db.sql("""
            update ouf_udp.open_data_file set attempts=attempts+1,retry_since=coalesce(retry_since,clock_timestamp()),
              renew_at=:next where locator=:key and fence=:f
            """).param("key",key).param("f",file.get("fence")).param("next",next).update();
        issue(key,LotRetry.of(failure).reason(),false);
      });
      return true;
    }
    tx.executeWithoutResult(status->{
      if(db.sql("delete from ouf_udp.open_data_file where locator=:key and fence=:f and obsolete")
          .param("key",key).param("f",file.get("fence")).update()==1)
        db.sql("update ouf_udp.open_data_issue set resolved_at=clock_timestamp() where scope=:key")
            .param("key",key).update();
    });
    return true;
  }
}
