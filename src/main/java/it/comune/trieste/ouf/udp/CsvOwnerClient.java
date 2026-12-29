package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotCompatibility.exact;

import com.fasterxml.jackson.databind.JsonNode;
import java.lang.ref.WeakReference;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.*;
import java.util.function.Supplier;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Convention 48. A short-lived remote answer never replaces the local check under the source lock. */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class CsvOwnerClient {
  enum Operation { RAW, HANDOFF, OUTCOME, PROMOTE }
  record Key(String tenant,String source,String run,Operation operation){}
  private record Run(String tenant,String id){}
  enum State { CURRENT, EXPIRED, EVICTED, DENIED }
  // A generation fences a run, not the lifetime of a cached answer.
  static final class Generation {
    final Run scope;
    Generation(Run scope){this.scope=scope;}
    // Commits of the same permission do not wait for each other: they share it. Only a denial takes it alone, after those
    // already begun and before any other.
    final ReentrantReadWriteLock fence=new ReentrantReadWriteLock(true);
    final Map<Key,CompletableFuture<Proof>> reads=new HashMap<>(); // guarded by cache
    volatile boolean denied;
  }
  /** Asked again from renew on, and good until its own end: who is already using it never waits for the next one. */
  record Proof(Key key,String grant,String publication,String lot,String ref,long until,long renew,Generation generation){
    Proof(Key key,String grant,String publication,String lot,String ref,long until,Generation generation){
      this(key,grant,publication,lot,ref,until,until,generation);
    }
  }

  private final PublishedRuntimeConfiguration gateway;
  private final Clock clock;
  private final Map<Run,Generation> cache=new HashMap<>();
  // After pruning, keep only the fence of a still referenced proof. The generation
  // holds its own scope alive. Neither the key nor the value pins abandoned runs.
  private final Map<Run,WeakReference<Generation>> evicted=new WeakHashMap<>();
  private int entries;
  @Autowired CsvOwnerClient(PublishedRuntimeConfiguration gateway){this(gateway,Clock.systemUTC());}
  CsvOwnerClient(PublishedRuntimeConfiguration gateway,Clock clock){
    this.gateway=gateway;
    this.clock=clock;
  }

  private static String uuid(String value){
    if(!UUID.fromString(value).toString().equals(value))throw PublicationAccessFailure.invalid();
    return value;
  }

  private long expiry(JsonNode answer,long asked){
    var declared=answer.path("validUntil");
    if(!declared.isIntegralNumber() || !declared.canConvertToLong() || declared.longValue()<=0)
      throw PublicationAccessFailure.invalid();
    long until=PublishedRuntimeConfiguration.ownerValidity(declared.longValue(),asked,clock.millis(),gateway.ownerClockToleranceMs);
    checkExpiry(until);
    return until;
  }

  void checkExpiry(long until){
    if(clock.millis()>=until)throw PublicationAccessFailure.network();
  }

  long candidate(JsonNode scope,String digest,String evidence){
    var request=JSON.createObjectNode().put("candidateHash",digest).put("evidenceHash",evidence);
    request.set("scope",scope);
    try{
      long asked=clock.millis();
      var answer=decode(gateway.ownerRead("lot-candidates",request));
      exact(answer,"contract","mode","state","scope","candidateHash","evidenceHash","validUntil");
      check("ouf.lot-candidate.v1".equals(str(answer,"contract")) && "CSV".equals(str(answer,"mode"))
          && "APPROVED".equals(str(answer,"state")) && scope.equals(answer.get("scope"))
          && digest.equals(str(answer,"candidateHash")) && evidence.equals(str(answer,"evidenceHash")));
      return expiry(answer,asked);
    }catch(IllegalArgumentException invalid){throw PublicationAccessFailure.invalid();}
  }

  private Proof resolve(Key key,Generation generation){
    try{
      var request=JSON.createObjectNode().put("ingestionRunId",uuid(key.run())).put("sourceId",key.source())
          .put("operation",key.operation().name());
      long asked=clock.millis();
      var answer=decode(gateway.ownerRead("lot-runs",request));
      exact(answer,"contract","mode","state","ingestionRunId","sourceId","operation","grantHash",
          "publicationId","lotId","bundleRef","validUntil");
      check("ouf.lot-run.v1".equals(str(answer,"contract")) && "CSV".equals(str(answer,"mode"))
          && "ACTIVE".equals(str(answer,"state")) && key.run().equals(str(answer,"ingestionRunId"))
          && key.source().equals(str(answer,"sourceId")) && key.operation().name().equals(str(answer,"operation")));
      String grant=str(answer,"grantHash"),lot=uuid(str(answer,"lotId"));
      check(grant.matches("sha256:[0-9a-f]{64}") && !key.run().equals(lot));
      long until=expiry(answer,asked);
      // A third of its life is left to the transactions that are given it just before.
      return new Proof(key,grant,uuid(str(answer,"publicationId")),lot,str(answer,"bundleRef"),until,until-(until-clock.millis())/3,generation);
    }catch(IllegalArgumentException invalid){throw PublicationAccessFailure.invalid();}
  }

  // Coalesce simultaneous deliveries without holding a monitor over a network call.
  Proof run(String tenant,String source,String run,Operation operation){
    OwnerDeadline.check();
    var key=new Key(tenant,source,run,operation);
    var scope=new Run(tenant,run);
    CompletableFuture<Proof> pending;
    Generation generation;
    Proof previous=null;
    boolean leader;
    synchronized(cache){
      generation=cache.get(scope);
      pending=generation==null?null:generation.reads.get(key);
      leader=pending==null || pending.isDone() && pending.resultNow().renew()<=clock.millis();
      if(leader){
        if(pending!=null)previous=pending.resultNow();
        if(pending==null && entries>=4096){
          prune();
          if(entries>=4096)throw PublicationAccessFailure.network();
          generation=cache.get(scope);
        }
        if(generation==null){
          var old=evicted.remove(scope);
          generation=old==null?null:old.get();
          if(generation==null)generation=new Generation(scope);
          cache.put(scope,generation);
        }
        pending=new CompletableFuture<>();
        if(generation.reads.put(key,pending)==null)entries++;
      }
    }
    if(leader){
      try{pending.complete(resolve(key,generation));}
      catch(RuntimeException failure){
        boolean denied=failure instanceof PublicationAccessFailure f && !f.retryable();
        if(denied)deny(scope,(PublicationAccessFailure)failure);
        // The owner does not answer: the permission already given still has its own time.
        if(!denied && previous!=null && previous.until()>clock.millis())pending.complete(previous);
        else synchronized(cache){
          if(cache.get(scope)==generation && generation.reads.remove(key,pending)){
            entries--;
            if(generation.reads.isEmpty()){
              cache.remove(scope);
              evicted.put(generation.scope,new WeakReference<>(generation));
            }
          }
        }
        pending.completeExceptionally(failure);
      }
    }
    try{
      var proof=pending.get(OwnerDeadline.nanos(11),TimeUnit.NANOSECONDS);
      return switch(state(proof)){
        case DENIED -> throw PublicationAccessFailure.invalid();
        case EXPIRED,EVICTED -> throw PublicationAccessFailure.network();
        case CURRENT -> proof;
      };
    }catch(InterruptedException interrupted){
      Thread.currentThread().interrupt();
      throw PublicationAccessFailure.network();
    }catch(TimeoutException timeout){throw PublicationAccessFailure.network();}
    catch(ExecutionException failure){
      if(failure.getCause() instanceof PublicationAccessFailure f)throw f;
      throw PublicationAccessFailure.invalid();
    }
  }

  private void prune(){
    entries=0;
    for(var generation:cache.values()){
      generation.reads.values().removeIf(this::expired);
      entries+=generation.reads.size();
    }
    cache.values().removeIf(g->{
      if(!g.reads.isEmpty())return false;
      evicted.put(g.scope,new WeakReference<>(g));
      return true;
    });
  }

  private void deny(Run scope,PublicationAccessFailure failure){
    // Even a late negative answer fences the generation current at its arrival.
    for(;;){
      Generation generation;
      synchronized(cache){
        generation=cache.get(scope);
        if(generation==null){
          var old=evicted.remove(scope);
          var retired=old==null?null:old.get();
          if(retired!=null)retired.denied=true;
          return;
        }
      }
      // A thread inside its own commit cannot wait for itself.
      boolean alone=generation.fence.getReadHoldCount()==0;
      if(alone)generation.fence.writeLock().lock();
      try{
        synchronized(cache){
          if(!cache.remove(scope,generation))continue;
          generation.denied=true;
          entries-=generation.reads.size();
          generation.reads.values().forEach(read->read.completeExceptionally(failure));
          generation.reads.clear();
          return;
        }
      }finally{if(alone)generation.fence.writeLock().unlock();}
    }
  }

  State state(Proof proof){
    synchronized(cache){
      var generation=proof.generation();
      if(generation.denied)return State.DENIED;
      // A newer answer to the same question does not take this one back. Only a denial does, and it reaches the generation.
      if(cache.get(generation.scope)!=generation)return State.EVICTED;
      return clock.millis()>=proof.until()?State.EXPIRED:State.CURRENT;
    }
  }

  void checkCurrent(Proof proof){
    checkCurrent(proof,null);
  }

  void checkCurrent(Proof proof,PublicationAccessFailure pending){
    switch(state(proof)){
      case DENIED -> throw LotHead.denied();
      case EXPIRED,EVICTED -> throw pending!=null?pending:PublicationAccessFailure.network();
      case CURRENT -> {}
    }
    OwnerDeadline.check();
  }

  // The only non-transactional mutation is dispatch. Never wait for its response here.
  <T> T dispatch(Proof proof,Runnable authorize,Supplier<T> start){
    var lock=proof.generation().fence.readLock();
    lock.lock();
    try{
      authorize.run();
      checkCurrent(proof);
      return start.get();
    }finally{lock.unlock();}
  }

  // Cover early returns (including duplicate receipts) and vetoes during SQL work.
  // Source lock is acquired first. Hold the generation fence only through commit.
  void protectCommit(Proof proof,Runnable authorize){
    checkCurrent(proof);
    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization(){
      private final Lock lock=proof.generation().fence.readLock();
      private boolean held;
      @Override public void beforeCommit(boolean readOnly){
        lock.lock();
        held=true;
        authorize.run();
        checkCurrent(proof);
      }
      @Override public void afterCompletion(int status){if(held)lock.unlock();}
    });
  }

  /** The next request asks the owner again: an answer about to expire is of no use to a transaction not yet begun. */
  void forget(Proof proof){
    synchronized(cache){
      var reads=proof.generation().reads;
      var entry=reads.get(proof.key());
      if(entry!=null && entry.getNow(null)==proof && reads.remove(proof.key(),entry))entries--;
    }
  }

  private boolean expired(CompletableFuture<Proof> value){
    return value.isDone() && value.resultNow().until()<=clock.millis();
  }
}
