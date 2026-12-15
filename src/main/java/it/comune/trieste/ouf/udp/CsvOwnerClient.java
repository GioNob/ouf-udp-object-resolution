package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotCompatibility.exact;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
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
  // Object identity is the generation. Never reuse a generation after eviction or denial.
  static final class Generation {
    final ReentrantLock fence=new ReentrantLock(true);
    final Map<Key,CompletableFuture<Proof>> reads=new HashMap<>(); // guarded by cache
    volatile boolean denied;
  }
  record Proof(Key key,String grant,String publication,String lot,String ref,long until,Generation generation){}

  private final PublishedRuntimeConfiguration gateway;
  private final Clock clock;
  private final Map<Run,Generation> cache=new HashMap<>();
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

  private long expiry(JsonNode answer){
    var until=answer.path("validUntil");
    long now=clock.millis();
    if(!until.isIntegralNumber() || until.longValue()<=now || until.longValue()>now+30000)
      throw PublicationAccessFailure.invalid();
    return until.longValue();
  }

  long candidate(JsonNode scope,String digest,String evidence){
    var request=JSON.createObjectNode().put("candidateHash",digest).put("evidenceHash",evidence);
    request.set("scope",scope);
    try{
      var answer=decode(gateway.ownerRead("lot-candidates",request));
      exact(answer,"contract","mode","state","scope","candidateHash","evidenceHash","validUntil");
      check("ouf.lot-candidate.v1".equals(str(answer,"contract")) && "CSV".equals(str(answer,"mode"))
          && "APPROVED".equals(str(answer,"state")) && scope.equals(answer.get("scope"))
          && digest.equals(str(answer,"candidateHash")) && evidence.equals(str(answer,"evidenceHash")));
      return expiry(answer);
    }catch(IllegalArgumentException invalid){throw PublicationAccessFailure.invalid();}
  }

  private Proof resolve(Key key,Generation generation){
    try{
      var request=JSON.createObjectNode().put("ingestionRunId",uuid(key.run())).put("sourceId",key.source())
          .put("operation",key.operation().name());
      var answer=decode(gateway.ownerRead("lot-runs",request));
      exact(answer,"contract","mode","state","ingestionRunId","sourceId","operation","grantHash",
          "publicationId","lotId","bundleRef","validUntil");
      check("ouf.lot-run.v1".equals(str(answer,"contract")) && "CSV".equals(str(answer,"mode"))
          && "ACTIVE".equals(str(answer,"state")) && key.run().equals(str(answer,"ingestionRunId"))
          && key.source().equals(str(answer,"sourceId")) && key.operation().name().equals(str(answer,"operation")));
      String grant=str(answer,"grantHash"),lot=uuid(str(answer,"lotId"));
      check(grant.matches("sha256:[0-9a-f]{64}") && !key.run().equals(lot));
      return new Proof(key,grant,uuid(str(answer,"publicationId")),lot,str(answer,"bundleRef"),expiry(answer),generation);
    }catch(IllegalArgumentException invalid){throw PublicationAccessFailure.invalid();}
  }

  // Coalesce simultaneous deliveries without holding a monitor over a network call.
  Proof run(String tenant,String source,String run,Operation operation){
    var key=new Key(tenant,source,run,operation);
    var scope=new Run(tenant,run);
    CompletableFuture<Proof> pending;
    Generation generation;
    boolean leader;
    synchronized(cache){
      generation=cache.get(scope);
      pending=generation==null?null:generation.reads.get(key);
      leader=pending==null || expired(pending);
      if(leader){
        if(pending==null && entries>=4096){
          prune();
          if(entries>=4096)throw PublicationAccessFailure.network();
          generation=cache.get(scope);
        }
        if(generation==null){
          generation=new Generation();
          cache.put(scope,generation);
        }
        pending=new CompletableFuture<>();
        if(generation.reads.put(key,pending)==null)entries++;
      }
    }
    if(leader){
      try{pending.complete(resolve(key,generation));}
      catch(RuntimeException failure){
        if(failure instanceof PublicationAccessFailure f && !f.retryable())deny(scope,f);
        synchronized(cache){
          if(cache.get(scope)==generation && generation.reads.remove(key,pending)){
            entries--;
            if(generation.reads.isEmpty())cache.remove(scope);
          }
        }
        pending.completeExceptionally(failure);
      }
    }
    try{
      var proof=pending.get(11,TimeUnit.SECONDS);
      if(!current(proof))throw PublicationAccessFailure.invalid();
      return proof;
    }catch(InterruptedException interrupted){
      Thread.currentThread().interrupt();
      throw PublicationAccessFailure.invalid();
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
    cache.values().removeIf(g->g.reads.isEmpty());
  }

  private void deny(Run scope,PublicationAccessFailure failure){
    // Even a late negative answer fences the generation current at its arrival.
    for(;;){
      Generation generation;
      synchronized(cache){generation=cache.get(scope);}
      if(generation==null)return;
      generation.fence.lock();
      try{
        synchronized(cache){
          if(!cache.remove(scope,generation))continue;
          generation.denied=true;
          entries-=generation.reads.size();
          generation.reads.values().forEach(read->read.completeExceptionally(failure));
          generation.reads.clear();
          return;
        }
      }finally{generation.fence.unlock();}
    }
  }

  private boolean current(Proof proof){
    return !proof.generation().denied && clock.millis()<proof.until();
  }

  void checkCurrent(Proof proof){
    if(!current(proof))throw LotHead.denied();
  }

  // The only non-transactional mutation is dispatch. Never wait for its response here.
  <T> T dispatch(Proof proof,Runnable authorize,Supplier<T> start){
    var lock=proof.generation().fence;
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
      private final ReentrantLock lock=proof.generation().fence;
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

  private boolean expired(CompletableFuture<Proof> value){
    return value.isDone() && value.resultNow().until()<=clock.millis();
  }
}