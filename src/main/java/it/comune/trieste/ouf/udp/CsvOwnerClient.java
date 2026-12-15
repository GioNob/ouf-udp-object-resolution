package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotCompatibility.exact;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Convention 48. A short-lived remote answer never replaces the local check under the source lock. */
@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class CsvOwnerClient {
  enum Operation { RAW, HANDOFF, OUTCOME, PROMOTE }
  record Key(String tenant,String source,String run,Operation operation){}
  record Proof(Key key,String grant,String publication,String lot,String ref,long until){}

  private final PublishedRuntimeConfiguration gateway;
  private final Clock clock;
  private final Map<Key,CompletableFuture<Proof>> cache=new LinkedHashMap<>();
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

  private Proof resolve(Key key){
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
      return new Proof(key,grant,uuid(str(answer,"publicationId")),lot,str(answer,"bundleRef"),expiry(answer));
    }catch(IllegalArgumentException invalid){throw PublicationAccessFailure.invalid();}
  }

  // Coalesce simultaneous deliveries without holding a monitor over a network call.
  Proof run(String tenant,String source,String run,Operation operation){
    var key=new Key(tenant,source,run,operation);
    CompletableFuture<Proof> mine=null;
    CompletableFuture<Proof> pending;
    synchronized(cache){
      pending=cache.get(key);
      if(pending==null || expired(pending)){
        if(cache.size()>=4096)cache.values().removeIf(this::expired);
        if(cache.size()>=4096)throw PublicationAccessFailure.network();
        mine=new CompletableFuture<>();
        cache.put(key,mine);
        pending=mine;
      }
    }
    if(pending==mine){
      try{mine.complete(resolve(key));}
      catch(RuntimeException failure){
        synchronized(cache){
          cache.remove(key,mine);
          if(failure instanceof PublicationAccessFailure f && !f.retryable())
            cache.keySet().removeIf(k->k.tenant().equals(tenant) && k.run().equals(run));
        }
        mine.completeExceptionally(failure);
      }
    }
    try{
      var proof=pending.get(11,TimeUnit.SECONDS);
      if(clock.millis()>=proof.until())throw PublicationAccessFailure.invalid();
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

  private boolean expired(CompletableFuture<Proof> value){
    return value.isDone() && value.resultNow().until()<=clock.millis();
  }
}