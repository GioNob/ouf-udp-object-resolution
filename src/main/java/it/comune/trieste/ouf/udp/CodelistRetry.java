package it.comune.trieste.ouf.udp;

import java.time.*;
import static it.comune.trieste.ouf.udp.CodelistRetry.State.*;

record CodelistRetry(State state,long number,Instant started,long attempts,long total,long probes,
                     Instant due,Cause cause) {
  enum State { READY, RUNNING, PROBE, PROBING, INVALID }
  record Cause(String dependency,String operation) {}

  static Cause cause(Cause stage,RuntimeException failure){
    if(failure instanceof SemanticReferenceFailure semantic && semantic.failedRead!=null)return semantic.failedRead;
    if(failure instanceof SemanticReferenceBatch.Unstable unstable)return unstable.read;
    if(failure instanceof PublicationAccessFailure remote && remote.failedRead!=null)return remote.failedRead;
    if(failure instanceof CodelistIndexCache.Unavailable missing)
      return new Cause(missing.digest,"READ_ARTIFACT");
    return stage;
  }

  boolean exhausted(Instant now){return exhausted(attempts,started,now);}
  static boolean exhausted(long attempts,Instant started,Instant now){
    return attempts>=128 || !now.isBefore(started.plus(Duration.ofHours(24)));
  }

  // D-155. Reporting does not end a session or change its identity.
  CodelistRetry reserveV2(Instant now){
    if(state==INVALID || now.isBefore(due))return this;
    return new CodelistRetry(RUNNING,number,started,attempts+1,total+1,probes,now.plusSeconds(120),cause);
  }

  CodelistRetry failedV2(Instant now,Cause failed,RuntimeException failure){
    boolean integrity=failure instanceof CodelistV2Index.Integrity;
    // A bad remote document is repeatable. A local validation error or veto is not.
    boolean semantic=failed!=null && switch(failed.operation()){
      case "MANIFEST_U","PAGE_U","ARTIFACT_U_receipt","ARTIFACT_U_evidence" -> true;
      default -> false;
    };
    boolean retry=failure instanceof PublicationAccessFailure remote ? !remote.closesVersion()
        : integrity || (semantic ? !(failure instanceof CodelistFetch.Revoked || failure instanceof CodelistV2.Limit) : temporary(failure));
    if(!retry)return new CodelistRetry(INVALID,number,started,attempts,total,probes,now,failed);
    Instant next=LotRetry.next(integrity || exhausted(now)?5:(int)Math.min(attempts,5),failure,now).toInstant();
    if(failure instanceof PublicationAccessFailure remote && remote.serverFloor!=null)
      next=later(next,remote.serverFloor);
    return new CodelistRetry(READY,number,started,attempts,total,probes,next,failed);
  }

  CodelistRetry reserve(Instant now){
    if(state==INVALID || now.isBefore(due))return this;
    if(state==PROBE || state==PROBING)
      return new CodelistRetry(PROBING,number,started,attempts,total,probes+1,now.plusSeconds(3600),cause);
    if(exhausted(now))return pause(now.plusSeconds(3600),cause);
    return new CodelistRetry(RUNNING,number,started,attempts+1,total+1,probes,
        earlier(now.plusSeconds(120),started.plusSeconds(86400)),cause);
  }

  CodelistRetry failed(Instant now,Cause failed,RuntimeException failure){
    if(!temporary(failure))
      return new CodelistRetry(INVALID,number,started,attempts,total,probes,now,state==PROBING?cause:failed);
    Instant next=LotRetry.next((int)Math.min(attempts,5),failure,now).toInstant();
    if(failure instanceof PublicationAccessFailure remote && remote.serverFloor!=null)
      next=later(next,remote.serverFloor);
    if(state==PROBING || exhausted(now) || exhausted(next))
      return pause(later(now.plusSeconds(3600),next),state==PROBING?cause:failed);
    return new CodelistRetry(READY,number,started,attempts,total,probes,next,failed);
  }

  static boolean temporary(RuntimeException failure){
    if(failure instanceof PublicationAccessFailure remote)
      return remote.retryable();
    if(failure instanceof IllegalStateException && java.util.Set.of("UDP_API_PUBLICATION_SOURCE_MISMATCH",
        "UDP_API_BINDING_DRIFT","UDP_SOURCE_EPOCH_CHANGED","UDP_HISTORICAL_CATALOG_INVALID",
        "UDP_HISTORICAL_CATALOG_DUPLICATE").contains(String.valueOf(failure.getMessage())))return false;
    return LotRetry.of(failure).temporary();
  }

  CodelistRetry positive(Instant now,Cause evidence){
    if(state!=PROBING)throw new IllegalStateException();
    if(!cause.equals(evidence))return pause(due,cause);
    return reopened(now);
  }

  CodelistRetry reopened(Instant now){
    return new CodelistRetry(READY,number+1,now,0,total,probes,now,cause);
  }

  CodelistRetry pause(Instant until,Cause failed){
    return new CodelistRetry(PROBE,number,started,attempts,total,probes,until,failed);
  }

  private static Instant earlier(Instant a,Instant b){return a.isBefore(b)?a:b;}
  private static Instant later(Instant a,Instant b){return a.isAfter(b)?a:b;}
}
