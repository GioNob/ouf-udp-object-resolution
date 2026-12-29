package it.comune.trieste.ouf.udp;

import java.time.*;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.web.server.ResponseStatusException;
import software.amazon.awssdk.core.exception.SdkException;

/**
 * One classification and one set of transitions for promotions and installations.
 *
 * <pre>
 * READY    -- temporary failure -->   READY, reason and next attempt recorded, no limit
 * READY    -- definitive failure -->  HELD, the reason says why the data is not acceptable
 * any open -- explicit revocation --> HELD REVOKED, never resumed
 * HELD with a RESUMABLE reason -->    READY or WAITING. Written only by earlier versions.
 * READY    -- every check passes -->  PROMOTED or INSTALLED
 * </pre>
 *
 * Definitive means invalid in itself: a malformed or contradictory document, a different
 * hash, a violated constraint. An unproven permission has no effect and is checked again.
 */
final class LotRetry {
  // Reasons of earlier versions that do not prove a definitive cause. UDP_LOT_PROOF_FAILED and
  // INVALID also covered a 503 or a 403. This version never writes them on a HELD row, hence each
  // row is verified again once. Expired receipts require an effect-specific owner check.
  static final List<String> RESUMABLE=List.of("EXHAUSTED","INVALID","UDP_LOT_PROOF_FAILED",
      "UDP_PUBLICATION_ACCESS_DENIED","UDP_PUBLICATION_CREDENTIAL_UNAVAILABLE","UDP_PUBLICATION_HTTP_PERMANENT",
      "UDP_PUBLICATION_REFERENCE_NOT_FOUND","UDP_PUBLICATION_RESPONSE_INVALID","UDP_PUBLICATION_RETRY_AFTER_INVALID");
  // Denials are immutable and no later permission can replace them in lot_control_ready.
  static final String REVOKED="""
      (exists(select from ouf_udp.lot_control w where w.kind='withdrawal' and w.tenant_id=%1$s.tenant_id
         and w.source_id=%1$s.source_id and w.bundle_ref=%1$s.bundle_ref)
       or exists(select from ouf_udp.lot_authority_event w where w.denied and w.tenant_id=%1$s.tenant_id
         and w.source_id=%1$s.source_id and w.bundle_ref=%1$s.bundle_ref))
      """;
  static final String CONFLICT="""
      (exists(select from ouf_udp.lot_authority_fault f where f.tenant_id=%1$s.tenant_id
        and f.source_id=%1$s.source_id and f.bundle_ref=%1$s.bundle_ref and f.cause='CONFLICT')
       or exists(select from ouf_udp.lot_stream_fault f where f.tenant_id=%1$s.tenant_id and f.source_id=%1$s.source_id))
      """;
  static void warn(String reason){
    org.slf4j.LoggerFactory.getLogger(LotRetry.class).warn("UDP_LOT_HELD reason={} Richiesta nuova conferma in THS",reason);
  }
  static final String INSTALL_HELD="LOT_INSTALL_HELD";
  private static final Set<String> INSTALL_REASONS=Set.of("REVOKED","CONFLICT","UDP_LOT_INVALID",
      "UDP_LOT_DATA_REJECTED","UDP_PINNED_PROFILE_INVALID","UDP_LOT_CONTENT_CHANGED","UDP_LOT_VETO",
      "UDP_LOT_REVOKED","UDP_LOT_SUPERSEDED","UDP_LOT_CONSENT_EXPIRED","UDP_LOT_CONFLICT",
      "UDP_RESOLUTION_PROFILE_UNSUPPORTED","UDP_GOVERNED_IDENTITY_PROFILE_INVALID","UDP_IDENTITY_DATATYPE_COMPARATOR_INVALID",
      "UDP_SEMANTIC_REFERENCE_MISMATCH","UDP_SEMANTIC_REFERENCE_TOO_LARGE","UDP_CSV_BITEMPORAL_PROPERTIES_REQUIRED");
  static String installReason(String reason){
    return reason!=null && INSTALL_REASONS.contains(reason)?reason:null;
  }
  static void warn(String code,String reason){
    org.slf4j.LoggerFactory.getLogger(LotRetry.class).warn("UDP_LOT_HELD code={} reason={}",code,Objects.toString(installReason(reason),"UNKNOWN"));
  }
  private static final Set<String> OWNER_UNSETTLED=Set.of("UDP_SEMANTIC_REGISTRY_VERSION_UNSTABLE",
      "UDP_SEMANTIC_REFERENCE_UNRESOLVABLE");
  private static final long[] DELAYS={5,15,60,300,900};

  record Verdict(boolean temporary,String reason){}

  private LotRetry(){}

  static Verdict of(RuntimeException failure){
    if(failure instanceof CsvComparison.Refusal || failure instanceof CsvComparison.Revoked)
      return definitive(failure.getMessage());
    if(failure instanceof CsvComparison.Wait)return temporary("CSV_SERVICE_WAIT");
    if(failure instanceof PublicationAccessFailure)
      return temporary("UDP_PUBLICATION_UNAVAILABLE".equals(failure.getMessage())?"PUBLICATION_UNAVAILABLE":failure.getMessage());
    if(LotDatabaseFailure.database(failure))
      return LotDatabaseFailure.rejectedData(failure)?definitive("UDP_LOT_DATA_REJECTED"):temporary("UDP_DATABASE_UNAVAILABLE");
    if(failure instanceof ResponseStatusException response){
      int status=response.getStatusCode().value();
      if(Set.of(400,413,422).contains(status))return definitive(code(response.getReason(),"UDP_LOT_INVALID"));
      return temporary(code(response.getReason(),
          status==401 || status==403?"UDP_LOT_AUTHORIZATION_UNAVAILABLE":"UDP_LOT_SERVICE_UNAVAILABLE"));
    }
    if(failure instanceof LotGraph.Unresolved)return definitive(failure.getMessage());
    if(failure instanceof IllegalArgumentException && OWNER_UNSETTLED.contains(String.valueOf(failure.getMessage())))
      return temporary(failure.getMessage());
    if(failure instanceof IllegalArgumentException || failure instanceof FrozenContractValidator.ContractViolation
        || failure instanceof DateTimeException || failure instanceof ArithmeticException
        || failure instanceof NullPointerException || failure instanceof ClassCastException
        || failure instanceof IndexOutOfBoundsException || failure instanceof NoSuchElementException
        || "UDP_LAKE_CHECKSUM_MISMATCH".equals(failure.getMessage()))
      return definitive(code(failure.getMessage(),"UDP_LOT_INVALID"));
    if(failure instanceof SdkException)return temporary("UDP_LAKE_STORAGE_UNAVAILABLE");
    return temporary(code(failure.getMessage(),"UDP_LOT_TEMPORARY_FAILURE"));
  }

  private static Verdict temporary(String reason){return new Verdict(true,reason);}
  private static Verdict definitive(String reason){
    return new Verdict(false,RESUMABLE.contains(reason)?"UDP_LOT_INVALID":reason);
  }

  // Messages can contain values of the source. Keep only our own codes.
  private static String code(String message,String fallback){
    return message!=null && message.matches("UDP_[A-Z0-9_]{1,80}")?message:fallback;
  }

  static OffsetDateTime next(int attempt,RuntimeException failure){
    return next(attempt,failure,Instant.now());
  }
  static OffsetDateTime next(int attempt,RuntimeException failure,Instant now){
    long base=DELAYS[Math.clamp(attempt-1L,0,DELAYS.length-1)];
    var after=now.plusMillis(Math.min(900_000L,base*1000+ThreadLocalRandom.current().nextLong(base*200+1)));
    var floor=retryAfter(failure,now);
    if(floor!=null && after.isBefore(floor))after=floor;
    return after.atOffset(ZoneOffset.UTC);
  }

  static Instant retryAfter(RuntimeException failure,Instant now){
    if(failure instanceof PublicationAccessFailure remote)return remote.retryNotBefore();
    if(failure instanceof CsvComparison.Wait pause)return now.plusSeconds(pause.seconds);
    if(failure instanceof ResponseStatusException http)
      return PublicationAccessFailure.readable(http.getHeaders().getFirst("Retry-After"),now);
    return null;
  }

  // Open data uses the database clock. Spread even a common server deadline across the fleet.
  static OffsetDateTime publication(int previousFailures,Instant since,RuntimeException failure,Instant now,
                                    java.util.random.RandomGenerator random){
    long base=since!=null && !since.isAfter(now.minus(Duration.ofDays(1)))?DELAYS[DELAYS.length-1]:
        DELAYS[Math.clamp(previousFailures,0,DELAYS.length-1)];
    var floor=retryAfter(failure,now);
    var due=now.plusSeconds(base);
    if(floor!=null && floor.isAfter(due))due=floor;
    // Spread a longer server deadline, but never let local jitter extend the 15 minute interval.
    var spread=due.plusMillis(random.nextLong(base*200+1));
    var limit=now.plusSeconds(900);
    return (due.isAfter(limit) || spread.isBefore(limit)?spread:limit).atOffset(ZoneOffset.UTC);
  }
}
