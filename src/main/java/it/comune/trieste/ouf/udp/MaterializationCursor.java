package it.comune.trieste.ouf.udp;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** The last inspected job may itself be outside the user's grant. Encrypt the position too. */
final class MaterializationCursor {
  record Position(Instant createdAt,UUID jobId){}
  private final PageCursor cursors;

  MaterializationCursor(String configured){cursors=new PageCursor(configured);}

  // Keep the original associated data and the 75-character jobs wire format.
  private byte[] scope(TrustedHumanContext actor){
    byte[] route="udp.materialization.jobs.v1".getBytes(StandardCharsets.US_ASCII);
    byte[] tenant=actor.tenantId().getBytes(StandardCharsets.UTF_8);
    byte[] subject=actor.subject().getBytes(StandardCharsets.UTF_8);
    return ByteBuffer.allocate(route.length+4+tenant.length+subject.length)
        .put(route).putInt(tenant.length).put(tenant).put(subject).array();
  }

  String encode(Position p,TrustedHumanContext actor){
    byte[] data=ByteBuffer.allocate(28).putLong(p.createdAt().getEpochSecond()).putInt(p.createdAt().getNano())
        .putLong(p.jobId().getMostSignificantBits()).putLong(p.jobId().getLeastSignificantBits()).array();
    return cursors.seal(scope(actor),data);
  }

  Position decode(String token,TrustedHumanContext actor){
    try{
      var data=cursors.open(scope(actor),token,28);
      return new Position(Instant.ofEpochSecond(data.getLong(),data.getInt()),new UUID(data.getLong(),data.getLong()));
    }catch(IllegalArgumentException invalid){
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_MATERIALIZATION_CURSOR_INVALID");
    }
  }
}
