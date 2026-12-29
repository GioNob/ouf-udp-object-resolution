package it.comune.trieste.ouf.udp;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.Instant;
import java.util.*;
import javax.crypto.Cipher;
import javax.crypto.spec.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

/** The last inspected job may itself be outside the user's grant. Encrypt the position too. */
final class MaterializationCursor {
  record Position(Instant createdAt,UUID jobId){}
  private final SecureRandom random=new SecureRandom();
  private final SecretKeySpec key;

  MaterializationCursor(String configured){
    byte[] bytes=new byte[32];
    if(configured.isBlank())random.nextBytes(bytes);
    else bytes=Base64.getDecoder().decode(configured);
    if(bytes.length!=32)throw new IllegalArgumentException("UDP_MATERIALIZATION_CURSOR_KEY_INVALID");
    key=new SecretKeySpec(bytes,"AES");
  }

  private Cipher cipher(int mode,byte[] nonce,TrustedHumanContext actor) throws GeneralSecurityException {
    Cipher cipher=Cipher.getInstance("AES/GCM/NoPadding");
    cipher.init(mode,key,new GCMParameterSpec(128,nonce));
    byte[] tenant=actor.tenantId().getBytes(StandardCharsets.UTF_8);
    cipher.updateAAD("udp.materialization.jobs.v1".getBytes(StandardCharsets.US_ASCII));
    cipher.updateAAD(ByteBuffer.allocate(4).putInt(tenant.length).array());
    cipher.updateAAD(tenant);
    cipher.updateAAD(actor.subject().getBytes(StandardCharsets.UTF_8));
    return cipher;
  }

  String encode(Position p,TrustedHumanContext actor){
    byte[] nonce=new byte[12];
    random.nextBytes(nonce);
    byte[] data=ByteBuffer.allocate(28).putLong(p.createdAt().getEpochSecond()).putInt(p.createdAt().getNano())
        .putLong(p.jobId().getMostSignificantBits()).putLong(p.jobId().getLeastSignificantBits()).array();
    try{
      byte[] encrypted=cipher(Cipher.ENCRYPT_MODE,nonce,actor).doFinal(data);
      return Base64.getUrlEncoder().withoutPadding().encodeToString(
          ByteBuffer.allocate(nonce.length+encrypted.length).put(nonce).put(encrypted).array());
    }catch(GeneralSecurityException failure){throw new IllegalStateException("UDP_MATERIALIZATION_CURSOR_UNAVAILABLE",failure);}
  }

  Position decode(String token,TrustedHumanContext actor){
    try{
      if(token.length()!=75)throw new IllegalArgumentException();
      byte[] bytes=Base64.getUrlDecoder().decode(token);
      if(!Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(token))throw new IllegalArgumentException();
      var data=ByteBuffer.wrap(cipher(Cipher.DECRYPT_MODE,Arrays.copyOf(bytes,12),actor)
          .doFinal(bytes,12,bytes.length-12));
      return new Position(Instant.ofEpochSecond(data.getLong(),data.getInt()),new UUID(data.getLong(),data.getLong()));
    }catch(GeneralSecurityException|IllegalArgumentException invalid){
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_MATERIALIZATION_CURSOR_INVALID");
    }
  }
}
