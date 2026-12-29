package it.comune.trieste.ouf.udp;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.*;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.*;

/** Authenticated seek positions. The last inspected key may itself be outside the reader's grant.
 * Equal readings give equal tokens: repeated answers can be compared. Authority is checked anew on every request. With no shared key tokens live only in this JVM. */
final class PageCursor {
  @org.springframework.web.bind.annotation.ResponseStatus(org.springframework.http.HttpStatus.BAD_REQUEST)
  static final class Invalid extends IllegalArgumentException {
    Invalid(){super("UDP_CURSOR_INVALID");}
  }
  static final String CONFIG="${ouf.udp.materialization-recovery.cursor-key:}";
  static final PageCursor LOCAL=new PageCursor("");
  private final SecretKeySpec key,nonces;

  PageCursor(String configured){
    byte[] bytes=new byte[32];
    if(configured.isBlank())new SecureRandom().nextBytes(bytes);
    else bytes=Base64.getDecoder().decode(configured);
    if(bytes.length!=32)throw new IllegalArgumentException("UDP_MATERIALIZATION_CURSOR_KEY_INVALID");
    key=new SecretKeySpec(bytes,"AES");
    nonces=new SecretKeySpec(mac(new SecretKeySpec(bytes,"HmacSHA256"),"udp.cursor.nonce.v1".getBytes(StandardCharsets.US_ASCII)),"HmacSHA256");
  }

  static PageCursor configured(String value){return value.isBlank()?LOCAL:new PageCursor(value);}

  static String scope(ServingAuthorizationContext actor,String route,Object... filters){
    return LotContract.hash(Arrays.asList("udp.read.v1",actor.tenantId(),actor.principalType(),actor.subject(),route,Arrays.asList(filters)));
  }

  private static byte[] mac(SecretKeySpec key,byte[]... parts){
    try{
      Mac mac=Mac.getInstance("HmacSHA256");
      mac.init(key);
      for(byte[] part:parts){
        mac.update(ByteBuffer.allocate(4).putInt(part.length).array());
        mac.update(part);
      }
      return mac.doFinal();
    }catch(GeneralSecurityException failure){throw new IllegalStateException("UDP_CURSOR_UNAVAILABLE",failure);}
  }

  private Cipher cipher(int mode,byte[] nonce,byte[] scope) throws GeneralSecurityException {
    Cipher cipher=Cipher.getInstance("AES/GCM/NoPadding");
    cipher.init(mode,key,new GCMParameterSpec(128,nonce));
    cipher.updateAAD(scope);
    return cipher;
  }

  String seal(byte[] scope,byte[] data){
    // The nonce is a keyed digest of scope and position: it repeats only for the same token.
    byte[] nonce=Arrays.copyOf(mac(nonces,scope,data),12);
    try{
      byte[] encrypted=cipher(Cipher.ENCRYPT_MODE,nonce,scope).doFinal(data);
      return Base64.getUrlEncoder().withoutPadding().encodeToString(
          ByteBuffer.allocate(nonce.length+encrypted.length).put(nonce).put(encrypted).array());
    }catch(GeneralSecurityException failure){throw new IllegalStateException("UDP_CURSOR_UNAVAILABLE",failure);}
  }

  ByteBuffer open(byte[] scope,String token,int size){
    try{
      if(token.length()!=((size+28)*4+2)/3)throw new IllegalArgumentException();
      byte[] bytes=Base64.getUrlDecoder().decode(token);
      if(!Base64.getUrlEncoder().withoutPadding().encodeToString(bytes).equals(token))throw new IllegalArgumentException();
      return ByteBuffer.wrap(cipher(Cipher.DECRYPT_MODE,Arrays.copyOf(bytes,12),scope)
          .doFinal(bytes,12,bytes.length-12));
    }catch(GeneralSecurityException|IllegalArgumentException invalid){
      throw new Invalid();
    }
  }

  String seal(String scope,ByteBuffer data){return seal(scope.getBytes(StandardCharsets.UTF_8),data.array());}
  ByteBuffer open(String scope,String token,int size){return open(scope.getBytes(StandardCharsets.UTF_8),token,size);}
  static ByteBuffer put(java.nio.ByteBuffer buffer,UUID id){
    return buffer.putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits());
  }
  static UUID take(ByteBuffer buffer){return new UUID(buffer.getLong(),buffer.getLong());}
  String encode(String scope,UUID id){
    return seal(scope,put(ByteBuffer.allocate(16),id));
  }
  UUID uuid(String scope,String token){
    if(token==null)return null;
    var b=open(scope,token,16);
    return take(b);
  }
  String encode(String scope,long revision){return seal(scope,ByteBuffer.allocate(8).putLong(revision));}
  long before(String scope,String token){return token==null?Long.MAX_VALUE:open(scope,token,8).getLong();}
}
