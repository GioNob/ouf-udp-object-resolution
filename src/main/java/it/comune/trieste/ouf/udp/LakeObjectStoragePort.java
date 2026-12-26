package it.comune.trieste.ouf.udp;

import java.io.InputStream;
import java.util.*;

public interface LakeObjectStoragePort {
  StoredObject put(String logicalKey,byte[] content,String mediaType,String expectedContentHash);
  /** Build the request outside the source fence. Only start() is called under it, never the await. */
  interface RawPut { java.util.concurrent.CompletableFuture<Void> start(); }
  default RawPut prepareRaw(String key,byte[] content,String mediaType,String hash){
    throw new IllegalStateException("UDP_LAKE_CONDITIONAL_PUT_REQUIRED");
  }
  /**
   * Send the body while it is read, in one attempt and never over an existing object. A copy already there is not
   * an error: prove() judges it. If the body fails before its last byte, no object is created.
   */
  default void putOriginal(String key,InputStream body,long size,String mediaType,String hash){
    throw new IllegalStateException("UDP_LAKE_CONDITIONAL_PUT_REQUIRED");
  }
  /** Like head(), but the hash comes from the stored bytes and not from our own metadata. */
  default Optional<StoredObject> prove(String locator){
    return head(locator).map(h->new StoredObject(locator,RuntimeLakeApi.hash(read(locator)),h.sizeBytes(),h.durable()));
  }
  Optional<StoredObject> head(String locator);
  record Range(long first,long last){
    public Range {if(first<0 || last<first)throw new IllegalArgumentException();}
  }
  /** Inclusive byte interval, null for the entire stream. The caller closes it. */
  default InputStream open(String locator,Range range){
    throw new IllegalStateException("UDP_LAKE_STREAM_UNAVAILABLE");
  }
  byte[] read(String locator);
  Collection<StoredObject> inventory();
  void delete(String locator);
  record StoredObject(String locator,String contentHash,long sizeBytes,boolean durable){}
}
