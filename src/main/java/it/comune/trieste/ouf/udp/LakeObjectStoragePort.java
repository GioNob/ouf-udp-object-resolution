package it.comune.trieste.ouf.udp;

import java.util.*;

public interface LakeObjectStoragePort {
  StoredObject put(String logicalKey,byte[] content,String mediaType,String expectedContentHash);
  /** Build the request outside the source fence. Only start() is called under it, never the await. */
  interface RawPut { java.util.concurrent.CompletableFuture<Void> start(); }
  default RawPut prepareRaw(String key,byte[] content,String mediaType,String hash){
    throw new IllegalStateException("UDP_LAKE_CONDITIONAL_PUT_REQUIRED");
  }
  Optional<StoredObject> head(String locator);
  byte[] read(String locator);
  Collection<StoredObject> inventory();
  void delete(String locator);
  record StoredObject(String locator,String contentHash,long sizeBytes,boolean durable){}
}
