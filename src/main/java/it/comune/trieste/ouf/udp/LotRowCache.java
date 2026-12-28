package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/**
 * Documents read from rows that the database declares immutable, kept with the version of those rows: the transaction that
 * wrote each one and its place. The same version is the same content, even if someone has replaced a row in spite of the
 * declaration. What can change with time is never here: it is asked every time. Nobody may change a document taken from here.
 */
final class LotRowCache {
  /** @param version what the database said when it gave the document */
  record Known(String version,JsonNode document){}

  private static final int MOST=16;
  private final Map<List<String>,Known> known=new LinkedHashMap<>(32,.75f,true){
    @Override protected boolean removeEldestEntry(Map.Entry<List<String>,Known> eldest){return size()>MOST;}
  };
  synchronized Known get(List<String> key){return known.get(key);}
  synchronized void put(List<String> key,Known document){known.put(key,document);}
}
