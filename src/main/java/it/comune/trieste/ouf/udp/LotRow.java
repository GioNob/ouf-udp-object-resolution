package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;

/** The record of a grouped lot. It is the only content of its elements: the original only proves where it comes from. */
final class LotRow {
  private LotRow(){}

  /** @param record null when the row was redacted: nothing can be shown or recovered from it */
  static JsonNode read(String record,String digest){
    check(record!=null && RuntimeLakeApi.hash(record.getBytes(StandardCharsets.UTF_8)).equals(digest));
    try{return JSON.reader().with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readTree(record);}
    catch(java.io.IOException malformed){throw invalid();}
  }
}
