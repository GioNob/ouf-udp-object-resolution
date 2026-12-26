package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * A file whose rows have no code of their own. Each row gets a number that never changes and is never used again.
 * It is private: no answer, open data file, error or log line may contain it.
 */
final class CsvRowNumber {
  static final String MIXED="CSV_ROW_NUMBER_MIXED",USAGE="CSV_ROW_NUMBER_USAGE",
      RESOLUTION="UDP_RESOLUTION_PROFILE_UNSUPPORTED";
  /** The accepted CHECK says so for good: switching the feature off does not touch what is already approved. */
  static final String CAPABILITY="rowNumbers";

  /** No row that enters has a key. */
  static boolean numbered(JsonNode mapping){
    return "CSV".equals(mapping.at("/source/mode").textValue()) && keyless(mapping)>0 && keyed(mapping)==0;
  }
  private static int keyless(JsonNode mapping){return included(mapping,true);}
  private static int keyed(JsonNode mapping){return included(mapping,false);}
  private static int included(JsonNode mapping,boolean empty){
    int count=0;
    for(var group:mapping.path("groups"))
      if("INCLUDE".equals(group.path("action").textValue()) && group.path("key").isEmpty()==empty)count++;
    return count;
  }

  /** @return true when the rows of this new mapping are to be numbered */
  static boolean admit(JsonNode mapping,JsonNode publication,boolean enabled){
    if(!"CSV".equals(mapping.at("/source/mode").textValue()) || keyless(mapping)==0)return false;
    boolean source=CsvLocalKey.sourceResolution(mapping,resolution(publication));
    if(!enabled){
      CsvLocalKey.require(!source || CsvLocalKey.present(mapping),RESOLUTION);
      return false;
    }
    CsvLocalKey.require(keyed(mapping)==0,MIXED);
    for(var leaf:mapping.path("include"))
      CsvLocalKey.require(!CsvLocalKey.technical(leaf) && !("record".equals(leaf.at("/target/node").textValue())
          && "IDENTITY".equals(leaf.at("/target/role").textValue())),USAGE);
    // Nothing in the file can name such a row.
    for(var node:mapping.path("nodes"))for(var hop:node.path("path"))CsvLocalKey.require(!hop.has("recordGroup"),USAGE);
    CsvLocalKey.require(source,RESOLUTION);
    return true;
  }
  private static JsonNode resolution(JsonNode publication){
    return publication.at("/extractionProfile/runtime/udp/resolution");
  }

  /**
   * Numbers the rows of a lot in the transaction that publishes it: the range after the highest number ever used by the
   * source, in the order of the file. Not from a sequence: a publication that is rolled back must leave no hole.
   */
  static void assign(JdbcClient db,LotIntake.Scope key,JsonNode event){
    long rows=event.get("represented").longValue();
    if(rows==0 || !db.sql("""
        select exists(select from ouf_udp.lot_installation i join ouf_udp.lot_attestation a using(attestation_ref)
          where i.bundle_ref=:r and a.capabilities->:capability='true'::jsonb)
        """).param("r",key.ref()).param("capability",CAPABILITY).query(Boolean.class).single())return;
    db.sql("insert into ouf_udp.csv_source(tenant,source_id) values(:t,:s) on conflict do nothing")
        .param("t",key.tenant()).param("s",key.source()).update();
    // The partition is already locked. The lock comes before the highest number is read.
    long source=db.sql("select id from ouf_udp.csv_source where tenant=:t and source_id=:s for no key update")
        .param("t",key.tenant()).param("s",key.source()).query(Long.class).single();
    db.sql("""
        insert into ouf_udp.csv_row_range(candidate_id,source,previous,last)
        select :id,:source,max(last),coalesce(max(last),0)+:rows from ouf_udp.csv_row_range where source=:source
        """).param("id",key.id()).param("source",source).param("rows",rows).update();
  }
}
