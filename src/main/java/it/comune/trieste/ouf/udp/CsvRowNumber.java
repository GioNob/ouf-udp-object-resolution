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
      DISABLED="CSV_ROW_NUMBER_DISABLED",COPY="CSV_ROW_NUMBER_COPY",REPLACEMENT="CSV_ROW_NUMBER_REPLACEMENT",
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

  /** The caller reads the code: it says what to correct. */
  static final class Refused extends IllegalArgumentException {
    Refused(String code){super(code);}
  }
  private static void require(boolean valid,String code){
    if(!valid)throw new Refused(code);
  }

  /**
   * Comes before every other check of the CHECK, so that the caller receives the reason, whatever the rest looks like.
   * @return true when the rows of this new mapping are to be numbered
   */
  static boolean admit(JsonNode candidate,boolean enabled){
    var mapping=candidate.path("mapping");
    if(!"CSV".equals(mapping.at("/source/mode").textValue()) || keyless(mapping)==0)return false;
    require(enabled,DISABLED);
    require(keyed(mapping)==0,MIXED);
    for(var leaf:mapping.path("include"))
      require(!CsvLocalKey.technical(leaf) && !("record".equals(leaf.at("/target/node").textValue())
          && "IDENTITY".equals(leaf.at("/target/role").textValue())),USAGE);
    // Nothing in the file can name such a row.
    for(var node:mapping.path("nodes"))for(var hop:node.path("path"))require(!hop.has("recordGroup"),USAGE);
    // Two equal rows are two rows: only a code can say that they are the same.
    for(var group:candidate.at("/asset/rowGroups"))require(!"!IDENTICAL_COPY".equals(group.textValue()),COPY);
    return true;
  }
  /** After the contracts, which give this part of the documents its shape. */
  static void profile(JsonNode candidate){
    require(CsvLocalKey.sourceResolution(candidate.get("mapping"),
        candidate.at("/publication/extractionProfile/runtime/udp/resolution")),RESOLUTION);
  }

  private static boolean numbered(JdbcClient db,LotIntake.Scope key){
    return db.sql("""
        select exists(select from ouf_udp.lot_installation i join ouf_udp.lot_attestation a using(attestation_ref)
          where i.bundle_ref=:r and a.capabilities->:capability='true'::jsonb)
        """).param("r",key.ref()).param("capability",CAPABILITY).query(Boolean.class).single();
  }
  /**
   * Nothing yet recognizes in a new lot the rows that already have a number: they would all get another one.
   * Called with the partition locked, like assign.
   */
  static boolean again(JdbcClient db,LotIntake.Scope key){
    return numbered(db,key) && db.sql("""
        select exists(select from ouf_udp.csv_row_range r join ouf_udp.lot_candidate c on c.id=r.candidate_id
          where c.partition_id=:p)
        """).param("p",key.partition()).query(Boolean.class).single();
  }

  /**
   * Numbers the rows of a lot in the transaction that publishes it: the range after the highest number ever used by the
   * source, in the order of the file. Not from a sequence: a publication that is rolled back must leave no hole.
   */
  static void assign(JdbcClient db,LotIntake.Scope key,JsonNode event){
    long rows=event.get("represented").longValue();
    if(rows==0 || !numbered(db,key))return;
    rows-=db.sql("select quarantined_rows from ouf_udp.lot_candidate where id=:id")
        .param("id",key.id()).query(Integer.class).single();
    if(rows==0)return;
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
