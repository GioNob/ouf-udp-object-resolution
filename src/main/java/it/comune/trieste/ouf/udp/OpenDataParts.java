package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataSelection.Part;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;
import java.util.function.Predicate;
import org.springframework.jdbc.core.simple.JdbcClient;

/** What one calculation says of the rows, beside the files: the pages of a draft, and the rows a person left out. */
final class OpenDataParts {
  private static final int TOGETHER=1_000;
  private final OpenDataRule rule;
  private final OpenDataTable table;
  private final boolean draft;
  private final List<Map<Part,List<UUID>>> blocks=new ArrayList<>();
  private int size;
  private final Map<UUID,JsonNode> found=new HashMap<>();

  private final Map<UUID,OpenDataAccess.Pins> evidence=new HashMap<>();
  void remember(UUID id,OpenDataAccess.Pins pins){evidence.put(id,pins);}

  OpenDataParts(OpenDataRule rule,OpenDataTable table,boolean draft){
    this.rule=rule;
    this.table=table;
    this.draft=draft;
  }

  /** In the order of the identifiers. */
  void add(UUID id,OpenDataSelection.Result result){
    if(draft){
      // The boundary must not move when an unreadable input changes part.
      if(size++%TOGETHER==0)blocks.add(new EnumMap<>(Part.class));
      blocks.getLast().computeIfAbsent(result.part(),k->new ArrayList<>()).add(id);
    }
    var choice=rule.rows().get(id);
    if(choice!=null && !choice.publish())found.put(id,cells(OpenDataFiles.line(id.toString(),result,rule,table),rule,table));
  }

  private static int width(OpenDataTable table,OpenDataRule.Key key){return table.fields().get(key).controlled()?3:1;}

  static JsonNode cells(List<String> line,OpenDataRule rule,OpenDataTable table){
    var out=JSON.createArrayNode();
    int from=1;
    for(var column:rule.columns()){
      int to=from+width(table,column.key());
      out.addObject().put("node",column.key().node()).put("iri",column.key().iri())
          .set("values",JSON.valueToTree(line.subList(from,to)));
      from=to;
    }
    return out;
  }
  /** The same cells under the columns of today. What was not known then is empty. */
  static List<String> line(JsonNode cells,OpenDataRule rule,OpenDataTable table,Set<OpenDataRule.Key> allowed){
    var line=new ArrayList<String>();
    for(var column:rule.columns()){
      int width=width(table,column.key());
      var values=Collections.nCopies(width,"");
      if(allowed.contains(column.key()))for(var cell:cells)if(str(cell,"node").equals(column.key().node()) && str(cell,"iri").equals(column.key().iri())
          && cell.get("values").size()==width){
        values=new ArrayList<>();
        for(var value:cell.get("values"))values.add(value.asText());
      }
      line.addAll(values);
    }
    return line;
  }

  void save(JdbcClient db,String partition,UUID edition){
    // An attempt interrupted later on has already written its own.
    for(String name:List.of("open_data_part","open_data_excluded"))
      db.sql("delete from ouf_udp."+name+" where edition_id=:e").param("e",edition).update();
    for(int i=0;i<blocks.size();i++){
      int block=i;
      blocks.get(i).forEach((part,ids)->db.sql("""
          insert into ouf_udp.open_data_part(edition_id,part,last_id,ids,block_no) values(:e,:part,:last,:ids,:block)
          """).param("e",edition).param("part",part.name()).param("last",ids.getLast())
          .param("ids",ids.toArray(UUID[]::new)).param("block",block).update());
    }
    var rows=JSON.createArrayNode();
    rule.rows().forEach((id,choice)->{
      if(!choice.publish()){
        var item=rows.addObject().put("id",id.toString());
        item.set("cells",found.get(id));
        if(evidence.containsKey(id))item.set("evidence",JSON.valueToTree(evidence.get(id)));
      }
    });
    if(!rows.isEmpty())db.sql("""
        insert into ouf_udp.open_data_excluded(edition_id,partition_id,urban_object_id,found,cells,evidence)
          select :e,:p,(r->>'id')::uuid,r->'cells'<>'null',
            case when r->'cells'<>'null' then r->'cells' else coalesce(old.cells,'[]') end,
            case when r->'cells'<>'null' then r->'evidence' else old.evidence end
          from jsonb_array_elements(cast(:rows as jsonb)) r
          left join ouf_udp.open_data d on d.partition_id=:p
          left join ouf_udp.open_data_excluded old on old.edition_id=d.excluded and old.urban_object_id=(r->>'id')::uuid
        """).param("e",edition).param("p",partition).param("rows",rows.toString()).update();
  }

  /** The rows left out by a person that this edition does not find, and that nobody has yet seen to be missing. */
  static long unknown(JdbcClient db,String partition,UUID edition){
    return db.sql("""
        select count(*) from ouf_udp.open_data_excluded x where x.edition_id=:e and not x.found and not exists(
          select from ouf_udp.open_data d join ouf_udp.open_data_excluded old on old.edition_id=d.excluded
          where d.partition_id=:p and old.urban_object_id=x.urban_object_id and not old.found)
        """).param("e",edition).param("p",partition).query(Long.class).single();
  }

  /** From now on the list in force is that of this edition. */
  static void adopt(JdbcClient db,String partition,UUID edition){
    db.sql("""
        delete from ouf_udp.open_data_excluded where edition_id<>:e
          and edition_id=(select excluded from ouf_udp.open_data where partition_id=:p)
        """).param("e",edition).param("p",partition).update();
    // What a row said is kept to show it to the person once more. After that only its identifier is needed.
    db.sql("update ouf_udp.open_data_excluded set cells='[]' where edition_id=:e and not found and cells<>'[]'")
        .param("e",edition).update();
    db.sql("update ouf_udp.open_data set excluded=:e where partition_id=:p").param("e",edition).param("p",partition).update();
  }

  /** This edition does not leave, but the rows it found are there again: the next time they are missing is news. */
  static void returned(JdbcClient db,String partition,UUID edition){
    db.sql("""
        update ouf_udp.open_data_excluded old set found=true,cells=x.cells,evidence=x.evidence from ouf_udp.open_data_excluded x
        where old.edition_id=(select excluded from ouf_udp.open_data where partition_id=:p) and not old.found
          and x.edition_id=:e and x.found and x.urban_object_id=old.urban_object_id
        """).param("p",partition).param("e",edition).update();
  }

  static void discard(JdbcClient db,UUID edition){
    db.sql("delete from ouf_udp.open_data_part where edition_id=:e").param("e",edition).update();
    db.sql("""
        delete from ouf_udp.open_data_excluded x where edition_id=:e and not exists(
          select from ouf_udp.open_data d where d.partition_id=x.partition_id and d.excluded=x.edition_id)
        """).param("e",edition).update();
  }

  static void withdraw(JdbcClient db,String partition){
    db.sql("delete from ouf_udp.open_data_excluded where partition_id=:p").param("p",partition).update();
    db.sql("update ouf_udp.open_data set excluded=null where partition_id=:p").param("p",partition).update();
  }

  /** A closed column is closed here too, also when nothing is public. */
  static void close(JdbcClient db,String partition,Predicate<JsonNode> visible){
    var closed=JSON.createArrayNode();
    for(var column:db.sql("""
        select distinct jsonb_build_object('node',c->'node','iri',c->'iri')::text
        from ouf_udp.open_data_excluded cross join jsonb_array_elements(cells) c where partition_id=:p
        """).param("p",partition).query(String.class).list()){
      var key=read(column);
      if(!visible.test(key))closed.add(key);
    }
    if(!closed.isEmpty())db.sql("""
        update ouf_udp.open_data_excluded set cells=(select coalesce(jsonb_agg(c),'[]') from jsonb_array_elements(cells) c
          where not cast(:closed as jsonb) @> jsonb_build_array(c-'values')) where partition_id=:p
        """).param("p",partition).param("closed",closed.toString()).update();
  }

  /** The rows of a draft that cannot be found, with what they said. */
  record Lost(JsonNode cells,JsonNode evidence){}
  static LinkedHashMap<UUID,Lost> lost(JdbcClient db,UUID edition,int offset,int limit){
    var out=new LinkedHashMap<UUID,Lost>();
    db.sql("""
        select urban_object_id,cells::text,evidence::text from ouf_udp.open_data_excluded
        where edition_id=:e and not found and evidence is not null
        order by urban_object_id limit :limit offset :offset
        """).param("e",edition).param("limit",limit).param("offset",offset)
        .query(r->{out.put(r.getObject(1,UUID.class),new Lost(read(r.getString(2)),read(r.getString(3))));});
    return out;
  }

  static int offset(JdbcClient db,UUID edition,boolean history,UUID first){
    if(history)return db.sql("""
        select count(*) from ouf_udp.open_data_excluded
        where edition_id=:e and not found and evidence is not null and urban_object_id<:id
        """).param("e",edition).param("id",first).query(Integer.class).single();
    return db.sql("""
        with target as (select block_no from ouf_udp.open_data_part where edition_id=:e and :id=any(ids))
        select block_no*:size+count(*) filter(where id<:id)
        from ouf_udp.open_data_part join target using(block_no) cross join unnest(ids) id
        where edition_id=:e group by block_no
        """).param("e",edition).param("id",first).param("size",TOGETHER).query(Integer.class).optional()
        .orElseThrow(LotServing::changed);
  }

  // Two adjacent blocks at most. The offset is local to the first block.
  static List<UUID> page(JdbcClient db,UUID edition,int offset,int limit){
    if(limit<1 || limit>TOGETHER)throw new IllegalArgumentException();
    return db.sql("""
        select id from ouf_udp.open_data_part cross join unnest(ids) id
        where edition_id=:e and block_no between :block and :block+1 order by id limit :limit offset :skip
        """).param("e",edition).param("block",offset/TOGETHER).param("skip",offset%TOGETHER).param("limit",limit)
        .query(UUID.class).list();
  }
}
