package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** Technical position, independent of both source bindings and urban identity. */
record LotOccurrence(long ordinal,String group,List<Integer> indices,String node,int step) {
  static LotOccurrence parse(JsonNode payload){
    var o=payload.path("lotOccurrence");
    check(o.isObject() && o.size()==5 && o.path("ordinal").isIntegralNumber() && o.get("ordinal").canConvertToLong()
        && o.get("ordinal").longValue()>=0 && o.get("ordinal").longValue()<=9007199254740991L
        && o.path("step").isIntegralNumber() && o.get("step").canConvertToInt()
        && o.get("step").longValue()>=0 && o.get("step").longValue()<=3
        && o.path("indices").isArray() && o.get("indices").size()<=96);
    var indices=new ArrayList<Integer>();
    for(var i:o.get("indices")){
      check(i.isIntegralNumber() && i.canConvertToInt() && i.intValue()>=0);
      indices.add(i.intValue());
    }
    check(o.get("step").intValue()>0 || indices.isEmpty());
    return new LotOccurrence(o.get("ordinal").longValue(),str(o,"group"),List.copyOf(indices),str(o,"node"),o.get("step").intValue());
  }

  String row(JsonNode lot,JsonNode bundle){return new Rows(lot,bundle).of(this);}
  /** The identifiers of the rows of one lot: only the group and the ordinal change from one to the next. */
  static final class Rows {
    private final String lot;
    Rows(JsonNode lot,JsonNode bundle){
      var unit=bundle.path("source").path("unitProfileRef");
      // The same checks as for any other hash: the text of a list without its end.
      hash(Arrays.asList(lot,unit.isMissingNode()?null:unit));
      this.lot="["+canonicalText(lot)+","+(unit.isMissingNode()?"null":canonicalText(unit))+",";
    }
    String of(LotOccurrence at){
      unicode(at.group);
      var text=new StringBuilder(lot.length()+at.group.length()+32).append(lot);
      ApiObservation.appendString(at.group,text);
      return HistoricalContractCatalog.hash(text.append(',').append(at.ordinal).append(']').toString());
    }
  }
  String key(String row){return hash(List.of(row,node,step,indices));}

  /** Physical bound of lot_asset. The operational one is ouf.udp.deferred-visibility.csv-max-rows. */
  static final int MAX_ROWS=1_000_000;

  /** A file comes with a hash and a group for every row. Never less than the size allowed to any other body. */
  static int bodyLimit(int rows){return Math.max(2097152,200*Math.min(rows,MAX_ROWS));}

  static void verifyProfile(JsonNode source,int limit){
    var observed=source.path("observed");
    LotCompatibility.exact(source,"sourceId","mode","unitProfileRef","schemaVersion","projection","schemaHash","observed");
    LotCompatibility.exact(observed,"fileHash","rowCount","columns");
    var count=observed.path("rowCount");
    check(count.isIntegralNumber() && count.canConvertToInt() && count.intValue()>0
        && count.intValue()<=Math.min(limit,MAX_ROWS) && str(observed,"fileHash").matches("sha256:[0-9a-f]{64}"));
    String schema=hash(Map.of("schemaVersion",source.path("schemaVersion"),"projection",source.path("projection")));
    // unitProfileRef.schemaHash is the native producer pin, independent of the projection hash.
    check(schema.equals(str(source,"schemaHash")) && source.at("/unitProfileRef/unitRef").asText().startsWith("table:"));
    var projection=source.path("projection");
    LotCompatibility.exact(projection,"encoding","delimiter","quote","header","columns");
    var columns=projection.path("columns");
    var header=projection.path("header");
    check(columns.isObject() && header.isArray() && !header.isEmpty() && columns.size()==header.size()
        && observed.path("columns").isObject() && observed.get("columns").size()==columns.size());
    var seen=new HashSet<String>();
    for(var name:header){
      check(name.isTextual() && seen.add(name.textValue()) && columns.has(name.textValue()));
      var stats=observed.get("columns").path(name.textValue());
      LotCompatibility.exact(stats,"nullCount","distinctCount","frequenciesHash");
      check(str(stats,"frequenciesHash").matches("sha256:[0-9a-f]{64}"));
      for(String key:List.of("nullCount","distinctCount"))
        check(stats.get(key).isIntegralNumber() && stats.get(key).asLong()>=0 && stats.get(key).asLong()<=count.asLong());
      check(stats.get("nullCount").asLong()+stats.get("distinctCount").asLong()<=count.asLong());
    }
  }

  // Fixed wire values. Copies and non-records affect the sample but are not held rows.
  private static final Map<String,String> KINDS=Map.of(
      "!COLUMN_COUNT","HELD","!HEADER_REPEATED","HELD","!NO_GROUP","HELD",
      "!KEY_MISSING","HELD","!KEY_REPEATED","HELD","!NODE_KEY_MISSING","HELD",
      "!NODE_IDENTITY_AMBIGUOUS","HELD","!NOT_A_RECORD","OTHER","!IDENTICAL_COPY","COPY");
  static boolean code(String reason){return KINDS.containsKey(reason);}
  static String kind(String reason){return KINDS.get(reason);}

  // For a complete CSV, verifyOutcome proves that this histogram is exactly that of the attested rowGroups.
  static boolean hasCodes(JsonNode event){
    for(var entry:event.path("excluded"))if(code(str(entry,"reason")))return true;
    return false;
  }

  /** Ingestion says how many rows of an interface are held. A file says it with the reasons of its rows. */
  static int heldRows(JsonNode event){
    if(event.has(HELD_ROWS))return Math.toIntExact(event.get(HELD_ROWS).path("rows").asLong());
    int held=0;
    for(var entry:event.path("excluded"))if("HELD".equals(kind(str(entry,"reason"))))held+=entry.get("count").intValue();
    return held;
  }

  // The file owner supplies H of every INCLUDE projection in the original order,
  // including slots before exclusions. The ingestion sender cannot set these pins.
  static void verifyAsset(JsonNode candidate,JsonNode asset){
    // A CHECK or its archived copy must carry the classification. The standalone
    // file proof predating CHECK only attests the row hashes.
    var source=candidate.at("/evidence/model/source");
    var count=source.at("/observed/rowCount");
    if(asset.has("version")){
      CsvComparison.asset(asset);
      CsvComparison.require("CSV".equals(source.path("mode").asText()) && count.equals(asset.get("rows"))
          && count.asInt()<=MAX_ROWS && source.path("unitProfileRef").equals(asset.get("unitProfileRef"))
          && candidate.at("/mapping/source/unitProfileRef").equals(asset.get("unitProfileRef"))
          && source.at("/observed/fileHash").equals(asset.get("fileHash")),"CSV_DRIFT");
      CsvIdentities.mapping(candidate.get("mapping"),asset.at("/version/identityPlan"));
      return;
    }
    if(candidate.has("asset") || asset.has("rowGroups")){
      LotCompatibility.exact(asset,"fileHash","unitProfileRef","rowHashes","rowGroups");
      var groups=index(candidate.at("/mapping/groups"),"id");
      for(var group:groups.values())
        check(!str(group,"id").startsWith("!") && !group.path("reason").asText().startsWith("!"));
      var ordered=asset.get("rowGroups");
      check(ordered.isArray() && ordered.size()==asset.get("rowHashes").size());
      for(var id:ordered)check(id.isTextual() && (groups.containsKey(id.textValue()) || code(id.textValue())));
    }else LotCompatibility.exact(asset,"fileHash","unitProfileRef","rowHashes");
    var hashes=asset.get("rowHashes");
    check("CSV".equals(source.path("mode").asText()) && hashes.isArray() && hashes.size()<=MAX_ROWS
        && count.isIntegralNumber() && hashes.size()==count.longValue()
        && source.path("unitProfileRef").equals(asset.get("unitProfileRef"))
        && candidate.at("/mapping/source/unitProfileRef").equals(asset.get("unitProfileRef"))
        && source.at("/observed/fileHash").equals(asset.get("fileHash"))
        && str(asset,"fileHash").matches("sha256:[0-9a-f]{64}"));
    for(var digest:hashes)check(digest.isTextual() && digest.asText().matches("sha256:[0-9a-f]{64}"));
  }

  static void verifyGroups(JsonNode bundle,JsonNode labels){
    var groups=index(bundle.get("groups"),"id");
    for(var label:labels)CsvComparison.require(groups.containsKey(label.asText()) || code(label.asText()),"CSV_DRIFT");
  }

  static JsonNode installedGroups(org.springframework.jdbc.core.simple.JdbcClient db,String ref){
    return db.sql("""
        select (a.capabilities->'rowGroups')::text
        from ouf_udp.lot_installation i join ouf_udp.lot_attestation a using(attestation_ref)
        where i.bundle_ref=:r
        """).param("r",ref).query(String.class).optional().map(LotContract::read).orElseThrow(LotContract::invalid);
  }

  static void verifyOutcome(JsonNode bundle,JsonNode ordered,JsonNode event){
    long rows=event.path("rows").asLong(-1);
    check(ordered.isArray() && rows>=0 && rows<=ordered.size()
        && (rows==ordered.size() || "BLOCKED".equals(str(event,"status"))));
    var groups=index(bundle.get("groups"),"id");
    var expected=new HashMap<String,Long>();
    long included=0;
    for(int n=0;n<rows;n++){
      var id=ordered.get(n);
      check(id.isTextual());
      if(code(id.textValue())){
        expected.merge(id.textValue(),1L,Long::sum);
        continue;
      }
      var group=groups.get(id.textValue());
      check(group!=null);
      if("EXCLUDE".equals(str(group,"action")))expected.merge(str(group,"reason"),1L,Long::sum);
      else included++;
    }
    check(included==event.path("represented").asLong(-1));
    for(var entry:event.path("excluded"))
      check(Objects.equals(expected.remove(str(entry,"reason")),entry.path("count").asLong()));
    check(expected.isEmpty());
  }

  static void verifyRow(org.springframework.jdbc.core.simple.JdbcClient db,JsonNode bundle,JsonNode payload,
                        JsonNode raw,String fileHash){
    if(!"CSV".equals(bundle.at("/source/mode").asText())){
      check(fileHash==null);
      return;
    }
    cells(bundle,payload,raw);
    long ordinal=parse(payload).ordinal();
    rowPin(bundle,ordinal<10000 && fileHash!=null && fileHash.matches("sha256:[0-9a-f]{64}") && db.sql("""
        select exists(select from ouf_udp.lot_asset x join ouf_udp.lot_installation i using(attestation_ref)
          where i.bundle_ref=:r and x.file_hash=:file and x.unit_hash=:unit and x.row_hashes ->> :n = :digest)
        """).param("r",str(bundle.get("scope"),"bundleRef")).param("file",fileHash)
        .param("unit",hash(bundle.at("/source/unitProfileRef"))).param("n",(int)ordinal)
        .param("digest",hash(raw)).query(Boolean.class).single());
    if(CsvLocalKey.present(bundle)){
      // Both intake and promotion have verified K and loaded this exact lake object.
      String key=str(payload.get("sourceIdentity"),"sourceObjectId");
      rowPin(bundle,db.sql("""
          select exists(select from ouf_udp.lot_owner_raw
            where tenant_id=:tenant and run_id=:run and idempotency_key=:key and lake_object_id=:raw)
          """).param("tenant",str(bundle.get("scope"),"tenant"))
          .param("run",UUID.fromString(str(payload,"ingestionRunId"))).param("key","raw:"+key.substring(7))
          .param("raw",UUID.fromString(str(payload,"rawObjectRef").substring(7))).query(Boolean.class).single());
    }
  }

  private static boolean oversized(JsonNode cell){
    return cell.isObject() && cell.size()==1 && "OVERSIZED_TEXT".equals(cell.path("cellType").textValue());
  }

  private static void requireCell(JsonNode cell){
    if(oversized(cell))throw new IllegalArgumentException("UDP_CSV_CELL_TOO_LARGE");
    check(cell.isNull() || cell.isTextual() && !cell.textValue().isEmpty());
  }

  // Like Ingestion LotCells, retain the typed marker for the attestation only.
  static JsonNode measuredCells(JsonNode original){
    if(original.valueStream().noneMatch(LotOccurrence::oversized))return original;
    var values=JSON.createObjectNode();
    original.properties().forEach(e->{
      if(oversized(e.getValue()))values.putNull(e.getKey());
      else values.set(e.getKey(),e.getValue());
    });
    return values;
  }

  private static void cells(JsonNode bundle,JsonNode payload,JsonNode raw){
    check(!payload.has("apiObservation") && raw.isObject() && raw.size()==bundle.path("include").size());
    for(var leaf:bundle.path("include")){
      requireCell(raw.path(str(leaf,"field")));
    }
  }

  /** The row of a grouped lot against the ordered hashes approved for the file. No copy of its own exists in the lake. */
  static void verifyRow(JsonNode bundle,JsonNode payload,JsonNode raw,RowHashes attested){
    cells(bundle,payload,raw);
    long ordinal=parse(payload).ordinal();
    rowPin(bundle,attested.proves(ordinal,hash(raw)));
  }

  static void rowPin(JsonNode bundle,boolean valid){
    if(!valid && CsvLocalKey.present(bundle))throw new IllegalArgumentException(CsvLocalKey.MISMATCH);
    check(valid);
  }
  static void rowPin(LotPins pins,boolean valid){if(!valid)rowPin(pins.bundle,false);}

  static void csvIdentity(JsonNode payload,String key){csvIdentity(payload,key,false);}
  /** @param content true when the hash of the content has already been verified */
  static void csvIdentity(JsonNode payload,String key,boolean content){
    // Appendix A uses name-based UUID v3 on canonical [K,kind], never a domain identifier.
    for(String kind:List.of("handoff","lineage","ingestion")){
      check(id(key,kind).equals(str(payload,kind+"Id")));
    }
    check(payload.path("publicationRef").equals(payload.path("contractRefs").path("bundleRef")));
    var values=payload.path("canonicalPayload");
    check(values.isObject() && (content || contentHash(payload).equals(str(payload,"contentHash"))
        && payload.get("contentHash").equals(payload.path("changeRepresentation").path("canonicalContentHash"))));
  }

  private static String id(String key,String kind){
    var name=new StringBuilder();
    ApiObservation.appendString(key,name.append('['));
    ApiObservation.appendString(kind,name.append(','));
    name.append(']');
    return UUID.nameUUIDFromBytes(name.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
  }
  /** The element that a row of a file sends for this place, whether it has sent it or not. */
  static String handoff(String row,String node,int step){return id(hash(List.of(row,node,step,List.of())),"handoff");}

  static String arrayPath(String pointer){
    int end=0;
    for(int i=0;i<pointer.length();i++)if(pointer.startsWith("/*",i)
        && (i+2==pointer.length() || pointer.charAt(i+2)=='/'))end=i+2;
    return pointer.substring(0,end);
  }
  static int depth(String portion){
    int count=0;
    for(String token:portion.split("/",-1))if("*".equals(token))count++;
    return count;
  }

  static JsonNode value(JsonNode row,String field,List<Integer> indices,boolean csv){
    if(csv)return row.path(field);
    check(field.startsWith("/"));
    int pos=0;
    for(String token:field.substring(1).split("/",-1)){
      if(token.equals("*")){
        check(pos<indices.size() && row.isArray() && indices.get(pos)<row.size());
        row=row.get(indices.get(pos++));
      }else{
        check(!row.isArray());
        row=row.path(token.replace("~1","/").replace("~0","~"));
      }
    }
    return row;
  }

  static List<List<Integer>> positions(JsonNode row,String portion){
    var result=new ArrayList<List<Integer>>();
    expand(row,portion.isEmpty()?new String[0]:portion.substring(1).split("/",-1),0,new ArrayList<>(),result);
    return result;
  }
  private static void expand(JsonNode row,String[] tokens,int offset,List<Integer> path,List<List<Integer>> result){
    if(offset==tokens.length){
      check(result.size()<10000);
      result.add(List.copyOf(path));
      return;
    }
    String token=tokens[offset];
    if(!"*".equals(token)){
      expand(row.path(token.replace("~1","/").replace("~0","~")),tokens,offset+1,path,result);
    }else if(!row.isNull() && !row.isMissingNode()){
      check(row.isArray());
      for(int i=0;i<row.size();i++){
        path.add(i);
        expand(row.get(i),tokens,offset+1,path,result);
        path.removeLast();
      }
    }
  }

  record Proof(String row,String key,String root,JsonNode properties,String clock){}
  static Proof verify(JsonNode bundle,JsonNode lot,JsonNode payload,JsonNode raw,LakeCatalogRepository.LakeObject lake){
    return verify(new LotPins(bundle),new Rows(lot,bundle),lot,payload,raw,lake);
  }
  static Proof verify(LotPins pins,Rows rows,JsonNode lot,JsonNode payload,JsonNode raw,LakeCatalogRepository.LakeObject lake){
    var bundle=pins.bundle;
    var at=parse(payload);
    var identity=payload.get("sourceIdentity");
    String object=str(identity,"sourceObjectId"),row=rows.of(at),key=at.key(row);
    String root;
    boolean api=pins.schema;
    String clock=api && at.step==0?(raw.has("revision")?"REVISION":"CHANGED_AT"):null;
    check(api==payload.has("apiObservation") && raw.isObject());
    boolean upsert="UPSERT".equals(str(payload,"operation"));
    if(api){
      var allowed=Set.of("id","op","changedAt","revision","properties");
      raw.fieldNames().forEachRemaining(name->check(allowed.contains(name)));
      root=str(raw,"id");
      check((upsert || at.step==0) && object.equals(at.step==0?root:key));
      var rootIdentity=LotIntake.map(identity);
      rootIdentity.put("sourceObjectId",root);
      ApiConflictOccurrences.verifyItem(raw,rootIdentity,ApiObservation.parse(LotIntake.map(payload)),lake);
      raw=raw.path("properties");
      if(upsert){
        check(raw.isObject());
        var paths=new HashSet<String>();
        for(var leaf:bundle.get("include"))paths.add(str(leaf,"field"));
        included(raw,"",paths);
      }
    }else{
      rowPin(pins,upsert && object.equals(key) && (!pins.local
          || lot.get("ingestionRunId").equals(payload.get("ingestionRunId"))));
      root=row;
      var fields=pins.fields();
      check(fields.size()==raw.size());
      for(String field:fields.keySet())requireCell(raw.path(field));
    }
    if(upsert){
      JsonNode group;
      try{group=LotGraph.group(bundle.get("groups"),pins.csv,raw);}
      catch(IllegalArgumentException invalid){
        if(pins.local)throw new IllegalArgumentException(CsvLocalKey.MISMATCH);
        throw invalid;
      }
      rowPin(pins,at.group.equals(str(group,"id")));
      if(pins.local)CsvLocalKey.tuple(raw,group);
      var projection=pins.projections().get(str(identity,"typeCode"));
      check(projection!=null && at.node.equals(str(projection,"node")) && at.step==projection.path("step").asInt());
      if(at.step>0){
        String portion=pins.nodes().get(at.node).path("portion").asText();
        check(depth(portion)==at.indices.size());
        if(!portion.isEmpty())check(!value(raw,portion,at.indices,false).isMissingNode());
      }
    }
    return new Proof(row,key,root,raw,clock);
  }

  private static void included(JsonNode value,String pointer,Set<String> fields){
    if(fields.contains(pointer)){
      check(value.isValueNode() || value.isObject() && value.size()==1 && value.path("decimal").isTextual());
      return;
    }
    check(fields.stream().anyMatch(f->f.startsWith(pointer+"/")));
    if(value.isArray())value.forEach(item->included(item,pointer+"/*",fields));
    else if(value.isObject())value.fields().forEachRemaining(e->{
      check(!"*".equals(e.getKey()));
      included(e.getValue(),pointer+"/"+e.getKey().replace("~","~0").replace("/","~1"),fields);
    });
    else check(value.isNull());
  }
}
