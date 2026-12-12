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

  String row(JsonNode lot,JsonNode bundle){
    return hash(List.of(lot,bundle.at("/source/unitProfileRef"),group,ordinal));
  }
  String key(String row){return hash(List.of(row,node,step,indices));}

  // The file owner supplies H of every INCLUDE projection in the original order,
  // including slots before exclusions. The ingestion sender cannot set these pins.
  static void verifyAsset(JsonNode candidate,JsonNode asset){
    LotCompatibility.exact(asset,"fileHash","unitProfileRef","rowHashes");
    var source=candidate.at("/evidence/model/source");
    var count=source.at("/observed/rowCount");
    var hashes=asset.get("rowHashes");
    check("CSV".equals(source.path("mode").asText()) && hashes.isArray() && hashes.size()<=10000
        && count.isIntegralNumber() && hashes.size()==count.longValue()
        && source.path("unitProfileRef").equals(asset.get("unitProfileRef"))
        && candidate.at("/mapping/source/unitProfileRef").equals(asset.get("unitProfileRef"))
        && source.at("/observed/fileHash").equals(asset.get("fileHash"))
        && str(asset,"fileHash").matches("sha256:[0-9a-f]{64}"));
    for(var digest:hashes)check(digest.isTextual() && digest.asText().matches("sha256:[0-9a-f]{64}"));
  }

  static void verifyRow(org.springframework.jdbc.core.simple.JdbcClient db,JsonNode bundle,JsonNode payload,
                        JsonNode raw,String fileHash){
    if(!"CSV".equals(bundle.at("/source/mode").asText())){
      check(fileHash==null);
      return;
    }
    check(!payload.has("apiObservation") && raw.isObject() && raw.size()==bundle.path("include").size());
    for(var leaf:bundle.path("include")){
      var cell=raw.path(str(leaf,"field"));
      check(cell.isNull() || cell.isTextual());
    }
    long ordinal=parse(payload).ordinal();
    check(ordinal<10000 && fileHash!=null && fileHash.matches("sha256:[0-9a-f]{64}") && db.sql("""
        select exists(select from ouf_udp.lot_asset x join ouf_udp.lot_installation i using(attestation_ref)
          where i.bundle_ref=:r and x.file_hash=:file and x.unit_hash=:unit and x.row_hashes ->> :n = :digest)
        """).param("r",str(bundle.get("scope"),"bundleRef")).param("file",fileHash)
        .param("unit",hash(bundle.at("/source/unitProfileRef"))).param("n",(int)ordinal)
        .param("digest",hash(raw)).query(Boolean.class).single());
  }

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

  record Proof(String row,String key,String root,JsonNode properties){}
  static Proof verify(JsonNode bundle,JsonNode lot,JsonNode payload,JsonNode raw,LakeCatalogRepository.LakeObject lake){
    var at=parse(payload);
    var identity=payload.get("sourceIdentity");
    String object=str(identity,"sourceObjectId"),row=at.row(lot,bundle),key=at.key(row);
    String root;
    boolean api="SCHEMA".equals(bundle.at("/source/mode").asText());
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
      check(upsert && object.equals(key));
      root=row;
      var fields=index(bundle.get("include"),"field");
      check(fields.size()==raw.size());
      for(String field:fields.keySet())check(raw.has(field) && (raw.get(field).isNull() || raw.get(field).isTextual()));
    }
    if(upsert){
      check(at.group.equals(str(LotGraph.group(bundle,raw),"id")));
      var projection=index(bundle.get("projections"),"typeCode").get(str(identity,"typeCode"));
      check(projection!=null && at.node.equals(str(projection,"node")) && at.step==projection.path("step").asInt());
      if(at.step>0){
        String portion=index(bundle.get("nodes"),"id").get(at.node).path("portion").asText();
        check(depth(portion)==at.indices.size());
        if(!portion.isEmpty())check(!value(raw,portion,at.indices,false).isMissingNode());
      }
    }
    return new Proof(row,key,root,raw);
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
