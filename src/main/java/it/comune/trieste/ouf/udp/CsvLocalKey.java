package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** Invariants shared by the approved plan, installed mapping and verified RAW. */
final class CsvLocalKey {
  static final String INVALID="CSV_LOCAL_KEY_INVALID", USAGE="CSV_LOCAL_KEY_USAGE",
      MATERIALIZED="CSV_LOCAL_KEY_MATERIALIZED", MISMATCH="CSV_LOCAL_KEY_MISMATCH",
      PINS="ROW_EXECUTION_PINS", RESOLUTION="CSV_LOCAL_KEY_RESOLUTION";

  static boolean technical(JsonNode leaf){
    return "LOCAL_KEY".equals(leaf.at("/target/role").textValue());
  }

  static boolean present(JsonNode mapping){
    for(var leaf:mapping.path("include"))if(technical(leaf))return true;
    return false;
  }

  static void require(boolean valid,String code){
    if(!valid)throw new IllegalArgumentException(code);
  }

  static void model(JsonNode model){
    var plan=model.path("plan");
    var source=model.path("source");
    var header=source.at("/projection/header");
    var leaves=plan.path("leaves");
    require(header.isArray() && leaves.isArray() && header.size()==leaves.size()
        && "CSV".equals(source.path("mode").textValue())
        && "table:0".equals(source.at("/unitProfileRef/unitRef").textValue()),INVALID);
    var file=index(model.path("evidence"),"id").get("file");
    require(file!=null && "OBSERVED".equals(file.path("kind").textValue())
        && "table:0".equals(file.path("ref").textValue())
        && source.at("/observed/fileHash").equals(file.get("detail")),INVALID);
    for(int i=0;i<header.size();i++){
      var leaf=leaves.get(i);
      String field=str(leaf,"field");
      require(field.equals(header.get(i).textValue()),INVALID);
      if(technical(leaf))require("string".equals(source.at("/projection/columns").path(field).path("type").textValue()),INVALID);
    }
    usage(plan,leaves);
    require(hash(plan).equals(model.at("/result/binding/planHash").textValue()),PINS);
  }

  static void usage(JsonNode plan,JsonNode leaves){
    require("http://www.w3.org/ns/dcat#Dataset".equals(plan.at("/roots/dataset").textValue()),PINS);
    var fields=index(leaves,"field");
    var local=new HashSet<String>();
    var identities=new HashSet<String>();
    boolean property=false;
    for(var leaf:fields.values()){
      String field=str(leaf,"field");
      var target=leaf.path("target");
      if(technical(leaf)){
        require("RESTRICTED".equals(leaf.path("dataAccessLabel").textValue())
            && "Riservata per difetto.".equals(leaf.path("accessReason").textValue())
            && "urn:ouf:csv:access:v1".equals(leaf.path("policyRef").textValue())
            && !ValueWhitespace.trim(str(leaf,"reason")).isEmpty(),INVALID);
        local.add(field);
      }
      if(!"INCLUDE".equals(leaf.path("action").textValue()))continue;
      if(technical(leaf) || "IDENTITY".equals(target.path("role").textValue())){
        require("record".equals(target.path("node").textValue()),USAGE);
        identities.add(field);
      }
      if("record".equals(target.path("node").textValue()) && target.hasNonNull("propertyIri")
          && !"LIST".equals(leaf.at("/nativeList/kind").textValue()))property=true;
    }
    var used=new HashSet<String>();
    var localGroups=new HashSet<String>();
    boolean residual=false;
    for(var group:plan.path("groups")){
      if(group.path("when").isEmpty()){
        require(!residual,USAGE);
        residual=true;
      }
      for(var condition:group.path("when"))require(!local.contains(str(condition,"field")),USAGE);
      if(!"INCLUDE".equals(group.path("action").textValue()))continue;
      var names=group.path("key");
      require("LOT".equals(group.path("scope").textValue()) && names.isArray() && names.size()>=1 && names.size()<=3,USAGE);
      var unique=new HashSet<String>();
      for(var k:names){
        String field=k.textValue();
        require(identities.contains(field) && unique.add(field),USAGE);
        used.add(field);
        if(local.contains(field))localGroups.add(str(group,"id"));
      }
    }
    require(!used.isEmpty() && used.equals(identities),USAGE);
    for(var leaf:fields.values()){
      for(var dep:leaf.path("dependsOn"))require(!local.contains(dep.textValue()),USAGE);
      for(var input:leaf.at("/constructor/inputs"))require(!local.contains(str(input,"fieldName")),USAGE);
      require(!local.contains(leaf.at("/nativeList/listField").textValue())
          && !local.contains(leaf.at("/codelist/descriptionField").textValue()),USAGE);
    }
    for(var node:plan.path("nodes"))for(var hop:node.path("path")){
      for(var key:hop.path("key"))require(!local.contains(key.textValue()),USAGE);
      require(!localGroups.contains(hop.path("recordGroup").textValue()),USAGE);
    }
    require(property,"CSV_RECORD_PROPERTY_REQUIRED");
  }

  static void publication(JsonNode b,JsonNode pub){
    var extraction=pub.path("extractionProfile");
    var udp=extraction.at("/runtime/udp");
    var properties=udp.at("/materialization/properties");
    var labels=CsvColumnAccess.classification(b).path("labels");
    if(present(b)){
      var root=index(b.get("projections"),"typeCode").get(str(b.get("scope"),"typeCode"));
      var resolution=udp.path("resolution");
      require(root!=null && "record".equals(root.path("node").textValue()) && root.path("step").asInt(-1)==0
          && "SOURCE".equals(root.path("resolutionStrategy").textValue()) && resolution.size()==4
          && "SOURCE".equals(resolution.path("strategyId").textValue())
          && "1".equals(resolution.path("strategyVersion").textValue())
          && b.path("authorityPolicyRef").equals(resolution.get("policyRef"))
          && b.at("/roots/record").equals(resolution.get("canonicalType"))
          && b.at("/roots/record").equals(root.get("classIri")),RESOLUTION);
      require("INTERNAL_MANAGED_CSV".equals(extraction.at("/runtime/execution/acquisitionMode").textValue())
          && "INTERNAL_MANAGED".equals(pub.at("/source/sourceKind").textValue())
          && "MANAGED".equals(pub.at("/source/acquisitionMode").textValue())
          && b.at("/scope/sourceId").equals(pub.at("/source/sourceId"))
          && pub.at("/sourceObjectIdentityPolicy/sourceFields").equals(JSON.valueToTree(List.of("$managedRowOrdinal"))),PINS);
      var mappings=pub.at("/semanticMapping/propertyMappings");
      require(mappings.isArray() && mappings.size()==labels.size() && properties.size()==labels.size(),MATERIALIZED);
      int i=0;
      for(var leaf:b.get("include")){
        if(technical(leaf))continue;
        var mapping=mappings.get(i++);
        require(leaf.get("field").equals(mapping.get("sourceField"))
            && leaf.at("/target/propertyIri").equals(mapping.get("targetPropertyIri"))
            && leaf.get("reader").equals(mapping.get("transform")),MATERIALIZED);
      }
      for(var rule:pub.path("dataAccessPolicies"))
        if("PROPERTY".equals(rule.path("scope").textValue()))require(labels.has(str(rule,"target")),MATERIALIZED);
      for(var rule:properties)require(labels.has(str(rule,"propertyIri"))
          && rule.get("propertyIri").equals(rule.get("sourceField")),MATERIALIZED);
    }
    var projection=JSON.createObjectNode();
    var ordered=projection.putArray(str(b.get("scope"),"typeCode"));
    for(var leaf:b.get("include"))ordered.add(str(leaf,"field"));
    require(projection.equals(extraction.get("projection")),PINS);
    try{CsvColumnAccess.verifyPublication(b,pub);}
    catch(IllegalArgumentException invalid){throw new IllegalArgumentException(PINS);}
    if(udp.has("spatial")){
      var geometry=udp.at("/spatial/geometry");
      String iri=str(geometry,"sourceField");
      require(labels.has(iri) && labels.get(iri).equals(geometry.get("accessLabel")),PINS);
    }
  }

  static List<String> tuple(JsonNode row,JsonNode group){
    var tuple=new ArrayList<String>();
    for(var key:group.path("key")){
      var cell=row.path(key.asText());
      require(cell.isTextual(),"KEY_COMPLETENESS_UNIQUENESS");
      String part=ValueWhitespace.trim(cell.textValue());
      require(!part.isEmpty(),"KEY_COMPLETENESS_UNIQUENESS");
      tuple.add(part);
    }
    return List.copyOf(tuple);
  }

  static String digest(JsonNode scope,JsonNode group,List<String> tuple){
    return hash(List.of(str(scope,"tenant"),str(scope,"sourceId"),str(group,"classIri"),tuple));
  }

  // Owned by one graph build. Never persisted, exported or shared between snapshots.
  static final class Index {
    private record Entry(List<String> tuple,UUID urban){}
    private final Map<String,Map<String,Entry>> groups=new HashMap<>();

    void add(JsonNode scope,JsonNode group,JsonNode raw,UUID urban){
      var parts=tuple(raw,group);
      var groupKeys=groups.computeIfAbsent(str(group,"id"),ignored->new HashMap<>());
      var previous=groupKeys.putIfAbsent(digest(scope,group,parts),new Entry(parts,urban));
      if(previous!=null){
        require(previous.tuple().equals(parts),MISMATCH);
        throw new LotGraph.Unresolved("MULTIPLE_MATCHES");
      }
    }

    void verify(){
      require(!groups.isEmpty(),USAGE);
      for(var entries:groups.values()){
        var tuples=new HashSet<List<String>>();
        for(var entry:entries.values())tuples.add(entry.tuple());
        require(LotGraph.minimal(tuples),"KEY_NOT_MINIMAL");
      }
    }
  }
}
