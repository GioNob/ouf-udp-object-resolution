package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Frozen CSV classification. Execution authority remains the owner's live grant. */
final class CsvColumnAccess {
  private static final String POLICY="urn:ouf:csv:access:v1";
  static final String RESTRICTED="RESTRICTED";

  static boolean enabled(JsonNode mapping){
    return marked(mapping.path("include"));
  }

  private static boolean marked(JsonNode leaves){
    for(var leaf:leaves)if(POLICY.equals(leaf.path("policyRef").textValue()))return true;
    return false;
  }

  static void verifyPlan(JsonNode mapping,JsonNode model){
    var leaves=model.at("/plan/leaves");
    if(!enabled(mapping) && !marked(leaves))return;
    check(enabled(mapping));
    var fields=index(leaves,"field");
    var header=model.at("/source/projection/header");
    check(header.isArray() && fields.size()==header.size());
    var names=new HashSet<String>();
    for(var name:header)check(names.add(name.textValue()) && fields.containsKey(name.textValue()));
    for(var leaf:fields.values()){
      verifyLeaf(leaf);
      if("OPEN".equals(str(leaf,"dataAccessLabel")))check("INCLUDE".equals(str(leaf,"action")));
    }
  }

  private static void verifyLeaf(JsonNode leaf){
    check(POLICY.equals(str(leaf,"policyRef")));
    String reason=switch(str(leaf,"dataAccessLabel")){
      case "OPEN" -> "Apertura esplicita in THS.";
      case RESTRICTED -> "Riservata per difetto.";
      default -> throw invalid();
    };
    check(reason.equals(str(leaf,"accessReason")));
  }

  static boolean rawAllowed(JsonNode mapping,String label){
    return enabled(mapping)?RESTRICTED.equals(label):Set.of("OPEN","ANONYMOUS").contains(label);
  }

  private static String iri(JsonNode leaf){
    return str(leaf.get("target"),"propertyIri");
  }

  // Keep direct arcs only. Validate the DAG without recursion, including long CSV chains.
  static ObjectNode classification(JsonNode mapping){
    check("CSV".equals(mapping.at("/source/mode").textValue()));
    var fields=index(mapping.get("include"),"field");
    var access=JSON.createObjectNode();
    var labels=access.putObject("labels");
    var inputs=access.putObject("inputs");
    var geometries=access.putObject("geometries");
    var pending=new HashMap<String,Integer>();
    var dependents=new HashMap<String,List<String>>();
    for(var leaf:fields.values()){
      verifyLeaf(leaf);
      if(CsvLocalKey.technical(leaf))continue;
      String target=iri(leaf),label=str(leaf,"dataAccessLabel");
      check(!labels.has(target));
      labels.put(target,label);
      if("POINT_FROM_LAT_LON_V1".equals(leaf.at("/constructor/constructorId").textValue()))geometries.put(target,true);
      var deps=inputs.putArray(target);
      for(var name:leaf.path("dependsOn")){
        var input=fields.get(name.textValue());
        check(input!=null && !CsvLocalKey.technical(input) && (RESTRICTED.equals(label) || "OPEN".equals(str(input,"dataAccessLabel"))));
        deps.add(iri(input));
        dependents.computeIfAbsent(iri(input),k->new ArrayList<>()).add(target);
      }
      pending.put(target,deps.size());
    }
    var ready=new ArrayDeque<String>();
    pending.forEach((id,n)->{if(n==0)ready.add(id);});
    int visited=0;
    while(!ready.isEmpty()){
      visited++;
      for(String id:dependents.getOrDefault(ready.remove(),List.of()))
        if(pending.merge(id,-1,Integer::sum)==0)ready.add(id);
    }
    check(visited==labels.size());
    var relations=access.putObject("relations");
    var groups=index(mapping.get("groups"),"id");
    for(var node:mapping.get("nodes"))for(var hop:node.get("path")){
      String target=str(hop,"propertyIri");
      boolean forward="FORWARD".equals(str(hop,"direction"));
      var rule=JSON.createObjectNode().put("label",RESTRICTED);
      var parent=rule.putArray(forward?"source":"target");
      var child=rule.putArray(forward?"target":"source");
      for(var key:hop.get("key"))parent.add(iri(fields.get(key.textValue())));
      if(hop.has("recordGroup")){
        var group=groups.get(str(hop,"recordGroup"));
        check(group!=null);
        for(var key:group.get("key"))child.add(iri(fields.get(key.textValue())));
      }else child.addAll(parent);
      // A repeated relation IRI must identify the same inputs in both directions.
      check(!relations.has(target) || rule.equals(relations.get(target)));
      relations.set(target,rule);
    }
    return access;
  }

  static void verifyPublication(JsonNode mapping,JsonNode publication){
    var access=classification(mapping);
    var labels=access.get("labels");
    var relations=access.get("relations");
    var materialized=publication.at("/extractionProfile/runtime/udp/materialization/properties");
    check(materialized.isArray() && materialized.size()==labels.size());
    for(var entry:index(materialized,"propertyIri").entrySet())
      check(str(entry.getValue(),"accessLabel").equals(labels.path(entry.getKey()).textValue()));
    var policies=publication.path("dataAccessPolicies");
    check(policies.isArray() && policies.size()==labels.size()+relations.size());
    var seen=new HashSet<List<String>>();
    for(var policy:policies){
      String scope=str(policy,"scope"),target=str(policy,"target");
      check(seen.add(List.of(scope,target)));
      String expected=switch(scope){
        case "PROPERTY" -> labels.path(target).textValue();
        case "RELATIONSHIP" -> relations.path(target).path("label").textValue();
        default -> throw invalid();
      };
      check(str(policy,"label").equals(expected));
    }
  }

  static JsonNode handoffLabels(JsonNode policies,JsonNode mapping){
    var result=handoffLabels(policies);
    if(CsvLocalKey.present(mapping) && !index(result,"labelId").containsKey(RESTRICTED))
      result.addObject().put("labelId",RESTRICTED);
    return result;
  }

  static com.fasterxml.jackson.databind.node.ArrayNode handoffLabels(JsonNode policies){
    var result=JSON.createArrayNode();
    var seen=new HashSet<String>();
    for(var rule:policies){
      String label=str(rule,"label");
      if(seen.add(label))result.addObject().put("labelId",label);
    }
    return result;
  }
}
