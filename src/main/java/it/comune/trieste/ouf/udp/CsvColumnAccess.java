package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Frozen CSV classification. Execution authority remains the owner's live grant. */
final class CsvColumnAccess {
  private static final String POLICY="urn:ouf:csv:access:v1";
  static final String RESTRICTED="RESTRICTED";

  static final String CHOICE="openLinksV1";

  static boolean choice(JsonNode mapping){
    if(!mapping.has(CHOICE))return false;
    if(!mapping.get(CHOICE).booleanValue() || !enabled(mapping)
        || !"CSV".equals(mapping.at("/source/mode").textValue()) || mapping.path("nodes").isEmpty())
      throw confirmation();
    return true;
  }

  static Conflict confirmation(){
    return new Conflict("CSV_LINK_APPROVAL_INVALID","Conferma THS dei collegamenti assente o incoerente con la revisione.");
  }

  // The pinned contracts are also used for historical replay. Extend only private schema copies.
  static JsonNode choiceSchema(JsonNode frozen){
    var extended=JSON.createObjectNode();
    extended.setAll((ObjectNode)frozen);
    var fields=extended.putObject("properties");
    fields.setAll((ObjectNode)frozen.get("properties"));
    fields.putObject(CHOICE).put("const",true);
    return extended;
  }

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
    check(POLICY.equals(str(leaf,"policyRef")) && reason(str(leaf,"dataAccessLabel")).equals(str(leaf,"accessReason")));
  }
  private static String reason(String label){
    return switch(label){
      case "OPEN" -> "Apertura esplicita in THS.";
      case RESTRICTED -> "Riservata per difetto.";
      default -> throw invalid();
    };
  }
  static void label(ObjectNode leaf,boolean open){
    String label=open?"OPEN":RESTRICTED;
    leaf.put("dataAccessLabel",label).put("accessReason",reason(label));
  }

  static boolean rawAllowed(JsonNode mapping,String label){
    return enabled(mapping)?RESTRICTED.equals(label):Set.of("OPEN","ANONYMOUS").contains(label);
  }

  private static String iri(JsonNode leaf){
    return str(leaf.get("target"),"propertyIri");
  }

  static final class Conflict extends IllegalArgumentException {
    final String reason;
    Conflict(String code,String reason){super(code);this.reason=reason;}
  }

  private static Conflict datatype(){
    return new Conflict("CSV_PROPERTY_DATATYPE_CONFLICT","Tipi di dato incompatibili per la stessa proprietà.");
  }

  private static Conflict materialization(){
    return new Conflict("CSV_PROPERTY_MATERIALIZATION_CONFLICT","Regole di materializzazione discordanti per la stessa proprietà.");
  }

  private static Conflict access(){
    return new Conflict("CSV_PROPERTY_ACCESS_CONFLICT","Etichette di accesso discordanti per la stessa proprietà.");
  }

  static boolean repeated(JsonNode mapping){
    var seen=new HashSet<String>();
    for(var leaf:mapping.path("include"))if(!CsvLocalKey.technical(leaf) && !seen.add(iri(leaf)))return true;
    return false;
  }

  // Field names identify the operands, not the operation performed on them.
  private static ObjectNode rule(JsonNode leaf){
    ObjectNode result=leaf.deepCopy();
    result.retain("reader","transformations","constructor","nativeList","valueMapRef","codelist");
    for(var input:result.at("/constructor/inputs"))((ObjectNode)input).remove("fieldName");
    if(result.has("nativeList"))((ObjectNode)result.get("nativeList")).remove("listField");
    if(CodelistValueVerifier.controlled(leaf)){
      // The index verifier checks each column's signed evidence separately.
      var codes=(ObjectNode)result.get("codelist");
      codes.remove(List.of("ruleHash","verification","approval"));
      // From v2 every column has its own rule, and the map takes its name from the rule. Fields, routes and dates
      // say how a column is read. The columns of one property share the terms they can give.
      boolean own=CodelistV2.leaf(leaf);
      if(own)result.remove("valueMapRef");
      if(codes.get("rule") instanceof ObjectNode rule){
        rule.remove(List.of("field","node"));
        if(own)rule.remove(List.of("ruleId","ruleVersion","dependsOn","valueMapRef","routes","combination","validity"));
        if(own && rule.get("target") instanceof ObjectNode target)target.remove("node");
      }
    }else if(result.has("codelist"))((ObjectNode)result.get("codelist")).remove("descriptionField");
    return result;
  }

  // The columns that tell the rows apart may stay reserved, and are never shown: a public description of the row is enough.
  // Without such columns in any group UDP itself tells the rows apart.
  private static boolean publicRows(Collection<JsonNode> groups,Map<String,JsonNode> fields){
    boolean keyed=false,keyless=false;
    for(var group:groups){
      if(!"INCLUDE".equals(group.path("action").textValue()))continue;
      if(group.path("key").isEmpty())keyless=true;
      else keyed=true;
      for(var key:group.path("key"))if(!fields.containsKey(key.textValue()))return false;
    }
    return keyed!=keyless && fields.values().stream().anyMatch(leaf->
        !CsvLocalKey.technical(leaf) && "record".equals(leaf.at("/target/node").textValue())
        && "OPEN".equals(str(leaf,"dataAccessLabel")));
  }

  // A nested leaf contributes to EVERY hop on the way to it. Parent columns,
  // identity inputs, the direct keys of those hops and the key of another row constrain the entire path.
  private static Map<String,Boolean> publicRelations(JsonNode mapping,Map<String,JsonNode> fields){
    var nodes=index(mapping.get("nodes"),"id");
    var groups=index(mapping.get("groups"),"id");
    var publicNodes=new HashMap<String,Boolean>();
    for(var leaf:fields.values()){
      String node=str(leaf.get("target"),"node");
      if(nodes.containsKey(node))publicNodes.merge(node,"OPEN".equals(str(leaf,"dataAccessLabel")),Boolean::logicalAnd);
    }
    var result=new HashMap<String,Boolean>();
    for(String id:publicNodes.keySet()){
      var path=new HashSet<String>();
      var seen=new HashSet<String>();
      boolean open=true;
      for(String n=id;!"record".equals(n);){
        var node=nodes.get(n);
        check(node!=null && seen.add(n));
        open&=publicNodes.getOrDefault(n,true);
        for(var hop:node.get("path")){
          path.add(str(hop,"propertyIri"));
          for(var key:hop.get("key"))open&="OPEN".equals(str(fields.get(key.textValue()),"dataAccessLabel"));
          if(hop.has("recordGroup"))for(var key:groups.get(str(hop,"recordGroup")).get("key"))
            open&="OPEN".equals(str(fields.get(key.textValue()),"dataAccessLabel"));
        }
        n=str(node,"parent");
      }
      for(String iri:path)result.merge(iri,open,Boolean::logicalAnd);
    }
    return result;
  }

  // Keep direct arcs only. Validate the DAG without recursion, including long CSV chains.
  static ObjectNode classification(JsonNode mapping){
    return classification(mapping,true);
  }

  static ObjectNode classification(JsonNode mapping,boolean linksChoice){
    check("CSV".equals(mapping.at("/source/mode").textValue()));
    var fields=index(mapping.get("include"),"field");
    var access=JSON.createObjectNode();
    var labels=access.putObject("labels");
    var inputs=access.putObject("inputs");
    var geometries=access.putObject("geometries");
    var pending=new HashMap<String,Integer>();
    var dependents=new HashMap<String,List<String>>();
    boolean scoped=repeated(mapping);
    var byNode=JSON.createObjectNode();
    var properties=JSON.createObjectNode();
    var first=new HashMap<String,JsonNode>();
    if(scoped){
      access.set("byNode",byNode);
      access.set("properties",properties);
      var types=access.putObject("nodesByType");
      for(var p:mapping.path("projections"))types.put(str(p,"typeCode"),str(p,"node"));
    }
    for(var leaf:fields.values()){
      if(CsvLocalKey.technical(leaf)){verifyLeaf(leaf);continue;}
      String target=iri(leaf),label=str(leaf,"dataAccessLabel");
      String id=scoped?str(leaf,"field"):target;
      if(scoped){
        String node=str(leaf.get("target"),"node");
        if(!byNode.has(node))byNode.putObject(node);
        var columns=(ObjectNode)byNode.get(node);
        check(!columns.has(target));
        columns.put(target,id);
        properties.put(id,target);
        var previous=first.putIfAbsent(target,leaf);
        if(previous!=null){
          if(!label.equals(str(previous,"dataAccessLabel")))throw access();
          if(!LotValues.output(leaf).equals(LotValues.output(previous)))throw datatype();
          if(!rule(leaf).equals(rule(previous)))throw materialization();
        }
      }
      verifyLeaf(leaf);
      labels.put(target,label);
      if("POINT_FROM_LAT_LON_V1".equals(leaf.at("/constructor/constructorId").textValue()))geometries.put(target,true);
      var deps=inputs.putArray(id);
      for(var name:leaf.path("dependsOn")){
        var input=fields.get(name.textValue());
        check(input!=null && !CsvLocalKey.technical(input) && (RESTRICTED.equals(label) || "OPEN".equals(str(input,"dataAccessLabel"))));
        String dependency=scoped?name.textValue():iri(input);
        deps.add(dependency);
        dependents.computeIfAbsent(dependency,k->new ArrayList<>()).add(id);
      }
      pending.put(id,deps.size());
    }
    var ready=new ArrayDeque<String>();
    pending.forEach((id,n)->{if(n==0)ready.add(id);});
    int visited=0;
    while(!ready.isEmpty()){
      visited++;
      for(String id:dependents.getOrDefault(ready.remove(),List.of()))
        if(pending.merge(id,-1,Integer::sum)==0)ready.add(id);
    }
    check(visited==inputs.size());
    var relations=access.putObject("relations");
    var groups=index(mapping.get("groups"),"id");
    boolean eligible=linksChoice && choice(mapping) && publicRows(groups.values(),fields);
    // Each OPEN leaf has already proved all its immediate inputs OPEN, over an acyclic graph.
    var openRelations=eligible?publicRelations(mapping,fields):Map.<String,Boolean>of();
    for(var node:mapping.get("nodes"))for(var hop:node.get("path")){
      String target=str(hop,"propertyIri");
      boolean forward="FORWARD".equals(str(hop,"direction"));
      boolean open=openRelations.getOrDefault(target,false);
      var rule=JSON.createObjectNode().put("label",open?"OPEN":RESTRICTED);
      var parent=rule.putArray(forward?"source":"target");
      var child=rule.putArray(forward?"target":"source");
      for(var key:hop.get("key"))parent.add(iri(fields.get(key.textValue())));
      if(hop.has("recordGroup")){
        var group=groups.get(str(hop,"recordGroup"));
        check(group!=null);
        for(var key:group.get("key"))child.add(iri(fields.get(key.textValue())));
      }else child.addAll(parent);
      // A policy is keyed by IRI. Never let a later path relax a label or discard an input.
      var previous=relations.get(target);
      if(previous!=null){
        // Only a named path proves a separate use of this IRI.
        if(!previous.equals(rule)){
          check(linksChoice);
          str(node,"id");
        }
        if(RESTRICTED.equals(str(previous,"label")))rule.put("label",RESTRICTED);
        for(String side:List.of("source","target")){
          var inputsForSide=new LinkedHashSet<JsonNode>();
          previous.get(side).forEach(inputsForSide::add);
          rule.get(side).forEach(inputsForSide::add);
          rule.putArray(side).addAll(inputsForSide);
        }
      }
      relations.set(target,rule);
    }
    return access;
  }

  static boolean sourcesMatch(JsonNode mapping,JsonNode publication){
    var mappings=publication.at("/semanticMapping/propertyMappings");
    if(!mappings.isArray())return false;
    int i=0;
    for(var leaf:mapping.get("include")){
      if(CsvLocalKey.technical(leaf))continue;
      if(i>=mappings.size())return false;
      var source=mappings.get(i++);
      if(!leaf.get("field").equals(source.get("sourceField"))
          || !iri(leaf).equals(source.path("targetPropertyIri").textValue())
          || !leaf.get("reader").equals(source.get("transform")))return false;
    }
    return i==mappings.size();
  }

  // One source mapping per non-technical column, one published rule and policy per IRI.
  private static void verifyShared(JsonNode mapping,JsonNode publication,JsonNode materialized,JsonNode labels){
    if(!sourcesMatch(mapping,publication))throw materialization();
    var rules=new HashMap<String,JsonNode>();
    for(var rule:materialized){
      String target=str(rule,"propertyIri");
      var previous=rules.putIfAbsent(target,rule);
      if(previous!=null && !previous.path("datatype").equals(rule.path("datatype")))throw datatype();
      if(!str(rule,"accessLabel").equals(labels.path(target).textValue()))throw access();
      if(previous!=null || !target.equals(str(rule,"sourceField")))throw materialization();
    }
    for(var leaf:mapping.get("include")){
      if(CsvLocalKey.technical(leaf))continue;
      var rule=rules.get(iri(leaf));
      if(rule==null)throw materialization();
      String datatype=str(rule,"datatype");
      String type=CodelistValueVerifier.controlled(leaf) && "urn:ns:skos:Concept".equals(datatype)
          ?"concept":CanonicalValueType.BASE.get(datatype);
      if(!LotValues.output(leaf).equals(type))throw datatype();
    }
    for(var policy:publication.path("dataAccessPolicies"))
      if("PROPERTY".equals(policy.path("scope").textValue())
          && !str(policy,"label").equals(labels.path(str(policy,"target")).textValue()))throw access();
  }

  static void verifyPublication(JsonNode mapping,JsonNode publication){
    var access=classification(mapping);
    var labels=access.get("labels");
    var relations=access.get("relations");
    var materialized=publication.at("/extractionProfile/runtime/udp/materialization/properties");
    if(access.has("byNode"))verifyShared(mapping,publication,materialized,labels);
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
      if(!str(policy,"label").equals(expected)){
        if(mapping.has(CHOICE) && "RELATIONSHIP".equals(scope))throw confirmation();
        throw invalid();
      }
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
