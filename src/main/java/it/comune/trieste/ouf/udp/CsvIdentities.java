package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CsvComparison.require;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.*;
import java.text.Normalizer;
import java.time.*;
import java.util.*;
import java.util.function.*;

/** Only canonical wire values enter the private index. No display values or physical row keys. */
final class CsvIdentities {
  private final JsonNode start;
  private final Map<String,JsonNode> groups=new HashMap<>(), roles=new HashMap<>();
  private final Map<String,Integer> depths=new HashMap<>();
  private final String root;

  CsvIdentities(JsonNode start){
    this.start=start;
    var plan=start.get("identityPlan");
    require(hash(plan).equals(str(start,"identityPlanHash")),"CSV_HASH");
    root=plan.at("/groups/0/roleRef").asText();
    depths.put(root,0);
    for(var g:plan.get("groups")){
      require(root.equals(str(g,"roleRef")) && groups.put(str(g,"group"),g)==null,"CSV_ROLE");
      components(g);
    }
    var steps=new HashSet<List<String>>();
    var paths=new HashSet<List<String>>();
    for(var n:plan.get("nodes")){
      String role=str(n,"roleRef");
      require(!root.equals(role) && roles.put(role,n)==null
          && steps.add(List.of(str(n,"node"),n.get("step").asText()))
          && paths.add(List.of(str(n,"parentRoleRef"),str(n,"direction"),str(n,"propertyIri"))),"CSV_ROLE");
      components(n);
      if(n.has("recordGroup"))require(groups.containsKey(str(n,"recordGroup")),"CSV_ROLE");
    }
    var retired=plan.get("retired");
    var labels=new HashSet<>(groups.keySet());
    for(var g:retired.get("groups")){
      require(labels.add(str(g,"group")),"CSV_ROLE");
      components(g);
    }
    var known=new HashSet<>(roles.keySet());
    known.add(root);
    for(var n:retired.get("nodes")){
      require(known.add(str(n,"roleRef")) && paths.add(path(n)),"CSV_ROLE");
      components(n);
    }
    for(var role:roles.keySet()){
      var path=new ArrayDeque<String>();
      String p=role;
      while(!depths.containsKey(p)){
        require(roles.containsKey(p) && path.size()<roles.size(),"CSV_ROLE");
        path.push(p);
        p=str(roles.get(p),"parentRoleRef");
      }
      int d=depths.get(p);
      while(!path.isEmpty())depths.put(path.pop(),++d);
    }
  }

  /** The plan names roles, the approved mapping names the actual fields and hops. Check both directions. */
  static void mapping(JsonNode mapping,JsonNode plan){
    var fields=index(mapping.get("include"),"field");
    var included=new HashMap<String,JsonNode>();
    for(var g:mapping.get("groups")){
      require(!str(g,"id").startsWith("!") && !g.path("reason").asText().startsWith("!"),"CSV_ROLE");
      if("INCLUDE".equals(str(g,"action")))included.put(str(g,"id"),g);
    }
    for(var g:plan.get("groups")){
      var group=included.remove(str(g,"group"));
      require(group!=null && group.path("scope").equals(g.path("scope")),"CSV_ROLE");
      keyFields(g,group,fields);
    }
    require(included.isEmpty(),"CSV_ROLE");
    var links=new HashMap<String,JsonNode>();
    for(var n:plan.get("nodes"))links.put(str(n,"node")+":"+n.get("step"),n);
    var nodes=index(mapping.get("nodes"),"id");
    for(var node:nodes.values()){
      String parent=str(node,"parent");
      String previous=plan.at("/groups/0/roleRef").asText();
      if(!"record".equals(parent)){
        require(nodes.containsKey(parent),"CSV_ROLE");
        var predecessor=links.get(parent+":"+nodes.get(parent).get("path").size());
        require(predecessor!=null,"CSV_ROLE");
        previous=str(predecessor,"roleRef");
      }
      int step=0;
      for(var hop:node.get("path")){
        var link=links.get(str(node,"id")+":"+(++step));
        require(link!=null && previous.equals(str(link,"parentRoleRef")),"CSV_ROLE");
        for(String k:List.of("direction","propertyIri","recordGroup"))require(hop.path(k).equals(link.path(k)),"CSV_ROLE");
        if(hop.get("key").isEmpty())require(link.has("singlePerParent") && !hop.has("identityScope"),"CSV_ROLE");
        else{
          keyFields(link,hop,fields);
          if(!hop.has("recordGroup"))require(hop.path("identityScope").equals(link.path("identityScope"))
              && hop.path("optionalKey").asBoolean()==link.path("optionalKey").asBoolean(),"CSV_ROLE");
        }
        previous=str(link,"roleRef");
      }
    }
    require(links.size()==mapping.get("projections").size()-1,"CSV_ROLE");
  }

  /** Return all components in signed order, or none. Never infer identity from a projection hint. */
  static List<JsonNode> referenceFields(JsonNode bundle,JsonNode owner){
    if(!"LOT".equals(owner.path("scope").asText()) || !owner.path("key").isArray())return List.of();
    var fields=index(bundle.path("include"),"field");
    for(var group:bundle.path("groups")){
      if(!owner.path("group").equals(group.get("id")) || !"INCLUDE".equals(group.path("action").asText())
          || !owner.path("scope").equals(group.get("scope")))continue;
      try{keyFields(owner,group,fields);}
      catch(CsvComparison.Refusal | IllegalArgumentException bad){return List.of();}
      var parts=new ArrayList<JsonNode>();
      var refs=new HashSet<String>();
      for(var component:owner.get("key")){
        var leaf=fields.get(str(component,"field"));
        String ref=component.path("componentRef").asText();
        if(!ref.matches(ReferenceWire.UUID_RE) || !refs.add(ref) || !"record".equals(leaf.at("/target/node").asText())
            || !"IDENTITY".equals(leaf.at("/target/role").asText()))return List.of();
        parts.add(leaf);
      }
      return parts;
    }
    return List.of();
  }

  private static void keyFields(JsonNode owner,JsonNode model,Map<String,JsonNode> fields){
    int i=0;
    for(var key:owner.get("key")){
      String name=str(key,"field");
      require(key.get("field").equals(model.path("key").path(i++)) && fields.containsKey(name)
          && str(key,"type").equals(LotValues.keyType(str(fields.get(name),"reader"))),"CSV_KEY_CHANGE");
    }
    require(i==model.get("key").size(),"CSV_KEY_CHANGE");
  }

  private static void components(JsonNode owner){
    var fields=new HashSet<String>();
    var refs=new HashSet<String>();
    for(var k:owner.path("key"))require(fields.add(str(k,"field")) && refs.add(str(k,"componentRef")),"CSV_ROLE");
  }

  private static List<String> parts(JsonNode entry,String name){
    var out=new ArrayList<String>();
    for(var k:entry.path("key"))out.add(str(k,name));
    return out;
  }
  private static boolean alike(JsonNode a,JsonNode b){
    return parts(a,"type").equals(parts(b,"type")) && parts(a,"field").equals(parts(b,"field"));
  }
  private static List<String> path(JsonNode n){
    return List.of(str(n,"parentRoleRef"),str(n,"direction"),str(n,"propertyIri"));
  }
  /** A role without the labels of the model and without its cardinality, which each version proves again. */
  private static ObjectNode role(JsonNode n){
    ObjectNode out=n.deepCopy();
    out.remove(List.of("node","step","singlePerParent"));
    if(out.has("recordGroup"))out.put("recordGroup","");
    return out;
  }
  /** The constructor of each plan excludes two entries in the same place, live or retired. */
  private static JsonNode find(JsonNode live,JsonNode left,Predicate<JsonNode> place){
    for(var entries:List.of(live,left))for(var entry:entries)if(place.test(entry))return entry;
    return null;
  }

  /** What two versions share keeps its references. The model may grow or shrink, and nothing known is forgotten. */
  void continuity(JsonNode previous){
    var current=start.get("identityPlan");
    var changes=current.get("correspondences");
    var gone=current.get("retired");
    var rename=new HashMap<String,String>();
    var targets=new HashSet<String>();
    for(var c:changes){
      require("RENAME".equals(str(c,"kind")),"CSV_KEY_CHANGE");
      String from=str(c,"from"), to=str(c,"to");
      require(!from.equals(to) && rename.put(from,to)==null && targets.add(to),"CSV_RENAME");
    }
    if(previous==null){
      require(changes.isEmpty(),"CSV_RENAME");
      require(gone.get("groups").isEmpty() && gone.get("nodes").isEmpty(),"CSV_KEY_CHANGE");
      return;
    }
    ObjectNode old=previous.get("identityPlan").deepCopy();
    var types=new HashMap<String,JsonNode>();
    for(var k:old.findParents("componentRef")){
      var to=rename.get(str(k,"field"));
      // Two known columns under one name would become one.
      require(to!=null || !targets.contains(str(k,"field")),"CSV_KEY_CHANGE");
      if(to!=null)((ObjectNode)k).put("field",to);
      var known=types.putIfAbsent(str(k,"field"),k.get("type"));
      require(known==null || known.equals(k.get("type")),"CSV_KEY_CHANGE");
    }
    for(String section:List.of("groups","nodes"))for(var owner:current.get(section))for(var k:owner.path("key")){
      var known=types.get(str(k,"field"));
      require(known==null || known.equals(k.get("type")),"CSV_KEY_CHANGE");
    }
    require(root.equals(old.at("/groups/0/roleRef").asText()),"CSV_KEY_CHANGE");
    groups(current,old);
    var live=old.get("nodes");
    var left=old.at("/retired/nodes");
    for(var n:current.get("nodes")){
      var known=find(live,left,x->path(x).equals(path(n)));
      if(known!=null)require(role(known).equals(role(n)),"CSV_KEY_CHANGE");
      else for(var entries:List.of(live,left))
        for(var x:entries)require(!x.get("roleRef").equals(n.get("roleRef")),"CSV_KEY_CHANGE");
    }
    var expected=JSON.createArrayNode();
    for(var entries:List.of(left,live))for(var x:entries)if(!roles.containsKey(str(x,"roleRef")))expected.add(x);
    require(expected.equals(gone.get("nodes")),"CSV_KEY_CHANGE");
  }

  private void groups(JsonNode current,JsonNode old){
    var live=old.get("groups");
    var left=old.at("/retired/groups");
    boolean continues=false;
    for(var g:current.get("groups")){
      // Keys with the same types share their values: from other columns two objects could become one.
      boolean clash=false,same=false;
      for(var entries:List.of(live,left))for(var x:entries){
        if(parts(x,"type").equals(parts(g,"type"))){
          clash=true;
          same|=alike(x,g);
        }
      }
      var known=find(live,left,x->x.get("group").equals(g.get("group")));
      require(known!=null?known.equals(g):same || !clash,"CSV_KEY_CHANGE");
      for(var x:live)continues|=alike(x,g);
    }
    require(continues,"CSV_KEY_CHANGE");
    var expected=JSON.createArrayNode();
    for(var entries:List.of(left,live))for(var x:entries)if(!groups.containsKey(str(x,"group")))expected.add(x);
    require(expected.equals(current.at("/retired/groups")),"CSV_KEY_CHANGE");
  }

  private static void canonicalValue(JsonNode part){
    var v=part.get("value");
    if(str(part,"type").equals("BOOLEAN")){require(v.isBoolean(),"CSV_COMPARISON");return;}
    String s=v.asText();
    require(v.isTextual() && !s.isEmpty() && ValueWhitespace.trim(s).equals(s),"CSV_COMPARISON");
    try{
      require(switch(str(part,"type")){
        case "TEXT" -> Normalizer.isNormalized(s,Normalizer.Form.NFC);
        case "NUMBER" -> !s.equals("-0") && s.matches("-?(0|[1-9][0-9]*)(\\.[0-9]*[1-9])?");
        case "DATE" -> LocalDate.parse(s).toString().equals(s);
        case "INSTANT" -> Instant.parse(s).toString().equals(s);
        default -> false;
      },"CSV_COMPARISON");
    }catch(DateTimeException bad){throw new CsvComparison.Refusal("CSV_COMPARISON");}
  }

  private void key(ObjectNode out,JsonNode identity,String role,String scope,JsonNode owner){
    require(identity!=null && identity.isObject() && role.equals(str(identity,"roleRef"))
        && scope.equals(str(identity,"scope")),"CSV_ROLE");
    var parts=identity.get("parts");
    var types=new ArrayList<String>();
    for(var part:parts)types.add(str(part,"type"));
    require(owner!=null?types.equals(parts(owner,"type"))
        :groups.values().stream().anyMatch(g->types.equals(parts(g,"type"))),"CSV_ROLE");
    parts.forEach(CsvIdentities::canonicalValue);
    var full=JSON.createArrayNode().add(start.get("contract")).add(start.get("tenant")).add(start.get("sourceId"))
        .add(role).add(scope).add(parts);
    out.put("digest",hash(full)).put("canonical",canonicalText(full));
  }

  record Intake(ArrayNode rows,ArrayNode slots){}
  Intake inspect(JsonNode group,Supplier<UUID> random){
    var rows=JSON.createArrayNode();
    var slots=JSON.createArrayNode();
    int pos=group.get("firstRow").asInt();
    require(hash(group.get("items")).equals(str(group,"itemsHash")),"CSV_HASH");
    for(var item:group.get("items")){
      require(pos==item.get("ordinal").asInt() && pos<start.path("rows").asInt(),"CSV_GROUP_CONFLICT");
      String label=str(item,"group");
      var owner=groups.get(label);
      String kind=LotOccurrence.kind(label);
      if(kind==null){
        require(!label.startsWith("!"),"CSV_ROLE");
        kind=owner==null?"EXCLUDED":"VALID";
      }
      var row=rows.addObject().put("pos",pos++).put("label",label).put("row_hash",str(item,"rowHash")).put("kind",kind);
      if(!item.get("identity").isNull())key(row,item.get("identity"),root,"LOT",owner);
      if(owner==null){
        require(item.get("nodes").isEmpty(),"CSV_ROLE");
        continue;
      }
      require(row.has("digest"),"CSV_COMPARISON");
      slots.addObject().put("pos",pos-1).put("role_id",root).put("depth",0).put("kind","ROOT")
          .put("seed",random.get().toString()).put("canonical",str(row,"canonical")).put("digest",str(row,"digest"));
      var live=new HashSet<String>();
      live.add(root);
      for(var node:item.get("nodes")){
        String role=str(node,"roleRef");
        var def=roles.get(role);
        require(def!=null && def.get("node").equals(node.get("node")) && def.get("step").equals(node.get("step"))
            && live.add(role),"CSV_ROLE");
        var slot=slots.addObject().put("pos",pos-1).put("role_id",role).put("depth",depths.get(role).intValue())
            .put("parent_role",str(def,"parentRoleRef")).put("seed",random.get().toString());
        var id=node.get("identity");
        if(def.has("singlePerParent")){
          // A genuine ambiguity arrives as a held row. Never rewrite a signed row classification.
          require(id.isNull() && def.get("singlePerParent").asBoolean(),"CSV_ROLE");
          slot.put("kind","CHILD");
        }else if(def.has("recordGroup")){
          key(slot,id,root,"LOT",groups.get(str(def,"recordGroup")));
          slot.put("kind","REFERENCE");
        }else{
          key(slot,id,role,str(def,"identityScope"),def);
          slot.put("kind","KEY");
        }
      }
      for(String role:live)if(!root.equals(role))require(live.contains(str(roles.get(role),"parentRoleRef")),"CSV_ROLE");
    }
    require(pos-1==group.get("lastRow").asInt(),"CSV_GROUP_CONFLICT");
    return new Intake(rows,slots);
  }
}
