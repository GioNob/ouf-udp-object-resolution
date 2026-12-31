package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

import static it.comune.trieste.ouf.udp.ReferenceWire.*;
import java.util.regex.Pattern;

/** Compatibility envelope only. Samples stay in Onboarding. */
record ReferencePreview(ReferenceRules rules,LotServing lots,ServingAuthorizationContext viewer,JsonNode definition) {
  static void validate(JsonNode q){
    fields(q,"binding samples");
    binding(q.get("binding"));
    array(q.get("samples"),0,0);
  }

  static LotReferenceProfile comparison(JsonNode profile){
    var modes=new ArrayList<LotReferences.Mode>();
    for(var mode:profile.get("modes"))modes.add(LotReferences.Mode.parse(mode.asText()));
    return new LotReferenceProfile(hash(profile),modes,Map.of(),-1,-1,0,true,aliases(profile));
  }

  ObjectNode evaluate(JsonNode q){
    var b=q.get("binding");
    var spec=b.get("spec");
    var compare=comparison(profile(spec,definition));
    var discovery=new ReferenceKeys(rules,lots,viewer,PageCursor.LOCAL);
    var visible=discovery.authorizedTargets(b,definition).stream().filter(x->!x.equals(ReferenceKeys.FUTURE)).toList();
    return effects(q,compare,Map.of(),visible.size(),hash(List.of(hash(definition),viewer.authorizationDecisionRef(),visible)));
  }

  private static boolean ignored(JsonNode spec,JsonNode n){
    if(n.isNull())return true;
    String token=LotReferences.Mode.trim(n.asText());
    if(token.isEmpty())return true;
    for(var p:spec.get("placeholders"))if(token.equals(p.asText()))return true;
    return false;
  }

  static ObjectNode effects(JsonNode q,LotReferenceProfile profile,Map<List<String>,Integer> counts,int targets,String snapshot){
    var spec=q.at("/binding/spec");
    var answer=JSON.createObjectNode().put("snapshotHash",snapshot);
    var results=answer.putArray("effects");
    for(var row:q.get("samples")){
      var effects=results.addObject().put("row",row.get("row").intValue()).putArray("effects");
      var parts=new ArrayList<JsonNode>();
      row.get("values").forEach(parts::add);
      var tuples=new ArrayList<List<JsonNode>>();
      if(spec.hasNonNull("separator") && parts.getFirst().isTextual()){
        var slices=parts.getFirst().asText().split(Pattern.quote(str(spec,"separator")),1025);
        if(slices.length>1024){effects.add("CONTRADICTED");continue;}
        for(String slice:slices)tuples.add(List.of(com.fasterxml.jackson.databind.node.TextNode.valueOf(slice)));
      }else tuples.add(parts);
      var seen=new HashSet<List<JsonNode>>();
      for(var tuple:tuples){
        if(!seen.add(tuple) || tuple.stream().anyMatch(v->ignored(spec,v))){effects.add("IGNORED");continue;}
        var key=profile.project(tuple,false);
        int n=key==null?0:counts.getOrDefault(key.key(),0);
        effects.add(targets>1 || n>1?"MULTIPLE":n==1?"MATCH":"OPEN");
      }
    }
    return answer;
  }
}
