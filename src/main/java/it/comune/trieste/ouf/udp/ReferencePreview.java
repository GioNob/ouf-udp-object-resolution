package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

import static it.comune.trieste.ouf.udp.ReferenceWire.*;
import it.comune.trieste.ouf.authorization.ResourceContext;
import java.util.regex.Pattern;

/** Samples live only in this request. A preview never publishes a posting. */
record ReferencePreview(ReferenceRules rules,LotServing lots,ServingAuthorizationContext viewer,JsonNode definition) {
  static void validate(JsonNode q){
    fields(q,"binding samples");
    binding(q.get("binding"));
    array(q.get("samples"),0,20);
    var seen=new HashSet<Long>();
    for(var row:q.get("samples")){
      fields(row,"row values");
      form(seen.add(integer(row.get("row"),0,9999)));
      int n=q.at("/binding/spec/components").size();
      array(row.get("values"),n,n);
      for(var value:row.get("values"))form(value.isValueNode());
    }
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
    var target=spec.get("target");
    var tenant=viewer.tenantId();
    var source=str(b,"sourceId");
    viewer.require("urban.object.read");
    viewer.require("urban.relationship.read");
    for(var component:spec.get("components")){
      viewer.requireRead("urban.object.read",new ResourceContext("source",source,tenant,null,
          Map.of("module","UDP","sourceRef",source,"propertyIri",str(component,"from"),"jobRef",str(b,"practiceRef"))));
    }
    var destinations=rules.partitions(tenant,target.get("sourceId").textValue(),str(target,"type"));
    var counts=new HashMap<List<String>,Integer>();
    for(var partition:destinations){
      long total=rules.db().sql("""
          select count(*) from ouf_udp.lot_object where visible_hash=:h and canonical_type=:type
          """).param("h",partition.generation()).param("type",str(target,"type")).query(Long.class).single();
      long authorized=0;
      UUID after=null;
      while(true){
        var rows=lots.linkRows("""
             and visible_hash=:h and canonical_type=:type and (cast(:last as uuid) is null or urban_object_id>:last)
             order by urban_object_id limit 256
            """,viewer,bind(partition,target,after));
        if(rows.isEmpty())break;
        for(var row:rows){
          after=(UUID)row.get("urban_object_id");
          var body=LotServing.stored((String)row.get("lot_body"));
          need(lots.readableAnchor(row,viewer) && lots.permits(row,viewer,"urban.relationship.read","relationship",after,
              Map.of("relationIri",str(definition,"iri"))),403,"TARGET_DENIED");
          var values=LotReferenceIndex.inputs(body);
          var parts=new ArrayList<JsonNode>();
          boolean present=true;
          for(var component:spec.get("components")){
            String field=str(component,"to");
            if(!values.hasNonNull(field)){present=false;continue;}
            need(LotServing.property(row,body,viewer,"urban.object.read",field)
                && lots.permits(row,viewer,"urban.object.read","object",after,Map.of("propertyIri",field)),403,"TARGET_DENIED");
            parts.add(values.get(field));
          }
          if(present && parts.stream().noneMatch(v->ignored(spec,v))){
            var key=compare.project(parts,true);
            if(key!=null)counts.merge(key.key(),1,Integer::sum);
          }
          authorized++;
        }
        if(rows.size()<256)break;
      }
      need(authorized==total,403,"TARGET_DENIED");
    }
    var snapshot=JSON.createObjectNode().put("definitionHash",hash(definition)).put("policy",viewer.authorizationDecisionRef());
    if(destinations.isEmpty())snapshot.putNull("targets");
    else{
      var targets=snapshot.putArray("targets");
      for(var partition:destinations){
        var visibility=rules.db().sql("select state_hash from ouf_udp.publication_visibility_current where partition_id=:id")
            .param("id",partition.id()).query(String.class).optional();
        targets.addObject().put("partition",partition.id()).put("generation",partition.generation())
            .put("visibility",visibility.orElse(null));
      }
    }
    return effects(q,compare,counts,destinations.size(),hash(snapshot));
  }

  private static java.util.function.UnaryOperator<org.springframework.jdbc.core.simple.JdbcClient.StatementSpec>
      bind(ReferenceRules.Partition p,JsonNode target,UUID after){
    return query->query.param("h",p.generation()).param("type",str(target,"type")).param("last",after,java.sql.Types.OTHER);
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
