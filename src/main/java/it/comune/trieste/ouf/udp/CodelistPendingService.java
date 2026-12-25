package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Input is built only from the verified lake occurrence, including pair/date dependencies. */
final class CodelistPendingService {
  static JsonNode single(JsonNode proof){
    if(!proof.isArray())return proof;
    check(proof.size()==1);
    return proof.get(0);
  }
  static ObjectNode input(JsonNode leaf,JsonNode raw,List<Integer> indices,boolean csv,JsonNode p){
    var input=JSON.createObjectNode();
    input.set("original",LotOccurrence.value(raw,str(leaf,"field"),indices,csv));
    input.set("observedAt",csv?p.path("acquiredAt"):p.at("/sourceIdentity/observedAt"));
    for(var dep:leaf.path("dependsOn")){
      String name=dep.asText();
      check(!input.has(name));
      var cell=LotOccurrence.value(raw,name,indices,csv);
      if(!cell.isMissingNode())input.set(name,cell);
    }
    return input;
  }

  static JsonNode fieldLeaf(Map<String,JsonNode> fields,String property,JsonNode proof){
    if(!CodelistV2.value(proof))return fields.get(str(proof,"field"));
    for(var leaf:fields.values())if(CodelistV2.leaf(leaf)
        && property.equals(leaf.at("/target/propertyIri").textValue())
        && leaf.at("/target/node").equals(proof.at("/target/node")))return leaf;
    throw invalid();
  }

  static boolean missing(JsonNode cell){
    return cell.isMissingNode() || cell.isNull() || cell.isTextual() && cell.textValue().isEmpty();
  }

  // Without a proof from the issuer the tuple comes from the record alone.
  static JsonNode originals(JsonNode leaf,JsonNode raw,List<Integer> indices,boolean csv){
    var slots=JSON.createObjectNode();
    var names=slots.putArray("originals");
    names.addObject().put("field",str(leaf,"field"));
    for(var dep:leaf.at("/codelist/rule/dependsOn"))names.addObject().set("field",dep);
    return originals(leaf,raw,indices,csv,slots);
  }

  // The issuer can choose the order of originals, never the source of a cell.
  static JsonNode originals(JsonNode leaf,JsonNode raw,List<Integer> indices,boolean csv,JsonNode proof){
    return originals(leaf,raw,indices,csv,proof,true);
  }

  private static JsonNode originals(JsonNode leaf,JsonNode raw,List<Integer> indices,boolean csv,JsonNode proof,boolean complete){
    var names=new LinkedHashSet<String>();
    names.add(str(leaf,"field"));
    for(var dep:leaf.at("/codelist/rule/dependsOn"))names.add(dep.textValue());
    var result=JSON.createArrayNode();
    for(var slot:proof.path("originals")){
      String name=str(slot,"field");
      check(names.remove(name));
      var cell=LotOccurrence.value(raw,name,indices,csv);
      check(cell.isMissingNode() || cell.isTextual() || cell.isNull());
      result.addObject().put("field",name).set("original",cell.isMissingNode()?JSON.nullNode():cell);
    }
    for(var name:names){
      var cell=LotOccurrence.value(raw,name,indices,csv);
      check(cell.isMissingNode() || cell.isNull());
      if(complete)result.addObject().put("field",name).putNull("original");
    }
    return result;
  }

  static void verify(JsonNode b,JsonNode p,JsonNode raw,Map<String,CodelistValueVerifier> readers){
    verify(new LotPins(b),p,raw,readers);
  }
  static void verify(LotPins pins,JsonNode p,JsonNode raw,Map<String,CodelistValueVerifier> readers){
    var b=pins.bundle;
    if(!"UPSERT".equals(p.path("operation").asText())){check(!p.has("codeResolutions"));return;}
    boolean csv=pins.csv;
    var position=p.has("lotOccurrence")?LotOccurrence.parse(p):null;
    var indices=position==null?List.<Integer>of():position.indices();
    var proofs=p.path("codeResolutions");
    var expected=new HashSet<String>();
    for(var leaf:pins.coded()){
      var rule=leaf.path("codelist").path("rule");
      boolean v2=CodelistV2.leaf(leaf);
      var target=v2?rule.get("target"):rule;
      String node=str(target,"node");
      if(position==null){check("record".equals(node));}
      else{
        if(!node.equals(position.node()))continue;
        int terminal=0;
        for(var n:b.get("nodes"))if(str(n,"id").equals(node))terminal=n.path("path").size();
        if(position.step()!=terminal)continue;
      }
      String iri=str(target,"propertyIri");
      var canonical=p.path("canonicalPayload").get(iri);
      if(v2){
        if(!CodelistV2.v3Leaf(leaf) && missing(LotOccurrence.value(raw,str(leaf,"field"),indices,csv))){
          check(canonical==null);
          if(!proofs.has(iri))continue;
        }
        if(CodelistV2.v3Leaf(leaf) && CodelistV2.oversize(originals(leaf,raw,indices,csv))){
          check(canonical==null && !proofs.has(iri));
          continue;
        }
        check(expected.add(iri) && proofs.has(iri));
        var proof=single(proofs.get(iri));
        check(CodelistV2.value(proof) && target.equals(proof.get("target")));
        var reader=readers.get(str(leaf,"field"));
        check(reader!=null);
        reader.verify(originals(leaf,raw,indices,csv,proof,false),proof,canonical);
        continue;
      }
      var context=input(leaf,raw,indices,csv,p);
      if(LotValues.missing(context.path("original"))){check(canonical==null);continue;}
      check(expected.add(iri) && proofs.has(iri));
      var reader=readers.get(str(leaf,"field"));
      check(reader!=null);
      reader.verify(context,single(proofs.get(iri)),canonical);
    }
    check(expected.size()==proofs.size());
  }
}
