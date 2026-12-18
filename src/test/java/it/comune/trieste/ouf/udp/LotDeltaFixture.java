package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.LotDeltaGraph.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Two independently emitted synthetic runs. The oracle builds indexes from the source records. */
final class LotDeltaFixture {
  static final String XSD="http://www.w3.org/2001/XMLSchema#";
  static UUID id(String key){return UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));}
  static final Profile PROFILE=new Profile(hash("synthetic-profile"),id("collection"),"synthetic","1",2,"2026-01-02T00:02:00Z");
  final Profile profile;
  final ObjectNode bundle;
  final ObjectNode lot;
  final Base base;
  final List<Input> originals;
  final Run delta,snapshot;

  LotDeltaFixture(String schema) throws Exception {
    this(schema,false);
  }

  LotDeltaFixture(String schema,boolean external) throws Exception {
    profile=new Profile(PROFILE.profileHash(),id("collection-"+schema),PROFILE.epoch(),PROFILE.rendering(),2,"2026-01-15T09:01:00Z");
    try(var stream=getClass().getResourceAsStream("/exchange/lot-head.json")){
      var c8=decode(Objects.requireNonNull(stream).readAllBytes());
      check(hash(c8).equals("sha256:152b4f218370db17fef530fbcc595f2ce7042bfc8773d41a388623715e26384c"));
      lot=c8.at("/commands/1/lot").deepCopy();
      var head=c8.get("firstResult");
      bundle=read("""
          {"model":{"contract":"ouf.row-model.v2"},"source":{"mode":"SCHEMA","sourceSchemaRef":"synthetic:schema"},
           "changeRepresentationProfile":"FULL_SNAPSHOT","valueMaps":[],
           "authorityPolicyRef":"synthetic:authority",
           "groups":[{"id":"all","when":[],"scope":"LOT","action":"INCLUDE","classIri":"urn:test:Office","key":["/code"]}],
           "projections":[{"node":"record","step":0,"typeCode":"Sportello","resolutionStrategy":"SOURCE"},
              {"node":"link","step":1,"typeCode":"Reference","resolutionStrategy":"CANONICAL_KEY","classIri":"urn:test:Office"}],
           "nodes":[{"id":"link","parent":"record","path":[{"recordGroup":"all","key":["/ref"],
              "classIri":"urn:test:Office","propertyIri":"urn:test:reportsTo","direction":"FORWARD"}]}],
           "obligations":[{"owner":"UDP","code":"GRAPH_RECONCILIATION","phase":"GRAPH"},
              {"owner":"INGESTION","code":"VALUE_COVERAGE","phase":"LOT","fields":["/code"]}]}
          """).deepCopy();
      bundle.set("scope",lot.get("scope"));
      if(external){
        var link=(ObjectNode)bundle.at("/nodes/0/path/0");
        link.remove("recordGroup");
        link.put("identityScope","remote").put("optionalKey",true);
      }
      ((ObjectNode)bundle.get("model")).set("revision",lot.get("revision"));
      ((ObjectNode)bundle.get("model")).putObject("catalog").put("publicationSetId","synthetic:catalog");
      ((ObjectNode)bundle.get("source")).put("schemaHash",hash(schema)).put("unitProfileRef",schema);
      var include=bundle.putArray("include");
      var doc=JSON.createObjectNode();
      doc.putObject("stableKeys");
      var types=doc.putObject("datatypes");
      for(var name:List.of("code","ref","lon","lat")){
        var leaf=include.addObject().put("field","/"+name).put("reader","IDENTITY").put("dataAccessLabel","OPEN");
        if("beta".equals(schema) && Set.of("code","ref").contains(name))leaf.put("reader","TEXT_NFC_TRIM_V1");
        leaf.putObject("target").put("node","record").put("propertyIri","urn:test:"+name).put("role","VALUE");
        types.put("urn:test:"+name,XSD+"string");
        if("lon".equals(name)){
          var args=leaf.putObject("constructor").put("constructorId","POINT_FROM_LAT_LON_V1").putArray("inputs");
          for(String coord:List.of("lon","lat"))
            args.addObject().put("fieldName","/"+coord).put("role",coord).put("reader","DECIMAL_DOT_V1");
        }
      }
      if("beta".equals(schema)){
        include.addObject().put("field","/tono").put("reader","VALUE_MAP_V2").put("valueMapRef","tones")
            .put("dataAccessLabel","OPEN").putObject("target").put("node","record")
            .put("propertyIri","urn:test:tone").put("role","CONCEPT");
        bundle.withArray("valueMaps").addObject().put("valueMapRef","tones").putObject("definition")
            .putArray("entries").addObject().put("code","B").put("concept","urn:test:blue");
        types.put("urn:test:tone",XSD+"anyURI");
      }
      bundle.put("bundleHash",unsigned(bundle,"bundleHash"));
      lot.set("bundleHash",bundle.get("bundleHash"));
      var originalLot=lot.deepCopy().put("sequenceNo",1).putNull("baseVisibleHash");
      originalLot.set("lotId",head.get("lotId"));
      originalLot.set("ingestionRunId",head.get("ingestionRunId"));
      originals=List.of(input(originalLot,"a",1,"A","B",0),input(originalLot,"b",1,"B",null,1),
          input(originalLot,"c",1,"C",null,2));
      var old=originals.stream().map(i->verify(bundle,originalLot,i)).toList();
      var publication=read("""
          {"extractionProfile":{"runtime":{"execution":{"adapterProfileRef":"synthetic:adapter",
          "sourceSchemaRef":"synthetic:schema","authorityPolicyRef":"synthetic:authority",
          "semanticPublicationSetRef":"synthetic:catalog"}}}}
          """);
      base=new Base(bundle,head,doc,old,Set.of(),List.of(),
          new LotPromotion.PublicationChecks(LotIntake.map(publication),Set.of("OPEN")));
      delta=run(true,true,"B");
      snapshot=run(false,true,"B");
    }
  }

  Input input(JsonNode target,String key,int revision,String code,String ref,int ordinal){
    String tag=str(target,"lotId")+key;
    var raw=JSON.createObjectNode().put("id",key).put("revision",revision).put("op",code==null?"DELETE":"UPSERT")
        .put("changedAt","2026-01-15T09:00:00Z");
    if(code!=null){
      var data=raw.putObject("properties").put("code",code).put("lon","13.123456789012345678").put("lat","45");
      if(ref!=null)data.put("ref",ref);
    }
    var p=JSON.createObjectNode().put("handoffId","api:"+hash(tag).substring(7)).put("lineageId",id(tag).toString())
        .put("rawObjectRef","lake://"+id("raw"+tag)).put("ingestionRunId",str(target,"ingestionRunId"))
        .put("operation",code==null?"TOMBSTONE":"UPSERT");
    p.putObject("lotOccurrence").put("ordinal",ordinal).put("node","record").put("step",0).put("group","all").putArray("indices");
    p.putObject("sourceIdentity").put("typeCode","Sportello").put("sourceObjectId",key).put("sourceRevision",""+revision)
        .put("sourceId",str(target.get("scope"),"sourceId")).put("observedAt",str(raw,"changedAt"));
    p.putObject("contractRefs").put("adapterProfileRef","synthetic:adapter")
        .put("sourceSchemaRef","synthetic:schema").put("authorityPolicyRef","synthetic:authority")
        .put("semanticPublicationSetRef","synthetic:catalog").put("bundleRef",str(target.get("scope"),"bundleRef"));
    p.putObject("changeRepresentation").put("mode","FULL_SNAPSHOT");
    p.putObject("apiObservation").put("kind","EVENT").put("epoch",PROFILE.epoch()).put("renderedSchemaVersion","1")
        .put("itemSha256",ApiObservation.itemHash(raw));
    p.putArray("dataAccessLabels").addObject().put("labelId","OPEN");
    var values=p.putObject("canonicalPayload");
    if(code!=null){
      values.put("urn:test:code",code).put("urn:test:lat","45");
      if(!bundle.get("valueMaps").isEmpty()){
        var data=(ObjectNode)raw.get("properties");
        data.put("code"," "+code+" ").put("tono","c".equals(key)?"Z":"B");
        if(!"c".equals(key))values.put("urn:test:tone","urn:test:blue");
        ((ObjectNode)p.get("apiObservation")).put("itemSha256",ApiObservation.itemHash(raw));
      }
      if(ref!=null)values.put("urn:test:ref",ref);
      var coords=values.putObject("urn:test:lon").put("type","Point").putArray("coordinates");
      coords.addObject().put("decimal","13.123456789012345678");
      coords.addObject().put("decimal","45");
    }
    if(code==null)p.remove("canonicalPayload");
    if(target.path("sequenceNo").asInt()==1 || id("full").toString().equals(str(target,"lotId"))){
      boolean first=target.path("sequenceNo").asInt()==1;
      ((ObjectNode)p.get("apiObservation")).put("kind",code==null?"SNAPSHOT_DELETE":"PRESENCE")
          .put("generation",first?1:2).put("snapshotAt",first?"2026-01-15T09:00:00Z":"2026-01-15T09:01:00Z");
      ((ObjectNode)p.get("changeRepresentation")).put("eventSequence",first?1:2);
    }
    return new Input(p,raw);
  }

  Run run(boolean rebuild,boolean delete,String replacement){
    var target=lot.deepCopy();
    if(!rebuild)target.put("lotId",id("full").toString()).put("ingestionRunId",id("run").toString());
    var changes=new ArrayList<Input>();
    var all=new ArrayList<Input>();
    if(!rebuild)changes.add(input(target,"a",1,"A","B",2));
    else all.add(originals.getFirst());
    if(delete)changes.add(input(target,"b",2,null,null,1));
    else if(rebuild)all.add(originals.get(1));
    else changes.add(input(target,"b",1,"B",null,1));
    changes.add(input(target,"c",2,replacement,null,0));
    all.addAll(changes);
    var event=JSON.createObjectNode().put("status","COMPLETE").put("rows",3).put("represented",3)
        .put("handoffCount",3).put("duplicateRows",0);
    event.set("lot",target);
    for(String name:List.of("blocks","anomalies","reviews","excluded"))event.putArray(name);
    event.putArray("results").addObject().put("ruleHash",hash(bundle.at("/obligations/1"))).put("status","PASS");
    var measures=event.putArray("measures");
    for(var leaf:bundle.get("include")){
      String field=str(leaf,"field");
      var counts=new TreeMap<String,Integer>();
      int n=0;
      for(var input:all){
        var value=input.raw().at("/properties"+field);
        if(!LotValues.missing(value)){counts.merge(bucket(value),1,Integer::sum);n++;}
      }
      var measure=measures.addObject().put("field",field).put("observations",n).put("distinct",counts.size())
          .put("missing",(delete?2:3)-n);
      measure.putObject("coverage").put("matched",counts.size()).put("matchedRows",n)
          .put("ambiguous",0).put("unmatched",0).put("ambiguousRows",0).put("unmatchedRows",0);
      if("/tono".equals(field)){
        ((ObjectNode)measure.get("coverage")).put("matched",counts.size()-1).put("matchedRows",n-1)
            .put("unmatched",1).put("unmatchedRows",1);
        event.withArray("anomalies").addObject().put("field",field).put("code","UNRESOLVED_CODE").put("count",1);
        event.withArray("reviews").addObject().put("field",field).put("reason","UNRESOLVED_CODE")
            .put("lineageId",str(changes.getLast().payload(),"lineageId")).put("distinctHash",hash(List.of("Z")))
            .put("originalRef","synthetic:raw").put("distinctRef","synthetic:distinct").put("action","THS_REVIEW");
      }
      var distribution=measure.putArray("distribution");
      counts.forEach((key,count)->distribution.addObject().put("bucketHash",key).put("count",count));
    }
    return evidence(profile,bundle,event,changes,all,rebuild);
  }

  private static String bucket(JsonNode cell){
    return cell.isTextual()?hash(ValueWhitespace.trim(cell.asText())):hash(cell);
  }

  // Independent oracle for the flat synthetic records, before their projection into handoffs.
  private static String mappedHash(JsonNode bundle,JsonNode raw){
    var cells=JSON.createObjectNode();
    for(var leaf:bundle.get("include")){
      String field=str(leaf,"field"),reader=str(leaf,"reader");
      var source=raw.at("/properties"+field);
      JsonNode value;
      if(leaf.has("constructor")){
        value=LotValues.construct(leaf.get("constructor"),name->raw.at("/properties"+name));
      }else if(reader.startsWith("VALUE_MAP_")){
        var map=index(bundle.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef"));
        var entry=index(map.at("/definition/entries"),"code").get(ValueWhitespace.trim(source.asText()));
        value=entry==null?null:entry.get("concept");
      }else value=LotValues.scalar(reader,source);
      if(value!=null)cells.set(field,value);
    }
    return hash(cells);
  }

  static Run evidence(Profile profile,JsonNode b,ObjectNode event,List<Input> inputs,List<Input> all,boolean rebuild){
    var manifest=new TreeMap<String,JsonNode>();
    var rows=new ArrayList<Object>();
    var deleted=new ArrayList<Object>();
    var coverage=new ArrayList<Object>();
    var proofs=new ArrayList<Coverage>();
    var provenance=new ArrayList<Object>();
    var reviewSources=new TreeMap<String,Object>();
    var passed=index(event.get("results"),"ruleHash");
    var measured=index(event.get("measures"),"field");
    var ordered=new ArrayList<>(all);
    ordered.sort(Comparator.comparing((Input i)->str(i.raw(),"id"))
        .thenComparing(i->i.payload().at("/lotOccurrence/ordinal").asInt())
        .thenComparing(i->str(i.payload(),"handoffId")));
    for(var input:ordered){
      var p=input.payload();
      var raw=input.raw();
      var identity=p.get("sourceIdentity");
      String key=str(raw,"id"),handoff=str(p,"handoffId");
      long revision=raw.get("revision").longValue();
      manifest.put(handoff,JSON.valueToTree(Map.of("handoffId",handoff,"lineageId",p.get("lineageId"),
          "payloadHash",hash(p),"sourceObjectId",identity.get("sourceObjectId"),"typeCode",identity.get("typeCode"))));
      if(p.at("/lotOccurrence/step").asInt()==0){
        if("DELETE".equals(str(raw,"op")))deleted.add(List.of(key,revision));
        else rows.add(List.of(key,revision,mappedHash(b,raw)));
        var refs=new TreeSet<String>();
        for(var rule:b.get("obligations")){
          if("INGESTION".equals(str(rule,"owner"))){
            var result=passed.get(hash(rule));
            if(result==null || !"PASS".equals(str(result,"status")))continue;
            if("DELETE".equals(str(raw,"op")) && !rule.path("fields").isEmpty())continue;
            boolean covered=true;
            for(var field:rule.path("fields")){
              var metric=measured.get(field.asText());
              if(metric==null){covered=false;break;}
              var cell=raw.at("/properties"+field.asText());
              if(LotValues.missing(cell))covered &= metric.path("missing").asLong()>0;
              else covered &= index(metric.get("distribution"),"bucketHash").containsKey(bucket(cell));
            }
            if(!covered)continue;
          }else if(!"GRAPH_RECONCILIATION".equals(str(rule,"code")))continue;
          refs.add(hash(rule));
        }
        coverage.add(List.of(key,revision,refs));
        proofs.add(new Coverage(key,revision,str(event.get("lot"),"ingestionRunId"),str(p,"lineageId"),
            ApiObservation.itemHash((ObjectNode)raw),List.copyOf(refs)));
      }
      provenance.add(List.of(key,revision,identity.get("typeCode"),p.at("/lotOccurrence/indices"),p.get("lineageId"),
          p.get("rawObjectRef"),ApiObservation.itemHash((ObjectNode)raw)));
    }
    // The synthetic source emits references from unmatched RAW cells, independently of event.reviews.
    for(var leaf:b.get("include")){
      if(!"VALUE_MAP_V2".equals(str(leaf,"reader")))continue;
      var map=index(b.get("valueMaps"),"valueMapRef").get(str(leaf,"valueMapRef"));
      var codes=index(map.at("/definition/entries"),"code");
      String field=str(leaf,"field");
      var unresolved=new TreeSet<String>();
      Input first=null;
      for(var input:all){
        if(!input.payload().at("/lotOccurrence/node").equals(leaf.at("/target/node")))continue;
        var cell=input.raw().at("/properties"+field);
        if(LotValues.missing(cell))continue;
        String code=ValueWhitespace.trim(cell.asText());
        if(codes.containsKey(code))continue;
        unresolved.add(code);
        if(first==null)first=input;
      }
      if(first!=null)reviewSources.put(field,List.of("synthetic:raw",str(first.payload(),"rawObjectRef"),
          hash(first.raw().at("/properties"+field)),"synthetic:distinct",hash(unresolved)));
    }
    event.put("handoffsHash",hash(manifest.values())).put("outcomeHash",unsigned(event,"outcomeHash"));
    var metrics=new ArrayList<List<Object>>();
    event.get("measures").forEach(m->metrics.add(Arrays.asList(str(m,"field"),null,m)));
    var rules=new ArrayList<RuleMeasure>();
    for(var rule:b.get("obligations"))if("INGESTION".equals(str(rule,"owner"))){
      for(var field:rule.path("fields")){
        var value=measured.get(field.textValue()).get("coverage").deepCopy();
        rules.add(new RuleMeasure(field.textValue(),hash(rule),value));
        metrics.add(List.of(field.textValue(),hash(rule),value));
      }
    }
    metrics.sort(Comparator.comparing((List<Object> m)->m.getFirst().toString())
        .thenComparing(m->Objects.toString(m.get(1),"")));
    var owner=JSON.createObjectNode().put("profileHash",profile.profileHash()).put("scopeId",profile.scopeId().toString())
        .put("sequenceNo",event.at("/lot/sequenceNo").asInt()).put("baseVisibleHash",event.at("/lot/baseVisibleHash").asText())
        .put("mode",rebuild?"REBUILT":"FULL_SNAPSHOT").put("status","COMPLETE")
        .put("handoffsHash",str(event,"handoffsHash")).put("outcomeHash",str(event,"outcomeHash"))
        .put("rowsHash",hash(rows)).put("tombstonesHash",hash(deleted)).put("measuresHash",hash(metrics))
        .put("coverageHash",hash(coverage)).put("coverageProofHash",hash(proofs)).put("lineageHash",hash(provenance))
        .put("reviewSourcesHash",hash(reviewSources));
    if(!rebuild)owner.put("snapshotGeneration",profile.snapshotGeneration()).put("snapshotAt",profile.snapshotAt());
    return new Run(event,inputs,owner,rules,proofs);
  }
}
