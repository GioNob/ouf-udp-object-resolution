package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import it.comune.trieste.ouf.udp.LotGraph.Contribution;

/** Private synthetic qualification only. No intake, scheduling, cache, final or publication. */
final class LotDeltaGraph {
  record External(String key,UUID urban,String visible){}
  record Profile(String profileHash,UUID scopeId,String epoch,String rendering){
    void validate(){
      check(profileHash.matches("sha256:[a-f0-9]{64}") && !new UUID(0,0).equals(Objects.requireNonNull(scopeId))
          && !epoch.isBlank() && !rendering.isBlank());
    }
  }
  record Base(JsonNode bundle,JsonNode head,JsonNode document,List<Contribution> items,
              Set<String> retired,List<External> external){}
  record Input(JsonNode payload,JsonNode raw){}
  // Owner evidence is supplied separately for each run, never copied from its counterpart.
  record RuleMeasure(String field,String ruleHash,JsonNode value){}
  record Run(JsonNode event,List<Input> inputs,JsonNode evidence,List<RuleMeasure> rules){}
  record Receipt(String status,boolean snapshotRequired,String schemaHash,List<String> differences,
                 List<JsonNode> indexes,List<JsonNode> origins,List<Map<String,String>> comparisons){
    static Receipt held(String reason){
      return new Receipt("HELD",true,null,List.of(reason),List.of(),List.of(),List.of());
    }
  }
  record Result(JsonNode index,JsonNode origin,Map<String,String> checks){}
  private record Row(Contribution root,List<Contribution> items){
    long revision(){return Long.parseLong(str(root.payload().get("sourceIdentity"),"sourceRevision"));}
  }

  private final Base base;
  private final Profile profile;

  LotDeltaGraph(Base base,Profile profile){
    this.base=base;
    this.profile=profile;
  }

  Receipt compare(Run delta,Run snapshot){
    try{
      profile.validate();
      var first=delta.event().get("lot");
      var second=snapshot.event().get("lot");
      var ids=new HashSet<String>();
      for(var lot:List.of(base.head(),first,second))
        for(String field:List.of("lotId","ingestionRunId"))check(ids.add(LotCompatibility.uuid(lot,field)));
      var rebuilt=evaluate(delta,true);
      var full=evaluate(snapshot,false);
      return compare(rebuilt,full,str(base.bundle().get("source"),"schemaHash"));
    }catch(LotGraph.Unresolved relation){
      return Receipt.held(relation.getMessage());
    }catch(RuntimeException invalid){
      return Receipt.held("INVALID_PROOF");
    }
  }

  private static Receipt compare(Result rebuilt,Result full,String schema){
    var diff=new TreeSet<String>();
    diff.addAll(rebuilt.checks().keySet());
    diff.addAll(full.checks().keySet());
    diff.removeIf(key->Objects.equals(rebuilt.checks().get(key),full.checks().get(key)));
    return new Receipt(diff.isEmpty()?"EQUIVALENT":"HELD",!diff.isEmpty(),schema,List.copyOf(diff),
        List.of(rebuilt.index(),full.index()),List.of(rebuilt.origin(),full.origin()),
        List.of(rebuilt.checks(),full.checks()));
  }

  static void bind(JsonNode b,JsonNode head,JsonNode event){
    var lot=event.get("lot");
    check(lot.size()==8 && !LotCompatibility.uuid(lot,"lotId").equals(LotCompatibility.uuid(lot,"ingestionRunId")));
    check("SCHEMA".equals(b.at("/source/mode").asText()) && "ouf.row-model.v2".equals(b.at("/model/contract").asText())
        && "FULL_SNAPSHOT".equals(str(b,"changeRepresentationProfile")) && unsigned(b,"bundleHash").equals(str(b,"bundleHash"))
        && b.get("bundleHash").equals(lot.get("bundleHash")) && b.get("scope").equals(lot.get("scope"))
        && b.at("/model/revision").equals(lot.get("revision")) && b.get("scope").equals(head.get("scope"))
        && LotIntake.Scope.partition(head).equals(LotIntake.Scope.partition(lot)));
    check(head.path("sequenceNo").isIntegralNumber() && head.path("sequenceNo").longValue()>0
        && lot.path("sequenceNo").isIntegralNumber() && lot.path("sequenceNo").longValue()==head.get("sequenceNo").longValue()+1
        && hash(List.of("visible",str(head,"outcomeHash"))).equals(str(head,"visibleHash"))
        && str(head,"visibleHash").equals(str(lot,"baseVisibleHash")));
    check("COMPLETE".equals(str(event,"status")) && unsigned(event,"outcomeHash").equals(str(event,"outcomeHash"))
        && event.path("rows").isIntegralNumber() && event.path("represented").isIntegralNumber()
        && event.path("handoffCount").isIntegralNumber() && event.path("blocks").isArray());
    report(b,event);
  }

  static Contribution verify(JsonNode bundle,JsonNode lot,Input input){
    var p=input.payload();
    var raw=input.raw();
    LotContract.payload(bundle,p);
    check(str(lot,"ingestionRunId").equals(str(p,"ingestionRunId"))
        && lot.at("/scope/sourceId").equals(p.at("/sourceIdentity/sourceId"))
        && lot.at("/scope/bundleRef").equals(p.at("/contractRefs/bundleRef"))
        && (!p.has("tenantId") || lot.at("/scope/tenant").equals(p.get("tenantId"))));
    var observation=p.get("apiObservation");
    String kind=str(observation,"kind");
    if("UPSERT".equals(str(p,"operation")))check(Set.of("EVENT","PRESENCE").contains(kind));
    else check("TOMBSTONE".equals(str(p,"operation")) && Set.of("EVENT","SNAPSHOT_DELETE").contains(kind)
        && "DELETE".equals(str(raw,"op")) && !raw.has("properties") && !p.has("canonicalPayload"));
    if(!"EVENT".equals(kind))check(observation.path("generation").isIntegralNumber()
        && observation.get("generation").longValue()>0 && !str(observation,"snapshotAt").isBlank());
    check(str(p,"rawObjectRef").equals("lake://"+UUID.fromString(str(p,"rawObjectRef").substring(7))));
    LotCompatibility.uuid(p,"lineageId");
    // Only explicit source items. ABSENCE would require a lake proof and is never admitted here.
    var proof=LotOccurrence.verify(bundle,lot,p,raw,null);
    check(raw.path("revision").isIntegralNumber() && raw.get("revision").longValue()<=9007199254740991L);
    return new Contribution(UUID.nameUUIDFromBytes(str(p,"handoffId").getBytes(java.nio.charset.StandardCharsets.UTF_8)),
        p,proof.properties());
  }

  private Map<String,Row> rows(List<Contribution> items){
    var grouped=new TreeMap<Long,List<Contribution>>();
    for(var item:items){
      var obs=item.payload().get("apiObservation");
      check(profile.epoch().equals(str(obs,"epoch")) && profile.rendering().equals(str(obs,"renderedSchemaVersion")));
      grouped.computeIfAbsent(item.position().ordinal(),k->new ArrayList<>()).add(item);
    }
    var rows=new TreeMap<String,Row>();
    for(var group:grouped.values()){
      var roots=group.stream().filter(c->c.position().step()==0 && c.type().equals(str(base.head().get("scope"),"typeCode"))).toList();
      check(roots.size()==1);
      group.sort(Comparator.comparing(Contribution::handoff));
      var root=roots.getFirst();
      check(!root.deleted() || group.size()==1);
      for(var item:group)check(root.payload().at("/sourceIdentity/sourceRevision").equals(item.payload().at("/sourceIdentity/sourceRevision"))
          && root.payload().get("apiObservation").equals(item.payload().get("apiObservation")));
      check(rows.put(root.sourceObject(),new Row(root,group))==null);
    }
    return rows;
  }

  private Map<String,Row> reconstruct(Run run,boolean rebuild){
    var lot=run.event().get("lot");
    var prior=rows(base.items());
    var result=new TreeMap<String,Row>();
    if(rebuild)prior.forEach((key,row)->{if(!row.root().deleted())result.put(key,row);});
    check(run.inputs().size()<=10000 && run.inputs().stream()
        .allMatch(i->LotOccurrence.parse(i.payload()).ordinal()<run.event().path("rows").longValue()));
    var generations=new HashSet<List<JsonNode>>();
    for(var input:run.inputs()){
      var obs=input.payload().get("apiObservation");
      generations.add(List.of(obs.path("generation"),obs.path("snapshotAt")));
    }
    check(generations.size()<=1);
    var incoming=rows(run.inputs().stream().map(input->verify(base.bundle(),lot,input)).toList());
    for(var entry:incoming.entrySet()){
      var key=entry.getKey();
      var row=entry.getValue();
      var old=prior.get(key);
      check(!base.retired().contains(key) && (old==null || !old.root().deleted()));
      if(old==null)check(!row.root().deleted());
      else if(rebuild || row.root().deleted())check(row.revision()>old.revision());
      else check(row.revision()>old.revision() || row.revision()==old.revision()
          && row.root().payload().at("/apiObservation/itemSha256").equals(old.root().payload().at("/apiObservation/itemSha256")));
      result.put(key,row);
    }
    for(var entry:prior.entrySet())if(!entry.getValue().root().deleted())check(result.containsKey(entry.getKey()));
    check(result.size()==run.event().get("represented").longValue());
    return result;
  }

  static JsonNode manifestItem(Contribution c){
    return JSON.valueToTree(Map.of("handoffId",c.handoff(),"lineageId",str(c.payload(),"lineageId"),
        "typeCode",c.type(),"sourceObjectId",c.sourceObject(),"payloadHash",hash(c.payload())));
  }

  private Result evaluate(Run run,boolean rebuild){
    var event=run.event();
    bind(base.bundle(),base.head(),event);
    var rows=reconstruct(run,rebuild);
    var index=JSON.createObjectNode().put("profileHash",profile.profileHash()).put("scopeId",profile.scopeId().toString())
        .put("sequenceNo",event.at("/lot/sequenceNo").longValue()).put("baseVisibleHash",str(base.head(),"visibleHash"))
        .put("mode",rebuild?"REBUILT":"FULL_SNAPSHOT");
    var manifest=new TreeMap<String,JsonNode>();
    var lineages=new HashSet<String>();
    var lineage=new ArrayList<Object>();
    var sourceItems=new TreeMap<String,String>();
    var active=new ArrayList<Object>();
    var tombstones=new ArrayList<Object>();
    var coverage=new ArrayList<Object>();
    var roots=new HashMap<Long,String>();
    var items=new ArrayList<Contribution>();
    var obligations=new TreeSet<String>();
    for(var rule:base.bundle().get("obligations"))obligations.add(hash(rule));
    check(!obligations.isEmpty());
    for(var entry:rows.entrySet()){
      var key=entry.getKey();
      var row=entry.getValue();
      long ordinal=rebuild?roots.size():row.root().position().ordinal();
      sourceItems.put(key,str(row.root().payload().get("apiObservation"),"itemSha256"));
      if(row.root().deleted())tombstones.add(List.of(key,row.revision()));
      else{
        active.add(List.of(key,row.revision(),hash(row.root().record())));
        roots.put(ordinal,key);
      }
      coverage.add(List.of(key,row.revision(),obligations));
      for(var c:row.items()){
        check(manifest.put(c.handoff(),manifestItem(c))==null && lineages.add(str(c.payload(),"lineageId")));
        lineage.add(List.of(key,row.revision(),c.type(),c.position().indices(),str(c.payload(),"lineageId"),
            str(c.payload(),"rawObjectRef"),str(c.payload().get("apiObservation"),"itemSha256")));
        if(!rebuild)items.add(c);
        else if(!c.deleted()){
          // Only the merge needs a fresh ordinal space. Never rewrite a source proof.
          ObjectNode p=c.payload().deepCopy();
          ((ObjectNode)p.get("lotOccurrence")).put("ordinal",ordinal);
          items.add(new Contribution(c.urban(),p,c.record()));
        }
      }
    }
    check(manifest.size()<=10000 && manifest.size()==event.path("handoffCount").longValue()
        && hash(manifest.values()).equals(str(event,"handoffsHash")));
    index.put("rowsHash",hash(active)).put("tombstonesHash",hash(tombstones))
        .put("coverageHash",hash(coverage)).put("measuresHash",measures(run));
    var origin=index.deepCopy().put("status","COMPLETE").put("outcomeHash",str(event,"outcomeHash"))
        .put("handoffsHash",str(event,"handoffsHash")).put("lineageHash",hash(lineage));
    check(hash(origin).equals(hash(run.evidence())));

    // Keep the independent snapshot's event, positions and explicit tombstones as in LotPromotion.prepare.
    ObjectNode view=event.deepCopy();
    if(rebuild)view.put("represented",roots.size()).put("rows",event.get("rows").longValue()-tombstones.size())
        .put("handoffCount",items.size());
    items.sort(Comparator.comparing(Contribution::handoff));
    var graph=new LotGraph(base.bundle(),view,base.document());
    for(var e:base.external())graph.available(e.key(),e.urban(),e.visible());
    graph.prepareIdentities(items);
    var doc=graph.build(items);
    doc.set("datatypes",base.document().get("datatypes"));
    var checks=LotDeltaProjection.project(doc,items.stream().filter(c->!c.deleted()).toList(),roots,base.external());
    checks.put("sourceItems",hash(sourceItems));
    checks.put("anomalies",functional(event.get("anomalies"),"evidenceRef"));
    checks.put("reviews",functional(event.get("reviews"),"lineageId","originalRef","distinctRef"));
    checks.put("results",functional(event.get("results"),"evidenceRef"));
    index.put("graphHash",checks.get("graphHash"));
    index.fields().forEachRemaining(e->{if(!"mode".equals(e.getKey()))checks.put(e.getKey(),e.getValue().asText());});
    for(String field:List.of("excluded","duplicateRows","rows","represented"))checks.put(field,hash(event.get(field)));
    return new Result(index,origin,checks);
  }

  private static String functional(JsonNode items,String... references){
    var digests=new ArrayList<String>();
    for(var item:items){
      ObjectNode value=item.deepCopy();
      value.remove(List.of(references));
      digests.add(hash(value));
    }
    Collections.sort(digests);
    return hash(digests);
  }

  private String measures(Run run){
    var metrics=new TreeMap<String,Map<String,JsonNode>>();
    for(var metric:run.event().get("measures")){
      var byRule=new TreeMap<String,JsonNode>();
      byRule.put("",metric);
      metrics.put(str(metric,"field"),byRule);
    }
    var required=new HashSet<List<String>>();
    for(var rule:base.bundle().get("obligations")){
      if(!"INGESTION".equals(str(rule,"owner")))continue;
      for(var field:rule.path("fields"))required.add(List.of(field.textValue(),hash(rule)));
    }
    for(var measure:run.rules()){
      check(required.remove(List.of(measure.field(),measure.ruleHash())) && !measure.value().isNull());
      metrics.get(measure.field()).put(measure.ruleHash(),measure.value());
    }
    check(required.isEmpty());
    var values=new ArrayList<Object>();
    metrics.forEach((field,byRule)->byRule.forEach((rule,value)->
        values.add(Arrays.asList(field,rule.isEmpty()?null:rule,value))));
    return hash(values);
  }
}
