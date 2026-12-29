package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.*;
import java.util.*;

/**
 * What every element of a lot must satisfy before its publication, whatever the way it arrived. Computed once from the
 * publication and never modified: the parts of a grouped lot use it together.
 */
final class LotElements {
  final JsonNode bundle,event,columns;
  final Map<String,Object> publication;
  final Map<String,CodelistValueVerifier> readers;
  final boolean csv,classified;
  private final Map<String,UdpPorts.PropertyRule> rules=new HashMap<>();
  private final JsonNode groups,columnAccess,handoffLabels;
  private final Set<String> expectedLabels,edgeLabels=new HashSet<>();
  private final LotContract contract;
  private final CanonicalMaterializer types;
  private final LotPins pins;
  CsvApplication version;

  boolean included(long ordinal,String group){
    return group.equals(groups.path(Math.toIntExact(ordinal)).textValue())
        && "INCLUDE".equals(pins.groups().getOrDefault(group,JSON.missingNode()).path("action").textValue());
  }

  LotGraph graph(LotIndex index){
    var graph=new LotGraph(bundle,event,JSON.createObjectNode(),columns,index);
    graph.versioned=version!=null;
    return graph;
  }

  LotGraph.Contribution resolve(LotGraph.Contribution c){
    return version==null?c:version.apply(c);
  }
  private volatile LotOccurrence.Rows rows;
  private final FrozenContractValidator validator=new FrozenContractValidator(JSON);

  LotElements(JsonNode bundle,JsonNode event,PublishedRuntimeConfiguration.Profiles profiles,JsonNode columns,JsonNode groups,
              LotContract contract,CanonicalMaterializer types){
    this.bundle=bundle;
    this.event=event;
    this.columns=columns;
    this.groups=groups;
    this.contract=contract;
    this.types=types;
    publication=profiles.bundle();
    pins=new LotPins(bundle);
    csv=pins.csv;
    classified=pins.columns;
    for(var rule:profiles.materialization().properties())check(rules.put(rule.propertyIri(),rule)==null);
    JsonNode policies=JSON.valueToTree(publication.get("dataAccessPolicies"));
    // Freeze the exact classification checked for every delivery into the promoted generation.
    columnAccess=classified?CsvColumnAccess.classification(bundle):null;
    expectedLabels=LotContract.expectedLabels(bundle,columnAccess);
    handoffLabels=classified?CsvColumnAccess.handoffLabels(policies,bundle):null;
    if(!classified)for(var node:bundle.get("nodes"))for(var hop:node.get("path")){
      String label=null;
      for(var policy:policies){
        if(!"RELATIONSHIP".equals(policy.path("scope").asText())
            || !hop.get("propertyIri").equals(policy.get("target")))continue;
        check(label==null);
        label=str(policy,"label");
      }
      check(label!=null && Set.of("OPEN","ANONYMOUS").contains(label));
      edgeLabels.add(label);
    }
    readers=contract.readers(bundle);
  }

  /** The delivery alone, before its content is read. */
  void delivery(JsonNode item,JsonNode p,Map<String,Object> payload){
    if(pins.local)contract.storedItem(item);
    check(hash(p).equals(str(item,"payloadHash")));
    LotContract.payload(pins,p,expectedLabels,false);
    if(classified)check(handoffLabels.equals(p.get("dataAccessLabels")));
    else check(index(p.get("dataAccessLabels"),"labelId").keySet().containsAll(edgeLabels));
    PublishedRuntimeConfiguration.verifyExecutionRefs(publication,LotIntake.map(p.get("contractRefs")));
    RowPropertyProvenance.verify(payload,publication);
  }

  /** @param row the stored delivery @param source proves that the record is a row of the approved file */
  LotGraph.Contribution contribution(Map<String,Object> row,JsonNode p,JsonNode record,LakeCatalogRepository.LakeObject raw,Runnable source){
    var lot=event.get("lot");
    var rows=this.rows;
    if(rows==null)this.rows=rows=new LotOccurrence.Rows(lot,bundle);
    var proof=LotOccurrence.verify(pins,rows,lot,p,record,raw);
    if(!readers.isEmpty()){
      LotContract.validatePayload(validator,p);
      CodelistPendingService.verify(pins,p,proof.properties(),readers);
    }
    if(csv){
      source.run();
      var at=LotOccurrence.parse(p);
      LotOccurrence.rowPin(pins,at.group().equals(groups.path((int)at.ordinal()).textValue()));
    }
    LotOccurrence.rowPin(pins,proof.row().equals(row.get("row_ref")) && proof.key().equals(row.get("occurrence_key"))
        && proof.root().equals(row.get("root_id")) && Objects.equals(proof.clock(),row.get("source_clock")));
    return resolve(new LotGraph.Contribution((UUID)row.get("urban_id"),p,proof.properties()));
  }

  void properties(JsonNode object){
    for(var e:object.get("properties").properties()){
      var rule=rules.get(e.getKey());
      check(rule!=null);
      // Local SKOS is proved by the LIST/CONCEPT pair. Exact Points have already
      // passed the geographic range and CRS proof. The v1 converter uses binary64.
      if(!e.getValue().has("localConcept") && !e.getValue().has("geoJson"))property(types,csv,rule,e.getValue());
    }
  }

  static void property(CanonicalMaterializer types,boolean csv,UdpPorts.PropertyRule rule,JsonNode value){
    // LotGraph already matched the cell against its pinned reader. A four-digit local
    // year can cross either calendar boundary by at most one day in UTC.
    String text=value.textValue();
    if(csv && text!=null && (text.startsWith("-0001-12-31T") || text.startsWith("+10000-01-01T"))
        && "datetime".equals(rule.canonicalType().type())){
      try{
        if(!Instant.parse(text).toString().equals(text))throw CanonicalValueType.dataError();
        return;
      }catch(DateTimeException invalid){throw CanonicalValueType.dataError();}
    }
    types.validate(rule,JSON.convertValue(value,Object.class));
  }

  /** The part of a body that is the same for every object. */
  ObjectNode shared(){
    var shared=JSON.createObjectNode();
    if(classified)shared.set("columnAccess",columnAccess);
    var datatypes=shared.putObject("datatypes");
    new TreeMap<>(rules).forEach((iri,rule)->datatypes.put(iri,rule.datatype()));
    return shared;
  }
}
