package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

@Component
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class CodelistDelta {
  private final JdbcClient db;
  private final LotContract contract;
  private final HandoffIntakeService intake;
  private final CodelistPendingRepository pending;
  CodelistDelta(JdbcClient db,LotContract contract,HandoffIntakeService intake,CodelistPendingRepository pending){
    this.db=db;this.contract=contract;this.intake=intake;this.pending=pending;
  }

  record Verified(JsonNode bundle,JsonNode payload,JsonNode contexts,CodelistPendingRepository pending){
    void save(UUID urban){pending.delta(bundle,urban,payload,contexts);}
  }
  Verified verify(String tenant,Map<String,Object> payload,UdpPorts.MaterializationProfile profile){
    return verify(tenant,payload,profile,null);
  }
  Verified verify(String tenant,Map<String,Object> payload,UdpPorts.MaterializationProfile profile,CodelistProgress progress){
    var p=JSON.<JsonNode>valueToTree(payload);
    var identity=p.get("sourceIdentity");
    var rows=db.sql("""
        select bundle::text from ouf_udp.lot_profile where tenant_id=:t and source_id=:s and bundle_ref=:r
        and jsonb_path_exists(bundle,'$.include[*].codelist.rule')
        """).param("t",tenant).param("s",str(identity,"sourceId")).param("r",str(p.get("contractRefs"),"bundleRef"))
        .query(String.class).optional();
    if(rows.isEmpty()){check(!p.has("codeResolutions"));return null;}
    var b=read(rows.get());
    check(b.path("changeRepresentationProfile").equals(p.at("/changeRepresentation/mode")));
    if(db.sql("select revoked from ouf_udp.lot_profile where bundle_ref=:r")
        .param("r",str(b.get("scope"),"bundleRef")).query(Boolean.class).single())throw invalid();
    if(progress!=null)progress.before(CodelistPendingRepository.authority(b));
    CodelistPendingRepository.authorize(db,b);
    contract.verifyStoredMapping(b,progress);
    check(!p.has("lotOccurrence") && "SCHEMA".equals(b.at("/source/mode").asText())
        && b.at("/scope/typeCode").equals(identity.get("typeCode"))
        && b.at("/model/catalog/publicationSetId").equals(p.at("/contractRefs/semanticPublicationSetRef")));
    for(var leaf:b.get("include"))if(CodelistValueVerifier.controlled(leaf)){
      String iri=str(leaf.get("target"),"propertyIri");
      check(profile.properties().stream().anyMatch(r->iri.equals(r.propertyIri()) && iri.equals(r.sourceField())
          && r.accessLabel().equals(str(leaf,"dataAccessLabel")) && r.reconciliation()==null));
    }
    var rawCause=new CodelistRetry.Cause(hash(payload.get("rawObjectRef")),"READ_RAW");
    String key=hash(List.of(str(b,"bundleHash"),str(p,"handoffId"),p.get("apiObservation"),
        p.path("codeResolutions").toString(),rawCause.dependency()));
    if(progress!=null){
      progress.before(rawCause);
      var prior=progress.get(key);
      if(prior!=null)return new Verified(b,p,prior,pending);
    }
    JsonNode item;
    try{item=raw(payload,()->{if(progress!=null)progress.before(rawCause);});}
    catch(RuntimeException failure){
      if(failure instanceof CodelistRecoveryStore.LeaseLost || !CodelistRetry.temporary(failure))throw failure;
      var remote=failure instanceof PublicationAccessFailure f?f:PublicationAccessFailure.network();
      throw remote.at(rawCause);
    }
    CodelistPendingService.verify(b,p,item.path("properties"),contract.readers(b));
    var contexts=contexts(b,p,item.path("properties"));
    if(progress!=null)progress.done(key,contexts);
    return new Verified(b,p,contexts,pending);
  }

  // Retain only the verified provenance inputs. SCHEMA fields are JSON pointers.
  static JsonNode contexts(JsonNode bundle,JsonNode payload,JsonNode properties){
    var contexts=JSON.createObjectNode();
    var fields=index(bundle.get("include"),"field");
    for(var entry:payload.path("codeResolutions").properties()){
      var proof=CodelistPendingService.single(entry.getValue());
      var leaf=CodelistPendingService.fieldLeaf(fields,entry.getKey(),proof);
      contexts.set(entry.getKey(),CodelistV2.value(proof)
          ?CodelistPendingService.originals(leaf,properties,List.of(),false,proof)
          :CodelistPendingService.input(leaf,properties,List.of(),false,payload));
    }
    return contexts;
  }

  private JsonNode raw(Map<String,Object> payload,Runnable beforeRead){
    var identity=HandoffIntakeService.object(payload,"sourceIdentity");
    var lake=intake.sourceRaw(payload,identity);
    beforeRead.run();
    var item=intake.lotRaw(lake);
    ApiConflictOccurrences.verifyItem(item,identity,ApiObservation.parse(payload),lake);
    return item;
  }

  void probeRaw(Map<String,Object> payload,CodelistRetry.Cause cause,Runnable beforeRead){
    check(hash(payload.get("rawObjectRef")).equals(cause.dependency()));
    raw(payload,beforeRead);
  }

  void probeArtifact(String digest){contract.codes.probe(digest);}
  void probeCapacity(String tenant,String source){pending.checkCapacity(tenant,source,1);}
}
