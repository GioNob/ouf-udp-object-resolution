package it.comune.trieste.ouf.udp;

import java.util.*;
import org.springframework.stereotype.Service;

@Service
public class MaterializationReferenceGate {
  private final HistoricalContractCatalog catalog;
  private final ResolutionRepository jobs;
  private final PublicationDependencyRecovery dependencies;
  public MaterializationReferenceGate(HistoricalContractCatalog catalog,ResolutionRepository jobs,PublicationDependencyRecovery dependencies){
    this.catalog=catalog;this.jobs=jobs;this.dependencies=dependencies;
  }
  public boolean verify(ResolutionRepository.Claim claim){
    if(!dependencies.beforeAttempt(claim))return false;
    HistoricalContractCatalog.Resolution result;
    try{
      Map<String,Object> refs=HandoffIntakeService.object(claim.payload(),"contractRefs");result=catalog.resolve(refs);
    }catch(PublicationAccessFailure failure){
      if(failure.retryable())dependencies.defer(claim,failure);else jobs.quarantine(claim,failure.getMessage());
      return false;
    }catch(SemanticReferenceBatch.Unstable unstable){
      dependencies.defer(claim,PublicationAccessFailure.network());return false;
    }catch(SemanticReferenceFailure failure){reject(claim,failure);return false;
    }catch(IdentityCategory.Rejected|HistoricalContractCatalog.Revoked e){jobs.quarantine(claim,e.getMessage());return false;
    }catch(IllegalArgumentException e){jobs.quarantine(claim,"UDP_REFERENCE_INTEGRITY_CONTRACT_INVALID",ReferenceFailureEvidence.detail(e));return false;}
    catch(IllegalStateException e){
      if(!"UDP_HISTORICAL_BASELINE_INVALID".equals(e.getMessage()) && CodelistRetry.temporary(e))
        dependencies.defer(claim,PublicationAccessFailure.network());
      else jobs.quarantine(claim,"UDP_REFERENCE_INTEGRITY_CATALOG_INVALID",ReferenceFailureEvidence.detail(e));
      return false;
    }
    if(!result.ready()){dependencies.missing(claim,result.missingRefHashes());return false;}
    if(claim.integrityBaselineHash()!=null&&!claim.integrityBaselineHash().equals(result.baselineHash())){jobs.quarantine(claim,"UDP_REFERENCE_INTEGRITY_DRIFT");return false;}
    jobs.integrityPassed(claim,result.baselineHash());return true;
  }
  void reject(ResolutionRepository.Claim claim,SemanticReferenceFailure failure){
    jobs.quarantine(claim,failure.getMessage(),failure.detail);
    org.slf4j.LoggerFactory.getLogger(MaterializationReferenceGate.class).atWarn()
        .addKeyValue("code",failure.getMessage()).addKeyValue("index",failure.detail.get("index"))
        .addKeyValue("semanticId",failure.detail.get("semanticId")).addKeyValue("revisionId",failure.detail.get("revisionId"))
        .log("UDP semantic reference rejected");
  }
  // Resolution effects and completion commit together. The original claim fence also
  // prevents a lost commit reply from requeueing an already applied handoff.
  void executionFailure(ResolutionRepository.Claim claim,RuntimeException failure){
    if(failure instanceof SemanticReferenceBatch.Unstable){
      dependencies.defer(claim,PublicationAccessFailure.network());return;
    }
    String code=Objects.toString(failure.getMessage(),"UDP_RESOLUTION_FAILED");
    if("UDP_RESOLUTION_LEASE_LOST".equals(code))return;
    if(failure instanceof SecurityException || !CodelistRetry.temporary(failure)
        || Set.of("UDP_MATERIALIZATION_TYPE_DRIFT","UDP_DELTA_BASE_MISMATCH","UDP_IDENTITY_DECISION_CONFLICT",
            "UDP_IDENTITY_OBSERVATION_CONFLICT","UDP_IDENTITY_EVIDENCE_INVALID","UDP_API_IDENTITY_INCOMPLETE",
            "UDP_SOURCE_BINDING_CHANGED_DURING_RESOLUTION").contains(code)){
      jobs.fail(claim,code);
      return;
    }
    dependencies.defer(claim,PublicationAccessFailure.deferred(LotRetry.retryAfter(failure,java.time.Instant.now())));
  }

  public void profilesReady(ResolutionRepository.Claim claim){if(!dependencies.recovered(claim))throw new IllegalStateException("UDP_RESOLUTION_LEASE_LOST");}
  public void transportFailure(ResolutionRepository.Claim claim,PublicationAccessFailure failure){
    if(failure.retryable())dependencies.defer(claim,failure);else jobs.quarantine(claim,failure.getMessage());
  }
}
