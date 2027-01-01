package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Types;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class IdentityGovernanceService {
  private final JdbcClient db;private final ObjectMapper json;private final GovernedIdentityScopeLock identityScope;
  public IdentityGovernanceService(JdbcClient db,ObjectMapper json,GovernedIdentityScopeLock identityScope){this.db=db;this.json=json;this.identityScope=identityScope;}

  @Transactional(readOnly=true) public Map<String,Object> mergeImpact(UUID survivor,UUID merged){requireCompatibleIdentity(survivor,merged);if(survivor.equals(merged))throw new IllegalArgumentException("UDP_MERGE_SAME_OBJECT");Map<String,Object> impact=new LinkedHashMap<>();impact.put("survivorObjectId",survivor);impact.put("mergedObjectId",merged);impact.put("bindingsToMove",count("select count(*) from ouf_udp.source_binding where urban_object_id=:u and state='ACTIVE'",merged));impact.put("propertiesToReevaluate",count("select count(distinct property_iri) from ouf_udp.property_contribution where urban_object_id in(:a,:b)",survivor,merged));impact.put("relationshipsToRepoint",count("select count(*) from ouf_udp.urban_relationship where status='ACTIVE' and (source_object_id=:u or target_object_id=:u)",merged));impact.put("potentialDuplicateEdges",db.sql("select count(*) from ouf_udp.urban_relationship x join ouf_udp.urban_relationship y on y.source_object_id=:s and x.source_object_id=:m and y.relation_iri=x.relation_iri and y.target_object_id=x.target_object_id and y.status='ACTIVE' and x.status='ACTIVE'").param("s",survivor).param("m",merged).query(Long.class).single());impact.put("geometryDistanceMeters",geometryDistance(survivor,merged));impact.put("deprecatedObjectIds",List.of(merged));return impact;}

  @Transactional public Plan planMerge(UUID survivor,UUID merged,TrustedHumanContext actor){actor.require("urban.merge.plan");requireActorScope(survivor,merged,actor);Map<String,Object> proposal=Map.of("survivorObjectId",survivor,"mergedObjectId",merged);return createPlan("MERGE",List.of(survivor,merged),proposal,mergeImpact(survivor,merged),actor);}

  @Transactional public Plan executeMerge(UUID planId,long expectedVersion,String reason,String idempotencyKey,TrustedHumanContext actor){actor.require("urban.object.merge");validateDecision(reason,idempotencyKey);Plan replay=idempotent(planId,idempotencyKey,actor,"MERGE",expectedVersion,reason);if(replay!=null)return replay;Map<String,Object> plan=lockPlan(planId,"MERGE",expectedVersion);Map<String,Object> proposal=read(String.valueOf(plan.get("proposal")));UUID survivor=UUID.fromString(String.valueOf(proposal.get("survivorObjectId"))),merged=UUID.fromString(String.valueOf(proposal.get("mergedObjectId")));lockObjectScopes(List.of(survivor,merged));lockCompatibleIdentity(survivor,merged,actor);
    db.sql("insert into ouf_udp.source_binding_history(history_id,source_id,type_code,source_object_id,previous_urban_object_id,new_urban_object_id,disposition,plan_id) select gen_random_uuid(),source_id,type_code,source_object_id,urban_object_id,:s,'REALLOCATED',:p from ouf_udp.source_binding where urban_object_id=:m and state='ACTIVE'").param("s",survivor).param("p",planId).param("m",merged).update();db.sql("update ouf_udp.source_binding set urban_object_id=:s where urban_object_id=:m and state='ACTIVE'").param("s",survivor).param("m",merged).update();
    db.sql("insert into ouf_udp.merge_property_contribution_link(link_id,plan_id,survivor_object_id,contribution_id) select gen_random_uuid(),:p,:s,contribution_id from ouf_udp.property_contribution where urban_object_id=:m").param("p",planId).param("s",survivor).param("m",merged).update();repointMergeRelationships(planId,survivor,merged);
    db.sql("update ouf_udp.urban_object_record set status='MERGED',redirect_to=:s,revision=revision+1,updated_at=transaction_timestamp() where urban_object_id=:m").param("s",survivor).param("m",merged).update();db.sql("insert into ouf_udp.object_identity_history(history_id,object_id,transition,successor_ids,plan_id,decision_ref) values(gen_random_uuid(),:m,'MERGED',cast(:s as jsonb),:p,:d)").param("m",merged).param("s",write(List.of(survivor))).param("p",planId).param("d",actor.authorizationDecisionRef()).update();finish(planId,expectedVersion,reason,idempotencyKey,actor,"UDP_OBJECT_MERGED");return getPlan(planId);}

  @Transactional(readOnly=true) public Map<String,Object> splitImpact(UUID original,List<UUID> successors,Map<String,String> allocations){
    return splitImpact(original,successors,allocations,null);
  }
  private Map<String,Object> splitImpact(UUID original,List<UUID> successors,Map<String,String> allocations,TrustedHumanContext actor){
    if(successors.size()<2||new HashSet<>(successors).size()!=successors.size())throw new IllegalArgumentException("UDP_SPLIT_SUCCESSORS_INVALID");
    requireSplitScope(original,successors,actor);
    // Match the bindings executeSplit actually visits. Old allocations have no effect.
    List<String> bindings=db.sql("""
        select source_id||'|'||type_code||'|'||source_object_id from ouf_udp.source_binding
        where urban_object_id=:u and state='ACTIVE' order by 1
        """).param("u",original).query(String.class).list();
    if(!allocations.keySet().containsAll(bindings))throw new IllegalArgumentException("UDP_SPLIT_BINDING_ALLOCATION_INCOMPLETE");
    for(String value:allocations.values())if(!"UNRESOLVED".equals(value)&&successors.stream().noneMatch(x->x.toString().equals(value)))
      throw new IllegalArgumentException("UDP_SPLIT_ALLOCATION_TARGET_INVALID");
    Map<String,Object> impact=new LinkedHashMap<>();
    impact.put("originalObjectId",original);
    impact.put("successorObjectIds",successors);
    impact.put("bindings",bindings.size());
    impact.put("unresolvedBindings",bindings.stream().map(allocations::get).filter("UNRESOLVED"::equals).count());
    impact.put("relationshipsRequiringReview",count("select count(*) from ouf_udp.urban_relationship where status='ACTIVE' and (source_object_id=:u or target_object_id=:u)",original));
    impact.put("propertyCopyPolicy","RECOMPUTE_FROM_CONTRIBUTIONS");
    impact.put("edgePolicy","REVIEW_REQUIRED_NO_AUTOMATIC_DUPLICATION");
    return impact;
  }

  @Transactional public Plan planSplit(UUID original,List<UUID> successors,Map<String,String> allocations,TrustedHumanContext actor){actor.require("urban.split.plan");Map<String,Object> proposal=new LinkedHashMap<>();proposal.put("originalObjectId",original);proposal.put("successorObjectIds",successors);proposal.put("bindingAllocations",allocations);return createPlan("SPLIT",concat(original,successors),proposal,splitImpact(original,successors,allocations,actor),actor);}

  @Transactional public Plan executeSplit(UUID planId,long expectedVersion,String reason,String idempotencyKey,TrustedHumanContext actor){actor.require("urban.object.split");validateDecision(reason,idempotencyKey);Plan replay=idempotent(planId,idempotencyKey,actor,"SPLIT",expectedVersion,reason);if(replay!=null)return replay;Map<String,Object> plan=lockPlan(planId,"SPLIT",expectedVersion);Map<String,Object> proposal=read(String.valueOf(plan.get("proposal")));UUID original=UUID.fromString(String.valueOf(proposal.get("originalObjectId")));List<UUID> successors=((List<?>)proposal.get("successorObjectIds")).stream().map(x->UUID.fromString(String.valueOf(x))).toList();Map<String,String> allocations=stringMap(proposal.get("bindingAllocations"));lockObjectScopes(concat(original,successors));splitImpact(original,successors,allocations,actor);
    List<Map<String,Object>> bindings=db.sql("select source_id,type_code,source_object_id,urban_object_id from ouf_udp.source_binding where urban_object_id=:u and state='ACTIVE' for update").param("u",original).query().listOfRows();for(var b:bindings){String key=b.get("source_id")+"|"+b.get("type_code")+"|"+b.get("source_object_id"),choice=allocations.get(key);if("UNRESOLVED".equals(choice)){history(b,null,"UNRESOLVED",planId);db.sql("update ouf_udp.source_binding set state='UNRESOLVED' where source_id=:s and type_code=:c and source_object_id=:o").param("s",b.get("source_id")).param("c",b.get("type_code")).param("o",b.get("source_object_id")).update();db.sql("insert into ouf_udp.split_resolution_issue(issue_id,plan_id,issue_type,resource_ref,evidence_json) values(gen_random_uuid(),:p,'BINDING_UNRESOLVED',:r,cast(:e as jsonb))").param("p",planId).param("r","source-binding://"+key).param("e",write(Map.of("previousObjectId",original))).update();}else{UUID target=UUID.fromString(choice);history(b,target,"REALLOCATED",planId);db.sql("update ouf_udp.source_binding set urban_object_id=:t where source_id=:s and type_code=:c and source_object_id=:o").param("t",target).param("s",b.get("source_id")).param("c",b.get("type_code")).param("o",b.get("source_object_id")).update();}}
    List<Map<String,Object>> edges=db.sql("select relationship_id,source_object_id,target_object_id,relation_iri from ouf_udp.urban_relationship where status='ACTIVE' and (source_object_id=:u or target_object_id=:u)").param("u",original).query().listOfRows();for(var e:edges){db.sql("insert into ouf_udp.relationship_identity_history(history_id,relationship_id,previous_source_object_id,previous_target_object_id,disposition,plan_id) values(gen_random_uuid(),:r,:s,:t,'REVIEW_REQUIRED',:p)").param("r",e.get("relationship_id")).param("s",e.get("source_object_id")).param("t",e.get("target_object_id")).param("p",planId).update();db.sql("insert into ouf_udp.split_resolution_issue(issue_id,plan_id,issue_type,resource_ref,evidence_json) values(gen_random_uuid(),:p,'RELATIONSHIP_REVIEW_REQUIRED',:r,cast(:e as jsonb))").param("p",planId).param("r","relationship://"+e.get("relationship_id")).param("e",write(Map.of("relationIri",e.get("relation_iri"),"successorCandidates",successors))).update();}
    db.sql("update ouf_udp.urban_object_record set status='SPLIT',revision=revision+1,updated_at=transaction_timestamp() where urban_object_id=:u").param("u",original).update();db.sql("insert into ouf_udp.object_identity_history(history_id,object_id,transition,successor_ids,plan_id,decision_ref) values(gen_random_uuid(),:u,'SPLIT',cast(:s as jsonb),:p,:d)").param("u",original).param("s",write(successors)).param("p",planId).param("d",actor.authorizationDecisionRef()).update();finish(planId,expectedVersion,reason,idempotencyKey,actor,"UDP_OBJECT_SPLIT");return getPlan(planId);}

  @Transactional public void decideResolutionIssue(UUID issueId,long expectedVersion,String action,String reason,UUID target,TrustedHumanContext actor){
    actor.require("resolution.match.approve");
    if(reason!=null&&reason.length()>1000)throw new IllegalArgumentException("UDP_REASON_TOO_LONG");
    reason=reason==null?"":reason.strip();
    boolean approve="APPROVE".equals(action),create="CREATE_NEW".equals(action);
    boolean reevaluate="REEVALUATE".equals(action);
    if(!approve&&!create&&!reevaluate&&!"DISMISS".equals(action))throw new IllegalArgumentException("UDP_ISSUE_ACTION_INVALID");
    Map<String,Object> issue=db.sql("select i.handoff_id,i.tenant_id,i.reevaluation_pending,i.reason_code,i.candidate_refs::text candidates,i.evidence_refs::text evidence,d.strategy_id,d.evidence_refs::text legacy_evidence,h.source_id,h.type_code,h.source_object_id from ouf_udp.resolution_issue i join ouf_udp.resolution_decision d on d.resolution_decision_id=i.resolution_decision_id join ouf_udp.handoff_intake h on h.handoff_id=i.handoff_id where i.issue_id=:i and i.state='OPEN' and i.version=:v for update of i")
        .param("i",issueId).param("v",expectedVersion).query().listOfRows().stream().findFirst()
        .orElseThrow(()->new ResponseStatusException(HttpStatus.CONFLICT,"UDP_ISSUE_VERSION_CONFLICT"));
    if(!actor.tenantId().equals(issue.get("tenant_id")))
      throw new SecurityException("UDP_REVIEW_TENANT_REQUIRED");
    // A V36 worker may have returned an unfinished reassessment to quarantine.
    // Only the guarded QUARANTINED -> READY transition below can queue it again.
    if(Boolean.TRUE.equals(issue.get("reevaluation_pending"))&&!reevaluate)throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_REVIEW_REEVALUATION_PENDING");
    if(reevaluate){
      if(target!=null)throw new IllegalArgumentException("UDP_ISSUE_ACTION_INVALID");
      int queued=db.sql("update ouf_udp.materialization_job set state='READY',state_version=state_version+1,safe_failure_code=null,updated_at=transaction_timestamp() where handoff_id=:h and state='QUARANTINED' and safe_failure_code in ('UDP_RESOLUTION_REVIEW_REQUIRED','UDP_IDENTITY_REVIEW_REQUIRED')")
          .param("h",issue.get("handoff_id")).update();
      if(queued!=1)throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_REVIEW_JOB_CHANGED");
      db.sql("update ouf_udp.resolution_issue set reevaluation_pending=true,version=version+1 where issue_id=:i and version=:v")
          .param("i",issueId).param("v",expectedVersion).update();
      audit("REEVALUATE",null,actor,reason,hash(Map.of("issueId",issueId,"version",expectedVersion)));
      return;
    }
    if(approve){
      Object rawCandidates=readAny(String.valueOf(issue.get("candidates")));
      if(target==null||!(rawCandidates instanceof List<?> candidates)
          ||candidates.stream().noneMatch(candidate->target.toString().equals(candidate)))
        throw new IllegalArgumentException("UDP_TARGET_NOT_A_CANDIDATE");
      if("GOVERNED_IDENTITY".equals(issue.get("strategy_id")))verifyGovernedReviewTarget(issue,target);
      else requireIssueScope(issue,target,actor);
      GovernedIdentityScopeLock.lockBinding(db,issue.get("source_id"),issue.get("type_code"),issue.get("source_object_id"));
      int changed=db.sql("insert into ouf_udp.source_binding(source_id,type_code,source_object_id,urban_object_id,first_handoff_id) values(:s,:t,:o,:u,:h) on conflict(source_id,type_code,source_object_id) do update set urban_object_id=excluded.urban_object_id,state='ACTIVE' where source_binding.state='UNRESOLVED' or (source_binding.state='ACTIVE' and source_binding.urban_object_id=excluded.urban_object_id)")
          .param("s",issue.get("source_id")).param("t",issue.get("type_code"))
          .param("o",issue.get("source_object_id")).param("u",target)
          .param("h",issue.get("handoff_id")).update();
      if(changed!=1)throw new IllegalStateException("UDP_BINDING_CONFLICT");
    }
    if(create){
      if(target!=null)
        throw new IllegalArgumentException("UDP_NEW_IDENTITY_DECISION_INVALID");
      if("GOVERNED_IDENTITY".equals(issue.get("strategy_id"))){
        Map<?,?> evidence=governedReviewEvidence(issue);
        identityScope.acquire(String.valueOf(evidence.get("tenantId")),String.valueOf(evidence.get("canonicalClass")));
        if("RESOLUTION_TOO_BROAD".equals(evidence.get("outcome"))||!Boolean.TRUE.equals(evidence.get("complete"))
            ||!currentIdentityCoverage(evidence))
          throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_NEW_IDENTITY_EVIDENCE_STALE");
      }else if(!"UDP_LEGACY_NEW_IDENTITY_AVAILABLE".equals(issue.get("reason_code")))
        throw new IllegalArgumentException("UDP_NEW_IDENTITY_DECISION_INVALID");
      GovernedIdentityScopeLock.lockBinding(db,issue.get("source_id"),issue.get("type_code"),issue.get("source_object_id"));
      if(db.sql("select 1 from ouf_udp.source_binding where source_id=:s and type_code=:t and source_object_id=:o")
          .param("s",issue.get("source_id")).param("t",issue.get("type_code"))
          .param("o",issue.get("source_object_id")).query(Integer.class).optional().isPresent())
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_NEW_IDENTITY_EVIDENCE_STALE");
    }
    String state=approve||create?"RESOLVED":"DISMISSED",decisionAction=approve?"APPROVE_MATCH":create?"CREATE_NEW":"DISMISS";
    String evidence=hash(Map.of("issueId",issueId,"target",Objects.toString(target,"")));
    db.sql("insert into ouf_udp.human_resolution_decision(decision_id,issue_id,action,target_urban_object_id,actor_subject,authorization_decision_ref,reason,evidence_hash) values(gen_random_uuid(),:i,:x,:t,:a,:d,:r,:e)")
        .param("i",issueId).param("x",decisionAction).param("t",target,Types.OTHER)
        .param("a",actor.subject()).param("d",actor.authorizationDecisionRef()).param("r",reason).param("e",evidence).update();
    db.sql("update ouf_udp.resolution_issue set state=:s,version=version+1,resolved_at=transaction_timestamp(),resolved_by_subject=:a,resolution_reason=:r,authorization_decision_ref=:d where issue_id=:i and version=:v")
        .param("s",state).param("a",actor.subject()).param("r",reason)
        .param("d",actor.authorizationDecisionRef()).param("i",issueId).param("v",expectedVersion).update();
    audit(decisionAction,null,actor,reason,evidence);
    if(approve||create)db.sql("update ouf_udp.materialization_job set state='READY',state_version=state_version+1,safe_failure_code=null,updated_at=transaction_timestamp() where handoff_id=:h and state='QUARANTINED' and safe_failure_code in ('UDP_RESOLUTION_REVIEW_REQUIRED','UDP_IDENTITY_REVIEW_REQUIRED')")
        .param("h",issue.get("handoff_id")).update();
  }

  private Map<?,?> governedReviewEvidence(Map<String,Object> issue){
    Object raw=readAny(String.valueOf(issue.get("evidence")));
    var scope=GovernedIdentityScopeLock.Scope.fromReviewEvidence(raw,true);
    if(scope==null||!scope.tenant().equals(issue.get("tenant_id")))
      throw new IllegalStateException("UDP_GOVERNED_REVIEW_SCOPE_MISSING");
    return (Map<?,?>)((List<?>)raw).getFirst();
  }

  private boolean currentIdentityCoverage(Map<?,?> evidence){
    Object observed=evidence.get("coverageRef");
    if(!(observed instanceof String ref)||!ref.startsWith("indexed-snapshot://"))return false;
    String category=(String)evidence.get("categoryIri");
    String current=db.sql(IdentityLookupTables.forCategory(category).sql("select coverage_ref from @lookup@coverage where tenant_id=:tenant and canonical_class=:type and category_iri is not distinct from :category and policy_ref=:policy and policy_version=:version and complete"))
        .param("tenant",evidence.get("tenantId")).param("type",evidence.get("canonicalClass")).param("category",category,Types.VARCHAR)
        .param("policy",evidence.get("policyRef")).param("version",evidence.get("policyVersion"))
        .query(String.class).optional().orElse(null);
    return current!=null&&ref.startsWith("indexed-snapshot://"+current+"/");
  }

  private void lockObjectScopes(Collection<UUID> objects){
    Set<GovernedIdentityScopeLock.Scope> scopes=new HashSet<>();
    db.sql("select tenant_id,canonical_type,category_iri from ouf_udp.urban_object_record where urban_object_id in (:objects)")
        .param("objects",objects).query().listOfRows().forEach(row->scopes.add(GovernedIdentityScopeLock.Scope.object(row)));
    identityScope.acquireAll(scopes);
  }

  private void verifyGovernedReviewTarget(Map<String,Object> issue,UUID target){
    var evidence=governedReviewEvidence(issue);
    String tenant=(String)evidence.get("tenantId"), canonicalClass=(String)evidence.get("canonicalClass");
    String category=(String)evidence.get("categoryIri");
    identityScope.acquire(tenant,canonicalClass,category);
    var rows=db.sql("select category_iri from ouf_udp.urban_object_record where urban_object_id=:u and tenant_id=:tenant and canonical_type=:type and status='ACTIVE'")
        .param("u",target).param("tenant",tenant).param("type",canonicalClass)
        .query().listOfRows();
    if(rows.isEmpty())throw new IllegalStateException("UDP_GOVERNED_TARGET_STALE");
    if(!Objects.equals(category,rows.getFirst().get("category_iri")))
      throw IdentityCategory.mismatch();
    if(!Boolean.TRUE.equals(evidence.get("complete"))||!currentIdentityCoverage(evidence))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_GOVERNED_EVIDENCE_STALE");
    if(target.toString().equals(evidence.get("activeBindingTarget"))){
      if(db.sql("select 1 from ouf_udp.source_binding where source_id=:s and type_code=:t and source_object_id=:o and state='ACTIVE' and urban_object_id=:u for update")
          .param("s",issue.get("source_id")).param("t",issue.get("type_code")).param("o",issue.get("source_object_id"))
          .param("u",target).query(Integer.class).optional().isEmpty())throw new IllegalStateException("UDP_BINDING_CONFLICT");
      return;
    }
    if(!(evidence.get("assessments") instanceof List<?> assessments))
      throw new IllegalStateException("UDP_GOVERNED_EVIDENCE_STALE");
    Map<?,?> selected=null;
    for(Object item:assessments)
      if(item instanceof Map<?,?> assessment&&target.toString().equals(assessment.get("objectId")))
        selected=assessment;
    if(selected==null||!(selected.get("evidence") instanceof List<?> signals)||signals.isEmpty())
      throw new IllegalStateException("UDP_GOVERNED_EVIDENCE_STALE");
    for(Object item:signals){
      if(!(item instanceof Map<?,?> signal)||!(signal.get("signalId") instanceof String property))
        throw new IllegalStateException("UDP_GOVERNED_EVIDENCE_STALE");
      String current=db.sql("select 'contribution://' || p.contribution_id from ouf_udp.urban_object_record o join ouf_udp.property_value p on p.revision_id=o.current_revision_id where o.urban_object_id=:u and p.property_iri=:p")
          .param("u",target).param("p",property).query(String.class).optional().orElse(null);
      if(!Objects.equals(current,signal.get("candidateProvenance")))
        throw new IllegalStateException("UDP_GOVERNED_EVIDENCE_STALE");
    }
  }

  @Transactional(readOnly=true)
  public Map<String,Object> resolveIdentity(UUID id,ServingAuthorizationContext actor){
    actor.require("urban.object.read");
    if(!"HUMAN".equals(actor.principalType()))throw new SecurityException("UDP_HUMAN_REQUIRED");
    var rows=db.sql("""
        select urban_object_id,canonical_type,status,redirect_to,current_revision_id,revision,
          case when status='SPLIT' then (select successor_ids::text from ouf_udp.object_identity_history
            where object_id=:i order by occurred_at desc,history_id limit 1) end successors
        from ouf_udp.urban_object_record where urban_object_id=:i and tenant_id=:tenant
        """).param("i",id).param("tenant",actor.tenantId()).query().listOfRows();
    if(rows.isEmpty() || !readable(rows.getFirst(),actor))throw LotServing.invisible();
    var row=new LinkedHashMap<>(rows.getFirst());
    row.remove("canonical_type");
    var successors=(String)row.remove("successors");
    var linked=new LinkedHashSet<UUID>();
    if(row.get("redirect_to") instanceof UUID target)linked.add(target);
    if("SPLIT".equals(row.get("status"))){
      var ids=successors==null?List.of():(List<?>)readAny(successors);
      for(var value:ids)linked.add(UUID.fromString(value.toString()));
      row.put("successorIds",ids);
    }
    if(!linked.isEmpty()){
      var targets=db.sql("select urban_object_id,canonical_type from ouf_udp.urban_object_record where tenant_id=:tenant and urban_object_id in (:ids)")
          .param("tenant",actor.tenantId()).param("ids",linked).query().listOfRows();
      if(targets.size()!=linked.size() || !targets.stream().allMatch(target->readable(target,actor)))throw LotServing.invisible();
    }
    actor.fresh();
    return row;
  }

  private static boolean readable(Map<String,Object> row,ServingAuthorizationContext actor){
    return actor.permits("urban.object.read","object",row.get("urban_object_id"),"OPEN",
        Map.of("canonicalType",row.get("canonical_type").toString()));
  }
  @Transactional(readOnly=true) public Plan getPlan(UUID id,TrustedHumanContext actor){
    if(actor.tenantId()==null || actor.tenantId().isBlank())throw new SecurityException("UDP_IDENTITY_TENANT_MISMATCH");
    return readPlan(id,actor.tenantId());
  }

  @Transactional(readOnly=true) Plan getPlan(UUID id){return readPlan(id,null);}

  private Plan readPlan(UUID id,String tenant){
    var query=db.sql("""
        select plan_id,action,state,version,impact_json::text impact,proposal_json::text proposal
        from ouf_udp.governance_plan p where plan_id=:i
        """+(tenant==null?"":"""
          and jsonb_array_length(p.subject_object_ids)>0 and not exists(
            select from jsonb_array_elements_text(p.subject_object_ids) s(id)
            left join ouf_udp.urban_object_record o on o.urban_object_id=cast(s.id as uuid)
            where o.tenant_id is distinct from :tenant)
        """)).param("i",id);
    if(tenant!=null)query.param("tenant",tenant);
    return query.query((rs,n)->new Plan(rs.getObject("plan_id",UUID.class),rs.getString("action"),rs.getString("state"),
        rs.getLong("version"),read(rs.getString("impact")),read(rs.getString("proposal")))).optional()
        .orElseThrow(()->new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_PLAN_NOT_FOUND"));
  }
  private Plan createPlan(String action,List<UUID> subjects,Map<String,Object> proposal,Map<String,Object> impact,TrustedHumanContext actor){UUID id=UUID.randomUUID();db.sql("insert into ouf_udp.governance_plan(plan_id,action,subject_object_ids,proposal_json,impact_json,created_by_subject) values(:i,:a,cast(:s as jsonb),cast(:p as jsonb),cast(:m as jsonb),:u)").param("i",id).param("a",action).param("s",write(subjects)).param("p",write(proposal)).param("m",write(impact)).param("u",actor.subject()).update();audit("UDP_"+action+"_PLANNED",id,actor,null,hash(impact));return getPlan(id);}
  private String intent(UUID planId,TrustedHumanContext actor,String action,long version,String reason){
    return hash(List.of(actor.actorType(),actor.subject(),actor.tenantId(),action,planId,version,reason));
  }
  private Plan idempotent(UUID planId,String key,TrustedHumanContext actor,String action,long version,String reason){
    db.sql("select pg_advisory_xact_lock(hashtextextended(:key,0))")
        .param("key","governance:"+key).query().singleRow();
    // V48 stores the same fingerprint in the execution audit. Keep those
    // replays valid after installing db/lot. Older unrelated hashes fail closed.
    var previous=db.sql("""
        select p.plan_id,coalesce(to_jsonb(p)->>'execution_intent',
          (select a.evidence_hash from ouf_udp.governance_audit a
           where a.plan_id=p.plan_id and a.action in ('UDP_OBJECT_MERGED','UDP_OBJECT_SPLIT')
             and a.outcome='ALLOWED')) execution_intent
        from ouf_udp.governance_plan p where p.idempotency_key=:k
        """)
        .param("k",key).query().listOfRows();
    if(previous.isEmpty())return null;
    var row=previous.getFirst();
    if(!planId.equals(row.get("plan_id")) || !intent(planId,actor,action,version,reason).equals(row.get("execution_intent")))
      throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_IDEMPOTENCY_KEY_CONFLICT");
    return getPlan(planId,actor);
  }
  private Map<String,Object> lockPlan(UUID id,String action,long version){List<Map<String,Object>> rows=db.sql("select plan_id,action,state,version,proposal_json::text proposal from ouf_udp.governance_plan where plan_id=:i for update").param("i",id).query().listOfRows();if(rows.isEmpty())throw new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_PLAN_NOT_FOUND");Map<String,Object> p=rows.getFirst();if(!action.equals(p.get("action")))throw new IllegalArgumentException("UDP_PLAN_ACTION_MISMATCH");if(((Number)p.get("version")).longValue()!=version)throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_PLAN_VERSION_CONFLICT");return p;}
  private void finish(UUID id,long version,String reason,String key,TrustedHumanContext actor,String action){
    boolean dedicated=db.sql("""
        select exists(select from pg_attribute where attrelid='ouf_udp.governance_plan'::regclass
          and attname='execution_intent' and not attisdropped)
        """).query(Boolean.class).single();
    String fingerprint=intent(id,actor,"UDP_OBJECT_MERGED".equals(action)?"MERGE":"SPLIT",version,reason);
    var update=db.sql("""
        update ouf_udp.governance_plan set state='EXECUTED',version=version+1,executed_at=transaction_timestamp(),
          decision_ref=:d,reason=:r,idempotency_key=:k%s where plan_id=:i and state='DRAFT' and version=:v
        """.formatted(dedicated?",execution_intent=:intent":""));
    if(dedicated)update=update.param("intent",fingerprint);
    int n=update.param("d",actor.authorizationDecisionRef()).param("r",reason).param("k",key)
        .param("i",id).param("v",version).update();
    if(n!=1)throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_PLAN_VERSION_CONFLICT");
    audit(action,id,actor,reason,dedicated?hash(Map.of("planId",id,"decisionRef",actor.authorizationDecisionRef())):fingerprint);
  }
  private void audit(String action,UUID plan,TrustedHumanContext actor,String reason,String evidence){db.sql("insert into ouf_udp.governance_audit(audit_id,action,outcome,plan_id,actor_type,actor_subject,tenant_id,capability,authorization_decision_ref,reason,correlation_id,evidence_hash) values(gen_random_uuid(),:a,'ALLOWED',:p,:t,:s,:n,:c,:d,:r,:x,:e)").param("a",action).param("p",plan,Types.OTHER).param("t",actor.actorType()).param("s",actor.subject()).param("n",actor.tenantId()).param("c",actor.capabilities().stream().sorted().findFirst().orElse("")).param("d",actor.authorizationDecisionRef()).param("r",reason,Types.VARCHAR).param("x",actor.correlationId()).param("e",evidence).update();}
  private void history(Map<String,Object> b,UUID target,String disposition,UUID plan){db.sql("insert into ouf_udp.source_binding_history(history_id,source_id,type_code,source_object_id,previous_urban_object_id,new_urban_object_id,disposition,plan_id) values(gen_random_uuid(),:s,:t,:o,:p,:n,:d,:i)").param("s",b.get("source_id")).param("t",b.get("type_code")).param("o",b.get("source_object_id")).param("p",b.get("urban_object_id")).param("n",target,Types.OTHER).param("d",disposition).param("i",plan).update();}
  private void repointMergeRelationships(UUID plan,UUID survivor,UUID merged){List<Map<String,Object>> edges=db.sql("select relationship_id,source_object_id,target_object_id,relation_iri from ouf_udp.urban_relationship where status='ACTIVE' and (source_object_id=:m or target_object_id=:m) for update").param("m",merged).query().listOfRows();for(var edge:edges){UUID id=(UUID)edge.get("relationship_id"),oldSource=(UUID)edge.get("source_object_id"),oldTarget=(UUID)edge.get("target_object_id"),newSource=oldSource.equals(merged)?survivor:oldSource,newTarget=oldTarget.equals(merged)?survivor:oldTarget;String disposition;if(newSource.equals(newTarget)){disposition="SUPERSEDED";db.sql("update ouf_udp.urban_relationship set status='SUPERSEDED' where relationship_id=:i").param("i",id).update();db.sql("insert into ouf_udp.merge_resolution_issue(issue_id,plan_id,relationship_id,reason_code,evidence_json) values(gen_random_uuid(),:p,:r,'SELF_LOOP_NOT_ALLOWED',cast(:e as jsonb))").param("p",plan).param("r",id).param("e",write(Map.of("survivorObjectId",survivor,"relationIri",edge.get("relation_iri")))).update();}else{long duplicate=db.sql("select count(*) from ouf_udp.urban_relationship where relationship_id<>:i and source_object_id=:s and relation_iri=:r and target_object_id=:t and status='ACTIVE'").param("i",id).param("s",newSource).param("r",edge.get("relation_iri")).param("t",newTarget).query(Long.class).single();if(duplicate>0){disposition="SUPERSEDED";db.sql("update ouf_udp.urban_relationship set status='SUPERSEDED' where relationship_id=:i").param("i",id).update();}else{disposition="REPOINTED";db.sql("update ouf_udp.urban_relationship set source_object_id=:s,target_object_id=:t where relationship_id=:i").param("s",newSource).param("t",newTarget).param("i",id).update();}}db.sql("insert into ouf_udp.relationship_identity_history(history_id,relationship_id,previous_source_object_id,previous_target_object_id,disposition,plan_id) values(gen_random_uuid(),:r,:s,:t,:d,:p)").param("r",id).param("s",oldSource).param("t",oldTarget).param("d",disposition).param("p",plan).update();}}
  private List<Map<String,Object>> identityScope(UUID a,UUID b,boolean lock){
    if(a.equals(b))throw new IllegalArgumentException("UDP_MERGE_SAME_OBJECT");
    List<Map<String,Object>> rows=db.sql("select urban_object_id,tenant_id,canonical_type,category_iri,status from ouf_udp.urban_object_record where urban_object_id in (:a,:b) order by urban_object_id"+(lock?" for update":"")).param("a",a).param("b",b).query().listOfRows();
    if(rows.size()!=2)throw new IllegalArgumentException("UDP_MERGE_SUBJECTS_INVALID");
    if(rows.stream().anyMatch(v->!"ACTIVE".equals(v.get("status"))))throw new IllegalArgumentException("UDP_OBJECT_NOT_ACTIVE");
    requireSameScope(rows);
    return rows;
  }
  private void requireSplitScope(UUID original,List<UUID> successors,TrustedHumanContext actor){
    Set<UUID> ids=new HashSet<>(successors);
    ids.add(original);
    var rows=db.sql("select tenant_id,canonical_type,category_iri,status from ouf_udp.urban_object_record where urban_object_id in (:ids)")
        .param("ids",ids).query().listOfRows();
    if(rows.size()!=ids.size())throw new ResponseStatusException(HttpStatus.NOT_FOUND,"UDP_OBJECT_NOT_FOUND");
    if(actor!=null)validateActorScope(rows,actor);
    if(rows.stream().anyMatch(row->!"ACTIVE".equals(row.get("status"))))throw new IllegalArgumentException("UDP_OBJECT_NOT_ACTIVE");
    requireSameScope(rows);
  }
  private static void requireSameScope(List<Map<String,Object>> rows){
    var first=GovernedIdentityScopeLock.Scope.object(rows.getFirst());
    for(var row:rows){
      if(!first.tenant().equals(row.get("tenant_id"))||!first.canonicalClass().equals(row.get("canonical_type")))
        throw new IllegalArgumentException("UDP_IDENTITY_SCOPE_MISMATCH");
      if(!Objects.equals(first.categoryIri(),row.get("category_iri")))
        throw IdentityCategory.mismatch();
    }
  }
  private void requireCompatibleIdentity(UUID a,UUID b){identityScope(a,b,false);}
  private void requireActorScope(UUID a,UUID b,TrustedHumanContext actor){validateActorScope(identityScope(a,b,false),actor);}
  private void lockCompatibleIdentity(UUID a,UUID b,TrustedHumanContext actor){validateActorScope(identityScope(a,b,true),actor);}
  private void validateActorScope(List<Map<String,Object>> rows,TrustedHumanContext actor){
    if(actor.tenantId()==null||rows.stream().anyMatch(v->!actor.tenantId().equals(v.get("tenant_id"))))throw new SecurityException("UDP_IDENTITY_TENANT_MISMATCH");
  }
  private void requireIssueScope(Map<String,Object> issue,UUID target,TrustedHumanContext actor){
    Object raw=readAny(String.valueOf(issue.get("legacy_evidence")));
    var scope=GovernedIdentityScopeLock.Scope.fromReviewEvidence(raw,false);
    if(scope==null||!scope.equals(GovernedIdentityScopeLock.Scope.fromReviewEvidence(
        readAny(String.valueOf(issue.get("evidence"))),false)))
      throw new IllegalArgumentException("UDP_RESOLUTION_ISSUE_SCOPE_UNPROVEN");
    String tenant=scope.tenant(),type=scope.canonicalClass(),category=scope.categoryIri();
    if(!tenant.equals(actor.tenantId()))throw new SecurityException("UDP_IDENTITY_TENANT_MISMATCH");
    identityScope.acquire(tenant,type,category);
    GovernedIdentityScopeLock.lockBinding(db,issue.get("source_id"),issue.get("type_code"),issue.get("source_object_id"));
    List<Map<String,Object>> rows=db.sql("select tenant_id,canonical_type,category_iri,status from ouf_udp.urban_object_record where urban_object_id=:t for update").param("t",target).query().listOfRows();
    if(rows.size()!=1||!tenant.equals(rows.getFirst().get("tenant_id"))||!type.equals(rows.getFirst().get("canonical_type"))||!"ACTIVE".equals(rows.getFirst().get("status")))throw new IllegalArgumentException("UDP_RESOLUTION_TARGET_SCOPE_MISMATCH");
    if(!Objects.equals(category,rows.getFirst().get("category_iri")))throw IdentityCategory.mismatch();
  }
  private long count(String sql,UUID a){return db.sql(sql).param("u",a).query(Long.class).single();}private long count(String sql,UUID a,UUID b){return db.sql(sql).param("a",a).param("b",b).query(Long.class).single();}
  private Double geometryDistance(UUID a,UUID b){List<Double> x=db.sql("select ST_Distance(a.geometry::geography,b.geometry::geography) from ouf_udp.urban_geometry_active ac join ouf_udp.urban_geometry a on a.geometry_revision_id=ac.geometry_revision_id join ouf_udp.urban_geometry_active bc on bc.urban_object_id=:b join ouf_udp.urban_geometry b on b.geometry_revision_id=bc.geometry_revision_id where ac.urban_object_id=:a").param("a",a).param("b",b).query(Double.class).list();return x.isEmpty()?null:x.getFirst();}
  private static void validateDecision(String reason,String key){if(reason==null||reason.isBlank())throw new IllegalArgumentException("UDP_REASON_REQUIRED");if(key==null||key.isBlank())throw new IllegalArgumentException("UDP_IDEMPOTENCY_KEY_REQUIRED");}
  private Plan plan(Map<String,Object> p){return getPlan((UUID)p.get("plan_id"));}private static List<UUID> concat(UUID first,List<UUID> rest){List<UUID> out=new ArrayList<>();out.add(first);out.addAll(rest);return out;}
  @SuppressWarnings("unchecked") private Map<String,Object> read(String v){try{return json.readValue(v,new TypeReference<>(){});}catch(Exception e){throw new IllegalStateException(e);}}@SuppressWarnings("unchecked") private static Map<String,String> stringMap(Object v){Map<String,String> out=new LinkedHashMap<>();((Map<String,Object>)v).forEach((k,x)->out.put(k,String.valueOf(x)));return out;}
  private Object readAny(String v){try{return json.readValue(v,Object.class);}catch(Exception e){throw new IllegalStateException(e);}}
  private String write(Object v){try{return json.writeValueAsString(v);}catch(JsonProcessingException e){throw new IllegalArgumentException("UDP_JSON_INVALID",e);}}private String hash(Object v){try{return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(json.writeValueAsBytes(v)));}catch(Exception e){throw new IllegalStateException(e);}}
  public record Plan(UUID planId,String action,String state,long version,Map<String,Object> impact,Map<String,Object> proposal){}
}
