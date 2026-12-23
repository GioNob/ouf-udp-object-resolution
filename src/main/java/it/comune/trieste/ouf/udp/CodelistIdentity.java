package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.*;

/** A producer-supplied policy never grants authority. There is deliberately no default bean. */
interface CodelistIdentity {
  boolean approved(JsonNode scope,JsonNode policy);

  record Period(JsonNode scope,JsonNode published,JsonNode proof){}

  /** Separate projection over already authorized period proofs. No discovery, writes or transitive closure. */
  static Set<String> periods(CodelistIdentity authority,JsonNode policy,String stable,List<Period> readable){
    if(authority==null || policy==null)return Set.of();
    CodelistV2.schema("identityPolicy",policy);
    var result=new LinkedHashSet<String>();
    for(var period:readable){
      var proof=period.proof();
      if(!policy.equals(period.published().at("/rule/identityPolicy")) || !authority.approved(period.scope(),policy)
          || !proof.path("ruleHash").equals(period.published().path("ruleHash"))
          || !policy.get("predicate").equals(proof.get("stablePredicate"))
          || !policy.get("source").equals(proof.get("stableSource"))
          || !stable.equals(proof.path("stableIri").textValue()))continue;
      CodelistV2.schema("value",proof);
      result.add(str(proof,"iri"));
    }
    return Collections.unmodifiableSet(result);
  }
}
