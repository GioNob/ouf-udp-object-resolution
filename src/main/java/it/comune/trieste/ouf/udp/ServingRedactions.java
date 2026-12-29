package it.comune.trieste.ouf.udp;

import java.util.*;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Keep the private audit even when every candidate was denied. */
final class ServingRedactions {
  private final List<String> resources=new ArrayList<>(),labels=new ArrayList<>();

  void add(String resource,String label){
    resources.add(resource);
    labels.add(label==null?"UNRESOLVED":label);
  }

  void write(JdbcClient db,ServingAuthorizationContext auth,String capability){
    if(resources.isEmpty())return;
    db.sql("""
        insert into ouf_udp.serving_access_audit(audit_id,principal_type,principal_subject,tenant_id,capability,
          resource_ref,classification,outcome,authorization_decision_ref,correlation_id)
        select gen_random_uuid(),:p,:s,:t,:c,r,l,'REDACTED',:d,:x
        from unnest(cast(:resources as text[]),cast(:labels as text[])) denied(r,l)
        """).param("p",auth.principalType()).param("s",auth.subject()).param("t",auth.tenantId())
        .param("c",capability).param("d",auth.decisionRef(capability)).param("x",auth.correlationId())
        .param("resources",resources.toArray(String[]::new)).param("labels",labels.toArray(String[]::new)).update();
  }
}
