package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequest;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateEncodingException;
import java.security.cert.X509Certificate;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
public class RuntimeIntakeAuthorization {
  private final String tenant;
  private final String ingestionWorkload;
  @Value("${ouf.udp.onboarding-workload:}") String onboardingWorkload="";
  @Value("${ouf.udp.authorization-workload:}") String authorizationWorkload="";
  @Value("${ouf.udp.iam.issuer:}") String issuer="";
  @Value("${ouf.udp.iam.audience:}") String audience="";
  @Value("${ouf.udp.deferred-visibility.periodic-onboarding-certificate-sha256:}") String onboardingCertificate="";
  @Value("${ouf.udp.deferred-visibility.periodic-authorization-certificate-sha256:}") String authorizationCertificate="";
  @Value("${ouf.udp.deferred-visibility.periodic-ingestion-certificate-sha256:}") String ingestionCertificate="";

  @Value("${ouf.udp.execution.gateway-certificate-sha256:}") String gatewayCertificate="";

  boolean ownerBound(HttpServletRequest request){
    String name="X-OUF-Source-Binding";
    if(request.getHeader(name)==null)return false;
    if(!deferred || !Collections.list(request.getHeaders(name)).equals(List.of("OWNER"))
        || !gatewayCertificate.matches("sha256:[0-9a-f]{64}")
        || !gatewayCertificate.equals(fingerprint(certificate(request))))throw denied();
    return true;
  }

  private void ownerIdentity(HttpServletRequest request,String capability,PrincipalContext principal){
    if(ownerBound(request) && (issuer.isBlank() || audience.isBlank() || !issuer.equals(principal.issuer())
        || !audience.equals(principal.audience()) || !principal.scopes().equals(Set.of(capability))))throw denied();
  }

  void admitPeriodic(HttpServletRequest request,String reader,String capability){
    boolean owner=ownerBound(request);
    if(owner){
      if(!distinct(List.of(onboardingWorkload,authorizationWorkload,ingestionWorkload)))throw denied();
    }else if(!periodicIdentityConfigured())throw denied();
    admit(request,capability);
    String client=switch(reader){
      case "ONBOARDING" -> onboardingWorkload;
      case "AUTHORIZATION" -> authorizationWorkload;
      case "INGESTION" -> ingestionWorkload;
      default -> throw denied();
    };
    String pin=switch(reader){
      case "ONBOARDING" -> onboardingCertificate;
      case "AUTHORIZATION" -> authorizationCertificate;
      default -> ingestionCertificate;
    };
    var principal=OwnerAuthorization.bind(request).principal();
    if(!client.equals(principal.servicePrincipalId()) || !issuer.equals(principal.issuer())
        || !audience.equals(principal.audience()) || !principal.scopes().equals(Set.of(capability))
        || !owner && !pin.equals(fingerprint(certificate(request))))throw denied();
  }

  boolean periodicIdentityConfigured(){
    return !tenant.isBlank() && !issuer.isBlank() && !audience.isBlank()
        && distinct(List.of(onboardingWorkload,authorizationWorkload,ingestionWorkload))
        && distinct(List.of(onboardingCertificate,authorizationCertificate,ingestionCertificate))
        && List.of(onboardingCertificate,authorizationCertificate,ingestionCertificate).stream()
            .allMatch(pin->pin.matches("sha256:[0-9a-f]{64}"));
  }

  boolean periodicTenant(String requestedTenant){return tenant.equals(requestedTenant);}

  private static boolean distinct(List<String> values){
    return values.stream().noneMatch(String::isBlank) && new HashSet<>(values).size()==values.size();
  }

  static String fingerprint(X509Certificate certificate){
    try{
      return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(certificate.getEncoded()));
    }catch(CertificateEncodingException invalid){
      throw denied();
    }catch(NoSuchAlgorithmException unavailable){
      throw new IllegalStateException(unavailable);
    }
  }
  void admitOwner(HttpServletRequest request,String producer,String capability){
    admit(request,capability);
    String expected=switch(producer){
      case "ONBOARDING" -> onboardingWorkload;
      case "AUTHORIZATION" -> authorizationWorkload;
      default -> throw denied();
    };
    var principal=OwnerAuthorization.bind(request).principal();
    if(expected.isBlank() || expected.equals(ingestionWorkload) || onboardingWorkload.equals(authorizationWorkload)
        || !expected.equals(principal.servicePrincipalId()) || !principal.scopes().contains(capability))throw denied();
    certificate(request);
  }
  @Value("${ouf.udp.deferred-visibility.enabled:false}") boolean deferred;

  void admitCodelist(HttpServletRequest request,CodelistExchange route){
    if(route==CodelistExchange.CHECK_U)admitMapping(request);
    else admitIngestion(request,route.scope());
    var principal=OwnerAuthorization.bind(request).principal();
    if(!principal.scopes().equals(Set.of(route.scope())) || onboardingWorkload.equals(ingestionWorkload)
        || ingestionWorkload.equals(authorizationWorkload) || onboardingWorkload.isBlank() || ingestionWorkload.isBlank())
      throw denied();
    currentIdentity(request,OwnerAuthorization.bind(request));
  }

  void admitMapping(HttpServletRequest request){
    admit(request,LotCompatibility.CHECK);
    var principal=OwnerAuthorization.bind(request).principal();
    if(onboardingWorkload.isBlank() || onboardingWorkload.equals(ingestionWorkload) || onboardingWorkload.equals(authorizationWorkload)
        || !onboardingWorkload.equals(principal.servicePrincipalId())
        || !principal.scopes().contains(LotCompatibility.CHECK))throw denied();
    certificate(request);
  }

  private static ResponseStatusException denied(){
    return new ResponseStatusException(HttpStatus.FORBIDDEN,"UDP_RUNTIME_INTAKE_DENIED");
  }
  private static X509Certificate certificate(HttpServletRequest request){
    if(!request.isSecure() || !(request.getAttribute("jakarta.servlet.request.X509Certificate")
        instanceof java.security.cert.X509Certificate[] chain) || chain.length==0 || chain[0]==null)throw denied();
    try{
      chain[0].checkValidity();
      var usages=chain[0].getExtendedKeyUsage();
      if(usages!=null && !usages.contains("1.3.6.1.5.5.7.3.2"))throw denied();
      return chain[0];
    }catch(java.security.cert.CertificateException invalid){throw denied();}
  }
  @org.springframework.beans.factory.annotation.Autowired
  public RuntimeIntakeAuthorization(@Value("${ouf.udp.lake.tenant-id:}") String tenant,
      @Value("${ouf.udp.ingestion-workload:}") String ingestionWorkload){
    this.tenant=tenant; this.ingestionWorkload=ingestionWorkload;
  }
  RuntimeIntakeAuthorization(String tenant){this(tenant,"");}
  String requireOutcomes(HttpServletRequest request,String source,String run){
    admitOutcomes(request);
    return require(request,"udp.candidate.write",source,run);
  }
  void admitOutcomes(HttpServletRequest request){
    if(deferred)admitIngestion(request,"udp.candidate.write");
    else checkWorkload(request,"udp.candidate.write");
  }
  void admitIngestion(HttpServletRequest request,String capability){
    checkWorkload(request,capability);
    certificate(request);
    if(!OwnerAuthorization.bind(request).principal().scopes().contains(capability))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN,"UDP_RUNTIME_INTAKE_DENIED");
  }
  private void checkWorkload(HttpServletRequest request,String capability){
    admit(request,capability);
    if(ingestionWorkload.isBlank() || !ingestionWorkload.equals(OwnerAuthorization.bind(request).principal().servicePrincipalId()))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN,"UDP_RUNTIME_INTAKE_DENIED");
  }
  public void admit(HttpServletRequest request,String capability){
    try{var owner=OwnerAuthorization.bind(request);ownerIdentity(request,capability,owner.principal());if(tenant.isBlank()||!tenant.equals(owner.principal().tenantId())||owner.principal().actorType()!=PrincipalContext.ActorType.SERVICE||!owner.candidates().contains(capability))throw new SecurityException();}
    catch(SecurityException failure){throw authorizationFailure(request,failure);}
  }

  private ResponseStatusException authorizationFailure(HttpServletRequest request,SecurityException failure){
    if(("NO_POLICY_BUNDLE".equals(failure.getMessage()) || "STALE_POLICY_BUNDLE".equals(failure.getMessage()))
        && ownerBound(request))throw PublicationAccessFailure.network();
    return denied();
  }
  static void beforeCommit(Runnable check){
    org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
        new org.springframework.transaction.support.TransactionSynchronization(){
          @Override public void beforeCommit(boolean readOnly){check.run();}
        });
  }

  private static void currentIdentity(HttpServletRequest request,OwnerAuthorization owner){
    var authentication=org.springframework.security.core.context.SecurityContextHolder.getContext().getAuthentication();
    if(!(authentication instanceof UdpIamSecurityConfiguration.TrustedJwtToken bearer)
        || bearer.getPrincipal()!=request.getUserPrincipal())throw denied();
    // ServletAuthorization intentionally pins a request snapshot. Fail closed on policy drift,
    // allowing a refresh of the very same immutable version.
    var engine=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    if(engine==null)throw PublicationAccessFailure.network();
    var active=engine.currentSnapshot().bundle();
    if(!owner.decisionRef().equals(active.bundleId()+":"+active.version()) || !bearer.validAt(java.time.Instant.now()))
      throw denied();
  }

  // Same member and same pinned snapshot that Ingestion verifies (MappingServiceIdentity).
  // An unrelated generic ALLOW cannot stand in for the rule approved by the person.
  private void requireExecutionRule(HttpServletRequest request,String client,String capability){
    String role=client.equals(onboardingWorkload)?"onboarding":client.equals(authorizationWorkload)?"authorization":null;
    if(role==null || onboardingWorkload.equals(authorizationWorkload))throw new SecurityException();
    if(!csvRule(ServletAuthorization.resolve(request).snapshot().bundle(),tenant,role,client,capability,"source"))
      throw new SecurityException();
  }

  /** The member of the closed CSV rule of this tenant, present and valid now. */
  static boolean csvRule(AuthorizationPolicy.PolicyBundle policy,String tenant,String role,String client,
                         String capability,String resourceType){
    String id="csv-execution-v2:"+UUID.nameUUIDFromBytes(tenant.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        +":"+role+":"+capability;
    var now=java.time.Instant.now();
    var constraints=new AuthorizationPolicy.GrantConstraints("ALLOW",null,resourceType,null,
        Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null);
    return policy.grants().stream().anyMatch(rule->id.equals(rule.grantId())
        && tenant.equals(rule.tenantId()) && client.equals(rule.servicePrincipalId())
        && capability.equals(rule.capabilityId()) && rule.subjectId()==null && rule.organizationId()==null
        && !now.isBefore(rule.validFrom()) && now.isBefore(rule.validUntil()) && constraints.equals(rule.constraints()));
  }

  /**
   * A read allowed by an ordinary permission. It also serves practices that ended long ago,
   * so it does not depend on the closed CSV rule, which can be renewed or withdrawn meanwhile.
   */
  String requireGranted(HttpServletRequest request,String capability,String source){
    admit(request,capability);
    try{
      var owner=OwnerAuthorization.bind(request);
      owner.require(capability,new ResourceContext("source",source,tenant,null,Map.of("module","UDP","sourceRef",source)));
      if(ownerBound(request))currentIdentity(request,owner);
      return tenant;
    }catch(SecurityException failure){throw authorizationFailure(request,failure);}
  }

  public String require(HttpServletRequest request,String capability,String source,String run){
    try{
      var owner=OwnerAuthorization.bind(request);
      if(tenant.isBlank()||!tenant.equals(owner.principal().tenantId())||owner.principal().actorType()!=PrincipalContext.ActorType.SERVICE)throw new SecurityException();
      ownerIdentity(request,capability,owner.principal());
      var scope=new LinkedHashMap<String,String>();scope.put("module","UDP");if(source!=null)scope.put("sourceRef",source);if(run!=null)scope.put("jobRef",run);
      boolean bound=ownerBound(request);
      String client=owner.principal().servicePrincipalId(),type="ingestion-intake";
      // The owners' CSV calls carry the closed rule published by Onboarding. Ingestion keeps its own grants.
      boolean rule=bound && !ingestionWorkload.equals(client);
      if(rule){
        if(source==null || source.isBlank())throw new SecurityException();
        requireExecutionRule(request,client,capability);
        type="source";
        scope.put("sourceMode","CSV");
        scope.put("sourceState","APPROVED");
      }
      owner.require(capability,new ResourceContext(type,source,tenant,null,scope));
      // Valid before and after: the approved member covers the instant of the decision too.
      if(rule)requireExecutionRule(request,client,capability);
      if(bound)currentIdentity(request,owner);
      return tenant;
    }catch(SecurityException failure){throw authorizationFailure(request,failure);}
  }
}
