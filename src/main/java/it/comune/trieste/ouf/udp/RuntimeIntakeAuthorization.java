package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequest;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateException;
import java.nio.charset.StandardCharsets;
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
    var principal=admittedPrincipal(request,capability);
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
    if(owner && "INGESTION".equals(reader))admitCsvIngestion(request,principal);
    else if(!client.equals(principal.servicePrincipalId()))throw denied();
    if(!issuer.equals(principal.issuer())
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

  // ouf.tls-identity.v1 on the TLS-authenticated leaf. Keep the existing pin prefix.
  static String fingerprint(X509Certificate certificate){
    try{
      String identity=null;
      var names=certificate.getSubjectAlternativeNames();
      if(names!=null)for(var name:names){
        if(!Integer.valueOf(6).equals(name.get(0)) || !(name.get(1) instanceof String uri)
            || !uri.startsWith("spiffe://"))continue;
        if(identity!=null || !uri.matches("spiffe://[a-z0-9]([a-z0-9.-]{0,251}[a-z0-9])?/ouf/[a-z0-9][a-z0-9-]{0,62}"))
          throw denied();
        identity=uri;
      }
      byte[] bytes=identity==null?certificate.getEncoded():identity.getBytes(StandardCharsets.US_ASCII);
      return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }catch(CertificateException invalid){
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
    verifiablePolicy(request);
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
    var principal=checkWorkload(request,capability);
    certificate(request);
    if(!principal.scopes().contains(capability))throw denied();
  }
  private PrincipalContext checkWorkload(HttpServletRequest request,String capability){
    var principal=admittedPrincipal(request,capability);
    if(ownerBound(request))admitCsvIngestion(request,principal);
    else if(ingestionWorkload.isBlank() || !ingestionWorkload.equals(principal.servicePrincipalId()))throw denied();
    return principal;
  }

  private void admitCsvIngestion(HttpServletRequest request,PrincipalContext principal){
    try{
      var active=activePolicy(engine(request));
      requireIngestionRole(active.bundle(),principal.servicePrincipalId());
    }catch(SecurityException failure){throw authorizationFailure(request,failure);}
  }

  private void requireIngestionRole(AuthorizationPolicy.PolicyBundle active,String client){
    if(onboardingWorkload.equals(client) || authorizationWorkload.equals(client)
        || !mappingReader(active,tenant,"ingestion",client))throw denied();
  }
  public void admit(HttpServletRequest request,String capability){
    admittedPrincipal(request,capability);
  }

  private PrincipalContext admittedPrincipal(HttpServletRequest request,String capability){
    try{
      var owner=OwnerAuthorization.bind(request);
      var principal=owner.principal();
      ownerIdentity(request,capability,principal);
      if(tenant.isBlank() || !tenant.equals(principal.tenantId()) || principal.actorType()!=PrincipalContext.ActorType.SERVICE
          || !owner.candidates().contains(capability))throw denied();
      return principal;
    }catch(SecurityException failure){throw authorizationFailure(request,failure);}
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

  private static LocalAuthorization engine(HttpServletRequest request){
    if(request.getServletContext().getAttribute(ServletAuthorization.RUNTIME) instanceof LocalAuthorization engine)
      return engine;
    throw new SecurityException("NO_POLICY_BUNDLE");
  }

  // A failed refresh may leave a still unexpired copy installed. It cannot prove a current role.
  static LocalAuthorization.PolicySnapshot activePolicy(LocalAuthorization engine){
    if(engine==null)throw new SecurityException("NO_POLICY_BUNDLE");
    var snapshot=engine.currentSnapshot();
    var health=engine.health();
    if(snapshot==null || health==null || !health.ready() || health.lastError()!=null
        || health.version()!=snapshot.bundle().version() || !snapshot.bundle().bundleId().equals(health.bundleId()))
      throw new SecurityException("STALE_POLICY_BUNDLE");
    return snapshot;
  }

  /** The policy of now. When it cannot be verified the caller waits and repeats: this is never a denial. */
  private static AuthorizationPolicy.PolicyBundle verifiablePolicy(HttpServletRequest request){
    try{return activePolicy(engine(request)).bundle();}
    catch(SecurityException unverifiable){throw PublicationAccessFailure.network();}
  }

  private static void currentBearer(HttpServletRequest request){
    var authentication=org.springframework.security.core.context.SecurityContextHolder.getContext().getAuthentication();
    if(!(authentication instanceof UdpIamSecurityConfiguration.TrustedJwtToken bearer)
        || bearer.getPrincipal()!=request.getUserPrincipal() || !bearer.validAt(java.time.Instant.now()))throw denied();
  }

  private static void currentIdentity(HttpServletRequest request,OwnerAuthorization owner){
    currentBearer(request);
    // ServletAuthorization intentionally pins a request snapshot. Fail closed on policy drift,
    // allowing a refresh of the very same immutable version.
    var active=verifiablePolicy(request);
    if(!owner.decisionRef().equals(active.bundleId()+":"+active.version()))throw denied();
  }

  // Re-evaluate the exact operation on the current bundle. A rotation may change its version
  // while keeping this producer authorized. The servlet snapshot alone cannot attest that.
  private void requireCurrentCsv(HttpServletRequest request,PrincipalContext principal,String capability,
                                 ResourceContext resource,String role){
    var engine=engine(request);
    var snapshot=activePolicy(engine);
    var policy=snapshot.bundle();
    var descriptor=policy.capabilities().stream().filter(c->capability.equals(c.capabilityId())).findFirst()
        .orElseThrow(RuntimeIntakeAuthorization::denied);
    if(!engine.evaluate(snapshot,principal,resource,capability,descriptor.operation()).allowed())throw denied();
    if("ingestion".equals(role))requireIngestionRole(policy,principal.servicePrincipalId());
    else if(!csvRule(policy,tenant,role,principal.servicePrincipalId(),capability,"source"))throw denied();
    currentBearer(request);
    if(!snapshot.sha256().equals(activePolicy(engine).sha256()))throw PublicationAccessFailure.network();
  }

  static boolean mappingReader(AuthorizationPolicy.PolicyBundle policy,String tenant,String role,String client){
    String capability="ouf.onboarding.configuration.read";
    if(client==null || client.isBlank() || policy.capabilities().stream().noneMatch(c->
        capability.equals(c.capabilityId()) && c.allowedActors().contains(PrincipalContext.ActorType.SERVICE)))return false;
    String resource="published-configuration";
    if(!csvRule(policy,tenant,role,client,capability,resource))return false;
    String other="udp".equals(role)?"ingestion":"udp";
    if(csvRule(policy,tenant,other,client,capability,resource))return false;
    // The mapping role is tenant-wide. An explicit veto on that service takes precedence.
    var now=java.time.Instant.now();
    return policy.grants().stream().noneMatch(g->tenant.equals(g.tenantId()) && capability.equals(g.capabilityId())
        && client.equals(g.servicePrincipalId()==null?g.subjectId():g.servicePrincipalId())
        && !now.isBefore(g.validFrom()) && now.isBefore(g.validUntil())
        && g.constraints()!=null && "DENY".equals(g.constraints().effect())
        && (g.constraints().resourceType()==null || resource.equals(g.constraints().resourceType())));
  }

  /** The member of the closed CSV rule of this tenant, present and valid now. */
  static boolean csvRule(AuthorizationPolicy.PolicyBundle policy,String tenant,String role,String client,
                         String capability,String resourceType){
    String id="csv-execution-v2:"+UUID.nameUUIDFromBytes(tenant.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        +":"+role+":"+capability;
    var now=java.time.Instant.now();
    var constraints=new AuthorizationPolicy.GrantConstraints("ALLOW",null,resourceType,null,
        Map.of("sourceMode","CSV","sourceState","APPROVED"),null,null,null,null,null);
    boolean reader="published-configuration".equals(resourceType);
    return policy.grants().stream().anyMatch(rule->(id.equals(rule.grantId()) || reader && (id+":2").equals(rule.grantId()))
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
      if(!ownerBound(request)){
        owner.require(capability,new ResourceContext("ingestion-intake",source,tenant,null,scope));
        return tenant;
      }
      String client=owner.principal().servicePrincipalId(),type="ingestion-intake";
      String role=client.equals(onboardingWorkload)?"onboarding":client.equals(authorizationWorkload)?"authorization":"ingestion";
      if(!"ingestion".equals(role)){
        if(source==null || source.isBlank() || onboardingWorkload.equals(authorizationWorkload))throw denied();
        type="source";
        scope.put("sourceMode","CSV");
        scope.put("sourceState","APPROVED");
      }
      requireCurrentCsv(request,owner.principal(),capability,new ResourceContext(type,source,tenant,null,scope),role);
      return tenant;
    }catch(SecurityException failure){throw authorizationFailure(request,failure);}
  }
}
