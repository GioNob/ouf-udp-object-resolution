package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequest;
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
  private static void certificate(HttpServletRequest request){
    if(!request.isSecure() || !(request.getAttribute("jakarta.servlet.request.X509Certificate")
        instanceof java.security.cert.X509Certificate[] chain) || chain.length==0 || chain[0]==null)throw denied();
    try{
      chain[0].checkValidity();
      var usages=chain[0].getExtendedKeyUsage();
      if(usages!=null && !usages.contains("1.3.6.1.5.5.7.3.2"))throw denied();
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
    try{var owner=OwnerAuthorization.bind(request);if(tenant.isBlank()||!tenant.equals(owner.principal().tenantId())||owner.principal().actorType()!=PrincipalContext.ActorType.SERVICE||!owner.candidates().contains(capability))throw new SecurityException();}
    catch(SecurityException failure){throw new ResponseStatusException(HttpStatus.FORBIDDEN,"UDP_RUNTIME_INTAKE_DENIED");}
  }
  public String require(HttpServletRequest request,String capability,String source,String run){
    try{
      var owner=OwnerAuthorization.bind(request);
      if(tenant.isBlank()||!tenant.equals(owner.principal().tenantId())||owner.principal().actorType()!=PrincipalContext.ActorType.SERVICE)throw new SecurityException();
      var scope=new LinkedHashMap<String,String>();scope.put("module","UDP");if(source!=null)scope.put("sourceRef",source);if(run!=null)scope.put("jobRef",run);
      owner.require(capability,new ResourceContext("ingestion-intake",source,tenant,null,scope));return tenant;
    }catch(SecurityException failure){throw new ResponseStatusException(HttpStatus.FORBIDDEN,"UDP_RUNTIME_INTAKE_DENIED");}
  }
}
