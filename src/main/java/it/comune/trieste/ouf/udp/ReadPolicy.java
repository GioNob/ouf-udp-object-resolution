package it.comune.trieste.ouf.udp;

import it.comune.trieste.ouf.authorization.*;
import java.time.Clock;
import java.time.Instant;
import java.util.*;

/** Request-local proof. Only a change of bundle or a time boundary requires replay. */
final class ReadPolicy implements Runnable {
  static final class Denied extends SecurityException {
    static final String CODE="UDP_READ_NOT_AUTHORIZED";
  }
  private ObjectSearchReceiptFilter.Route route;
  private Need admission;
  String version(){return pinned.sha256();}
  boolean mediated(){return route!=null;}

  void admission(ObjectSearchReceiptFilter.Route route){
    this.route=route;
    // Scoped reads admit candidates only. Their grants apply to individual sources and columns.
    if(!route.scoped()){
      admission=new Need(route.requiredScopes,new ResourceContext("capability",null,principal.tenantId(),null,Map.of()),null);
      needs.add(admission);
    }
  }
  private record Need(Set<String> capabilities,ResourceContext resource,String detail){}
  private final Set<Need> needs=new LinkedHashSet<>();
  private final LocalAuthorization engine;
  private final PrincipalContext principal;
  private final LocalAuthorization.PolicySnapshot pinned;
  private final Clock clock;
  private final Instant started;

  ReadPolicy(LocalAuthorization engine,PrincipalContext principal,LocalAuthorization.PolicySnapshot pinned){
    this(engine,principal,pinned,Clock.systemUTC());
  }

  ReadPolicy(LocalAuthorization engine,PrincipalContext principal,LocalAuthorization.PolicySnapshot pinned,Clock clock){
    this.clock=clock;
    this.started=clock.instant();
    this.engine=engine;
    this.principal=principal;
    this.pinned=pinned;
  }

  void granted(Set<String> capabilities,ResourceContext resource,String detail){
    needs.add(new Need(capabilities,resource,detail));
  }

  // A grant can expire, or a future DENY become active, without a new bundle.
  private boolean stable(LocalAuthorization.PolicySnapshot policy,Instant from){
    var now=clock.instant();
    if(now.isBefore(from))return false;
    var authenticated=principal.claims()==null?null:principal.claims().authenticatedAt();
    if(crossed(authenticated,from,now))return false;
    for(var grant:policy.bundle().grants()){
      if(!principal.tenantId().equals(grant.tenantId()) || grant.subjectId()!=null && !grant.subjectId().isBlank()
          && !grant.subjectId().equals(principal.subjectId()))continue;
      if(crossed(grant.validFrom(),from,now)||crossed(grant.validUntil(),from,now))return false;
      var constraints=grant.constraints();
      if(authenticated!=null && constraints!=null && constraints.maxAuthenticationAgeSeconds()!=null
          && crossed(authenticated.plusSeconds(constraints.maxAuthenticationAgeSeconds()),from,now))return false;
    }
    return true;
  }
  private static boolean crossed(Instant boundary,Instant from,Instant now){
    return boundary!=null && boundary.isAfter(from) && !boundary.isAfter(now);
  }

  @Override public void run(){
    Need refused=null;
    boolean lostAdmission=false;
    try{
      var current=RuntimeIntakeAuthorization.activePolicy(engine);
      if(current.sha256().equals(pinned.sha256()) && stable(current,started))return;
      var since=clock.instant();
      long startNanos=System.nanoTime();
      var operations=new HashMap<String,String>();
      var candidates=new HashSet<String>();
      for(var c:current.bundle().capabilities()){
        operations.put(c.capabilityId(),c.operation());
        // Repeat OwnerAuthorization.candidates against the new snapshot, even for an empty answer.
        if(route!=null && route.scoped() && c.allowedActors().contains(principal.actorType())
            && principal.scopes().contains(c.requiredScope()))candidates.add(c.capabilityId());
      }
      lostAdmission=route!=null && route.scoped() && !candidates.containsAll(route.requiredScopes);
      outer:for(var need:needs){
        if(System.nanoTime()-startNanos>=1_000_000_000L)throw unavailable();
        for(String cap:need.capabilities){
          var decision=engine.evaluate(current,principal,need.resource,cap,operations.getOrDefault(cap,"UNDECLARED"));
          if(!decision.allowed() || need.detail!=null && !need.detail.equals(decision.permittedDetailLevel())){
            refused=need;
            break outer;
          }
        }
      }
      if(!current.sha256().equals(RuntimeIntakeAuthorization.activePolicy(engine).sha256()) || !stable(current,since))
        throw unavailable();
    }catch(RuntimeException unverified){throw unavailable();}
    if(lostAdmission || refused!=null && refused==admission)throw route.denial();
    if(refused!=null)throw LotServing.invisible();
  }

  static org.springframework.web.server.ResponseStatusException unavailable(){
    return LotServing.policyUnavailable("UDP_POLICY_UNAVAILABLE");
  }
}
