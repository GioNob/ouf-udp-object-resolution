package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;
import static it.comune.trieste.ouf.udp.ReferenceWire.*;
import org.springframework.jdbc.core.simple.JdbcClient;

import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.HttpServletRequest;
import java.time.*;
import java.util.concurrent.Semaphore;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.env.Environment;
import org.springframework.http.*;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name={"ouf.udp.references.onboarding-enabled","ouf.udp.deferred-visibility.enabled",
    "ouf.udp.references.enabled"},havingValue="true")
final class ReferenceApi {
  static final String PATH="/api/internal/v1/udp/row-model/onboarding/references";
  static final String DOUBTS="/api/udp/v1/governance/references/doubts";
  static final String WRITE="ouf.udp.onboarding.references.write";
  static final String PREVIEW="ouf.udp.onboarding.references.preview";
  private final RuntimeIntakeAuthorization auth;
  private final Environment env;
  private final LotServing lots;
  private final ServingSnapshot snapshots;
  private final ReferenceRules rules;
  private final LotReferenceFeed feed;
  private final ObjectProvider<PublishedRuntimeConfiguration> gateway;
  private final LotWorkerCycle worker=new LotWorkerCycle(ReferenceRules.class);
  private final Semaphore slots=new Semaphore(2);

  ReferenceApi(RuntimeIntakeAuthorization auth,Environment env,LotServing lots,ServingSnapshot snapshots,
               JdbcClient db,TransactionTemplate tx,LotReferenceFeed feed,ObjectProvider<PublishedRuntimeConfiguration> gateway){
    this.auth=auth;
    this.env=env;
    this.lots=lots;
    this.snapshots=snapshots;
    this.rules=new ReferenceRules(db,tx);
    this.feed=feed;
    this.gateway=gateway;
  }

  @Scheduled(fixedDelayString="${ouf.udp.execution.poll-delay-ms:1000}",initialDelayString="${ouf.udp.execution.initial-delay-ms:1000}")
  void tick(){
    worker.run(()->{
      rules.resume();
      rules.db().sql("""
          delete from ouf_udp.reference_list where list_id in
          (select list_id from ouf_udp.reference_list where expires_at<clock_timestamp()-interval '15 minutes'
           order by expires_at limit 64 for update skip locked)
          """).update();
    });
  }

  @PostMapping(path={PATH,PATH+"/lookup",PATH+"/preview",DOUBTS+"/read",DOUBTS+"/decide"},consumes="application/json")
  ResponseEntity<?> receive(HttpServletRequest request){
    if(!slots.tryAcquire())return waiting("INSTALL_WAIT",5);
    try{
      form(request.getQueryString()==null);
      String path=request.getRequestURI();
      boolean lookup=path.equals(PATH+"/lookup"),preview=path.equals(PATH+"/preview");
      boolean governance=path.startsWith(DOUBTS+"/");
      String scope=preview?PREVIEW:WRITE;
      if(!governance){
        need(auth.ownerBound(request),403,AUTH);
        auth.admitOwner(request,"ONBOARDING",scope);
      }
      var bytes=LotControl.boundedBody(request,lookup?4096:ReferenceDoubts.MIB,true);
      var q=decode(bytes);
      var answer=governance?human(request,q,path.endsWith("/decide")):service(request,q,bytes,scope,lookup,preview);
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(answer);
    }catch(ReferenceWire.Error e){
      return e.status==503?waiting(e.getMessage().substring(10),5):rejected(e.status,e.getMessage());
    }catch(CsvComparison.Wait unavailable){return waiting("POLICY_WAIT",5);}
    catch(CsvComparison.Refusal | SecurityException denied){return rejected(403,"REFERENCE_AUTHORITY");}
    catch(PublicationAccessFailure failure){
      if(!failure.retryable())return rejected(403,"REFERENCE_AUTHORITY");
      var due=failure.retryNotBefore();
      return waiting("INSTALL_WAIT",delay(due));
    }catch(ResponseStatusException e){
      int status=e.getStatusCode().value();
      if(status>=500 || status==408 || status==425 || status==429){
        var due=PublicationAccessFailure.readable(e.getHeaders().getFirst(HttpHeaders.RETRY_AFTER),Instant.now());
        return waiting("POLICY_WAIT",delay(due));
      }
      return status==400 || status==413?rejected(status,"REFERENCE_ARGUMENTS"):rejected(403,"REFERENCE_AUTHORITY");
    }catch(IllegalArgumentException malformed){return rejected(400,"REFERENCE_ARGUMENTS");}
    catch(RuntimeException unavailable){return waiting("INSTALL_WAIT",5);}
    finally{slots.release();}
  }

  static long delay(Instant due){
    if(due==null)return 5;
    var duration=Duration.between(Instant.now(),due);
    return duration.getSeconds()+(duration.getNano()==0?0:1);
  }
  static ResponseEntity<?> rejected(int status,String code){
    return ResponseEntity.status(status).cacheControl(CacheControl.noStore()).body(Map.of("status","REJECTED","code",code));
  }
  static ResponseEntity<?> waiting(String code,long seconds){
    long retry=Math.clamp(seconds,5L,86400L);
    return ResponseEntity.status(503).cacheControl(CacheControl.noStore()).header("Retry-After",Long.toString(retry))
        .body(Map.of("status","WAITING","code","REFERENCE_"+code,"retryAfterSeconds",retry));
  }

  private static boolean bindingProof(JsonNode q,boolean preview,JsonNode signed){
    var b=q.get("binding");
    var binding=JSON.createObjectNode();
    for(var k:List.of("sourceId","practiceRef","revision","ruleId",preview?"configurationHash":"expectedVersion"))
      binding.set(k,b.get(k));
    if(!preview)for(var k:List.of("decisionRef","previewHash"))binding.set(k,q.get(k));
    if(!preview && "INSTALL".equals(q.path("action").textValue())){
      var key=signed.path("keyId");
      if(!key.isTextual() || !key.textValue().matches("sha256:[a-f0-9]{64}"))return false;
      binding.set("keyId",key);
    }
    return binding.equals(signed);
  }
  static CsvDifferences.Proof proof(HttpServletRequest request,byte[] bytes,JsonNode q,Environment env,Clock clock,boolean preview){
    return CsvDifferences.verify(request,bytes,q,env,clock,
        preview?"X-OUF-UDP-Reference-Preview-Receipt":"X-OUF-UDP-Reference-Binding-Receipt",
        preview?PATH+"/preview":PATH,preview?"udp-reference-preview-owner":"udp-reference-binding-owner",
        preview?CsvDifferences.PREPARE:ReferenceRules.CONFIG,signed->bindingProof(q,preview,signed));
  }

  private JsonNode service(HttpServletRequest request,JsonNode q,byte[] bytes,String scope,boolean lookup,boolean preview){
    boolean discovery=preview && q.has("contract");
    if(lookup)lookup(q);
    else if(discovery)keys(q);
    else if(preview)ReferencePreview.validate(q);
    else event(q);
    var b=lookup?q:q.get("binding");
    String tenant=str(b,"tenant");
    if(lookup){
      need(auth.periodicTenant(tenant),403,AUTH);
      String source=rules.lookupSource(q);
      need(tenant.equals(auth.require(request,scope,source,null)),403,AUTH);
      return rules.receipt(q,null,true);
    }
    var proof=proof(request,bytes,q,env,Clock.systemUTC(),preview);
    String source=str(proof.binding(),"sourceId"),practice=str(proof.binding(),"practiceRef");
    Runnable service=()->need(tenant.equals(auth.require(request,scope,source,practice)),403,AUTH);
    service.run();
    var capability=preview?CsvDifferences.PREPARE:ReferenceRules.CONFIG;
    var viewer=proof.viewer(request,capability);
    need(tenant.equals(viewer.tenantId()),403,AUTH);
    var resource=new ResourceContext("source",source,tenant,null,Map.of("module","UDP","sourceRef",source,
        "sourceMode","CSV","sourceState","APPROVED","jobRef",practice,"ruleId",str(b,"ruleId"),"revision",b.get("revision").asText()));
    var decision=viewer.decide(capability,resource);
    need(decision.allowed(),403,AUTH);
    viewer.granted(Set.of(capability),resource,null);
    Runnable fresh=()->{service.run();viewer.fresh();proof.fresh();};
    if(discovery){
      var keys=new ReferenceKeys(rules,lots,viewer,PageCursor.configured(env.getProperty("ouf.udp.materialization-recovery.cursor-key","")));
      var answer=ServingSnapshot.read(snapshots,viewer,true,()->keys.read(q));
      fresh.run();
      return answer;
    }
    String keyId=proof.binding().path("keyId").textValue();
    if(!preview){
      var known=rules.receipt(q,viewer.subject(),true,keyId);
      if(known!=null){fresh.run();return known;}
    }
    JsonNode definition=null;
    if(preview || "INSTALL".equals(str(q,"action"))){
      var client=gateway.getIfAvailable();
      need(client!=null,503,"INSTALL_WAIT");
      try{
        definition=client.referenceDefinition(b.get("spec"));
        profile(b.get("spec"),definition);
      }catch(PublicationAccessFailure failure){
        // The point selector has no cursor. Semantic reports a withdrawn revision as a version conflict.
        switch(failure.httpStatus()){
          case 409 -> throw new ReferenceWire.Error(409,"VERSION_CONFLICT");
          case 422 -> throw new ReferenceWire.Error(422,INVALID);
          default -> throw failure;
        }
      }catch(IllegalArgumentException malformed){throw new ReferenceWire.Error(422,INVALID);}
      catch(ReferenceWire.Error e){if(e.status==400)throw new ReferenceWire.Error(422,INVALID);throw e;}
    }
    fresh.run();
    if(preview){
      var previewer=new ReferencePreview(rules,lots,viewer,definition);
      var answer=ServingSnapshot.read(snapshots,viewer,true,()->previewer.evaluate(q));
      fresh.run();
      return answer;
    }
    if(definition!=null){
      var pinned=definition;
      var keys=new ReferenceKeys(rules,lots,viewer,PageCursor.LOCAL);
      var visible=ServingSnapshot.read(snapshots,viewer,true,()->keys.authorizedTargets(b,pinned,keyId));
      fresh.run();
      return rules.accept(q,definition,viewer,decision.decisionRef(),fresh,visible);
    }
    return rules.accept(q,null,viewer,decision.decisionRef(),fresh,null);
  }

  private JsonNode human(HttpServletRequest request,JsonNode q,boolean decide){
    var viewer=ServingApi.context(request);
    need("HUMAN".equals(viewer.principalType()) && auth.periodicTenant(viewer.tenantId()),403,AUTH);
    for(String cap:List.of(ReferenceDoubts.READ,"urban.object.read","urban.relationship.read"))viewer.require(cap);
    if(decide){viewer.require(ReferenceDoubts.DECIDE);viewer.require(ReferenceDoubts.OVERRIDE);command(q);}
    else page(q);
    var engine=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
    Runnable fresh=()->{
      RuntimeIntakeAuthorization.currentBearer(request);
      try{RuntimeIntakeAuthorization.activePolicy(engine);}
      catch(SecurityException unavailable){throw new ReferenceWire.Error(503,"POLICY_WAIT");}
      viewer.fresh();
    };
    fresh.run();
    var doubts=new ReferenceDoubts(rules.db(),lots,feed,viewer);
    var result=ServingSnapshot.read(snapshots,viewer,false,()->{
      RuntimeIntakeAuthorization.beforeCommit(fresh);
      return decide?doubts.decide(q,resource->{
        fresh.run();
        return ReferenceDoubts.scoped(engine.currentSnapshot().bundle(),viewer.owner().principal(),resource);
      }):doubts.readPage(q);
    });
    fresh.run();
    return result;
  }
}
