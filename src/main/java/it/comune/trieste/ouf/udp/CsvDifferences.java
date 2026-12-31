package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.CsvComparison.*;
import com.fasterxml.jackson.databind.JsonNode;
import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.security.*;
import java.time.Clock;
import java.util.*;
import org.springframework.core.env.Environment;

/** A page proof lives only for this request. The service request keeps its own principal. */
final class CsvDifferences {
  static final String HEADER="X-OUF-UDP-Csv-Differences-Receipt";
  static final String PATH="/api/internal/v1/udp/csv-version/differences";
  static final String PREPARE="ouf.managed-source.onboarding.review.prepare";
  static final String READ="urban.object.read";
  private static final String UUID_PATTERN="[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}";
  private static final String DENIED="CSV_AUTHORITY";

  private static String text(JsonNode doc,String key,int limit){
    var n=doc.path(key);
    require(n.isTextual() && !n.textValue().isBlank() && n.textValue().length()<=limit
        && n.textValue().chars().noneMatch(Character::isISOControl),DENIED);
    return n.textValue();
  }
  private static String ref(JsonNode doc,String key){
    String value=text(doc,key,512);
    require(value.codePoints().noneMatch(c->Character.isWhitespace(c)||Character.isSpaceChar(c)),DENIED);
    return value;
  }
  private static Set<String> words(JsonNode doc,String key,boolean roles){
    if(roles && "".equals(doc.path(key).textValue()))return Set.of();
    var values=new HashSet<String>();
    for(String word:text(doc,key,roles?16384:8192).split(" ",-1))
      require(!word.isEmpty() && values.add(word) && word.codePoints().noneMatch(Character::isSpaceChar),DENIED);
    require(!roles || values.size()<=32,DENIED);
    return values;
  }
  private static long number(JsonNode doc,String key){
    var n=doc.path(key);
    require(n.isIntegralNumber() && n.canConvertToLong() && n.longValue()>=0 && n.longValue()<=9007199254740991L,DENIED);
    return n.longValue();
  }

  record Proof(PrincipalContext principal,String correlation,JsonNode binding,long issued,long expires,Clock clock){
    void fresh(){
      long now=clock.instant().getEpochSecond();
      require(issued<=now && now<expires,DENIED);
    }
    void check(JsonNode start,JsonNode page,ServingAuthorizationContext viewer,LotServing lots){
      fresh();
      require(principal.tenantId().equals(start.path("tenant").textValue()),DENIED);
      for(String key:List.of("sourceId","practiceRef","revision"))
        require(binding.get(key).equals(start.get(key)),DENIED);
      String source=str(start,"sourceId");
      viewer.requireRead(PREPARE,new ResourceContext("source",source,principal.tenantId(),null,
          Map.of("module","UDP","sourceRef",source,"jobRef",str(start,"practiceRef"))));
      if(page==null)return;
      var ids=new LinkedHashSet<UUID>();
      for(var item:page.path("items")){
        var previous=item.path("previous");
        if(previous.isNull() && "NEW".equals(item.path("action").textValue()))continue;
        require(previous.path("linkedIds").isArray(),"CSV_REF");
        ids.add(UUID.fromString(str(previous,"id")));
        for(var linked:previous.path("linkedIds"))ids.add(UUID.fromString(linked.asText()));
      }
      var list=List.copyOf(ids);
      if(!list.isEmpty())require(principal.scopes().contains(READ) && viewer.capabilities().contains(READ),DENIED);
      for(int i=0;i<list.size();i+=32){
        var batch=list.subList(i,Math.min(list.size(),i+32));
        var remaining=new HashSet<>(batch);
        for(var row:lots.linkRows(" and urban_object_id=any(:ids) and source_id=:source",viewer,
            q->q.param("ids",batch.toArray(UUID[]::new)).param("source",source))){
          require(remaining.remove(row.get("urban_object_id")) && lots.readableAnchor(row,viewer),DENIED);
        }
        require(remaining.isEmpty(),DENIED);
      }
      viewer.fresh();
      fresh();
    }
    ServingAuthorizationContext viewer(HttpServletRequest request){
      return viewer(request,PREPARE);
    }
    ServingAuthorizationContext viewer(HttpServletRequest request,String capability){
      var trusted=new TrustedPrincipal(principal);
      var human=new HttpServletRequestWrapper(request){
        @Override public Principal getUserPrincipal(){return trusted;}
        @Override public Object getAttribute(String key){
          if(ServletAuthorization.TRUSTED_PRINCIPAL.equals(key))return trusted;
          if(ServletAuthorization.RESOURCE.equals(key))return null;
          return super.getAttribute(key);
        }
      };
      try{
        var engine=(LocalAuthorization)request.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
        var active=RuntimeIntakeAuthorization.activePolicy(engine);
        var owner=OwnerAuthorization.bind(human);
        if(!owner.decisionRef().equals(active.bundle().bundleId()+":"+active.bundle().version())
            || !active.sha256().equals(RuntimeIntakeAuthorization.activePolicy(engine).sha256()))throw new Wait(5);
        var caps=owner.candidates();
        require(caps.contains(capability),DENIED);
        return new ServingAuthorizationContext("HUMAN",principal.subjectId(),principal.tenantId(),caps,Set.of(),
            owner.decisionRef(),correlation,owner,new ReadPolicy(engine,principal,active));
      }catch(SecurityException unavailable){throw new Wait(5);}
    }
    @Override public String toString(){return "CsvDifferences.Proof";}
  }

  static Proof verify(HttpServletRequest request,byte[] bytes,JsonNode query,Environment env,Clock clock){
    return verify(request,bytes,query,env,clock,HEADER,PATH,"udp-csv-differences-owner",PREPARE,null);
  }

  static Proof verify(HttpServletRequest request,byte[] bytes,JsonNode query,Environment env,Clock clock,
                      String header,String path,String purpose,String capability,java.util.function.Predicate<JsonNode> expectedBinding){
    String signed=request.getHeader(header);
    require(signed!=null && signed.length()<=16384 && Collections.list(request.getHeaders(header)).equals(List.of(signed))
        && path.equals(request.getRequestURI()) && "POST".equals(request.getMethod()),DENIED);
    try{
      String prefix="ouf.udp.search.";
      var key=ObjectSearchReceiptFilter.ownerKey(env.getProperty(prefix+"owner-key-file",""));
      var doc=decode(ObjectSearchReceiptFilter.verifiedPayload(signed,"ouf-"+purpose+"-v1.",key,true));
      require(doc.isObject() && doc.size()==20 && number(doc,"v")==1,DENIED);
      var expected=Map.of("purpose",purpose,"method","POST","path",path,"capability",capability,
          "tenant",env.getProperty(prefix+"tenant-id",""),"issuer",env.getProperty(prefix+"issuer",""),
          "audience",env.getProperty(prefix+"audience",""),"workload",env.getProperty("ouf.udp.onboarding-workload",""),
          "requestHash",hash(query).substring(7),
          "bodyHash",HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)));
      for(var e:expected.entrySet())require(e.getValue().equals(text(doc,e.getKey(),e.getKey().equals("tenant")?256:512)),DENIED);
      var binding=doc.path("binding");
      if(expectedBinding!=null)require(expectedBinding.test(binding),DENIED);
      else require(binding.isObject() && binding.size()==5 && ref(binding,"sourceId").matches("csv-"+UUID_PATTERN)
          && ref(binding,"practiceRef").matches(UUID_PATTERN) && number(binding,"revision")>0
          && number(binding,"revision")<=Integer.MAX_VALUE && ref(binding,"comparisonRef").matches(UUID_PATTERN)
          && ref(binding,"comparisonHash").matches("sha256:[0-9a-f]{64}")
          && binding.get("comparisonRef").equals(query.get("comparisonRef"))
          && binding.get("comparisonHash").equals(query.get("comparisonHash")),DENIED);
      var scopes=words(doc,"scope",false);
      require(scopes.contains(capability),DENIED);
      var acr=ref(doc,"acr");
      var principal=new PrincipalContext(ref(doc,"subject"),expected.get("tenant"),PrincipalContext.ActorType.HUMAN,
          ref(doc,"client"),acr,expected.get("issuer"),expected.get("audience"),scopes,
          new PrincipalContext.IdentityClaims(words(doc,"roles",true),acr,Set.of(),null));
      var proof=new Proof(principal,ref(doc,"correlationId"),binding,number(doc,"iat"),number(doc,"exp"),clock);
      require(proof.expires-proof.issued<=30,DENIED);
      proof.fresh();
      return proof;
    }catch(IOException | GeneralSecurityException | ProviderException unavailable){throw new Wait(5);}
    catch(IllegalArgumentException | SecurityException invalid){throw new Refusal(DENIED);}
  }
}
