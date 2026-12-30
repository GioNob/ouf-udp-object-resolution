package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.*;
import it.comune.trieste.ouf.authorization.*;
import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.time.Clock;
import java.util.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.util.ServletRequestPathUtils;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;

/** Only a short-lived, body-bound gateway receipt may install a mediated read principal. */
@Component
public final class ObjectSearchReceiptFilter extends OncePerRequestFilter {
  static final String PATH = "/api/udp/v1/objects/search";
  static final String RELATED_PATH = "/api/udp/v1/objects/related-search";
  static final String HEADER = "X-OUF-UDP-Search-Receipt";
  static final String ACQUISITION_PATH = "/api/udp/v1/operations/acquisition";
  static final String ACQUISITION_HEADER = "X-OUF-UDP-Acquisition-Receipt";
  static final String DOUBTS_PATH = "/api/udp/v1/operations/codelist-doubts";
  static final String DOUBTS_HEADER = "X-OUF-UDP-Codelist-Doubts-Receipt";
  private static final String VERIFIED_RECEIPT = ObjectSearchReceiptFilter.class.getName() + ".verifiedReceipt";

  enum Route {
    SEARCH(PATH, "urban.object.search"),
    RELATED(RELATED_PATH, "urban.object.related_search"),
    ACQUISITION(ACQUISITION_PATH, "urban.acquisition.read", ACQUISITION_HEADER,
        "udp-acquisition-owner", "ouf-udp-acquisition-owner-v1.", AcquisitionEvidenceService.CAPABILITIES),
    DOUBTS(DOUBTS_PATH, CodelistDoubts.COUNT, DOUBTS_HEADER,
        "udp-codelist-doubts-owner", "ouf-udp-codelist-doubts-owner-v1.", Set.of(CodelistDoubts.COUNT));

    final String path, capability, header, purpose, domain;
    final Set<String> requiredScopes;

    boolean scoped(){return this==ACQUISITION || this==DOUBTS;}
    RuntimeException denial(){return this==ACQUISITION?new AcquisitionEvidenceApi.Denied():new ReadPolicy.Denied();}
    String denialCode(){return this==ACQUISITION?AcquisitionEvidenceApi.Denied.CODE:ReadPolicy.Denied.CODE;}

    Route(String path, String capability) {
      this(path, capability, HEADER, "udp-object-search-owner", "ouf-udp-search-owner-v1.", Set.of(capability));
    }

    Route(String path, String capability, String header, String purpose, String domain, Set<String> requiredScopes) {
      this.path = path;
      this.capability = capability;
      this.header = header;
      this.purpose = purpose;
      this.domain = domain;
      this.requiredScopes = requiredScopes;
    }
  }

  private static final PathPattern RELATED_PATTERN = PathPatternParser.defaultInstance.parse(RELATED_PATH);
  private final Environment env;
  private final Clock clock;
  private final ObjectMapper json=new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
  @org.springframework.beans.factory.annotation.Autowired
  public ObjectSearchReceiptFilter(Environment env){this(env,Clock.systemUTC());}
  ObjectSearchReceiptFilter(Environment env,Clock clock){this.env=env;this.clock=clock;}
  private static Route route(HttpServletRequest request) {
    String uri = request.getRequestURI();
    for (Route route : Route.values()) {
      if (route.path.equals(uri)) return route;
    }

    // La rotta storica conserva il confronto esatto. Per C-RS vale il percorso visto da MVC.
    if (ServletRequestPathUtils.hasParsedRequestPath(request)) {
      var path = ServletRequestPathUtils.getParsedRequestPath(request);
      return RELATED_PATTERN.matches(path.pathWithinApplication()) ? Route.RELATED : null;
    }
    try {
      var path = ServletRequestPathUtils.parseAndCache(request);
      return RELATED_PATTERN.matches(path.pathWithinApplication()) ? Route.RELATED : null;
    } finally {
      ServletRequestPathUtils.clearParsedRequestPath(request);
    }
  }
  @Override protected void doFilterInternal(HttpServletRequest req,HttpServletResponse res,FilterChain chain)throws IOException,ServletException{
    Route route;
    try {
      route = route(req);
    } catch (IllegalArgumentException invalidPath) {
      res.sendError(400);
      return;
    }
    if (route == null) {
      chain.doFilter(req, res);
      return;
    }
    if(!"POST".equals(req.getMethod())){res.sendError(405);return;}
    // Both decide each source and column in their service, so admission asks only that the permission exists.
    boolean strict = route.scoped();
    if(strict&&(req.getQueryString()!=null||req.getContentType()==null||!req.getContentType().split(";",2)[0].trim().equalsIgnoreCase("application/json"))){res.sendError(400);return;}
    String tenant=env.getProperty("ouf.udp.search.tenant-id","");
    String issuer=env.getProperty("ouf.udp.search.issuer","");
    String audience=env.getProperty("ouf.udp.search.audience","");
    String workload=env.getProperty("ouf.udp.search.workload","");
    String file=env.getProperty("ouf.udp.search.owner-key-file","");
    byte[] key;
    try{
      if(tenant.isBlank()||issuer.isBlank()||audience.isBlank()||workload.isBlank()||file.isBlank())throw new IllegalStateException();
      key=ownerKey(file);
    }catch(Exception e){unavailable(res);return;}
    byte[] body=req.getInputStream().readNBytes(65537);
    if(body.length>65536){res.sendError(413);return;}
    HttpServletRequest wrapped;
    try{
      String signed=req.getHeader(route.header);
      if(signed==null||signed.length()>16384)throw new SecurityException();
      if(strict){var headers=req.getHeaders(route.header);if(headers==null||!headers.hasMoreElements())throw new SecurityException();headers.nextElement();if(headers.hasMoreElements()||req.getHeader("Authorization")!=null)throw new SecurityException();}
      JsonNode receipt=json.readTree(verifiedPayload(signed,route.domain,key,strict));
      if(receipt==null || !receipt.isObject())throw new SecurityException();
      if(strict){
        var known=Set.of("v","purpose","method","path","bodyHash","capability","iat","exp","issuer","audience","workload","subject","tenant","client","acr","roles","scope","requestHash","correlationId");
        for(var names=receipt.fieldNames();names.hasNext();)if(!known.contains(names.next()))throw new SecurityException();
      }
      long now=clock.instant().getEpochSecond();
      if(!receipt.path("v").isIntegralNumber()||receipt.path("v").asInt()!=1||!receipt.path("iat").isIntegralNumber()||!receipt.path("exp").isIntegralNumber())throw new SecurityException();
      long issued=receipt.path("iat").asLong(),expires=receipt.path("exp").asLong();
      // C-RS: controlla i limiti prima dell'aritmetica long, anche per interi JSON arbitrari.
      if (route == Route.RELATED && (!receipt.path("v").canConvertToInt()
          || !receipt.path("iat").canConvertToLong() || !receipt.path("exp").canConvertToLong()
          || issued < now - 30 || expires > now + 30)) throw new SecurityException();
      if(issued>now||expires<=now||expires<=issued||expires-issued>30)throw new SecurityException();
      Map<String,String> expected=Map.of("purpose",route.purpose,"method","POST","path",route.path,"capability",route.capability,"tenant",tenant,"issuer",issuer,"audience",audience,"workload",workload);
      for(var e:expected.entrySet())if(!e.getValue().equals(text(receipt,e.getKey())))throw new SecurityException();
      if(!HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(body)).equals(text(receipt,"bodyHash")))throw new SecurityException();
      Set<String> scopes=words(receipt,"scope",false),roles=words(receipt,"roles",true);
      if(roles.size()>32||!scopes.containsAll(route.requiredScopes))throw new SecurityException();
      String subject=text(receipt,"subject"),client=text(receipt,"client"),acr=text(receipt,"acr"),correlation=text(receipt,"correlationId");
      text(receipt,"requestHash");
      var principal=new TrustedPrincipal(new PrincipalContext(subject,tenant,PrincipalContext.ActorType.HUMAN,client,acr,issuer,audience,scopes,new PrincipalContext.IdentityClaims(roles,acr,Set.of(),null)));
      wrapped=new HttpServletRequestWrapper(req){
        @Override public Principal getUserPrincipal(){return principal;}
        @Override public String getRemoteUser(){return principal.getName();}
        @Override public ServletInputStream getInputStream(){var stream=new ByteArrayInputStream(body);return new ServletInputStream(){public int read(){return stream.read();}public boolean isFinished(){return stream.available()==0;}public boolean isReady(){return true;}public void setReadListener(ReadListener l){throw new UnsupportedOperationException();}};}
        @Override public BufferedReader getReader(){return new BufferedReader(new InputStreamReader(getInputStream(),StandardCharsets.UTF_8));}
      };
      wrapped.setAttribute("ouf.correlationId",correlation);
    }catch(GeneralSecurityException | ProviderException unavailable){
      unavailable(res);return;
    }catch(SecurityException | IllegalArgumentException | com.fasterxml.jackson.core.JsonProcessingException invalid){
      res.sendError(403,"INVALID_UDP_SEARCH_RECEIPT_OR_POLICY");return;
    }catch(Exception failure){unavailable(res);return;}

    // Only an actual decision on a current bundle is a policy refusal.
    boolean admitted;
    try{
      var engine=(LocalAuthorization)req.getServletContext().getAttribute(ServletAuthorization.RUNTIME);
      var active=RuntimeIntakeAuthorization.activePolicy(engine);
      var owner = OwnerAuthorization.bind(wrapped);
      admitted=strict ? owner.candidates().containsAll(route.requiredScopes)
          : owner.decide(route.capability,new ResourceContext("capability",null,tenant,null,Map.of())).allowed();
      if(!owner.decisionRef().equals(active.bundle().bundleId()+":"+active.bundle().version())
          || !active.sha256().equals(RuntimeIntakeAuthorization.activePolicy(engine).sha256())){
        unavailable(res);return;
      }
    }catch(RuntimeException failure){unavailable(res);return;}
    if(!admitted){
      res.setStatus(403);
      res.setHeader("Cache-Control","no-store");
      res.setContentType("application/json");
      json.writeValue(res.getOutputStream(),Map.of("code",route.denialCode()));
      return;
    }
    if(route==Route.SEARCH || route==Route.RELATED)wrapped.setAttribute(VERIFIED_BODY,body);
    wrapped.setAttribute(VERIFIED_RECEIPT, route.path);
    chain.doFilter(wrapped,res);
  }
  private static final String VERIFIED_BODY=ObjectSearchReceiptFilter.class.getName()+".body";

  static byte[] ownerKey(String file) throws IOException {
    String secret=Files.readString(Path.of(file),StandardCharsets.US_ASCII).strip();
    if(!secret.matches("[a-fA-F0-9]{64}"))throw new IOException();
    return secret.getBytes(StandardCharsets.US_ASCII);
  }

  static byte[] verifiedPayload(String signed,String domain,byte[] key,boolean strict) throws GeneralSecurityException {
    if(signed==null || signed.length()>16384)throw new SecurityException();
    String[] parts=signed.split("\\.",-1);
    if(parts.length!=2||!parts[0].matches("[A-Za-z0-9_-]+")||!parts[1].matches("[A-Za-z0-9_-]+"))throw new SecurityException();
    Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(key,"HmacSHA256"));
    var decoder=Base64.getUrlDecoder();
    if(!MessageDigest.isEqual(mac.doFinal((domain+parts[0]).getBytes(StandardCharsets.US_ASCII)),decoder.decode(parts[1])))throw new SecurityException();
    if(strict){
      var encoder=Base64.getUrlEncoder().withoutPadding();
      for(String part:parts)if(!encoder.encodeToString(decoder.decode(part)).equals(part))throw new SecurityException();
    }
    return decoder.decode(parts[0]);
  }

  private static void unavailable(HttpServletResponse response)throws IOException{
    response.setHeader("Retry-After","5");
    response.setHeader("Cache-Control","no-store");
    response.sendError(503,"UDP_SEARCH_IDENTITY_UNAVAILABLE");
  }

  static Route admitted(HttpServletRequest request){
    var path=request.getAttribute(VERIFIED_RECEIPT);
    for(var route:Route.values())if(route.path.equals(path))return route;
    return null;
  }

  static boolean matchesCsvBody(HttpServletRequest request,JsonNode parsed){
    if(!(request.getAttribute(VERIFIED_BODY) instanceof byte[] bytes)
        || java.util.Collections.list(request.getHeaders(HEADER)).size()!=1)return false;
    try{return LotContract.decode(bytes).equals(parsed);}
    catch(IllegalArgumentException malformed){return false;}
  }

  static void requireVerifiedReceipt(HttpServletRequest request,String path){
    if(!path.equals(request.getAttribute(VERIFIED_RECEIPT)))
      throw new ResponseStatusException(HttpStatus.FORBIDDEN,"UDP_VERIFIED_RECEIPT_REQUIRED");
  }
  private static String text(JsonNode node,String key){JsonNode value=node.get(key);if(value==null||!value.isTextual()||value.asText().isBlank()||value.asText().length()>4096||value.asText().chars().anyMatch(Character::isISOControl))throw new SecurityException();return value.asText();}
  private static Set<String> words(JsonNode node,String key,boolean empty){if(empty&&node.path(key).isTextual()&&node.path(key).asText().isEmpty())return Set.of();String value=text(node,key);String[] parts=value.split(" ",-1);if(parts.length>128||Arrays.stream(parts).anyMatch(String::isBlank))throw new SecurityException();return Set.copyOf(Arrays.asList(parts));}
}
