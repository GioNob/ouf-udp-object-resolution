package it.comune.trieste.ouf.udp;

import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.security.MessageDigest;
import java.time.OffsetDateTime;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController @RequestMapping(RuntimeLakeApi.PATH)
public class RuntimeLakeApi implements CsvOwnerFailures.DatabaseHandler {
  static final String PATH="/api/internal/v1/lake/objects";
  @org.springframework.beans.factory.annotation.Autowired(required=false) CsvRunAuthority runs;
  static final String RECEIPT_HEADER="X-OUF-Lake-Receipt";
  static final String RAW_RECEIPT="ouf.raw-receipt.v2";
  private final RuntimeIntakeAuthorization authorization;private final LakeLifecycleService lake;
  private final int retentionDays;private final String retentionClass,accessLabel;
  public RuntimeLakeApi(RuntimeIntakeAuthorization authorization,LakeLifecycleService lake,@Value("${ouf.udp.lake.raw-retention-days:0}") int retentionDays,@Value("${ouf.udp.lake.raw-retention-class:}") String retentionClass,@Value("${ouf.udp.lake.raw-access-label:}") String accessLabel){this.authorization=authorization;this.lake=lake;this.retentionDays=retentionDays;this.retentionClass=retentionClass;this.accessLabel=accessLabel;}
  @PostMapping(headers=RECEIPT_HEADER)
  public ResponseEntity<Map<String,Object>> negotiated(@RequestBody byte[] input,HttpServletRequest request){
    Write decoded;
    try{
      var doc=LotContract.decode(input);
      if(!doc.isObject())throw LotContract.invalid();
      for(var value:doc)if(!value.isTextual() && !value.isNull())throw LotContract.invalid();
      UUID.fromString(LotContract.str(doc,"runId"));
      decoded=LotContract.JSON.treeToValue(doc,Write.class);
    }catch(java.io.IOException | IllegalArgumentException malformed){
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_LAKE_INPUT_INVALID");
    }
    return store(decoded,request);
  }
  @PostMapping(headers="!"+RECEIPT_HEADER)
  public ResponseEntity<Map<String,Object>> store(@RequestBody Write body,HttpServletRequest request){
    boolean owner=authorization.ownerBound(request);
    if(owner){
      if(runs==null || !"RAW".equals(body.zone()) || body.runId()==null
          || !body.runId().matches("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"))throw LotHead.denied();
      authorization.admitIngestion(request,"datalake.write");
    }
    var versions=Collections.list(request.getHeaders(RECEIPT_HEADER));
    boolean extended=!versions.isEmpty();
    if(extended){
      if(!authorization.deferred || !versions.equals(List.of(RAW_RECEIPT)) || !"RAW".equals(body.zone()))
        throw new ResponseStatusException(HttpStatus.NOT_ACCEPTABLE,"UDP_LAKE_RECEIPT_UNSUPPORTED");
      authorization.admitIngestion(request,"datalake.write");
    }
    String tenant=authorization.require(request,"datalake.write",body.sourceId(),body.runId());
    if(retentionDays<1||retentionDays>36500||!Set.of("OPEN","ANONYMOUS","PERSONAL","SENSITIVE","RESTRICTED").contains(accessLabel))throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"UDP_LAKE_POLICY_REQUIRED");
    if(body.sourceId()==null||body.sourceId().isBlank()||body.typeCode()==null||body.typeCode().isBlank()||body.contentBase64()==null||body.contentBase64().length()>66_666_668||(body.zone()==null||!Set.of("RAW","NORMALIZED","CURATED").contains(body.zone())))throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_LAKE_INPUT_INVALID");
    UUID.fromString(body.runId());byte[] content;try{content=Base64.getDecoder().decode(body.contentBase64());}catch(IllegalArgumentException e){throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_LAKE_INPUT_INVALID");}
    if(content.length>50_000_000||!hash(content).equals(body.contentHash()))throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,"UDP_LAKE_HASH_MISMATCH");
    LakeCatalogRepository.LakeObject object;
    if(owner){
      String token=body.idempotencyKey();
      if(token==null || !token.matches("raw:[!-~]{1,508}")
          || !Collections.list(request.getHeaders("Idempotency-Key")).equals(List.of(token)))
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_RAW_KEY_INVALID");
      String fingerprint=LotContract.hash(body);
      var proof=runs.client.run(tenant,body.sourceId(),body.runId(),CsvOwnerClient.Operation.RAW);
      Runnable authorize=()->authorization.require(request,"datalake.write",body.sourceId(),body.runId());
      var staged=runs.stageRaw(proof,body.typeCode(),authorize,accessLabel,label->lake.store(proof,body,fingerprint,content.length,
          retentionClass,label,OffsetDateTime.now().plusDays(retentionDays)));
      object=S3LakeObjectStorageAdapter.ownerStorage(()->lake.finishRaw(staged,content,runs,proof,authorize));
    }else{
      var headers=Collections.list(request.getHeaders("Idempotency-Key"));
      String token=body.idempotencyKey();
      if(token==null && headers.size()==1)token=headers.getFirst();
      if(!headers.isEmpty() && (headers.size()!=1 || !headers.getFirst().equals(token)))
        throw new ResponseStatusException(HttpStatus.CONFLICT,"UDP_RAW_KEY_CONFLICT");
      if(token!=null && !token.matches("[!-~]{1,512}"))
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_RAW_KEY_INVALID");
      if(token!=null){
        String key=LotContract.hash(List.of("lake",tenant,UUID.fromString(body.runId()).toString(),token));
        object=lake.receive(key,LotContract.hash(body),content,tenant,body.sourceId(),body.typeCode(),body.zone(),
            retentionClass,accessLabel,OffsetDateTime.now().plusDays(retentionDays),body.runId());
      }else object=lake.store(content,tenant,body.sourceId(),body.typeCode(),body.zone(),"application/json",
          retentionClass,accessLabel,OffsetDateTime.now().plusDays(retentionDays),body.runId());
      if("RAW".equals(body.zone()))object=lake.proveRaw(object.id(),tenant,body.sourceId(),body.typeCode(),body.contentHash());
    }
    if(extended){
      var proof=object;
      String ref="lake://"+proof.id();
      return ResponseEntity.created(URI.create(ref)).cacheControl(CacheControl.noStore()).varyBy(RECEIPT_HEADER)
          .body(Map.of("objectRef",ref,"contentHash",proof.hash(),"durable",true,
              "typeCode",proof.type(),"state",proof.state()));
    }
    if(!"VERIFIED".equals(object.state()) && !("RAW".equals(body.zone()) && "COMPACTED".equals(object.state())))throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,"UDP_LAKE_NOT_DURABLE");
    String ref="lake://"+object.id();return ResponseEntity.created(URI.create(ref)).body(Map.of("objectRef",ref,"contentHash",object.hash(),"durable",true));
  }
  @ExceptionHandler(LakeLifecycleService.StoreRejected.class)
  ResponseEntity<Map<String,String>> storeRejected(LakeLifecycleService.StoreRejected error){
    return ResponseEntity.status(error.getStatusCode()).body(Map.of("code",error.getReason()));
  }
  static String hash(byte[] value){try{return "sha256:"+HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));}catch(Exception e){throw new IllegalStateException("UDP_HASH_FAILED",e);}}
  public record Write(String runId,String sourceId,String typeCode,String sourceObjectId,String zone,String contentBase64,String contentHash,String idempotencyKey){}
}
