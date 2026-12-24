package it.comune.trieste.ouf.udp;

import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.util.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

/** Route ORIGINAL of ouf.lot-bulk.v1: plain bytes, read only after permission and headers. */
@RestController
@ConditionalOnProperty(name={"ouf.udp.deferred-visibility.enabled","ouf.udp.lot-bulk.enabled"},havingValue="true")
final class LakeOriginalApi implements CsvOwnerFailures.DatabaseHandler {
  static final String PATH="/api/internal/v1/lake/originals/{runId}/parts/{n}";
  static final int BYTES=10*1024*1024;
  private static final String WRITE="datalake.write",HEADER="UDP_LOT_HEADER_INVALID";
  private static final Set<String> MEDIA=Set.of("text/csv","application/json","application/geopackage+sqlite3",
      "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet");
  private final RuntimeIntakeAuthorization auth;
  private final LakeOriginals originals;

  LakeOriginalApi(RuntimeIntakeAuthorization auth,LakeOriginals originals){
    this.auth=auth;
    this.originals=originals;
  }

  @PutMapping(PATH)
  ResponseEntity<?> receive(@PathVariable String runId,@PathVariable String n,HttpServletRequest request){
    auth.admitIngestion(request,WRITE);
    for(String name:List.of("Transfer-Encoding","Content-Encoding","Expect"))
      if(request.getHeader(name)!=null)throw refused();
    long bytes=request.getContentLengthLong();
    if(bytes<0)throw new LotBulk.Refused(411,"UDP_LOT_LENGTH_REQUIRED");
    if(bytes>BYTES)throw new LotBulk.Refused(413,"UDP_LOT_TOO_LARGE");
    String source=header(request,"X-OUF-Source-Id"),run=header(request,"X-OUF-Run-Id"),
        hash=header(request,"X-OUF-Content-Hash"),media=header(request,"X-OUF-Media-Type");
    if(!"application/octet-stream".equals(request.getContentType()) || !MEDIA.contains(media)
        || !hash.matches("sha256:[0-9a-f]{64}") || !run.matches("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
        || !n.matches("[1-9][0-9]{0,5}") || Integer.parseInt(n)>100000 || request.getQueryString()!=null)throw refused();
    if(!run.equals(runId))throw new LotBulk.Refused(422,"UDP_LOT_SCOPE_MISMATCH");
    if(!header(request,"Idempotency-Key").equals("original:"+run+":"+n))throw refused();
    String tenant=auth.require(request,WRITE,source,run);
    var part=new LakeOriginals.Part(tenant,source,run,Integer.parseInt(n),hash,bytes,media);
    LakeOriginals.Receipt receipt;
    try{
      receipt=originals.receive(part,request.getInputStream(),auth.ownerBound(request),()->auth.require(request,WRITE,source,run));
    }catch(IOException lost){throw PublicationAccessFailure.network();}
    return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(Map.of("objectRef","lake://"+receipt.lake(),
        "part",part.number(),"contentHash",hash,"bytes",bytes,"durable",true,"duplicate",receipt.duplicate()));
  }

  private static LotBulk.Refused refused(){return new LotBulk.Refused(400,HEADER);}

  private static String header(HttpServletRequest request,String name){
    var values=Collections.list(request.getHeaders(name));
    if(values.size()!=1 || values.getFirst().isBlank())throw refused();
    return values.getFirst();
  }

  @ExceptionHandler(LotBulk.Refused.class)
  ResponseEntity<?> refused(LotBulk.Refused failure){
    return ResponseEntity.status(failure.status).cacheControl(CacheControl.noStore()).body(Map.of("code",failure.code));
  }

  @ExceptionHandler(PublicationAccessFailure.class)
  ResponseEntity<Void> waiting(PublicationAccessFailure failure){return new CsvOwnerFailures().failure(failure);}
}
