package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class LotApi implements CsvOwnerFailures.DatabaseHandler {
  static final String HANDOFFS="/api/internal/v1/udp/lot-handoffs";
  static final String OUTCOMES="/api/internal/v1/udp/lot-outcomes";
  static final String WRITE="ouf.udp.lot-outcome.write";
  private final RuntimeIntakeAuthorization auth;
  private final LotIntake intake;
  private final LotContract contract;

  // An outcome lists every distinct value of every column: it grows with the rows of the lot.
  @org.springframework.beans.factory.annotation.Value("${ouf.udp.lot-bulk.max-outcome-bytes:2097152}") int maxOutcomeBytes=2097152;

  LotApi(RuntimeIntakeAuthorization auth,LotIntake intake,LotContract contract){
    this.auth=auth;
    this.intake=intake;
    this.contract=contract;
  }

  @PostMapping(path=HANDOFFS,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> handoff(@RequestBody byte[] body,HttpServletRequest request){
    return receive(body,request,true);
  }

  @PostMapping(path=OUTCOMES,consumes=MediaType.APPLICATION_JSON_VALUE)
  ResponseEntity<?> outcome(@RequestBody byte[] body,HttpServletRequest request){
    return receive(body,request,false);
  }

  private ResponseEntity<?> receive(byte[] bytes,HttpServletRequest request,boolean delivery){
    String capability=delivery?"udp.candidate.write":WRITE;
    auth.admitIngestion(request,capability);
    if(bytes.length>(delivery?2097152:maxOutcomeBytes))throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE);
    check(request.getQueryString()==null);
    var body=decode(bytes);
    var lot=body.path("lot");
    var scope=lot.path("scope");
    String tenant=auth.require(request,capability,str(scope,"sourceId"),str(lot,"ingestionRunId"));
    if(!tenant.equals(str(scope,"tenant")))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    contract.envelope(body,delivery);
    String key=null;
    if(delivery){
      var headers=java.util.Collections.list(request.getHeaders("Idempotency-Key"));
      if(headers.size()!=1 || headers.getFirst().contains(",") || !headers.getFirst().matches("[!-~]{1,512}"))
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"UDP_IDEMPOTENCY_KEY_REQUIRED");
      key=headers.getFirst();
    }
    var files=java.util.Collections.list(request.getHeaders("X-OUF-File-Hash"));
    check(files.isEmpty() || delivery && files.size()==1 && files.getFirst().matches("sha256:[0-9a-f]{64}"));
    var ack=auth.ownerBound(request)
        ?intake.ownerAccept(body,delivery,key,files.isEmpty()?null:files.getFirst(),
            java.util.Collections.list(request.getHeaders("Idempotency-Key")),
            ()->auth.require(request,capability,str(scope,"sourceId"),str(lot,"ingestionRunId")))
        :delivery?intake.accept(body,true,key,files.isEmpty()?null:files.getFirst()):
        intake.outcome(body,java.util.Collections.list(request.getHeaders("Idempotency-Key")));
    if(ack==null)return ResponseEntity.status(409).body(Map.of("code","UDP_LOT_CONFLICT"));
    if(delivery && ack.pending())return ResponseEntity.accepted().build();
    return delivery?ResponseEntity.status(201).body(Map.of("receiptRef",ack.ref(),"durable",true,"duplicate",ack.duplicate()))
        :ResponseEntity.ok(Map.of("receiptRef",ack.ref(),"outcomeHash",str(body,"outcomeHash"),"duplicate",ack.duplicate()));
  }

  @ExceptionHandler({IllegalArgumentException.class,FrozenContractValidator.ContractViolation.class,RowPropertyProvenance.Failure.class})
  ResponseEntity<?> invalidDocument(){
    return ResponseEntity.status(422).body(Map.of("code","UDP_LOT_INVALID"));
  }
}
