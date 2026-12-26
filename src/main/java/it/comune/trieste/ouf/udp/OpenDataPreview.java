package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataState.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.servlet.http.HttpServletRequest;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
final class OpenDataPreview implements CsvOwnerFailures.DatabaseHandler {
  static final String PATH="/api/udp/v1/open-data/preview";
  private final OpenDataRows rows;
  private final OpenDataState state;
  @Value("${ouf.udp.published-data.enabled:false}") boolean published;

  OpenDataPreview(OpenDataRows rows){this.rows=rows;state=rows.state;}

  @PostMapping(PATH)
  ResponseEntity<?> preview(HttpServletRequest request){
    if(!state.enabled() || !published)return problem(404,null);
    try{
      check(request.getQueryString()==null && request.getContentType()!=null
          && "application/json".equalsIgnoreCase(request.getContentType().split(";",2)[0].trim()));
      var body=decode(LotControl.boundedBody(request,4096));
      check(ServingApi.csvIdentity(body) && body.size()==8 && CONTRACT.equals(str(body,"contract"))
          && str(body,"draftHash").matches("sha256:[0-9a-f]{64}") && body.has("cursor"));
      var part=OpenDataSelection.Part.valueOf(str(body,"part"));
      var auth=ServingApi.context(request);
      if(!"HUMAN".equals(auth.principalType()) || !state.config.tenant().equals(auth.tenantId()))return problem(403,null);
      auth.owner().require("urban.object.search",new it.comune.trieste.ouf.authorization.ResourceContext(
          "capability",null,auth.tenantId(),null,Map.of()));
      ObjectNode selector=body.deepCopy();
      selector.remove("cursor");
      var result=rows.snapshot.execute(status->page(selector,body.get("cursor"),part,auth));
      // Check again outside the snapshot, including the OWNER policy.
      current(selector,auth);
      return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(result);
    }catch(IllegalArgumentException invalid){return problem(400,"UDP_INVALID_SEARCH_REQUEST");}
    catch(SecurityException denied){return problem(403,null);}
    catch(ResponseStatusException error){
      if(error.getStatusCode().value()==409)return problem(409,"OPEN_DATA_DRAFT_CHANGED");
      if(error.getStatusCode().value()==404)return problem(404,"CSV_GENERATION_NOT_VISIBLE");
      if(error.getStatusCode().value()==422)return problem(422,LotServing.ROW_TOO_LARGE);
      throw error;
    }
  }

  private static ResponseEntity<?> problem(int status,String code){
    return ResponseEntity.status(status).cacheControl(CacheControl.noStore()).body(code==null?null:Map.of("code",code));
  }

  private record Draft(Edition edition,OpenDataSource source){}
  private Draft current(JsonNode selector,ServingAuthorizationContext auth){
    try{new CsvLinks(state.lots,selector,auth,false);}
    catch(ResponseStatusException error){
      if(error.getStatusCode().value()==404 && state.lots.replaced(selector,auth))throw LotServing.changed();
      throw error;
    }
    var partition=state.db.sql("""
        select e.partition_id from ouf_udp.open_data_edition e join ouf_udp.open_data d using(partition_id)
        where e.draft and e.state='READY' and e.expires_at>clock_timestamp() and e.draft_hash=:hash and d.tenant_id=:tenant
        """).param("hash",str(selector,"draftHash")).param("tenant",auth.tenantId()).query(String.class).optional()
        .orElseThrow(LotServing::changed);
    var source=OpenDataSource.current(state.lots,partition,auth.tenantId());
    if(!source.data().ref().equals(str(selector,"publicationRef")))throw LotServing.changed();
    var e=editions(state.db,partition).stream()
        .filter(x->x.draft() && x.ready() && str(selector,"draftHash").equals(x.digest()) && x.matches(source))
        .findFirst().orElseThrow(LotServing::changed);
    return new Draft(e,source);
  }

  private static String token(String binding,UUID id){
    return id+"."+hash(List.of(binding,id.toString())).substring(7);
  }

  ObjectNode page(JsonNode selector,JsonNode cursor,OpenDataSelection.Part part,ServingAuthorizationContext auth){
    var draft=current(selector,auth);
    var source=draft.source();
    var rule=state.rule(draft.edition().rule());
    var table=rows.table(source);
    var selection=new OpenDataSelection(rule,table,state.config);
    var binding=hash(List.of(selector,auth.tenantId(),auth.subject(),source.generation().shown()));
    UUID after=null;
    if(!cursor.isNull()){
      check(cursor.isTextual() && cursor.asText().length()==101);
      after=UUID.fromString(cursor.asText().substring(0,36));
      check(token(binding,after).equals(cursor.asText()));
    }
    var out=JSON.createObjectNode().put("contract",CONTRACT).put("draftHash",draft.edition().digest()).putNull("nextCursor");
    out.set("header",JSON.valueToTree(selection.headers));
    var items=out.putArray("items");
    int bytes=LotServing.jsonBytes(out)+103;
    UUID last=null;
    for(var row:rows.rows(source,selection,after,auth)){
      var result=selection.select(row);
      if(result.part()!=part)continue;
      var item=JSON.createObjectNode().put("id",row.id().toString()).put("valueHash",result.valueHash());
      var line=OpenDataFiles.line(row.id().toString(),result,rule,table);
      item.set("values",JSON.valueToTree(line.subList(1,line.size())));
      var signals=item.putArray("signals");
      for(var a:result.signals())signals.addObject().put("node",a.key().node()).put("iri",a.key().iri())
          .put("signal",a.signal().name());
      bytes+=LotServing.jsonBytes(item)+1;
      if(items.size()==50 || bytes>LotServing.PAGE_BYTES){
        if(last==null)throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY);
        out.put("nextCursor",token(binding,last));
        break;
      }
      items.add(item);
      last=row.id();
    }
    if(LotServing.jsonBytes(out)>LotServing.PAGE_BYTES)throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY);
    return out;
  }
}
