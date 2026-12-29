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
      var result=page(selector,body.get("cursor"),part,auth);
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

  record Draft(Edition edition,OpenDataSource source){}
  Draft current(JsonNode selector,ServingAuthorizationContext auth){
    auth.require("urban.object.search");
    if(!state.lots.linksChoice || !"HUMAN".equals(auth.principalType()))throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    try{
      var draft=draft(selector,auth);
      if(draft!=null)return draft;
    }catch(ResponseStatusException error){if(error.getStatusCode().value()!=404)throw error;}
    // Not this draft: is it the draft that changed, or the table that this person cannot see?
    try{new CsvLinks(state.lots,selector,auth,false);}
    catch(ResponseStatusException error){
      if(error.getStatusCode().value()==404 && state.lots.replaced(selector,auth))throw LotServing.changed();
      throw error;
    }
    throw LotServing.changed();
  }

  /** Null without a draft for exactly this request. Reading the source is the same check on the generation as for its other pages. */
  private Draft draft(JsonNode selector,ServingAuthorizationContext auth){
    var partition=state.db.sql("""
        select e.partition_id from ouf_udp.open_data_edition e join ouf_udp.open_data d using(partition_id)
        where e.draft and e.state='READY' and e.expires_at>clock_timestamp() and e.draft_hash=:hash and d.tenant_id=:tenant
        """).param("hash",str(selector,"draftHash")).param("tenant",auth.tenantId()).query(String.class).optional()
        .orElse(null);
    if(partition==null)return null;
    var source=OpenDataSource.current(state.lots,partition,auth.tenantId());
    for(String field:List.of("publicationRef","sourceId","canonicalType","practiceRef"))
      if(!source.selector().get(field).equals(selector.get(field)))return null;
    return editions(state.db,partition).stream()
        .filter(x->x.draft() && x.ready() && str(selector,"draftHash").equals(x.digest()) && x.matches(source))
        .findFirst().map(e->new Draft(e,source)).orElse(null);
  }

  // A position in the neutral input stream, never an object identifier.
  private static final int SCAN=100;
  private record Position(boolean history,int offset){
    String token(String binding){
      String position=(history?"h":"r")+offset;
      return position+"."+hash(List.of(binding,position)).substring(7);
    }

    static Position start(JsonNode cursor,String binding,boolean history){
      if(cursor.isNull())return new Position(history,0);
      check(cursor.isTextual() && cursor.asText().matches("[hr][0-9]{1,10}[.][0-9a-f]{64}"));
      String value=cursor.asText();
      var pos=new Position(value.startsWith("h"),Integer.parseInt(value.substring(1,value.indexOf('.'))));
      check((!pos.history || history && pos.offset<=1000) && pos.token(binding).equals(value));
      return pos;
    }
  }

  private record Proof(OpenDataAccess access,Set<OpenDataRule.Key> keys,Set<OpenDataRule.Key> allowed){}
  private static final class Page {
    final Draft draft;
    final String binding;
    final ObjectNode body;
    final Map<UUID,OpenDataParts.Lost> history=new LinkedHashMap<>();
    final Map<UUID,Proof> proofs=new LinkedHashMap<>();
    int bytes;

    Page(Draft draft,String binding,OpenDataSelection selection){
      this.draft=draft;
      this.binding=binding;
      body=JSON.createObjectNode().put("contract",CONTRACT).put("draftHash",draft.edition().digest()).putNull("nextCursor");
      body.set("header",JSON.valueToTree(selection.headers));
      body.putArray("items");
      bytes=LotServing.jsonBytes(body)+103;
    }

    void more(Position at){body.put("nextCursor",at.token(binding));}

    boolean append(Position at,OpenDataSelection selection,OpenDataTable table,UUID id,Proof proof,
                   JsonNode cells,OpenDataSelection.Result result){
      proofs.put(id,proof);
      var item=JSON.createObjectNode().put("id",id.toString()).put("valueHash",result==null?null:result.valueHash());
      item.set("values",JSON.valueToTree(OpenDataParts.line(cells,selection.rule,table,proof.allowed)));
      var signals=item.putArray("signals");
      if(result!=null)for(var a:result.signals())if(proof.allowed.contains(a.key()))
        signals.addObject().put("node",a.key().node()).put("iri",a.key().iri()).put("signal",a.signal().name());
      var items=body.withArray("items");
      bytes+=LotServing.jsonBytes(item)+1;
      if(items.size()==50 || bytes>LotServing.PAGE_BYTES){
        if(items.isEmpty())throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY);
        more(at);
        return false;
      }
      items.add(item);
      return true;
    }
  }

  ObjectNode page(JsonNode selector,JsonNode cursor,OpenDataSelection.Part part,ServingAuthorizationContext auth){
    var page=rows.snapshot.execute(status->scan(selector,cursor,part,auth));
    var draft=current(selector,auth);
    if(!draft.edition().id().equals(page.draft.edition().id())
        || !draft.source().generation().equals(page.draft.source().generation()))throw LotServing.changed();
    var used=new HashMap<UUID,OpenDataAccess.Vertex>();
    page.proofs.forEach((id,proof)->{
      if(!page.history.containsKey(id))proof.access.collect(used);
    });
    rows.verify(draft.source(),used);
    // A previous publication can disappear without changing today's pointer.
    // Include the lookahead row: it too can affect the response.
    var fresh=page.history.isEmpty()?Map.<UUID,OpenDataAccess>of():OpenDataAccess.history(
        state,draft.source(),draft.edition().id(),List.copyOf(page.history.keySet()),page.history);
    page.proofs.forEach((id,proof)->{
      var access=page.history.containsKey(id)?fresh.get(id):proof.access;
      if(access==null || !access.sameEvidence(proof.access)
          || !proof.allowed.equals(access.visible(state.lots,auth,proof.keys)))throw LotServing.changed();
    });
    if(LotServing.jsonBytes(page.body)>LotServing.PAGE_BYTES)throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY);
    return page.body;
  }

  private Page scan(JsonNode selector,JsonNode cursor,OpenDataSelection.Part part,ServingAuthorizationContext auth){
    var draft=current(selector,auth);
    var source=draft.source();
    var rule=state.rule(draft.edition().rule());
    var table=rows.table(source,rule);
    var selection=new OpenDataSelection(rule,table,state.config);
    var edition=draft.edition().id();
    var binding=hash(List.of(selector,auth.tenantId(),auth.subject(),edition.toString()));
    var start=Position.start(cursor,binding,part==OpenDataSelection.Part.OUT);
    var page=new Page(draft,binding,selection);
    int remaining=SCAN;
    if(start.history){
      var lost=OpenDataParts.lost(state.db,edition,start.offset,SCAN+1);
      var ids=lost.keySet().stream().limit(SCAN).toList();
      var history=ids.isEmpty()?Map.<UUID,OpenDataAccess>of():OpenDataAccess.history(state,source,edition,ids,lost);
      int offset=start.offset;
      for(var id:ids){
        var at=new Position(true,offset++);
        var access=history.get(id);
        if(access==null)continue;
        var allowed=access.visible(state.lots,auth,selection.chosen);
        if(allowed==null)continue;
        page.history.put(id,lost.get(id));
        if(!page.append(at,selection,table,id,new Proof(access,selection.chosen,allowed),lost.get(id).cells(),null))return page;
      }
      remaining-=ids.size();
      if(lost.size()>SCAN){
        page.more(new Position(true,offset));
        return page;
      }
      start=new Position(false,0);
    }
    var candidates=OpenDataParts.page(state.db,edition,start.offset,remaining+1);
    var ids=candidates.subList(0,Math.min(remaining,candidates.size()));
    var access=new HashMap<UUID,OpenDataAccess>();
    int offset=start.offset;
    for(var row:rows.rows(source,selection,ids,access)){
      var at=new Position(false,offset++);
      var evidence=access.get(row.id());
      // Selection inspects even unselected text and local keys. Asking only
      // about emitted signals leaks their absence, and the full hash binds all.
      var keys=selection.inputs(row);
      var allowed=evidence.visible(state.lots,auth,keys);
      if(allowed==null || !allowed.containsAll(keys))continue;
      var result=selection.select(row);
      if(result.part()!=part)continue;
      var proof=new Proof(evidence,keys,allowed);
      var line=OpenDataFiles.line(row.id().toString(),result,rule,table);
      if(!page.append(at,selection,table,row.id(),proof,OpenDataParts.cells(line,rule,table),result))return page;
    }
    if(candidates.size()>remaining)page.more(new Position(false,offset));
    return page;
  }
}
