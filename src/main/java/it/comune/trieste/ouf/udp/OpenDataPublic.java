package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataFiles.*;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.servlet.http.*;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.Semaphore;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;

@RestController
@ConditionalOnProperty(name="ouf.udp.deferred-visibility.enabled",havingValue="true")
@RequestMapping(OpenDataPublic.PREFIX)
final class OpenDataPublic {
  static final String PREFIX="/api/public/v1/open-data";
  private final OpenDataRows rows;
  private final OpenDataState state;
  private final OpenDataConfig config;
  private final ObjectProvider<LakeObjectStoragePort> storage;
  private final Semaphore downloads;

  OpenDataPublic(OpenDataRows rows,ObjectProvider<LakeObjectStoragePort> storage){
    this.rows=rows;
    this.state=rows.state;
    this.config=state.config;
    this.storage=storage;
    downloads=new Semaphore(Math.max(0,config.maxDownloads()));
  }

  private record Page(UUID id,OpenDataCatalog.Table table,Instant changed){}
  private record Download(String locator,String digest,long bytes,Instant modified,boolean pinned){}
  private static final class Missing extends RuntimeException {}
  private static final class Gone extends RuntimeException {}
  private static final class Busy extends RuntimeException {}

  private static final java.util.regex.Pattern OBJECT=java.util.regex.Pattern.compile(
      PREFIX+"/([a-z0-9-]{1,80})/oggetti/([0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12})");
  private static final String NOT_FOUND="Pagina o file non trovato.";

  /** Resolve the immutable name, never an old dataset alias. Only the edition carries public cells. */
  byte[] object(String slug,UUID id){
    record Address(String partition,String name,UUID edition,String document,JsonNode targets){}
    var address=state.db.sql("""
        select partition_id,name,edition_id,document,targets::text from ouf_udp.open_data_current_object
        where tenant_id=:tenant and stable_slug=:slug and object_origin=:origin and object_id=:id
        """).param("tenant",config.tenant()).param("slug",slug).param("origin",state.origin()).param("id",id)
        .query((r,i)->new Address(r.getString(1),r.getString(2),r.getObject(3,UUID.class),r.getString(4),read(r.getString(5))))
        .optional().orElseThrow(Missing::new);
    var page=authorized(address.name()).getFirst();
    if(!address.edition().equals(page.id()) || page.table().removed()
        || !state.publishable(address.partition(),address.edition()))throw new Missing();
    if(address.targets().isEmpty())return address.document().getBytes(StandardCharsets.UTF_8);
    var allowed=new HashSet<String>();
    var verified=new HashMap<UUID,Boolean>();
    record Destination(String url,String partition,UUID edition){}
    var targets=state.db.sql("""
        select t.key,v.partition_id,v.edition_id from jsonb_each(cast(:targets as jsonb)) t
        join ouf_udp.open_data_current_object v on v.edition_id=(t.value->>'edition')::uuid
          and v.object_id=(t.value->>'id')::uuid and v.tenant_id=:tenant and v.object_origin=:origin
        """).param("targets",address.targets().toString()).param("tenant",config.tenant()).param("origin",state.origin())
        .query((r,i)->new Destination(r.getString(1),r.getString(2),r.getObject(3,UUID.class))).list();
    for(var t:targets)if(verified.computeIfAbsent(t.edition(),e->state.publishable(t.partition(),e)))allowed.add(t.url());
    return filtered(read(address.document()),address.targets(),allowed);
  }

  static byte[] filtered(JsonNode doc,JsonNode targets,Set<String> allowed){
    var links=(com.fasterxml.jackson.databind.node.ArrayNode)doc.get("links");
    for(int i=links.size()-1;i>=0;i--){
      String url=str(links.get(i),"url");
      if(targets.has(url) && !allowed.contains(url))links.remove(i);
    }
    return doc.toString().getBytes(StandardCharsets.UTF_8);
  }

  @RequestMapping("/{slug}/oggetti/{*tail}")
  void object(HttpServletRequest request,HttpServletResponse response) throws IOException {
    response.setHeader("Access-Control-Allow-Origin","*");
    response.setHeader("Cache-Control","no-store");
    response.setHeader("X-Content-Type-Options","nosniff");
    if(!state.enabled() || !config.objectUrlEnabled()){response.setStatus(404);return;}
    boolean head="HEAD".equals(request.getMethod());
    int status=200;
    byte[] data=null;
    try{
      var path=OBJECT.matcher(request.getRequestURI());
      if(!head && !"GET".equals(request.getMethod()))status=405;
      else if(!path.matches() || !OpenDataRule.slug(path.group(1)))status=404;
      else if(request.getQueryString()!=null || request.getContentLengthLong()>0
          || request.getHeader("Transfer-Encoding")!=null || request.getInputStream().read()!=-1)status=400;
      else if(!downloads.tryAcquire())status=429;
      else try{
        var id=UUID.fromString(path.group(2));
        data=rows.snapshot.execute(tx->object(path.group(1),id));
      }finally{downloads.release();}
    }catch(Missing | Gone hidden){status=404;}
    catch(org.springframework.web.server.ResponseStatusException failure){
      status=switch(failure.getStatusCode().value()){
        case 403,404,410 -> 404;
        case 429 -> 429;
        default -> 503;
      };
      if(status!=404)response.setHeader("Retry-After",Objects.requireNonNullElse(
          failure.getHeaders().getFirst("Retry-After"),"5"));
    }catch(RuntimeException | IOException failure){
      status=503;
      if(failure instanceof PublicationAccessFailure e && e.retryNotBefore()!=null)
        response.setHeader("Retry-After",Long.toString(Math.max(5,Duration.between(Instant.now(),e.retryNotBefore()).getSeconds()+1)));
    }
    if((status==429 || status==503) && !response.containsHeader("Retry-After"))response.setHeader("Retry-After","5");
    response.setStatus(status);
    response.setContentType(status==200?"application/json; charset=utf-8":"text/plain; charset=utf-8");
    if(status!=200)data=(status==404?NOT_FOUND:"").getBytes(StandardCharsets.UTF_8);
    response.setContentLength(data.length);
    if(!head)response.getOutputStream().write(data);
  }

  /** Common gate for pages, catalogues, full and conditional requests. Only the current file gets a locator. */
  private List<Page> authorized(String name){
    if(!state.enabled())throw new Missing();
    record Candidate(UUID id,String partition,JsonNode rule,String meaning,LocalDate issued,Instant changed,
                     Report report,boolean urgent){}
    var candidates=state.db.sql("""
        select p.*,e.meaning from ouf_udp.open_data_page p join ouf_udp.open_data_edition e on e.id=p.id
        where p.tenant_id=:tenant and (cast(:name as text) is null or p.name=:name)
          and (p.state<>'PUBLISHED' or e.object_origin is not distinct from cast(:origin as text))
        order by p.name
        """).param("tenant",config.tenant()).param("origin",state.origin(),java.sql.Types.VARCHAR)
        .param("name",name,java.sql.Types.VARCHAR).query((r,i)->{
          boolean live="PUBLISHED".equals(r.getString("state"));
          var issued=r.getTimestamp("issued").toInstant().atOffset(ZoneOffset.UTC).toLocalDate();
          var changed=r.getTimestamp(live?"published_at":"removed_at").toInstant();
          var report=live?JSON.convertValue(read(r.getString("report")),Report.class):null;
          return new Candidate(r.getObject("id",UUID.class),r.getString("partition_id"),read(r.getString("rule")),
              r.getString("meaning"),issued,changed,report,r.getBoolean("urgent"));
        }).list();
    if(name!=null && candidates.isEmpty())throw new Missing();
    var pages=new ArrayList<Page>();
    for(var page:candidates){
      var rule=state.rule(page.rule());
      Map<OpenDataRule.Key,OpenDataTable.Definition> layout=Map.of();
      if(page.report()==null){
        if(page.urgent() && name!=null)throw new Busy();
      }else{
        var source=OpenDataSource.current(state.lots,page.partition(),config.tenant());
        if(rule.hasTerms()){
          var mapping=source.data().mapping();
          try{
            OpenDataRule.require(OpenDataSource.meaning(mapping,page.rule()).equals(page.meaning()));
            layout=OpenDataTable.layout(mapping,source.visibility().open(),rule);
          }catch(IllegalArgumentException changed){
            // No old description, validator or locator, even if the withdrawal has not been materialized.
            if(name!=null)throw new Gone();
            continue;
          }
        }
      }
      var table=new OpenDataCatalog.Table(rule,page.issued(),page.changed().atOffset(ZoneOffset.UTC).toLocalDate(),
          page.report(),layout);
      pages.add(new Page(page.id(),table,page.changed()));
    }
    return pages;
  }

  private Download download(String name,Format format){
    var page=authorized(name).getFirst();
    if(page.table().removed())throw new Gone();
    return state.db.sql("""
        select f.locator,f.digest,f.bytes from ouf_udp.open_data_file f
        join ouf_udp.open_data_edition e on e.id=f.edition_id
        where e.id=:id and e.state='PUBLISHED' and f.format=:format and not f.obsolete
        """).param("id",page.id()).param("format",format.name()).query((r,i)->
          new Download(r.getString(1),r.getString(2),r.getLong(3),page.changed(),page.table().rule().hasTerms()))
        .optional().orElseThrow(Busy::new);
  }

  @GetMapping({"","/","/{name}","/{name}/{file}"})
  void get(@PathVariable(value="name",required=false) String name,@PathVariable(value="file",required=false) String file,
           HttpServletRequest request,HttpServletResponse response) throws IOException {
    response.setHeader("Access-Control-Allow-Origin","*");
    response.setHeader("Cache-Control","no-store");
    try{
      if(!state.enabled())throw new Missing();
      if(request.getQueryString()!=null){response.setStatus(400);return;}
      if(file==null){document(name,request,response);return;}
      Format format=Arrays.stream(Format.values()).filter(f->file.equals(config.fileStem()+"."+f))
          .findFirst().orElseThrow(Missing::new);
      if(!downloads.tryAcquire())throw new Busy();
      try{
        var current=rows.snapshot.execute(status->download(name,format));
        send(current,format,request,response);
      }finally{downloads.release();}
    }catch(Missing absent){response.setStatus(404);}
    catch(Gone removed){response.setStatus(410);}
    catch(RuntimeException | IOException unavailable){
      if(response.isCommitted())throw new IOException("UDP_OPEN_DATA_INTERRUPTED");
      response.reset();
      response.setHeader("Access-Control-Allow-Origin","*");
      response.setHeader("Cache-Control","no-store");
      long delay=unavailable instanceof PublicationAccessFailure e && e.retryNotBefore()!=null
          ?Math.max(5,Duration.between(Instant.now(),e.retryNotBefore()).getSeconds()+1):5;
      response.setHeader("Retry-After",Long.toString(delay));
      response.setStatus(503);
    }
  }

  private void document(String path,HttpServletRequest request,HttpServletResponse response) throws IOException {
    boolean catalog=path!=null && Set.of("catalogo.ttl","catalogo.jsonld","catalogo.rdf").contains(path);
    var pages=rows.snapshot.execute(status->authorized(catalog?null:path));
    var tables=pages.stream().map(Page::table).toList();
    var renderer=new OpenDataCatalog(config);
    String content,media="text/html;charset=UTF-8";
    if(catalog){
      var created=tables.stream().map(OpenDataCatalog.Table::issued).min(LocalDate::compareTo).orElse(LocalDate.ofEpochDay(0));
      var docs=renderer.render(tables,created);
      switch(path){
        case "catalogo.ttl" -> {content=docs.turtle();media=OpenDataWorker.media(Format.ttl);}
        case "catalogo.rdf" -> {content=docs.xml();media="application/rdf+xml";}
        default -> {content=docs.jsonLd();media=OpenDataWorker.media(Format.jsonld);}
      }
    }else if(path==null)content=renderer.index(tables);
    else{
      if(tables.getFirst().removed())response.setStatus(410);
      content=renderer.page(tables.getFirst());
    }
    var bytes=content.getBytes(StandardCharsets.UTF_8);
    response.setContentType(media);
    if(response.getStatus()==200 && cached(request,response,tag(RuntimeLakeApi.hash(bytes)),
        pages.stream().map(Page::changed).max(Instant::compareTo).orElse(Instant.EPOCH),
        pages.stream().anyMatch(p->p.table().rule().hasTerms())))return;
    response.setContentLengthLong(bytes.length);
    if(!"HEAD".equals(request.getMethod()))response.getOutputStream().write(bytes);
  }

  private static String tag(String hash){return "\""+hash+"\"";}
  private static boolean cached(HttpServletRequest request,HttpServletResponse response,String etag,Instant modified,boolean pinned){
    response.setHeader("ETag",etag);
    response.setDateHeader("Last-Modified",modified.toEpochMilli());
    if(!pinned)response.setHeader("Cache-Control","public, max-age=60, must-revalidate");
    String condition=request.getHeader("If-None-Match");
    if(condition!=null && Arrays.stream(condition.split(",")).map(String::trim)
        .anyMatch(t->t.equals("*") || t.equals(etag) || t.equals("W/"+etag))){
      response.setStatus(304);
      return true;
    }
    return false;
  }

  static LakeObjectStoragePort.Range range(String raw,String validator,String tag,long bytes){
    // A date alone cannot tell apart two replacements in one second.
    if(raw==null || validator!=null && !validator.equals(tag) || !raw.matches("bytes=[0-9]*-[0-9]*"))return null;
    var sides=raw.substring(6).split("-",-1);
    long first=sides[0].isEmpty()?Math.max(0,bytes-Long.parseLong(sides[1])):Long.parseLong(sides[0]);
    long last=sides[0].isEmpty() || sides[1].isEmpty()?bytes-1:Math.min(bytes-1,Long.parseLong(sides[1]));
    return new LakeObjectStoragePort.Range(first,last);
  }

  private void send(Download current,Format format,HttpServletRequest request,HttpServletResponse response) throws IOException {
    String etag=tag(current.digest());
    response.setContentType(OpenDataWorker.media(format));
    response.setHeader("Accept-Ranges","bytes");
    if(cached(request,response,etag,current.modified(),current.pinned()))return;
    LakeObjectStoragePort.Range range;
    try{range=range(request.getHeader("Range"),request.getHeader("If-Range"),etag,current.bytes());}
    catch(IllegalArgumentException invalid){
      response.setHeader("Content-Range","bytes */"+current.bytes());
      response.setStatus(416);
      return;
    }
    long length=current.bytes();
    if(range!=null){
      length=range.last()-range.first()+1;
      response.setStatus(206);
      response.setHeader("Content-Range","bytes "+range.first()+"-"+range.last()+"/"+current.bytes());
    }
    response.setContentLengthLong(length);
    if("HEAD".equals(request.getMethod()))return;
    try(var body=storage.getObject().open(current.locator(),range)){
      if(body.transferTo(response.getOutputStream())!=length)throw new EOFException();
    }
  }
}
