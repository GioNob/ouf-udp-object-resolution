package it.comune.trieste.ouf.udp;

import static it.comune.trieste.ouf.udp.LotContract.*;
import static it.comune.trieste.ouf.udp.OpenDataFiles.*;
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

  private record Page(UUID id,String partition,OpenDataCatalog.Table table,Instant changed,boolean urgent){}
  private record Download(String locator,String digest,long bytes,Instant modified){}
  private static final class Missing extends RuntimeException {}
  private static final class Gone extends RuntimeException {}
  private static final class Busy extends RuntimeException {}

  /** Common gate for pages, catalogues, full and conditional requests. Only the current file gets a locator. */
  private List<Page> authorized(String name){
    if(!state.enabled())throw new Missing();
    var pages=state.db.sql("""
        select * from ouf_udp.open_data_page where tenant_id=:tenant and (cast(:name as text) is null or name=:name)
        order by name
        """).param("tenant",config.tenant()).param("name",name,java.sql.Types.VARCHAR).query((r,i)->{
          boolean live="PUBLISHED".equals(r.getString("state"));
          var issued=r.getTimestamp("issued").toInstant().atOffset(ZoneOffset.UTC).toLocalDate();
          var changed=r.getTimestamp(live?"published_at":"removed_at").toInstant();
          var report=live?JSON.convertValue(read(r.getString("report")),Report.class):null;
          var table=new OpenDataCatalog.Table(state.rule(read(r.getString("rule"))),issued,
              changed.atOffset(ZoneOffset.UTC).toLocalDate(),report);
          return new Page(r.getObject("id",UUID.class),r.getString("partition_id"),table,changed,r.getBoolean("urgent"));
        }).list();
    if(name!=null && pages.isEmpty())throw new Missing();
    for(var page:pages){
      if(page.table().removed()){
        if(page.urgent() && name!=null)throw new Busy();
      }else OpenDataSource.current(state.lots,page.partition(),config.tenant());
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
          new Download(r.getString(1),r.getString(2),r.getLong(3),page.changed())).optional().orElseThrow(Busy::new);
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
        pages.stream().map(Page::changed).max(Instant::compareTo).orElse(Instant.EPOCH)))return;
    response.setContentLengthLong(bytes.length);
    if(!"HEAD".equals(request.getMethod()))response.getOutputStream().write(bytes);
  }

  private static String tag(String hash){return "\""+hash+"\"";}
  private static boolean cached(HttpServletRequest request,HttpServletResponse response,String etag,Instant modified){
    response.setHeader("ETag",etag);
    response.setDateHeader("Last-Modified",modified.toEpochMilli());
    response.setHeader("Cache-Control","public, max-age=60, must-revalidate");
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
    if(cached(request,response,etag,current.modified()))return;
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
