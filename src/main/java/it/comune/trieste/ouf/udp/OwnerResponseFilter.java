package it.comune.trieste.ouf.udp;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.*;
import java.util.function.LongSupplier;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.server.PathContainer;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.*;
import org.springframework.web.util.pattern.*;

/** Reserve 500 ms for emitting the answer. Count admission, body, all owner checks and serialization. */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE+5)
public final class OwnerResponseFilter extends OncePerRequestFilter {
  private record Route(String method,PathPattern path,int seconds){
    Route(String method,String path,int seconds){this(method,PathPatternParser.defaultInstance.parse(path),seconds);}
  }
  private static final List<Route> ROUTES=List.of(
      new Route("POST",ObjectSearchReceiptFilter.PATH,10),
      new Route("POST",ObjectSearchReceiptFilter.RELATED_PATH,10),
      new Route("POST",ObjectSearchReceiptFilter.DOUBTS_PATH,10),
      new Route("POST",ObjectSearchReceiptFilter.ACQUISITION_PATH,20),
      new Route("POST",ServingApi.Published.PATH,15),
      new Route("POST",OpenDataPreview.PATH,15),
      new Route("POST",LotHeadApi.QUARANTINE,10),
      new Route("POST",RuntimeLakeApi.PATH,30),
      new Route("PUT",LakeOriginalApi.PATH,25),
      new Route("POST",LotBulk.MANIFESTS,25),
      new Route("POST",LotBulk.GROUPS,25));

  private final LongSupplier clock;
  public OwnerResponseFilter(){this(System::nanoTime);}
  OwnerResponseFilter(LongSupplier clock){this.clock=clock;}

  static int seconds(HttpServletRequest request){
    if(!"POST".equals(request.getMethod()) && !"PUT".equals(request.getMethod()))return 0;
    PathContainer path=ServletRequestPathUtils.parse(request).pathWithinApplication();
    for(var route:ROUTES)
      if(route.method.equals(request.getMethod()) && route.path.matches(path))return route.seconds;
    return 0;
  }

  @Override protected void doFilterInternal(HttpServletRequest request,HttpServletResponse response,FilterChain chain)
      throws IOException,ServletException{
    long start=clock.getAsLong();
    int seconds;
    try{seconds=seconds(request);}
    catch(IllegalArgumentException invalidPath){response.sendError(400);return;}
    if(seconds==0){chain.doFilter(request,response);return;}
    var deadline=new OwnerDeadline(clock,start+TimeUnit.MILLISECONDS.toNanos(seconds*1000L-500));
    var held=new Answer(response,deadline);
    OwnerDeadline.current.set(deadline);
    try{
      // Do not move IAM, servlet I/O or transactions to a detached worker. A stalled dependency cannot
      // prevent the empty 503 from being flushed. Only the original thread can release the result.
      Thread.startVirtualThread(held::watch);
      try{chain.doFilter(request,held);}
      catch(IOException | ServletException | RuntimeException error){
        if(!held.expired() && !(LotDatabaseFailure.database(error) && LotDatabaseFailure.transientDatabase(error)))throw error;
        held.waiting();
        return;
      }
      held.finish();
    }finally{
      held.close();
      OwnerDeadline.current.remove();
    }
  }

  private static final class Answer extends ContentCachingResponseWrapper {
    private final OwnerDeadline deadline;
    private final CountDownLatch done=new CountDownLatch(1);
    private boolean closed;
    Answer(HttpServletResponse response,OwnerDeadline deadline){super(response);this.deadline=deadline;}

    void watch(){
      try{
        if(!done.await(deadline.left(),TimeUnit.NANOSECONDS))waiting();
      }catch(InterruptedException stopped){Thread.currentThread().interrupt();}
      catch(IOException disconnected){ /* No second attempt to write a committed response. */ }
    }
    synchronized void close(){closed=true;done.countDown();}
    synchronized boolean expired(){return closed || deadline.left()<=0;}

    synchronized void waiting()throws IOException{
      if(closed || isCommitted())return;
      close();
      var raw=(HttpServletResponse)getResponse();
      String retry=raw.getHeader("Retry-After");
      raw.reset();
      raw.setStatus(503);
      raw.setHeader("Retry-After",retry==null?"5":retry);
      raw.setHeader("Cache-Control","no-store");
      raw.setContentLength(0);
      raw.flushBuffer();
    }

    synchronized void finish()throws IOException{
      if(expired()){waiting();return;}
      if(getStatus()==503 && !containsHeader("Retry-After"))setHeader("Retry-After","5");
      close();
      copyBodyToResponse();
    }

    // Response bodies stay private until finish. Serialize header updates and early errors with the timer.
    @Override public synchronized boolean isCommitted(){return super.isCommitted();}
    @Override public synchronized ServletOutputStream getOutputStream()throws IOException{return super.getOutputStream();}
    @Override public synchronized java.io.PrintWriter getWriter()throws IOException{return super.getWriter();}
    @Override public synchronized void setHeader(String key,String value){if(!closed)super.setHeader(key,value);}
    @Override public synchronized void addHeader(String key,String value){if(!closed)super.addHeader(key,value);}
    @Override public synchronized void setStatus(int status){if(!closed)super.setStatus(status);}
    @Override public synchronized void setContentType(String type){if(!closed)super.setContentType(type);}
    @Override public synchronized void setCharacterEncoding(String encoding){if(!closed)super.setCharacterEncoding(encoding);}
    @Override public synchronized void reset(){if(!closed)super.reset();}
    @Override public synchronized void sendError(int status)throws IOException{sendError(status,null);}
    @Override public synchronized void sendError(int status,String message)throws IOException{
      if(expired()){waiting();return;}
      if(status==503 && !containsHeader("Retry-After"))setHeader("Retry-After","5");
      super.sendError(status,message);
    }
  }
}
