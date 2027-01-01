package it.comune.trieste.ouf.udp;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.util.List;
import java.util.stream.Stream;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.*;
import org.springframework.web.util.pattern.*;

/**
 * On the bulk routes no answer leaves before its body has been read or discarded. A server that refuses and closes
 * with megabytes still travelling resets the connection, and the sender or the Gateway loses the answer.
 * It comes before the authorization filters, whose refusals need the same care. Nothing is kept in memory.
 */
@Component @Order(Ordered.HIGHEST_PRECEDENCE+10)
@ConditionalOnProperty(name={"ouf.udp.deferred-visibility.enabled","ouf.udp.lot-bulk.enabled"},havingValue="true")
final class LotBulkDrainFilter extends OncePerRequestFilter {
  // Above every limit of the three routes, so that a body slightly too large still gets its 413. Beyond this,
  // or without a declared length, the connection closes: nobody may make us read without an end.
  static final long LIMIT=16*1024*1024;
  private static final List<PathPattern> ROUTES=Stream.of(LotBulk.MANIFESTS,LotBulk.GROUPS,LakeOriginalApi.PATH)
      .map(PathPatternParser.defaultInstance::parse).toList();

  @Override protected boolean shouldNotFilter(HttpServletRequest request){
    var path=ServletRequestPathUtils.parse(request).pathWithinApplication();
    long length=request.getContentLengthLong();
    return length<=0 || length>LIMIT || ROUTES.stream().noneMatch(route->route.matches(path));
  }

  @Override protected void doFilterInternal(HttpServletRequest request,HttpServletResponse response,FilterChain chain)
      throws ServletException,IOException {
    var held=new ContentCachingResponseWrapper(response);
    try{chain.doFilter(request,held);}
    finally{discard(request);}
    held.copyBodyToResponse();
  }

  private static void discard(HttpServletRequest request){
    try{
      var input=request.getInputStream();
      var buffer=new byte[8192];
      while(input.read(buffer)>=0){}
    }catch(IOException | IllegalStateException lost){
      // The sender has gone: there is no one to answer.
    }
  }
}
