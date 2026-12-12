package it.comune.trieste.ouf.udp;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.util.List;
import java.util.stream.Stream;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import org.springframework.web.util.ServletRequestPathUtils;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;

/** Bounds chunked as well as declared-length bodies before JSON allocation. */
@Component @Order(0)
public class RuntimeIntakeSizeFilter extends OncePerRequestFilter {
  private static final long LIMIT=10_485_760;
  private static final List<PathPattern> INTAKE_PATHS = Stream.of(HandoffApi.LEGACY_PATH, HandoffApi.ROW_V1_PATH,
      LotApi.HANDOFFS,LotApi.OUTCOMES,LotCompatibility.PATH,LotControl.PATH,
      ApiPropertyRetirement.PATH, "/api/internal/v1/lake/objects").map(PathPatternParser.defaultInstance::parse).toList();

  @Override protected boolean shouldNotFilter(HttpServletRequest request){
    var path = ServletRequestPathUtils.parse(request).pathWithinApplication();
    return INTAKE_PATHS.stream().noneMatch(pattern -> pattern.matches(path));
  }
  @Override protected void doFilterInternal(HttpServletRequest request,HttpServletResponse response,FilterChain chain)throws ServletException,IOException{
    var path=ServletRequestPathUtils.parse(request).pathWithinApplication();
    long limit=Stream.of(LotApi.HANDOFFS,LotApi.OUTCOMES,LotCompatibility.PATH,LotControl.PATH)
        .anyMatch(route->PathPatternParser.defaultInstance.parse(route).matches(path))?2*1024*1024:LIMIT;
    if(request.getContentLengthLong()>limit){response.sendError(413);return;}
    chain.doFilter(new HttpServletRequestWrapper(request){
      private ServletInputStream bounded;
      @Override public ServletInputStream getInputStream()throws IOException{
        if(bounded==null){var input=super.getInputStream();bounded=new ServletInputStream(){
          private long count;
          private void received(int n)throws IOException{if(n>0&&((count+=n)>limit))throw new IOException("UDP_INTAKE_BODY_LIMIT");}
          @Override public int read()throws IOException{int n=input.read();received(n<0?0:1);return n;}
          @Override public int read(byte[] b,int off,int len)throws IOException{int n=input.read(b,off,(int)Math.min(len,limit-count+1));received(n);return n;}
          @Override public boolean isFinished(){return input.isFinished();}@Override public boolean isReady(){return input.isReady();}@Override public void setReadListener(ReadListener listener){input.setReadListener(listener);}
          @Override public void close()throws IOException{input.close();}
        };}return bounded;
      }
    },response);
  }
}
