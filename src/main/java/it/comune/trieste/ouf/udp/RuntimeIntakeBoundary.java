package it.comune.trieste.ouf.udp;

import jakarta.servlet.http.*;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.*;
import org.springframework.web.servlet.config.annotation.*;

/** Reject unauthenticated intake before request-body conversion or owner storage access. */
@Configuration
public class RuntimeIntakeBoundary implements WebMvcConfigurer {
  private final RuntimeIntakeAuthorization authorization;
  public RuntimeIntakeBoundary(RuntimeIntakeAuthorization authorization){this.authorization=authorization;}
  @Override public void addInterceptors(InterceptorRegistry registry){
    registry.addInterceptor(new HandlerInterceptor(){
      @Override public boolean preHandle(HttpServletRequest request,HttpServletResponse response,Object handler){
        response.setHeader("Cache-Control","no-store");
        if(LotControl.PATH.equals(request.getAttribute(org.springframework.web.servlet.HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE))){
          var variables=(java.util.Map<?,?>)request.getAttribute(org.springframework.web.servlet.HandlerMapping.URI_TEMPLATE_VARIABLES_ATTRIBUTE);
          LotControl.admit(authorization,request,(String)variables.get("producer"),(String)variables.get("kind"));
          return true;
        }
        if(LotCompatibility.PATH.equals(request.getAttribute(org.springframework.web.servlet.HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE))){
          authorization.admitMapping(request);
          return true;
        }
        authorization.admitIngestion(request,LotApi.OUTCOMES.equals(
            request.getAttribute(org.springframework.web.servlet.HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE))
            ? LotApi.WRITE : "udp.candidate.write");
        return true;
      }
    }).addPathPatterns(LotApi.HANDOFFS,LotApi.OUTCOMES,LotBulk.MANIFESTS,LotBulk.GROUPS,LotCompatibility.PATH,LotControl.PATH);
    registry.addInterceptor(new HandlerInterceptor(){@Override public boolean preHandle(HttpServletRequest request,HttpServletResponse response,Object handler){
      if(authorization.deferred && "GET".equals(request.getMethod()))response.setHeader("Cache-Control","no-store");
      String capability=request.getRequestURI().startsWith("/api/internal/v1/lake/")?"datalake.write":"udp.candidate.write";
      authorization.admit(request,capability);
      if(authorization.ownerBound(request) && !"datalake.write".equals(capability))throw LotHead.denied();
      if(request.getContentLengthLong()>10_485_760)throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.PAYLOAD_TOO_LARGE,"UDP_INTAKE_BODY_LIMIT");return true;
    }}).addPathPatterns(HandoffApi.LEGACY_PATH,HandoffApi.LEGACY_PATH+"/**",HandoffApi.OUTCOMES_PATH,
        HandoffApi.ROW_V1_PATH,"/api/internal/v1/lake/objects");
  }
}
