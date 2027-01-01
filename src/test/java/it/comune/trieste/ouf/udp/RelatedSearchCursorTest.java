package it.comune.trieste.ouf.udp;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;

class RelatedSearchCursorTest {
  private Object read(boolean references){
    var service=mock(RelatedSearchService.class);
    when(service.search(any(),any(),eq("old"))).thenThrow(new PageCursor.Invalid());
    var api=new RelatedSearchApi(service,new ObjectMapper());
    api.references=references;
    var request=new MockHttpServletRequest();
    request.addHeader("X-OUF-Continuation","old");
    request.setAttribute(ServingAuthorizationContext.class.getName(),mock(ServingAuthorizationContext.class));
    try(var context=mockStatic(ServingApi.class)){
      context.when(()->ServingApi.context(request)).thenReturn(mock(ServingAuthorizationContext.class));
      return api.relatedSearch(new ObjectMapper().createObjectNode(),request);
    }
  }

  @Test void staleCursorIsAConflictTheReaderCanRestartFrom(){
    var answer=assertInstanceOf(ResponseEntity.class,read(true));
    assertEquals(409,answer.getStatusCode().value());
    assertEquals(Map.of("status","REJECTED","code","REFERENCE_CURSOR_STALE"),answer.getBody());
  }

  @Test void previousAnswerWithTheFunctionOff(){
    assertThrows(PageCursor.Invalid.class,()->read(false));
  }
}
