package it.comune.trieste.ouf.udp;

import java.time.Duration;
import org.springframework.http.*;
import org.springframework.web.server.ResponseStatusException;

/** The vocabulary cannot be read now. Whoever needs it keeps its place and asks again. */
final class CodelistWait extends ResponseStatusException {
  private final long seconds;
  CodelistWait(Duration after){this(after,null);}
  CodelistWait(Duration after,CodelistMemory.TooLarge cause){
    super(HttpStatus.SERVICE_UNAVAILABLE,cause==null?"UDP_CODELIST_MEMORY_BUSY":CodelistMemory.TOO_LARGE,cause);
    seconds=after==null?5:after.toSeconds();
  }
  @Override public HttpHeaders getHeaders(){
    var headers=new HttpHeaders();
    headers.set(HttpHeaders.RETRY_AFTER,Long.toString(seconds));
    return headers;
  }
}
