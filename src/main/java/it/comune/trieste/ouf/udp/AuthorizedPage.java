package it.comune.trieste.ouf.udp;

import java.util.*;
import java.util.function.*;

/** Only permitted lookahead proves truncation. A time stop carries a private seek for encryption. */
record AuthorizedPage<T,K>(List<T> items,K next,boolean partial){
  static final int WORK=10_000;
  boolean more(){return next!=null && !partial;}

  interface Fetch<R,K>{List<R> read(K after,int limit);}

  // Reserve two seconds of the transaction for projection. Always inspect the
  // first block so a time stop has a real position, even on a slow first read.
  static final class Window {
    private final LongSupplier nanos;
    private final long started;
    private int left=WORK;
    private boolean finalSlice,advanced;

    static Window start(){return new Window(System::nanoTime);}
    Window(LongSupplier nanos){this.nanos=nanos;started=nanos.getAsLong();}

    long remaining(){return Math.min(8_000_000_000L-elapsed(),OwnerDeadline.remaining()-2_000_000_000L);}
    long elapsed(){return nanos.getAsLong()-started;}

    int count(int block){
      OwnerDeadline.check();
      if(advanced && (remaining()<=0 || Thread.currentThread().isInterrupted()))return 0;
      return Math.min(left,block);
    }

    void advance(int count,boolean expired){
      advanced=true;
      left-=count;
      if(finalSlice)return;
      // A soft search deadline allows one last private slice. Repeated
      // expiration must not keep topping up the remaining work.
      if(left==0 || expired){
        finalSlice=true;
        left=WORK;
      }
    }
  }

  record Reviews(List<Map<String,Object>> items,boolean truncated,String continuation){
    org.springframework.http.ResponseEntity<?> response(){
      var response=org.springframework.http.ResponseEntity.ok();
      if(truncated)response.header("X-OUF-Truncated","true");
      if(continuation!=null)response.header("X-OUF-Partial","true").header("X-OUF-Continuation",continuation);
      return response.body(items);
    }
  }

  record ReviewKey(java.sql.Timestamp created,UUID id){
    String encode(PageCursor cursors,String scope){
      var time=created.toInstant();
      return cursors.seal(scope,PageCursor.put(java.nio.ByteBuffer.allocate(28)
          .putLong(time.getEpochSecond()).putInt(time.getNano()),id));
    }
    static ReviewKey decode(PageCursor cursors,String scope,String token){
      if(token==null)return null;
      var data=cursors.open(scope,token,28);
      return new ReviewKey(java.sql.Timestamp.from(java.time.Instant.ofEpochSecond(data.getLong(),data.getInt())),
          PageCursor.take(data));
    }
  }

  static Reviews reviews(Fetch<ReviewKey,ReviewKey> fetch,Function<UUID,Map<String,Object>> review,String kind,
                         ServingAuthorizationContext auth,PageCursor cursors,String continuation){
    String scope=PageCursor.scope(auth,"reviews",kind);
    ReviewKey start;
    try{start=ReviewKey.decode(cursors,scope,continuation);}
    catch(PageCursor.Invalid invalid){
      throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.BAD_REQUEST,"UDP_CURSOR_INVALID");
    }
    var page=AuthorizedPage.<ReviewKey,ReviewKey,Map<String,Object>>scan(100,start,100,fetch,key->key,key->{
      var id=key.id;
      try{
        var card=review.apply(id);
        return Map.of("id",id,"objectId",card.get("objectId"),"propertyIri",card.get("propertyIri"),
            "reviewUrl","/trusted-human/r2f?kind="+kind+"&id="+id);
      }catch(org.springframework.web.server.ResponseStatusException denied){
        if(!Set.of(403,404,409).contains(denied.getStatusCode().value()))throw denied;
        return null;
      }
    });
    auth.fresh();
    return new Reviews(page.items(),page.more(),page.partial()?page.next.encode(cursors,scope):null);
  }

  static String continuation(AuthorizedPage<?,Integer> page,PageCursor cursors,String scope){
    return page.partial()?cursors.encode(scope,page.next().longValue()):null;
  }

  static <R,K> AuthorizedPage<R,K> permitted(int size,K after,Fetch<R,K> fetch,Function<R,K> position,
                                            Function<List<R>,Predicate<R>> authorize){
    return scan(size,after,Math.max(256,size+1),fetch,position,rows->{
      var allowed=authorize.apply(rows);
      return row->allowed.test(row)?row:null;
    },window->false);
  }

  static <R,K,T> AuthorizedPage<T,K> scan(int size,K after,int block,Fetch<R,K> fetch,
                                         Function<R,K> position,Function<R,T> project){
    return scan(size,after,block,fetch,position,rows->project,window->false);
  }

  static <R,K,T> AuthorizedPage<T,K> scan(int size,K after,int block,Fetch<R,K> fetch,
      Function<R,K> position,Function<List<R>,Function<R,T>> prepare,Predicate<Window> expired){
    return scan(size,after,block,block,fetch,position,prepare,expired);
  }

  static final class TimeStop extends RuntimeException {}

  static <R,K,T> AuthorizedPage<T,K> scan(int size,K after,int block,int maxBlock,Fetch<R,K> fetch,
      Function<R,K> position,Function<List<R>,Function<R,T>> prepare,Predicate<Window> expired){
    return scan(size,after,block,maxBlock,fetch,position,prepare,expired,Window.start());
  }

  static <R,K,T> AuthorizedPage<T,K> scan(int size,K after,int block,int maxBlock,Fetch<R,K> fetch,
      Function<R,K> position,Function<List<R>,Function<R,T>> prepare,Predicate<Window> expired,Window window){
    var visible=new ArrayList<T>();
    K last=after,examined=null;
    try{
      while(true){
        int count=window.count(block);
        if(count==0)return new AuthorizedPage<>(visible,after,true);
        var rows=fetch.read(after,count+1);
        boolean end=rows.size()<=count;
        if(!end)rows=rows.subList(0,count);
        if(!rows.isEmpty()){
          var project=prepare.apply(rows);
          for(var row:rows){
            T item=project.apply(row);
            examined=position.apply(row);
            if(item==null)continue;
            if(visible.size()==size)return new AuthorizedPage<>(visible,last,false);
            visible.add(item);
            last=examined;
          }
        }
        if(end)return new AuthorizedPage<>(visible,null,false);
        after=examined;
        window.advance(count,expired.test(window));
        block=Math.min(maxBlock,block*2);
      }
    }catch(TimeStop stop){
      if(examined==null)throw stop;
      return new AuthorizedPage<>(visible,examined,true);
    }
  }

  // Raw offsets stay internal. Only encrypted continuations leave the service.
  static <R> AuthorizedPage<R,Integer> bounded(int size,int start,Fetch<R,Integer> fetch,
                                              Function<List<R>,Predicate<R>> authorize){
    return indexed(size,start,Math.max(256,size+1),fetch,rows->{
      var allowed=authorize.apply(rows);
      return row->allowed.test(row)?row:null;
    });
  }

  private static <R,T> AuthorizedPage<T,Integer> indexed(int size,int start,int block,Fetch<R,Integer> fetch,
                                            Function<List<R>,Function<R,T>> prepare){
    record At<R>(int offset,R row){}
    return scan(size,start,block,(offset,limit)->{
      var rows=fetch.read(offset,limit);
      var indexed=new ArrayList<At<R>>(rows.size());
      for(var row:rows)indexed.add(new At<>(++offset,row));
      return indexed;
    },At::offset,rows->{
      var project=prepare.apply(rows.stream().map(At::row).toList());
      return at->project.apply(at.row());
    },window->false);
  }
}
