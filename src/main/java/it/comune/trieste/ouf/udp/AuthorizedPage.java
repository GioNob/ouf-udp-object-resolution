package it.comune.trieste.ouf.udp;

import java.util.*;
import java.util.function.*;

/** Only a permitted lookahead proves truncation. Scan positions never leave this request. */
record AuthorizedPage<T,K>(List<T> items,K next,boolean partial){
  static final int WORK=10_000;
  boolean more(){return next!=null && !partial;}

  interface Fetch<R,K>{List<R> read(K after,int limit);}

  // Resume privately in the same snapshot. Reserve two seconds of the
  // ten-second transaction for projection. Never turn an unproved lookahead
  // into a cursor, a partial bit or a special HTTP status.
  static final class Window {
    private final long started=System.nanoTime();
    private int left=WORK;
    private boolean finalSlice;

    int count(int block){
      if(System.nanoTime()-started>=8_000_000_000L || Thread.currentThread().isInterrupted())return 0;
      return Math.min(left,block);
    }

    // Polling is identical for natural exhaustion and a time stop. A new
    // request must start with current authority, never a cached denied seek.
    static <V> V terminal(V value){
      if(org.springframework.web.context.request.RequestContextHolder.getRequestAttributes()
          instanceof org.springframework.web.context.request.ServletRequestAttributes request){
        var response=request.getResponse();
        if(response!=null && !response.containsHeader("Retry-After"))response.setHeader("Retry-After","5");
      }
      return value;
    }
    void advance(int count,boolean expired){
      left-=count;
      if(finalSlice)return;
      // A soft search deadline allows one last private slice. Repeated
      // expiration must not keep topping up the remaining work.
      if(expired)finalSlice=true;
      if(left==0 || expired)left=WORK;
    }
  }

  static List<Map<String,Object>> reviews(Fetch<UUID,Integer> fetch,Function<UUID,Map<String,Object>> review,String kind){
    var result=new ArrayList<Map<String,Object>>();
    var window=new Window();
    for(int skip=0;;skip=Math.addExact(skip,100)){
      int count=window.count(100);
      if(count==0)return Window.terminal(result);
      var ids=fetch.read(skip,count);
      for(var id:ids){
        try{
          var card=review.apply(id);
          result.add(Map.of("id",id,"objectId",card.get("objectId"),"propertyIri",card.get("propertyIri"),
              "reviewUrl","/trusted-human/r2f?kind="+kind+"&id="+id));
          if(result.size()==100)return result;
        }catch(org.springframework.web.server.ResponseStatusException denied){
          if(!Set.of(403,404,409).contains(denied.getStatusCode().value()))throw denied;
        }
      }
      if(ids.size()<count)return Window.terminal(result);
      window.advance(count,false);
    }
  }

  static <R,K,T> AuthorizedPage<T,K> scan(int size,K after,int block,Fetch<R,K> fetch,
                                         Function<R,K> position,Function<R,T> project){
    return scan(size,after,block,fetch,position,rows->project,()->false);
  }

  static <R,K,T> AuthorizedPage<T,K> scan(int size,K after,int block,Fetch<R,K> fetch,
      Function<R,K> position,Function<List<R>,Function<R,T>> prepare,BooleanSupplier expired){
    return scan(size,after,block,block,fetch,position,prepare,expired);
  }

  static <R,K,T> AuthorizedPage<T,K> scan(int size,K after,int block,int maxBlock,Fetch<R,K> fetch,
      Function<R,K> position,Function<List<R>,Function<R,T>> prepare,BooleanSupplier expired){
    var visible=new ArrayList<T>();
    K last=after;
    var window=new Window();
    while(true){
      int count=window.count(block);
      if(count==0)return Window.terminal(new AuthorizedPage<>(visible,null,false));
      var rows=fetch.read(after,count+1);
      boolean end=rows.size()<=count;
      if(!end)rows=rows.subList(0,count);
      if(!rows.isEmpty()){
        var project=prepare.apply(rows);
        for(var row:rows){
          T item=project.apply(row);
          if(item==null)continue;
          if(visible.size()==size)return new AuthorizedPage<>(visible,last,false);
          visible.add(item);
          last=position.apply(row);
        }
      }
      if(end)return Window.terminal(new AuthorizedPage<>(visible,null,false));
      after=position.apply(rows.getLast());
      window.advance(count,expired.getAsBoolean());
      block=Math.min(maxBlock,block*2);
    }
  }

  // Offsets are for internal fetches and previously issued tokens only.
  static <R> AuthorizedPage<R,Integer> bounded(int size,int start,Fetch<R,Integer> fetch,
                                              Function<List<R>,Predicate<R>> authorize){
    record At<R>(int offset,R row){}
    return scan(size,start,Math.max(256,size+1),(offset,limit)->{
      var rows=fetch.read(offset,limit);
      var indexed=new ArrayList<At<R>>(rows.size());
      for(var row:rows)indexed.add(new At<>(++offset,row));
      return indexed;
    },At::offset,rows->{
      var allowed=authorize.apply(rows.stream().map(At::row).toList());
      return at->allowed.test(at.row())?at.row():null;
    },()->false);
  }
}
