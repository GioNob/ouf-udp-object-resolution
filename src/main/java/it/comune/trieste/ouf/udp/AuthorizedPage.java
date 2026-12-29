package it.comune.trieste.ouf.udp;

import java.util.*;
import java.util.function.*;

/** A block boundary is private. Only the next permitted result proves truncation.
 * At the work ceiling we can promise continuation, not another visible result. */
record AuthorizedPage<T,K>(List<T> items,K next,boolean partial){
  static final int WORK=10_000;
  boolean more(){return next!=null && !partial;}

  interface Fetch<R,K>{List<R> read(K after,int limit);}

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
    for(int left=WORK;;){
      int count=Math.min(left,block);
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
      if(end)return new AuthorizedPage<>(visible,null,false);
      after=position.apply(rows.getLast());
      left-=count;
      block=Math.min(maxBlock,block*2);
      if(left==0 || expired.getAsBoolean())return new AuthorizedPage<>(visible,after,true);
    }
  }

  // Queries with a fixed result cap expose a resume token only for an interrupted scan.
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
