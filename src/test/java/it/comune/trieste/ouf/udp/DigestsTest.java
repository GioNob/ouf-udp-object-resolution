package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;

import it.comune.trieste.ouf.udp.Digests.Digest;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.*;
import org.junit.jupiter.api.Test;

class DigestsTest {
  @Test void isTheSameAsAMapWhateverItsSize(){
    var random=new Random(7);
    var expected=new HashMap<Digest,Long>();
    var digests=new Digests(1);
    for(int i=0;i<50_000;i++){
      // Few values in each half, so that many digests share one: the place must not depend on one half only.
      var key=random.nextBoolean()?new Digest(random.nextInt(200),1+random.nextInt(200)):Digest.of(UUID.randomUUID());
      assertThat(digests.contains(key)).isEqualTo(expected.containsKey(key));
      digests.count(key,i);
      expected.merge(key,(long)i,Long::sum);
    }
    assertThat(digests.size()).isEqualTo(expected.size());
    var found=new HashMap<Digest,Long>();
    digests.each((key,table,at)->assertThat(found.put(key,table[at])).isNull());
    assertThat(found).isEqualTo(expected);
    expected.forEach((key,n)->assertThat(digests.number(key)).isEqualTo(n));
    assertThat(digests.number(new Digest(-1,-1))).isZero();
    assertThatThrownBy(()->digests.add(new Digest(0,0))).hasMessage("UDP_LOT_INVALID");
  }

  @Test void severalThreadsNeverLoseACountOrAddTwice() throws Exception {
    var keys=IntStream.range(0,5_000).mapToObj(i->Digest.of(UUID.randomUUID())).toList();
    var counts=new Digests(1);
    var once=new Digests(0);
    try(var pool=Executors.newFixedThreadPool(8)){
      var added=new ArrayList<Future<Integer>>();
      for(int t=0;t<8;t++)added.add(pool.submit(()->{
        int mine=0;
        for(var key:keys){
          counts.count(key,1);
          if(once.add(key))mine++;
        }
        return mine;
      }));
      int all=0;
      for(var one:added)all+=one.get();
      assertThat(all).isEqualTo(keys.size());
    }
    keys.forEach(key->assertThat(counts.number(key)).isEqualTo(8));
  }

  @Test void anObjectReachedByTwoRowsIsAmbiguousInAnyOrder() throws Exception {
    var first=UUID.randomUUID();
    var second=UUID.randomUUID();
    var index=new LotIndex(id->id);
    try(var pool=Executors.newFixedThreadPool(4)){
      for(int i=0;i<2_000;i++){
        String key=LotContract.hash("key "+i);
        pool.execute(()->index.root(key,first));
        pool.execute(()->index.root(key,second));
      }
    }
    for(int i=0;i<2_000;i++){
      String key=LotContract.hash("key "+i);
      assertThatThrownBy(()->index.target(key)).hasMessage("MULTIPLE_MATCHES");
    }
    assertThatThrownBy(()->index.target(LotContract.hash("another"))).hasMessage("NO_MATCH");
  }

  @Test void theFirstBindingOwnsTheKeyAndTheEarlierIdentityStays(){
    String key=LotContract.hash("key");
    var bindings=new TreeSet<>(List.of(LotContract.hash("a"),LotContract.hash("b"),LotContract.hash("c")));
    var delivered=new HashMap<String,UUID>();
    bindings.forEach(b->delivered.put(b,UUID.randomUUID()));
    var earlier=UUID.randomUUID();
    for(var before:Arrays.asList(null,earlier))for(var order:List.of(List.copyOf(bindings),List.copyOf(bindings.descendingSet()))){
      var index=new LotIndex(id->id);
      order.forEach(b->index.canonical(b,delivered.get(b),key,true,false));
      index.settle(k->before);
      var owner=before==null?delivered.get(bindings.first()):before;
      for(String b:bindings){
        assertThat(index.kind(b)).isEqualTo(b.equals(bindings.first())?LotIndex.Kind.OWN:LotIndex.Kind.ALIAS);
        assertThat(index.urban(b,delivered.get(b))).isEqualTo(owner);
      }
      assertThat(index.target(key)).isEqualTo(owner);
      assertThat(index.shared(owner)).isTrue();
      var stable=new ArrayList<List<Object>>();
      index.stable((k,b,urban)->stable.add(List.of(k,b,urban)));
      assertThat(stable).containsExactly(List.of(key,bindings.first(),owner));
      assertThat(index.stable()).isOne();
    }
  }

  @Test void equalRowsAreNumberedInTheOrderOfTheFile(){
    var index=new LotIndex(id->id);
    for(long row=4_999;row>=0;row--)index.occurrence(LotContract.hash(row%3==0?"same":"row "+row),row);
    index.settle(k->null);
    for(long row=0;row<5_000;row++)assertThat(index.number(row)).isEqualTo(row%3==0?(int)(row/3)+1:1);
  }

  /** The rows of a file still arriving, some at a time. */
  @Test void equalRowsHaveTheSameNumberInBothWays(){
    var random=new Random(447);
    for(int turn=0;turn<50;turn++){
      var whole=new LotIndex(id->id);
      var arriving=new LotIndex(id->id);
      var rows=new TreeMap<Long,String>();
      // Rows without elements, and rows without a controlled value: neither are told apart.
      var without=new HashSet<Long>();
      int contents=1+random.nextInt(2_000);
      for(long row=0;row<3_000;row++){
        if(random.nextInt(10)==0)continue;
        rows.put(row,LotContract.hash("row "+random.nextInt(contents)));
        if(random.nextInt(3)==0)without.add(row);
      }
      rows.forEach((row,content)->whole.occurrence(content,row));
      whole.repeated().stream().filter(row->without.contains((long)row)).forEach(whole::single);
      whole.settle(k->null);
      for(long from=0,until;from<3_000;from=until){
        until=Math.min(3_000,from+1+random.nextInt(900));
        arriving.following(rows.subMap(from,until),asked->asked.stream().filter(row->!without.contains(row)).collect(Collectors.toSet()));
      }
      for(long row:rows.keySet())if(!without.contains(row))assertThat(arriving.number(row)).as("row "+row).isEqualTo(whole.number(row));
    }
  }
}
