package it.comune.trieste.ouf.udp;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One instance per scheduled worker. It only sees failures of the cycle itself: acquisition, or
 * recording an outcome. Failures of one lot never get here. It waits longer each time and never stops.
 */
final class LotWorkerCycle {
  private static final Logger LOG=LoggerFactory.getLogger(LotWorkerCycle.class);
  private static final long MAX_SECONDS=60;
  private final String worker;
  LongSupplier nanos=System::nanoTime;
  private int failures;
  private long failedAt;
  private long delay;

  LotWorkerCycle(Class<?> worker){
    this.worker=worker.getSimpleName();
  }

  void run(Runnable cycle){
    if(waiting())return;
    try{
      cycle.run();
    }catch(RuntimeException failure){
      // Leave the durable reservation intact. It expires after five minutes.
      failed(failure);
      return;
    }
    succeeded();
  }

  private synchronized boolean waiting(){
    return failures>0 && nanos.getAsLong()-failedAt<delay;
  }

  private synchronized void failed(RuntimeException failure){
    long seconds=Math.min(MAX_SECONDS,1L<<Math.min(failures,6));
    failures=Math.min(failures+1,Integer.MAX_VALUE-1);
    failedAt=nanos.getAsLong();
    delay=TimeUnit.SECONDS.toNanos(seconds)+ThreadLocalRandom.current().nextLong(TimeUnit.SECONDS.toNanos(seconds)/5+1);
    // At the longest delay this is about one line per hour.
    if(failures==1 || failures%60==0)LOG.warn("UDP_LOT_WORKER_RETRY worker={} failure={} consecutive={}",
        worker,failure.getClass().getSimpleName(),failures);
  }

  private synchronized void succeeded(){
    if(failures>0)LOG.info("UDP_LOT_WORKER_RECOVERED worker={} failures={}",worker,failures);
    failures=0;
  }
}
