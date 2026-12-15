package it.comune.trieste.ouf.udp;

import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One instance per scheduled worker. Only a restart clears a permanent failure. */
final class LotWorkerCycle {
  private static final Logger LOG=LoggerFactory.getLogger(LotWorkerCycle.class);
  private final AtomicBoolean blocked=new AtomicBoolean();
  private final String worker;

  LotWorkerCycle(Class<?> worker){
    this.worker=worker.getSimpleName();
  }

  void run(Runnable cycle){
    if(blocked.get())return;
    try{
      cycle.run();
    }catch(RuntimeException failure){
      // Acquisition or recording the outcome failed. Leave the durable reservation intact.
      if(!LotDatabaseFailure.transientDatabase(failure))block(failure);
    }
  }

  boolean retryClaim(RuntimeException failure){
    if(LotDatabaseFailure.transientDatabase(failure))return true;
    // Still record HELD for this claim. Validation failures only affect the lot.
    if(LotDatabaseFailure.database(failure))block(failure);
    return false;
  }

  private void block(RuntimeException failure){
    if(blocked.compareAndSet(false,true))
      LOG.error("UDP_LOT_DATABASE_BLOCKED worker={} failure={} restart required",worker,failure.getClass().getSimpleName());
  }
}
