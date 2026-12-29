package it.comune.trieste.ouf.udp;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.transaction.support.TransactionTemplate;

/** One monotonic budget on the synchronous servlet thread. Never part of an authorization or a job lease. */
record OwnerDeadline(LongSupplier clock,long until) {
  static final ThreadLocal<OwnerDeadline> current=new ThreadLocal<>();

  long left(){return until-clock.getAsLong();}

  static long remaining(){
    var deadline=current.get();
    return deadline==null?Long.MAX_VALUE:deadline.left();
  }

  static long nanos(int seconds){
    long left=Math.min(remaining(),TimeUnit.SECONDS.toNanos(seconds));
    if(left<=0)throw PublicationAccessFailure.network();
    return left;
  }

  static Duration limit(int seconds){
    return Duration.ofNanos(nanos(seconds));
  }

  static void check(){
    if(remaining()<=0)throw new TransactionTimedOutException("UDP_REQUEST_TIMEOUT");
  }

  // Never change a shared template. Spring accepts only whole seconds, and zero can disable the timeout.
  static TransactionTemplate limit(TransactionTemplate base){
    if(current.get()==null)return base;
    int seconds=(int)TimeUnit.NANOSECONDS.toSeconds(remaining());
    if(seconds<1)throw new TransactionTimedOutException("UDP_REQUEST_TIMEOUT");
    if(base.getTimeout()>0 && base.getTimeout()<=seconds)return base;
    var copy=new TransactionTemplate(Objects.requireNonNull(base.getTransactionManager()),base);
    copy.setTimeout(seconds);
    return copy;
  }
}
