package it.comune.trieste.ouf.udp;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

class CodelistDoubtWorkerTest {
  @Test void scheduledPollLeavesTheSchedulerFreeDuringDatabaseWait() throws Exception {
    var db=mock(JdbcClient.class);
    var waiting=new CountDownLatch(1);
    var release=new CountDownLatch(1);
    when(db.sql(anyString())).thenAnswer(call->{
      waiting.countDown();
      release.await();
      throw new org.springframework.dao.QueryTimeoutException("synthetic");
    });
    var worker=new CodelistDoubtWorker(db,new TransactionTemplate(mock(org.springframework.transaction.PlatformTransactionManager.class)),null);
    try(var scheduler=Executors.newSingleThreadExecutor()){
      try{
        scheduler.submit(worker::tick);
        assertTrue(waiting.await(5,TimeUnit.SECONDS));
        assertTrue(scheduler.submit(()->true).get(2,TimeUnit.SECONDS));
      }finally{release.countDown();worker.close();}
    }
  }
}
