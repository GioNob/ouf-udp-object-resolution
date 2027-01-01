package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;
import java.time.*;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Status;
import org.springframework.mock.web.*;

class StartupAvailabilityTest {
  final Clock clock=mock(Clock.class);
  void at(long second){when(clock.instant()).thenReturn(Instant.EPOCH.plusSeconds(second));}

  @Test void bootCanBuildTheBarrierWithoutConnecting() throws Exception {
    var source=mock(DataSource.class);
    when(source.getConnection()).thenThrow(new java.sql.SQLException("offline","08001"));
    new org.springframework.boot.test.context.runner.ApplicationContextRunner()
        .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations.of(
            org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration.class,
            org.springframework.boot.autoconfigure.task.TaskSchedulingAutoConfiguration.class))
        .withUserConfiguration(StartupAvailability.class)
        .withBean(DataSource.class,()->source)
        .withPropertyValues("spring.datasource.password=fixture","spring.task.scheduling.pool.size=3",
            "spring.task.scheduling.thread-name-prefix=udp-check-")
        .run(context->{
          assertThat(context).hasNotFailed();
          assertThat(context.getEnvironment().getProperty("management.endpoint.health.group.readiness.include"))
              .isEqualTo("readinessState,db");
          assertThat(context.getEnvironment().getProperty("spring.datasource.hikari.initialization-fail-timeout")).isEqualTo("-1");
          var scheduler=context.getBean(org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler.class);
          assertThat(scheduler.getThreadNamePrefix()).isEqualTo("udp-check-");
          assertThat(scheduler.getScheduledThreadPoolExecutor().getCorePoolSize()).isEqualTo(3);
          var startup=context.getBean(StartupAvailability.class);
          startup.run(null);
          assertThat(startup.health().getStatus()).isEqualTo(Status.OUT_OF_SERVICE);
          var chain=new MockFilterChain();
          startup.startupBarrier().getFilter().doFilter(new MockHttpServletRequest("GET","/actuator/health/liveness"),
              new MockHttpServletResponse(),chain);
          assertThat(chain.getRequest()).isNotNull();
        });
  }

  @Test void aLongPeriodJobMetBeforeTheDatabaseIsPostponedNotSkipped() throws Exception {
    var source=mock(DataSource.class);
    var connection=mock(java.sql.Connection.class);
    when(source.getConnection()).thenThrow(new java.sql.SQLException("offline","08001")).thenReturn(connection);
    when(connection.isValid(2)).thenReturn(true);
    var startup=new StartupAvailability(source,mock(),mock(),clock);
    at(0);
    startup.database.poll();
    var scheduler=startup.taskScheduler(new org.springframework.boot.task.ThreadPoolTaskSchedulerBuilder());
    scheduler.initialize();
    try{
      var ran=new java.util.concurrent.CountDownLatch(1);
      var job=scheduler.scheduleWithFixedDelay(ran::countDown,Instant.now(),Duration.ofHours(1));
      assertThat(ran.await(200,java.util.concurrent.TimeUnit.MILLISECONDS)).isFalse();
      at(6);
      startup.database.poll();
      assertThat(ran.await(10,java.util.concurrent.TimeUnit.SECONDS)).isTrue();
      await(()->job.getDelay(java.util.concurrent.TimeUnit.MINUTES)>50);
    }finally{scheduler.shutdown();}
  }

  private static void await(java.util.function.BooleanSupplier reached) throws Exception {
    for(int i=0;i<100 && !reached.getAsBoolean();i++)Thread.sleep(20);
    assertThat(reached.getAsBoolean()).isTrue();
  }

  @Test void failedMigrationIsRetriedBeforeOpeningAndNeverRepeatedOnASingleMiss() throws Exception {
    var source=mock(DataSource.class);
    var connection=mock(java.sql.Connection.class);
    when(source.getConnection()).thenReturn(connection);
    when(connection.isValid(2)).thenReturn(true,true,false,true);
    var flyway=mock(org.flywaydb.core.Flyway.class);
    when(flyway.migrate()).thenThrow(new org.flywaydb.core.api.FlywayException("offline")).thenReturn(null);
    var provider=new org.springframework.beans.factory.support.DefaultListableBeanFactory();
    provider.registerSingleton("flyway",flyway);
    var startup=new StartupAvailability(source,provider.getBeanProvider(org.flywaydb.core.Flyway.class),mock(),clock);
    assertThatThrownBy(()->startup.validateLocalSettings(" ")).hasMessage("UDP_DB_PASSWORD_REQUIRED");
    for(long second:new long[]{0,6,16,22}){
      at(second);
      startup.database.poll();
      assertThat(startup.health().getStatus()).isEqualTo(second==0?Status.OUT_OF_SERVICE:Status.UP);
    }
    verify(flyway,times(2)).migrate();
  }

  @Test void databaseRecoversAndOneMissDoesNotCloseTraffic() throws Exception {
    var source=mock(DataSource.class);
    var connection=mock(java.sql.Connection.class);
    when(source.getConnection()).thenThrow(new java.sql.SQLException()).thenReturn(connection);
    when(connection.isValid(2)).thenReturn(true,false,false,true);
    var startup=new StartupAvailability(source, mock(), mock(), clock);
    for(long second:new long[]{0,6,16,22,40}){
      at(second);
      startup.database.poll();
      boolean open=second==6 || second==16 || second==40;
      assertThat(startup.health().getStatus()).isEqualTo(open?Status.UP:Status.OUT_OF_SERVICE);
      var response=new MockHttpServletResponse();
      startup.startupBarrier().getFilter().doFilter(new MockHttpServletRequest("GET","/data"),response,new MockFilterChain());
      assertThat(response.getStatus()).isEqualTo(open?200:503);
    }
  }

  @org.junit.jupiter.api.Test void eachChangeIsSaidOnceWithoutMessages() {
    var log = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(StartupCheck.class);
    var lines = new ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent>();
    lines.start();
    log.addAppender(lines);
    try {
      var now = new java.util.concurrent.atomic.AtomicReference<>(java.time.Instant.EPOCH);
      var clock = org.mockito.Mockito.mock(java.time.Clock.class);
      org.mockito.Mockito.when(clock.instant()).thenAnswer(x -> now.get());
      var failure = new java.util.concurrent.atomic.AtomicReference<RuntimeException>(
          new StartupCheck.Waiting(new java.io.IOException("private.example", new java.net.ConnectException("10.0.0.1"))));
      var check = new StartupCheck("IAM", clock, 10, () -> { if (failure.get() != null) throw failure.get(); });
      for (int i = 0; i < 3; i++) { check.poll(); now.updateAndGet(x -> x.plusSeconds(400)); }
      failure.set(null);
      for (int i = 0; i < 2; i++) { check.poll(); now.updateAndGet(x -> x.plusSeconds(400)); }
      org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of(
          "STARTUP_CHECK name=IAM state=WAITING cause=ConnectException", "STARTUP_CHECK name=IAM state=READY"),
          lines.list.stream().map(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage).toList());
    } finally { log.detachAppender(lines); }
  }
}
