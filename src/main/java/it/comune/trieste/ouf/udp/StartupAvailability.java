package it.comune.trieste.ouf.udp;

import jakarta.annotation.PreDestroy;
import jakarta.servlet.Filter;
import jakarta.servlet.http.*;
import java.sql.*;
import java.time.*;
import java.util.concurrent.*;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.*;
import org.springframework.boot.flyway.autoconfigure.FlywayMigrationStrategy;
import org.springframework.boot.health.contributor.*;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.*;
import org.springframework.core.Ordered;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.security.oauth2.jwt.JwtDecoder;

@PropertySource("classpath:udp-startup.properties")
@Configuration(value="dbHealthIndicator", proxyBeanMethods=false)
class StartupAvailability implements HealthIndicator, ApplicationRunner {
  private final ExecutorService observers = Executors.newVirtualThreadPerTaskExecutor();
  final StartupCheck database;
  private final IamKeys iam;
  private boolean initialized;

  StartupAvailability(DataSource source, ObjectProvider<Flyway> migrations,
      ObjectProvider<JwtDecoder> decoder, Clock startupClock) {
    iam = decoder.getIfAvailable() instanceof IamKeys keys ? keys : null;
    database = new StartupCheck("DATABASE", startupClock, 10, () -> {
      try {
        try (var connection = source.getConnection()) {
          if (connection == null || !connection.isValid(2)) throw new StartupCheck.Waiting();
        }
        if (!initialized) {
          migrations.ifAvailable(Flyway::migrate);
          initialized = true;
        }
      } catch (SQLException failure) {
        throw new StartupCheck.Waiting(failure);
      }
    });
  }

  @org.springframework.beans.factory.annotation.Autowired(required=false)
  void persistIam(ReadDeadlines store){if(iam!=null)iam.persist(store);}

  @Bean static Clock startupClock() { return Clock.systemUTC(); }

  @Bean static FlywayMigrationStrategy deferredMigration() { return flyway -> {}; }

  @org.springframework.beans.factory.annotation.Autowired
  void validateLocalSettings(@org.springframework.beans.factory.annotation.Value("${spring.datasource.password:}") String password) {
    if (password.isBlank() || password.startsWith("${")) throw new IllegalStateException("UDP_DB_PASSWORD_REQUIRED");
  }

  @Override public void run(ApplicationArguments arguments) {
    database.poll();
    if (iam != null) iam.check.poll();
    running = true;
  }

  private volatile boolean running;

  // Use Boot's existing scheduler only for dispatch. Slow probes never occupy the worker thread.
  @org.springframework.scheduling.annotation.Scheduled(fixedRate=1000)
  void observe() {
    if (!running) return;
    if (iam != null) observers.execute(iam.check::poll);
    observers.execute(database::poll);
  }

  @PreDestroy void stop() { observers.shutdownNow(); }

  private static boolean databaseReady(StartupCheck.Result db) { return db.started() && db.failures() < 2; }

  private boolean iamReady() { return iam == null || iam.ready(); }

  @Override public Health health() {
    var db = database.result();
    boolean iamReady = iamReady();
    var health = databaseReady(db) && iamReady ? Health.up() : Health.outOfService();
    if (db.state() != StartupCheck.State.READY) health.withDetail("DATABASE", db.state().name());
    if (iam != null && (!iamReady || iam.check.state() != StartupCheck.State.READY))
      health.withDetail("IAM", iam.check.state() == StartupCheck.State.INVALID ? "INVALID" : "WAITING");
    return health.build();
  }

  @Bean FilterRegistrationBean<Filter> startupBarrier() {
    Filter filter = (request, response, chain) -> {
      var r = (HttpServletRequest) request;
      var db = database.result();
      var path = r.getRequestURI().substring(r.getContextPath().length());
      if (path.equals("/actuator/health") || path.startsWith("/actuator/health/")
          || databaseReady(db) && iamReady()) {
        chain.doFilter(request, response);
      } else {
        var s = (HttpServletResponse) response;
        // An invalid answer is checked again too: health names it, people see a wait.
        s.setHeader("X-OUF-Startup", "waiting");
        s.setHeader("Retry-After", "5");
        s.setStatus(503);
      }
    };
    var registration = new FilterRegistrationBean<>(filter);
    registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
    return registration;
  }

  // All module workers use fixed delay. Keep their cadence, without touching an unmigrated database.
  @Bean ThreadPoolTaskScheduler taskScheduler(org.springframework.boot.task.ThreadPoolTaskSchedulerBuilder builder) {
    return builder.configure(new ThreadPoolTaskScheduler() {
      // A turn met before the database is ready is only postponed, never lost until the next period.
      private ScheduledFuture<?> cadence(Runnable task, Instant start, Duration delay) {
        var ran = new java.util.concurrent.atomic.AtomicBoolean();
        var retry = delay.compareTo(Duration.ofSeconds(1)) < 0 ? delay : Duration.ofSeconds(1);
        return super.schedule(() -> {
          ran.set(databaseReady(database.result()));
          if (ran.get()) task.run();
        }, turn -> turn.lastCompletion() == null ? start : turn.lastCompletion().plus(ran.get() ? delay : retry));
      }
      @Override public ScheduledFuture<?> scheduleWithFixedDelay(Runnable task, Instant start, Duration delay) {
        return cadence(task, start, delay);
      }
      @Override public ScheduledFuture<?> scheduleWithFixedDelay(Runnable task, Duration delay) {
        return cadence(task, getClock().instant(), delay);
      }
    });
  }
}
