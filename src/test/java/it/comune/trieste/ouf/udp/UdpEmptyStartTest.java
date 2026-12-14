package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import it.comune.trieste.ouf.authorization.LocalAuthorization;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import javax.net.ssl.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.config.ConfigDataEnvironmentPostProcessor;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.web.context.support.StandardServletEnvironment;
import software.amazon.awssdk.services.s3.model.S3Exception;

@Isolated("Temporary JVM trust for local OIDC discovery")
class UdpEmptyStartTest {
  private static final String DB_FILE = "OUF_UDP_INSTALL_TEST_DB_FILE";
  private static final String DRIVER_PROPERTIES = "spring.datasource.hikari.data-source-properties";
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final byte[] CONTENT = "{\"fixture\":1}".getBytes(StandardCharsets.UTF_8);
  private static final String HASH = RuntimeLakeApi.hash(CONTENT);
  private static final String TENANT = "fixture-a";
  private static final String AUDIENCE = "fixture-udp";
  @TempDir Path dir;

  @AfterEach void allowTempCleanup() throws Exception {
    try (var files = Files.walk(dir)) {
      files.filter(Files::isRegularFile).forEach(file -> file.toFile().setWritable(true));
    }
  }

  @Test void requiresPrivateSpringOriginAndExplicitProjection() throws Exception {
    var values = bindings();
    UdpInstallConfiguration.validate(config(values));
    for (String key : List.of("SPRING_CONFIG_ADDITIONAL_LOCATION", "PORT", "OUF_UDP_DB_URL", "OUF_UDP_DB_USER",
        "OUF_UDP_IAM_ISSUER", "OUF_UDP_IAM_AUDIENCE", "OUF_UDP_TENANT_ID", "OUF_UDP_RAW_ACCESS_LABEL",
        "OUF_UDP_RAW_RETENTION_CLASS", "OUF_UDP_RAW_RETENTION_DAYS", "OUF_UDP_CANONICAL_SRID",
        "OUF_UDP_QUERY_BUDGET_BULKHEAD_PERMITS", "OUF_UDP_QUERY_BUDGET_BULKHEAD_ACQUIRE_TIMEOUT_MS",
        "OUF_UDP_HISTORICAL_CONTRACT_CATALOG_PATH", "OUF_UDP_GRID_MANIFEST", "OUF_UDP_S3_ENDPOINT",
        "OUF_UDP_S3_REGION", "OUF_UDP_S3_PATH_STYLE", "OUF_UDP_S3_BUCKET", "OUF_UDP_S3_CA_FILE",
        "OUF_UDP_S3_CREDENTIALS_FILE", "OUF_AUTHORIZATION_BUNDLE_FILE")) {
      var missing = new HashMap<>(values);
      missing.remove(key);
      assertThatThrownBy(() -> UdpInstallConfiguration.validate(config(missing))).as(key)
          .isInstanceOf(IllegalStateException.class).hasMessageStartingWith("UDP_INSTALL_INVALID field=");
    }
    var env = config(values);
    String marker = UUID.randomUUID().toString();
    env.getPropertySources().addFirst(new MapPropertySource("unexpected", Map.of("spring.datasource.password", marker)));
    assertThatThrownBy(() -> UdpInstallConfiguration.validate(env))
        .hasMessage("UDP_INSTALL_INVALID field=spring.datasource.password").hasNoCause()
        .hasMessageNotContaining(marker);
    values.put("SPRING_CONFIG_ADDITIONAL_LOCATION", InstallerPeers.readOnly(dir.resolve("empty.properties"),
        "fixture=unrelated").toUri().toString());
    assertThatThrownBy(() -> UdpInstallConfiguration.validate(config(values)))
        .hasMessage("UDP_INSTALL_INVALID field=spring.datasource.password");
    var writable = Files.writeString(dir.resolve("writable.properties"), "spring.datasource.password=" + marker);
    values.put("SPRING_CONFIG_ADDITIONAL_LOCATION", writable.toUri().toString());
    assertThatThrownBy(() -> UdpInstallConfiguration.validate(config(values)))
        .hasMessage("UDP_INSTALL_INVALID field=spring.datasource.password").hasNoCause();
  }

  @Test void rejectsPasswordOverridesEvenWhenTheyRepeatThePrivateValue() throws Exception {
    var values = bindings();
    String marker = UUID.randomUUID().toString();
    values.put("SPRING_CONFIG_ADDITIONAL_LOCATION", privateFile("projected.properties", marker));
    var env = config(values);
    String key = "spring.datasource.password";
    assertThat(marker.equals(env.getProperty(key))).as("private file takes precedence").isTrue();
    UdpInstallConfiguration.validate(env);
    for (String variable : List.of("OUF_UDP_DB_PASSWORD", "SPRING_DATASOURCE_PASSWORD")) {
      var overridden = new HashMap<>(values);
      overridden.put(variable, marker);
      assertThatThrownBy(() -> UdpInstallConfiguration.validate(config(overridden))).as(variable)
          .hasMessage("UDP_INSTALL_INVALID field=" + key).hasNoCause().hasMessageNotContaining(marker);
    }
    env.getPropertySources().addFirst(new MapPropertySource("override", Map.of(key, marker)));
    assertThatThrownBy(() -> UdpInstallConfiguration.validate(env))
        .hasMessage("UDP_INSTALL_INVALID field=" + key).hasNoCause().hasMessageNotContaining(marker);
    values.put("SPRING_CONFIG_ADDITIONAL_LOCATION", privateFile("indirect.properties", "${PORT}"));
    assertThatThrownBy(() -> UdpInstallConfiguration.validate(config(values)))
        .hasMessage("UDP_INSTALL_INVALID field=" + key).hasNoCause();
  }

  @Test void remoteDatabaseRequiresFullTlsAndExplicitReadableCa() throws Exception {
    var values = bindings();
    String remote = "jdbc:postgresql://db.invalid:15432/fixture";
    try (var peer = new InstallerPeers(dir.resolve("db ca"), "fixture-alpha")) {
      String ca = "sslrootcert=" + URLEncoder.encode(peer.ca.toString(), StandardCharsets.UTF_8);
      String mode = "sslmode=verify-full";
      for (String query : List.of("", "?" + mode, "?" + ca, "?sslmode=require&" + ca,
          "?" + mode + "&" + ca + "&" + mode, "?" + mode + "&" + ca + "&" + ca,
          "?" + mode + "&sslrootcert=relative", "?" + mode + "&" + ca + ".missing",
          "?" + mode + "&sslrootcert=" + URLEncoder.encode(values.get("OUF_UDP_S3_CA_FILE").toString(),
              StandardCharsets.UTF_8))) {
        values.put("OUF_UDP_DB_URL", remote + query);
        assertThatThrownBy(() -> UdpInstallConfiguration.validate(config(values)))
            .hasMessage("UDP_INSTALL_INVALID field=spring.datasource.url").hasNoCause();
      }
      values.put("OUF_UDP_DB_URL", remote + "?" + ca + "&" + mode);
      UdpInstallConfiguration.validate(config(values));
    }
  }

  @Test void rejectsSupplementalDriverPropertiesBeforeOpeningThePool() throws Exception {
    var values = bindings();
    String marker = UUID.randomUUID().toString();
    values.put("SPRING_DATASOURCE_HIKARI_MAXIMUMPOOLSIZE", "2");
    UdpInstallConfiguration.validate(config(values));
    for (String key : List.of(DRIVER_PROPERTIES + ".sslfactory", DRIVER_PROPERTIES + "[sslhostnameverifier]",
        "spring.datasource.hikari.dataSourceProperties.sslrootcert", DRIVER_PROPERTIES + ".sslmode",
        DRIVER_PROPERTIES + ".socketFactory", DRIVER_PROPERTIES + ".options")) {
      var env = config(values);
      env.getPropertySources().addFirst(new MapPropertySource("supplement", Map.of(key, marker)));
      assertThatThrownBy(() -> UdpInstallConfiguration.validate(env)).as(key)
          .hasMessage("UDP_INSTALL_INVALID field=" + DRIVER_PROPERTIES).hasNoCause().hasMessageNotContaining(marker);
    }
    values.put("SPRING_DATASOURCE_HIKARI_DATASOURCEPROPERTIES_SSLFACTORY", marker);
    assertThatThrownBy(() -> UdpInstallConfiguration.validate(config(values)))
        .hasMessage("UDP_INSTALL_INVALID field=" + DRIVER_PROPERTIES).hasNoCause().hasMessageNotContaining(marker);
  }

  @Test void startupWithoutAuthorizationBundleFailsBeforeDiscovery() throws Exception {
    var values = bindings();
    values.remove("OUF_AUTHORIZATION_BUNDLE_FILE");
    // Keep even an unexpected discovery attempt on loopback.
    try (var peer = new InstallerPeers(dir.resolve("iam"), "fixture-alpha")) {
      projectPeer(values, peer);
      assertThatThrownBy(() -> { try (var ignored = start(values)) {} })
          .hasStackTraceContaining("UDP_INSTALL_INVALID field=ouf.authorization.bundle-file");
      assertThat(peer.requests.get()).isZero();
    }
  }

  @Test void readinessTracksMissingVerifiedAndStaleSnapshots() throws Exception {
    var values = bindings();
    Clock clock = mock(Clock.class);
    Instant now = Instant.now();
    when(clock.instant()).thenReturn(now);
    var authorization = new LocalAuthorization(clock, Duration.ofMinutes(5));
    var indicator = new UdpInstallConfiguration().installAuthorization(authorization);
    assertThat(config(values).getProperty("management.endpoint.health.group.readiness.include"))
        .contains("installAuthorization");
    assertThat(indicator.health()).isEqualTo(Health.down().build());
    Path bundle = Path.of(values.get("OUF_AUTHORIZATION_BUNDLE_FILE").toString());
    var reference = new LocalAuthorization.BundleReference(bundle, "fixture", 1,
        values.get("OUF_AUTHORIZATION_BUNDLE_SHA256").toString(), 1);
    assertThat(authorization.refresh(reference).installed()).isTrue();
    assertThat(indicator.health()).isEqualTo(Health.up().build());
    when(clock.instant()).thenReturn(now.plusSeconds(300));
    assertThat(indicator.health()).isEqualTo(Health.down().build());
  }

  @Test void refusesBasicAndEmptySessionCredentials() throws Exception {
    String basic = "accessKeyId=" + UUID.randomUUID() + "\nsecretAccessKey=" + UUID.randomUUID();
    for (String suffix : List.of("", "\nsessionToken=  ")) {
      Path file = InstallerPeers.readOnly(dir.resolve(UUID.randomUUID().toString()), basic + suffix);
      assertThatThrownBy(() -> S3LakeConfiguration.credentials(file))
          .hasMessage("UDP_INSTALL_INVALID field=ouf.udp.lake.s3.credentials-file").hasNoCause();
    }
  }

  @Test void catalogProbeUsesDeclaredTupleEvenWithExecutionEnabled() throws Exception {
    var values = bindings();
    values.put("OUF_UDP_EXECUTION_ENABLED", "true");
    Path path = Path.of(values.get("OUF_UDP_HISTORICAL_CONTRACT_CATALOG_PATH").toString());
    var entries = JSON.readValue(path.toFile(), HistoricalContractCatalog.Entry[].class);
    var first = Arrays.stream(entries).filter(entry -> entry.kind().equals("ADAPTER_PROFILE")).findFirst().orElseThrow();
    var extra = new HistoricalContractCatalog.Entry(first.kind(), "unrelated", "2", first.contentHash(), "AVAILABLE");
    var mixed = new ArrayList<>(List.of(entries));
    mixed.addFirst(extra);
    mixed.add(new HistoricalContractCatalog.Entry(first.kind(), "revoked", "3", first.contentHash(), "REVOKED"));
    Path multi = InstallerPeers.readOnly(dir.resolve("multi.json"), JSON.writeValueAsString(mixed));
    values.put("OUF_UDP_HISTORICAL_CONTRACT_CATALOG_PATH", multi.toString());
    for (String selection : List.of("", "absent", "revoked", first.ref())) {
      if (!selection.isEmpty()) values.put("OUF_UDP_HISTORICAL_CONTRACTS_INSTALL_REFS", JSON.writeValueAsString(
          Map.of("sourceSchemaRef", "source", "bundleRef", "bundle", "semanticPublicationSetRef", "publication",
              "adapterProfileRef", selection)));
      var env = config(values);
      assertThat(env.getProperty("ouf.udp.execution.enabled")).isEqualTo("true");
      String refs = env.getProperty("ouf.udp.historical-contracts.install-refs");
      if (selection.equals(first.ref())) UdpInstallConfiguration.verifyCatalog(multi, refs);
      else assertThatThrownBy(() -> UdpInstallConfiguration.verifyCatalog(multi, refs))
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  @Test void rejectsUnsafeValuesAndUnreadableOrInconsistentInputs() throws Exception {
    var values = bindings();
    for (var entry : Map.of("OUF_UDP_S3_ENDPOINT", "http://fixture.invalid", "OUF_UDP_S3_PATH_STYLE", "yes",
        "OUF_UDP_S3_BUCKET", "../other", "OUF_UDP_IAM_ENABLED", "false", "OUF_UDP_LAKE_REQUIRED", "false",
        "OUF_UDP_RAW_RETENTION_DAYS", "0", "OUF_UDP_RAW_RETENTION_CLASS", "UNKNOWN", "PORT", "0",
        "OUF_UDP_CANONICAL_SRID", "-1", "OUF_UDP_DB_URL", "jdbc:postgresql://fixture.invalid/db").entrySet()) {
      var broken = new HashMap<>(values);
      broken.put(entry.getKey(), entry.getValue());
      assertThatThrownBy(() -> UdpInstallConfiguration.validate(config(broken))).as(entry.getKey())
          .isInstanceOf(IllegalStateException.class).hasMessageStartingWith("UDP_INSTALL_INVALID field=");
    }
    Path missing = dir.resolve("absent");
    String marker = UUID.randomUUID().toString();
    var incomplete = InstallerPeers.readOnly(dir.resolve("incomplete.properties"), "accessKeyId=" + marker);
    for (Path invalid : List.of(missing, incomplete))
      assertThatThrownBy(() -> S3LakeConfiguration.credentials(invalid)).hasNoCause()
          .hasMessage("UDP_INSTALL_INVALID field=ouf.udp.lake.s3.credentials-file").hasMessageNotContaining(marker);
    var env = config(values);
    var authorization = new LocalAuthorization(Clock.systemUTC(), Duration.ofMinutes(5));
    var db = mock(JdbcClient.class, RETURNS_DEEP_STUBS);
    when(db.sql(contains("pg_extension")).param("role", "fixture-app").param("srid", 4326)
        .query(Boolean.class).single()).thenReturn(true);
    var gate = new UdpInstallConfiguration();
    var client = mock(software.amazon.awssdk.services.s3.S3Client.class);
    var ds = mock(javax.sql.DataSource.class);
    for (String field : List.of("ouf.udp.historical-contracts.catalog-path", "ouf.udp.spatial.grid-manifest")) {
      var broken = config(values);
      broken.getPropertySources().addFirst(new MapPropertySource("broken", Map.of(field, missing.toString())));
      assertThatThrownBy(() -> gate.installPrerequisites(broken, ds, db, authorization, client).afterSingletonsInstantiated())
          .hasMessage("UDP_INSTALL_INVALID field=" + field).hasNoCause();
    }
    var attestation = db.sql("select current_setting('ouf.proj_manifest_sha256',true)").query(String.class);
    when(attestation.optional()).thenReturn(Optional.of("changed"));
    assertThatThrownBy(() -> gate.installPrerequisites(env, ds, db, authorization, client).afterSingletonsInstantiated())
        .hasMessage("UDP_INSTALL_INVALID field=ouf.udp.spatial.grid-manifest");
    verifyNoInteractions(ds, client);
  }

  @Test void sdkOverTlsChangesEndpointAndBucketAndRejectsWrongTrustOrIdentity() throws Exception {
    var values = bindings();
    var configuration = new S3LakeConfiguration();
    try (var first = new InstallerPeers(dir.resolve("first"), "fixture-alpha");
         var second = new InstallerPeers(dir.resolve("second"), "fixture-beta", alternateLoopback())) {
      assertThat(URI.create(first.origin).getHost()).isNotEqualTo(URI.create(second.origin).getHost());
      for (var peer : List.of(first, second)) {
        projectPeer(values, peer);
        var env = config(values);
        UdpInstallConfiguration.validate(env);
        try (var http = configuration.lakeTransport(peer.ca);
             var s3 = configuration.installS3Client(env, http)) {
          UdpInstallConfiguration.verifyBucket(s3, peer.bucket);
          for (String invalidRegion : List.of("", "fixture-other")) {
            peer.region = invalidRegion;
            assertThatThrownBy(() -> UdpInstallConfiguration.verifyBucket(s3, peer.bucket))
                .hasMessage("UDP_INSTALL_INVALID field=ouf.udp.lake.s3.bucket").hasNoCause();
          }
          peer.region = "fixture-1";
          assertThat(peer.writes.get()).isZero();
          var deniedBucket = new HashMap<>(values);
          deniedBucket.put("OUF_UDP_S3_BUCKET", "fixture-forbidden");
          try (var denied = configuration.installS3Client(config(deniedBucket), http)) {
            assertThatThrownBy(() -> UdpInstallConfiguration.verifyBucket(denied, "fixture-forbidden"))
                .hasMessage("UDP_INSTALL_INVALID field=ouf.udp.lake.s3.bucket").hasNoCause();
          }
          var storage = new S3LakeObjectStorageAdapter(s3, peer.bucket);
          String key = "lake/" + TENANT + "/raw/object";
          assertThat(storage.put(key, CONTENT, "application/json", HASH).contentHash()).isEqualTo(HASH);
          assertThat(RuntimeLakeApi.hash(storage.read(key))).isEqualTo(HASH);
          verifyTenantIsolation(values, peer, storage, key);
          assertThat(peer.reads.get()).isEqualTo(2);
        }
      }
      try (var wrongTrust = configuration.lakeTransport(first.ca);
           var s3 = configuration.installS3Client(config(values), wrongTrust)) {
        assertThatThrownBy(() -> UdpInstallConfiguration.verifyBucket(s3, second.bucket))
            .hasMessage("UDP_INSTALL_INVALID field=ouf.udp.lake.s3.bucket").hasNoCause();
      }
    }
  }

  private static InetAddress alternateLoopback() throws Exception {
    byte[] address = new byte[4];
    new java.security.SecureRandom().nextBytes(address);
    address[0] = 127;
    address[2] = (byte) (1 + (address[2] & 63));
    address[3] = 1;
    var result = InetAddress.getByAddress(address);
    assertThat(result.isLoopbackAddress()).isTrue();
    return result;
  }

  private static void verifyTenantIsolation(Map<String,Object> values, InstallerPeers peer,
      S3LakeObjectStorageAdapter storage, String key) {
    var other = new HashMap<>(values);
    other.put("OUF_UDP_TENANT_ID", "fixture-b");
    other.put("OUF_UDP_S3_CREDENTIALS_FILE", peer.otherCredentials.toString());
    var configuration = new S3LakeConfiguration();
    try (var http = configuration.lakeTransport(peer.ca);
         var client = configuration.installS3Client(config(other), http)) {
      var otherStorage = new S3LakeObjectStorageAdapter(client, peer.bucket);
      String otherKey = "lake/fixture-b/raw/object";
      byte[] bytes = "{\"fixture\":2}".getBytes(StandardCharsets.UTF_8);
      otherStorage.put(otherKey, bytes, "application/json", RuntimeLakeApi.hash(bytes));
      assertThat(otherStorage.read(otherKey)).isEqualTo(bytes);
      assertForbiddenRead(otherStorage, key);
      assertForbiddenRead(storage, otherKey);
      assertThat(peer.crossTenantDenials.get()).isEqualTo(2);
    }
  }

  private static void assertForbiddenRead(S3LakeObjectStorageAdapter storage, String key) {
    assertThatThrownBy(() -> storage.read(key))
        .isInstanceOfSatisfying(S3Exception.class, error -> assertThat(error.statusCode()).isEqualTo(403));
  }

  private static Properties databaseFixture() throws Exception {
    String path = System.getenv(DB_FILE);
    if (path == null || path.isEmpty()) {
      if (inCi("CI") || inCi("GITHUB_ACTIONS"))
        throw new AssertionError(DB_FILE + " is required in CI");
      Assumptions.abort(DB_FILE + " not configured locally");
    }
    var database = new Properties();
    try (var input = Files.newInputStream(UdpInstallConfiguration.readOnly(Path.of(path)))) {
      database.load(input);
    }
    return database;
  }

  private static boolean inCi(String variable) {
    String value = System.getenv(variable);
    return value != null && !value.isBlank() && !"false".equalsIgnoreCase(value) && !"0".equals(value);
  }

  private static String tlsUrl(Properties database, String name, Path ca) throws Exception {
    String url = jdbc(Integer.parseInt(database.getProperty("port")), name);
    return url + "?sslmode=verify-full&sslrootcert=" + URLEncoder.encode(ca.toString(), StandardCharsets.UTF_8);
  }

  private static String databaseUrl(Properties database, String name) throws Exception {
    String ca = database.getProperty("sslrootcert");
    assertThat(ca).as("fixture sslrootcert").isNotBlank();
    return tlsUrl(database, name, UdpInstallConfiguration.readOnly(Path.of(ca)));
  }

  private static void assertTls(JdbcClient db) {
    assertThat(db.sql("select ssl from pg_stat_ssl where pid = pg_backend_pid()")
        .query(Boolean.class).single()).isTrue();
  }

  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void postgresRejectsForeignCaAndInstallRejectsFactoryOverride(CapturedOutput output) throws Exception {
    var database = databaseFixture();
    String name = database.getProperty("name");
    assertThat(name).matches("udp_install_test_[a-z0-9_]+");
    String trusted = databaseUrl(database, name);
    String app = database.getProperty("appUser");
    String password = database.getProperty("appPassword");
    var values = bindings();
    values.put("OUF_UDP_DB_USER", app);
    values.put("SPRING_CONFIG_ADDITIONAL_LOCATION", privateFile("app.properties", password));
    try (var peer = new InstallerPeers(dir.resolve("foreign"), "fixture-objects")) {
      projectPeer(values, peer);
      values.put("OUF_UDP_DB_URL", trusted);
      UdpInstallConfiguration.validate(config(values));
      assertTls(JdbcClient.create(new DriverManagerDataSource(trusted, app, password)));

      String foreign = tlsUrl(database, name, peer.ca);
      values.put("OUF_UDP_DB_URL", foreign);
      UdpInstallConfiguration.validate(config(values));
      var untrusted = new DriverManagerDataSource(foreign, app, password);
      assertThatThrownBy(() -> { try (var ignored = untrusted.getConnection()) {} })
          .isInstanceOf(java.sql.SQLException.class).hasCauseInstanceOf(SSLHandshakeException.class);

      values.put("SPRING_DATASOURCE_HIKARI_DATASOURCEPROPERTIES_SSLFACTORY",
          "org.postgresql.ssl.NonValidatingFactory");
      assertThatThrownBy(() -> { try (var ignored = start(values)) {} })
          .hasStackTraceContaining("UDP_INSTALL_INVALID field=" + DRIVER_PROPERTIES);
      assertThat(peer.requests.get()).isZero();
    } finally {
      assertThat(output.getAll().contains(password)).as("private value in output").isFalse();
    }
  }

  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void postgisWithoutPgcryptoCannotStart(CapturedOutput output) throws Exception {
    var database = databaseFixture();
    String name = database.getProperty("missingExtensionName");
    assertThat(name).matches("udp_install_test_[a-z0-9_]+").isNotEqualTo(database.getProperty("name"));
    String url = databaseUrl(database, name);
    String app = database.getProperty("appUser");
    String password = database.getProperty("appPassword");
    var db = JdbcClient.create(new DriverManagerDataSource(url, app, password));
    assertThat(db.sql("select extname from pg_extension where extname in ('postgis','pgcrypto')")
        .query(String.class).list()).containsExactly("postgis");
    var values = bindings();
    values.put("OUF_UDP_DB_URL", url);
    values.put("OUF_UDP_DB_USER", app);
    values.put("SPRING_CONFIG_ADDITIONAL_LOCATION", privateFile("app.properties", password));
    var previous = HttpsURLConnection.getDefaultSSLSocketFactory();
    var previousContext = SSLContext.getDefault();
    try (var peer = new InstallerPeers(dir.resolve("negative"), "fixture-objects")) {
      projectPeer(values, peer);
      SSLContext.setDefault(peer.trust);
      HttpsURLConnection.setDefaultSSLSocketFactory(peer.trust.getSocketFactory());
      assertThatThrownBy(() -> { try (var ignored = start(values)) {} })
          .hasStackTraceContaining("UDP_INSTALL_INVALID field=storage.databases.extensions");
      assertThat(peer.writes.get()).isZero();
    } finally {
      HttpsURLConnection.setDefaultSSLSocketFactory(previous);
      SSLContext.setDefault(previousContext);
      assertThat(output.getAll().contains(password)).as("private value in output").isFalse();
    }
  }

  @Test
  @ExtendWith(OutputCaptureExtension.class)
  void emptyPostgisThenApplicationRoleRestart(CapturedOutput output) throws Exception {
    var database = databaseFixture();
    String name = database.getProperty("name");
    assertThat(name).matches("udp_install_test_[a-z0-9_]+");
    String url = databaseUrl(database, name);
    String migration = database.getProperty("migrationUser"), app = database.getProperty("appUser");
    assertThat(migration).isNotBlank().isNotEqualTo(app);
    var migrator = new DriverManagerDataSource(url, migration, database.getProperty("migrationPassword"));
    var sql = JdbcClient.create(migrator);
    assertThat(sql.sql("select count(*) from pg_class where relnamespace = to_regnamespace('ouf_udp')")
        .query(Long.class).single()).isZero();
    UdpInstallConfiguration.verifyDatabase(sql, migration, 4326);
    var flyway = Flyway.configure().dataSource(migrator).schemas("ouf_udp").defaultSchema("ouf_udp").load();
    int executed = flyway.migrate().migrationsExecuted;
    assertThat(executed).isGreaterThanOrEqualTo(46);
    flyway.validate();
    var history = history(sql);
    assertThat(history).hasSize(executed);
    for (int i = 0; i < executed; i++) {
      assertThat(history.get(i)).containsEntry("version", Integer.toString(i + 1)).containsEntry("success", true);
      assertThat(history.get(i).get("checksum")).isInstanceOf(Integer.class);
    }
    var values = bindings();
    values.put("OUF_UDP_DB_URL", url);
    values.put("OUF_UDP_DB_USER", app);
    values.put("SPRING_CONFIG_ADDITIONAL_LOCATION", privateFile("app.properties", database.getProperty("appPassword")));
    Path manifest = Files.copy(Path.of(database.getProperty("manifest")), dir.resolve("database.json"));
    InstallerPeers.protect(manifest);
    values.put("OUF_UDP_GRID_MANIFEST", manifest.toString());
    var previous = HttpsURLConnection.getDefaultSSLSocketFactory();
    var previousContext = SSLContext.getDefault();
    try (var peer = new InstallerPeers(dir.resolve("db"), "fixture-objects")) {
      projectPeer(values, peer);
      SSLContext.setDefault(peer.trust);
      HttpsURLConnection.setDefaultSSLSocketFactory(peer.trust.getSocketFactory());
      UUID id;
      try (var context = start(values)) {
        var db = context.getBean(JdbcClient.class);
        assertTls(db);
        assertThat(db.sql("select current_user").query(String.class).single()).isEqualTo(app);
        assertThat(db.sql("select has_schema_privilege('ouf_udp','CREATE')").query(Boolean.class).single()).isFalse();
        assertThat(history(db)).isEqualTo(history);
        assertThat(context.getBean(HistoricalContractCatalog.class).resolve(Map.of("sourceSchemaRef", "source",
            "bundleRef", "bundle", "semanticPublicationSetRef", "publication", "adapterProfileRef", "adapter"))
            .refs()).hasSize(4);
        resolveGrid(context, manifest);
        assertThat(peer.writes.get()).isZero();
        assertThat(write(values, null).statusCode()).isEqualTo(401);
        assertThat(write(values, peer.bearer(TENANT, "wrong-audience")).statusCode()).isEqualTo(401);
        var created = write(values, peer.bearer(TENANT, AUDIENCE));
        assertThat(created.statusCode()).isEqualTo(201);
        var receipt = JSON.readTree(created.body());
        assertThat(receipt.path("contentHash").asText()).isEqualTo(HASH);
        id = UUID.fromString(URI.create(receipt.path("objectRef").asText()).getHost());
        int reads = peer.reads.get();
        assertThat(write(values, peer.bearer("fixture-b", AUDIENCE)).statusCode()).isEqualTo(403);
        assertThat(peer.reads.get()).isEqualTo(reads);
        assertThat(peer.writes.get()).isEqualTo(1);
      }
      values.put("OUF_UDP_EXECUTION_ENABLED", "true");
      values.put("OUF_UDP_EXECUTION_GATEWAY_URL", peer.origin);
      values.put("OUF_UDP_EXECUTION_TOKEN_FILE", InstallerPeers.readOnly(dir.resolve("gateway-token"),
          UUID.randomUUID().toString()).toString());
      values.put("OUF_UDP_EXECUTION_INITIAL_DELAY_MS", "300000");
      try (var restarted = start(values)) {
        assertThat(restarted.getBean(PublishedRuntimeConfiguration.class)).isNotNull();
        assertThat(peer.publications.get()).isZero();
        var db = restarted.getBean(JdbcClient.class);
        assertTls(db);
        assertThat(history(db)).isEqualTo(history);
        var object = restarted.getBean(LakeCatalogRepository.class).get(id);
        assertThat(object.tenant()).isEqualTo(TENANT);
        assertThat(object.state()).isEqualTo("VERIFIED");
        assertThat(object.retentionClass()).isEqualTo("OPERATIONAL");
        assertThat(object.accessLabel()).isEqualTo("RESTRICTED");
        assertThat(object.retentionUntil()).isAfter(OffsetDateTime.now().plusDays(6));
        assertThat(object.hash()).isEqualTo(HASH);
        assertThat(restarted.getBean(LakeLifecycleService.class).readSourceRaw(object, null)).isEqualTo(CONTENT);
        assertThat(peer.writes.get()).isEqualTo(1);
        verifyTenantIsolation(values, peer, restarted.getBean(S3LakeObjectStorageAdapter.class), object.locator());
      }
    } finally {
      HttpsURLConnection.setDefaultSSLSocketFactory(previous);
      SSLContext.setDefault(previousContext);
      for (String field : List.of("migrationPassword", "appPassword"))
        assertThat(output.getAll().contains(database.getProperty(field))).as("private value in output").isFalse();
    }
  }

  private static List<Map<String,Object>> history(JdbcClient db) {
    return db.sql("""
        select version, checksum, success from ouf_udp.flyway_schema_history
        where version is not null and type = 'SQL' order by installed_rank
        """).query().listOfRows();
  }

  private static void resolveGrid(ConfigurableApplicationContext context, Path manifest) throws Exception {
    byte[] bytes = Files.readAllBytes(manifest);
    String grid = JSON.readTree(bytes).path("grids").path("synthetic.gsb").asText();
    String engine = context.getBean(JdbcClient.class).sql("select postgis_proj_version()").query(String.class).single();
    String pipeline = "+proj=pipeline +step +proj=unitconvert +xy_in=deg +xy_out=rad "
        + "+step +proj=hgridshift +grids=/opt/ouf/proj/synthetic.gsb +step +proj=unitconvert +xy_in=rad +xy_out=deg";
    var controls = List.of(new UdpPorts.CrsControlPoint(.5, .5, .5-2./3600, .5+1./3600, 1e-9),
        new UdpPorts.CrsControlPoint(1, 1, 1-2./3600, 1+1./3600, 1e-9));
    var operation = new UdpPorts.CrsOperation("SYNTHETIC", 4258, 4326, pipeline, engine.split(" ")[0], null,
        "Fixture only", List.of(0.,0.,2.,2.), controls, Map.of("synthetic.gsb", grid), RuntimeLakeApi.hash(bytes));
    var rule = new UdpPorts.GeometryRule("geometry", "EPSG:4258", 4326, "fixture", "OPEN",
        new UdpPorts.CrsPolicy("XY", "CONVERT", operation, null));
    var point = Map.of("crs", "EPSG:4258", "geoJson", Map.of("type", "Point", "coordinates", List.of(1.,1.)));
    assertThat(context.getBean(GovernedCrsTransform.class).transform(point, rule).status()).isEqualTo("OK");
  }

  private static ConfigurableApplicationContext start(Map<String,Object> values) throws Exception {
    try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      values.put("PORT", Integer.toString(socket.getLocalPort()));
    }
    var application = new SpringApplication(UdpApplication.class);
    application.setEnvironment(environment(values));
    var context = application.run();
    try {
      var request = HttpRequest.newBuilder(local(values, "/actuator/health/readiness")).timeout(Duration.ofSeconds(10)).build();
      try (var client = HttpClient.newHttpClient()) {
        var result = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(result.statusCode()).isEqualTo(200);
        assertThat(JSON.readTree(result.body()).path("status").asText()).isEqualTo("UP");
      }
      return context;
    } catch (Exception | AssertionError failure) {
      context.close();
      throw failure;
    }
  }

  private static URI local(Map<String,Object> values, String path) throws Exception {
    return new URI("http", null, InetAddress.getLoopbackAddress().getHostAddress(),
        Integer.parseInt(values.get("PORT").toString()), path, null, null);
  }

  private static HttpResponse<String> write(Map<String,Object> values, String bearer) throws Exception {
    var body = new RuntimeLakeApi.Write(UUID.randomUUID().toString(), "source", "fixture", "object", "RAW",
        Base64.getEncoder().encodeToString(CONTENT), HASH, UUID.randomUUID().toString());
    var request = HttpRequest.newBuilder(local(values, "/api/internal/v1/lake/objects")).timeout(Duration.ofSeconds(15))
        .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(body)));
    if (bearer != null) request.header("Authorization", "Bearer " + bearer);
    try (var client = HttpClient.newHttpClient()) {
      return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }
  }

  private static void projectPeer(Map<String,Object> values, InstallerPeers peer) {
    values.put("OUF_UDP_IAM_ISSUER", peer.origin);
    values.put("OUF_UDP_S3_ENDPOINT", peer.origin);
    values.put("OUF_UDP_S3_BUCKET", peer.bucket);
    values.put("OUF_UDP_S3_CREDENTIALS_FILE", peer.credentials.toString());
    values.put("OUF_UDP_S3_CA_FILE", peer.ca.toString());
  }

  private static StandardServletEnvironment environment(Map<String,Object> values) {
    var env = new StandardServletEnvironment();
    env.getPropertySources().replace("systemEnvironment", new SystemEnvironmentPropertySource("systemEnvironment", values));
    env.getPropertySources().remove("systemProperties");
    ConfigurationPropertySources.attach(env);
    return env;
  }

  private static ConfigurableEnvironment config(Map<String,Object> values) {
    var env = environment(values);
    ConfigDataEnvironmentPostProcessor.applyTo(env);
    return env;
  }

  private static String jdbc(int port, String name) throws Exception {
    return "jdbc:" + new URI("postgresql", null, InetAddress.getLoopbackAddress().getHostAddress(), port,
        "/" + name, null, null);
  }

  private String privateFile(String filename, String password) throws Exception {
    var file = dir.resolve(filename);
    var properties = new Properties();
    properties.setProperty("spring.datasource.password", password);
    try (var output = Files.newOutputStream(file)) { properties.store(output, null); }
    InstallerPeers.protect(file);
    return file.toUri().toString();
  }

  private Path fixture(String name) throws Exception {
    try (var stream = getClass().getResourceAsStream("/installer/" + name)) {
      Path file = dir.resolve(name);
      Files.copy(Objects.requireNonNull(stream), file);
      InstallerPeers.protect(file);
      return file;
    }
  }

  private Map<String,Object> bindings() throws Exception {
    Map<String,Object> values = new HashMap<>();
    values.put("SPRING_PROFILES_ACTIVE", "install");
    values.put("SPRING_CONFIG_LOCATION", "classpath:/application.yml");
    values.put("SPRING_CONFIG_ADDITIONAL_LOCATION", privateFile("private.properties", UUID.randomUUID().toString()));
    values.put("SERVER_ADDRESS", InetAddress.getLoopbackAddress().getHostAddress());
    values.put("PORT", "18443");
    values.put("OUF_UDP_DB_URL", jdbc(15432, "udp_install_test_fixture"));
    values.put("OUF_UDP_DB_USER", "fixture-app");
    values.put("OUF_UDP_IAM_ISSUER", "https://issuer.invalid");
    values.put("OUF_UDP_IAM_AUDIENCE", AUDIENCE);
    values.put("OUF_UDP_TENANT_ID", TENANT);
    values.put("OUF_UDP_RAW_RETENTION_DAYS", "7");
    values.put("OUF_UDP_RAW_RETENTION_CLASS", "OPERATIONAL");
    values.put("OUF_UDP_RAW_ACCESS_LABEL", "RESTRICTED");
    values.put("OUF_UDP_CANONICAL_SRID", "4326");
    values.put("OUF_UDP_QUERY_BUDGET_BULKHEAD_PERMITS", "2");
    values.put("OUF_UDP_QUERY_BUDGET_BULKHEAD_ACQUIRE_TIMEOUT_MS", "100");
    values.put("OUF_UDP_HISTORICAL_CONTRACT_CATALOG_PATH", fixture("catalog.json").toString());
    values.put("OUF_UDP_GRID_MANIFEST", fixture("manifest.json").toString());
    values.put("OUF_UDP_S3_ENDPOINT", "https://objects.invalid");
    values.put("OUF_UDP_S3_REGION", "fixture-1");
    values.put("OUF_UDP_S3_BUCKET", "fixture-objects");
    values.put("OUF_UDP_S3_PATH_STYLE", "true");
    values.put("OUF_UDP_S3_CREDENTIALS_FILE", InstallerPeers.readOnly(dir.resolve("dummy.properties"), "fixture").toString());
    values.put("OUF_UDP_S3_CA_FILE", InstallerPeers.readOnly(dir.resolve("dummy.der"), "fixture").toString());
    long now = Instant.now().getEpochSecond();
    var policy = Map.of("bundleId", "fixture", "version", 1, "publishedAt", now,
        "capabilities", List.of(Map.of("capabilityId", "datalake.write", "operation", "EXECUTE",
            "requiredScope", "datalake.write", "allowedActors", List.of("SERVICE"))),
        "grants", List.of(Map.of("grantId", "fixture", "capabilityId", "datalake.write",
            "tenantId", TENANT, "subjectId", "fixture-service", "validFrom", now - 60, "validUntil", now + 600)));
    Path bundle = InstallerPeers.readOnly(dir.resolve("policy.json"), JSON.writeValueAsString(policy));
    values.put("OUF_AUTHORIZATION_BUNDLE_FILE", bundle.toString());
    values.put("OUF_AUTHORIZATION_BUNDLE_ID", "fixture");
    values.put("OUF_AUTHORIZATION_BUNDLE_VERSION", "1");
    values.put("OUF_AUTHORIZATION_BUNDLE_SHA256", RuntimeLakeApi.hash(Files.readAllBytes(bundle)).substring(7));
    return values;
  }
}
