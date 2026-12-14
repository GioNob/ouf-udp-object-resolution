package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import it.comune.trieste.ouf.authorization.LocalAuthorization;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermission;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.*;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertyName;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.origin.OriginLookup;
import org.springframework.boot.origin.TextResourceOrigin;
import org.springframework.context.annotation.*;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.jdbc.core.simple.JdbcClient;
import software.amazon.awssdk.services.s3.S3Client;

/** Local bindings first, then read-only evidence before accepting requests. */
@Configuration(proxyBeanMethods = false)
@Profile("install")
class UdpInstallConfiguration {
  private static final String S3 = "ouf.udp.lake.s3.";

  @Bean static BeanFactoryPostProcessor installBindings(ConfigurableEnvironment env) {
    return factory -> validate(env);
  }

  static void validate(ConfigurableEnvironment env) {
    check("spring.datasource.password", () -> verifyPrivateSource(env));
    check("spring.flyway.enabled", () -> require("false".equals(env.getProperty("spring.flyway.enabled"))));
    check("server.port", () -> number(env.getRequiredProperty("server.port"), 65535));
    check("ouf.udp.iam.enabled", () -> require("true".equals(env.getProperty("ouf.udp.iam.enabled"))
        && "true".equals(env.getProperty("OUF_UDP_IAM_ENABLED", "true"))));
    check("ouf.udp.lake.required", () -> require("true".equals(env.getProperty("ouf.udp.lake.required"))
        && "true".equals(env.getProperty("OUF_UDP_LAKE_REQUIRED", "true"))));

    String url = binding(env, "DB_URL", "spring.datasource.url");
    binding(env, "DB_USER", "spring.datasource.username");
    // C3 supplies driver options only through the validated URL. Bind the same
    // Properties type as Hikari so relaxed names and bracketed keys cannot bypass this check.
    String driverProperties = "spring.datasource.hikari.data-source-properties";
    check(driverProperties, () -> require(!Binder.get(env).bind(driverProperties, Properties.class).isBound()));
    check("spring.datasource.url", () -> {
      require(url.startsWith("jdbc:postgresql://"));
      var uri = URI.create(url.substring(5));
      require(uri.getHost() != null && uri.getPort() > 0 && uri.getPort() <= 65535
          && uri.getUserInfo() == null && uri.getFragment() == null && uri.getPath().matches("/[^/]+"));
      verifyDatabaseTls(uri);
    });
    String issuer = binding(env, "IAM_ISSUER", "ouf.udp.iam.issuer");
    check("ouf.udp.iam.issuer", () -> https(issuer, false));
    binding(env, "IAM_AUDIENCE", "ouf.udp.iam.audience");
    check("ouf.authorization.bundle-file", () ->
        readOnly(Path.of(env.getRequiredProperty("ouf.authorization.bundle-file"))));
    String tenant = binding(env, "TENANT_ID", "ouf.udp.lake.tenant-id");
    check("ouf.udp.lake.tenant-id", () -> require(!Set.of(".", "..").contains(tenant)
        && !tenant.contains("/") && !tenant.contains("\\")));

    positive(env, "RAW_RETENTION_DAYS", "ouf.udp.lake.raw-retention-days", 36500);
    String retention = binding(env, "RAW_RETENTION_CLASS", "ouf.udp.lake.raw-retention-class");
    check("ouf.udp.lake.raw-retention-class", () -> require(Set.of("OPERATIONAL", "AUDIT", "ARCHIVAL",
        "LEGAL_HOLD", "DERIVED_REBUILDABLE").contains(retention)));
    String label = binding(env, "RAW_ACCESS_LABEL", "ouf.udp.lake.raw-access-label");
    check("ouf.udp.lake.raw-access-label", () -> require(Set.of("OPEN", "ANONYMOUS", "PERSONAL",
        "SENSITIVE", "RESTRICTED").contains(label)));
    positive(env, "QUERY_BUDGET_BULKHEAD_PERMITS", "ouf.udp.query-budget.bulkhead-permits", Integer.MAX_VALUE);
    positive(env, "QUERY_BUDGET_BULKHEAD_ACQUIRE_TIMEOUT_MS", "ouf.udp.query-budget.bulkhead-acquire-timeout-ms", Long.MAX_VALUE);
    positive(env, "CANONICAL_SRID", "ouf.udp.spatial.canonical-srid", 999999);
    binding(env, "HISTORICAL_CONTRACT_CATALOG_PATH", "ouf.udp.historical-contracts.catalog-path");
    binding(env, "GRID_MANIFEST", "ouf.udp.spatial.grid-manifest");

    String endpoint = binding(env, "S3_ENDPOINT", S3 + "endpoint");
    check(S3 + "endpoint", () -> https(endpoint, true));
    String bucket = binding(env, "S3_BUCKET", S3 + "bucket");
    check(S3 + "bucket", () -> require(bucket.matches("[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")
        && !bucket.contains("..") && !bucket.matches("[0-9]+(\\.[0-9]+){3}")));
    String region = binding(env, "S3_REGION", S3 + "region");
    check(S3 + "region", () -> require(region.matches("[a-z0-9][a-z0-9-]*")));
    String style = binding(env, "S3_PATH_STYLE", S3 + "path-style");
    check(S3 + "path-style", () -> require(Set.of("true", "false").contains(style)));
    for (String name : List.of("credentials", "ca")) {
      String field = S3 + name + "-file";
      String path = binding(env, "S3_" + name.toUpperCase(Locale.ROOT) + "_FILE", field);
      check(field, () -> readOnly(Path.of(path)));
    }
  }

  private static void verifyDatabaseTls(URI uri) throws Exception {
    String query = uri.getRawQuery();
    if (query == null) {
      // Only numeric loopback literals may omit TLS. Never resolve a DNS name to make this decision.
      String host = uri.getHost();
      require((host.matches("127(\\.(0|[1-9][0-9]{0,2})){3}") || host.matches("\\[[0-9a-fA-F:]+\\]"))
          && InetAddress.getByName(host).isLoopbackAddress());
      return;
    }
    String[] options = query.split("&", -1);
    require(options.length == 2 && Arrays.asList(options).contains("sslmode=verify-full"));
    String root = Arrays.stream(options).filter(value -> value.startsWith("sslrootcert=")).findFirst().orElseThrow();
    Path ca = readOnly(Path.of(URLDecoder.decode(root.substring("sslrootcert=".length()), StandardCharsets.UTF_8)));
    try (var input = Files.newInputStream(ca)) {
      var anchors = CertificateFactory.getInstance("X.509").generateCertificates(input);
      require(!anchors.isEmpty());
      for (var anchor : anchors) {
        var certificate = (X509Certificate) anchor;
        require(certificate.getBasicConstraints() >= 0);
        certificate.checkValidity();
      }
    }
  }

  private static void verifyPrivateSource(ConfigurableEnvironment env) throws IOException {
    // Check forbidden variable names on the concrete sources, independently
    // of Boot's relaxed lookup of the permitted spring.datasource.password.
    for (var source : env.getPropertySources()) {
      if (ConfigurationPropertySources.isAttachedConfigurationPropertySource(source)) continue;
      require(!source.containsProperty("OUF_UDP_DB_PASSWORD") && !source.containsProperty("SPRING_DATASOURCE_PASSWORD"));
    }
    for (String forbidden : List.of("spring.datasource.hikari.password", "spring.datasource.hikari.username",
        "spring.datasource.hikari.jdbc-url", "spring.datasource.hikari.data-source-properties.password",
        "spring.flyway.password"))
      require(!env.containsProperty(forbidden));
    String location = env.getRequiredProperty("SPRING_CONFIG_ADDITIONAL_LOCATION");
    require(location.startsWith("file:") && location.endsWith(".properties"));
    Path expected = readOnly(Path.of(URI.create(location)));
    var name = ConfigurationPropertyName.of("spring.datasource.password");
    for (var source : ConfigurationPropertySources.get(env)) {
      var password = source.getConfigurationProperty(name);
      if (password == null) continue;
      // Only the winning source may attest the file, even for equal values.
      var origin = password.getOrigin();
      if (!(origin instanceof TextResourceOrigin))
        origin = OriginLookup.getOrigin(source.getUnderlyingSource(), name.toString());
      require(origin instanceof TextResourceOrigin text
          && Files.isSameFile(expected, Path.of(text.getResource().getURI())));
      String value = password.getValue().toString();
      require(!value.isBlank() && !value.contains("${") && value.equals(env.getProperty(name.toString())));
      return;
    }
    throw new IllegalArgumentException();
  }

  static Path readOnly(Path path) throws IOException {
    require(path.isAbsolute() && Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS) && Files.isReadable(path));
    if (Files.isWritable(path)) {
      // A privileged fixture runner can write even when all Unix write bits are clear.
      require(Collections.disjoint(Files.getPosixFilePermissions(path), Set.of(PosixFilePermission.OWNER_WRITE,
          PosixFilePermission.GROUP_WRITE, PosixFilePermission.OTHERS_WRITE)));
    }
    return path;
  }

  private static String binding(ConfigurableEnvironment env, String suffix, String field) {
    String value = env.getProperty("OUF_UDP_" + suffix);
    check(field, () -> require(value != null && !value.isBlank() && value.equals(value.strip())
        && value.equals(env.getRequiredProperty(field))));
    return value;
  }

  private static void https(String value, boolean originOnly) {
    URI uri = URI.create(value);
    require("https".equals(uri.getScheme()) && uri.getHost() != null && uri.getRawUserInfo() == null
        && uri.getQuery() == null && uri.getFragment() == null && uri.getPort() != 0 && uri.getPort() <= 65535
        && (!originOnly || Set.of("", "/").contains(uri.getRawPath())));
  }

  private static void positive(ConfigurableEnvironment env, String suffix, String field, long max) {
    String value = binding(env, suffix, field);
    check(field, () -> number(value, max));
  }

  private static void number(String value, long max) {
    require(value.matches("[1-9][0-9]*") && Long.parseLong(value) <= max);
  }

  @Bean HealthIndicator installAuthorization(LocalAuthorization authorization) {
    return () -> authorization.health().ready() ? Health.up().build() : Health.down().build();
  }

  @Bean SmartInitializingSingleton installPrerequisites(ConfigurableEnvironment env, DataSource dataSource,
      JdbcClient db, LocalAuthorization authorization, S3Client s3) {
    return () -> {
      String catalogPath = env.getRequiredProperty("ouf.udp.historical-contracts.catalog-path");
      check("ouf.udp.historical-contracts.catalog-path", () -> verifyCatalog(Path.of(catalogPath),
          env.getProperty("ouf.udp.historical-contracts.install-refs")));
      check("storage.databases.extensions", () -> verifyDatabase(db,
          env.getRequiredProperty("spring.datasource.username"), env.getRequiredProperty("ouf.udp.spatial.canonical-srid", Integer.class)));
      String manifest = env.getRequiredProperty("ouf.udp.spatial.grid-manifest");
      check("ouf.udp.spatial.grid-manifest", () -> verifyManifest(Path.of(manifest), db));
      check("storage.databases.schema", () -> {
        require(db.sql("select not has_schema_privilege('ouf_udp','CREATE')").query(Boolean.class).single());
        Flyway.configure().dataSource(dataSource).schemas("ouf_udp").defaultSchema("ouf_udp")
            .createSchemas(false).ignoreMigrationPatterns(new String[0]).load().validate();
      });
      verifyBucket(s3, env.getRequiredProperty(S3 + "bucket"));
      check("ouf.authorization.bundle-file", authorization::currentSnapshot);
    };
  }

  static void verifyDatabase(JdbcClient db, String user, int srid) {
    require(db.sql("""
        select current_user = :role and not rolsuper
          and (select count(*) from pg_extension where extname in ('postgis','pgcrypto')) = 2
          and to_regprocedure('st_transformpipeline(geometry,text,integer)') is not null
          and exists(select from spatial_ref_sys where srid = :srid)
          and ST_SRID(ST_SetSRID(ST_Point(0,0), :srid)) = :srid
          and encode(digest('abc','sha256'),'hex') = 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'
        from pg_roles where rolname = current_user
        """).param("role", user).param("srid", srid).query(Boolean.class).single());
  }

  static void verifyBucket(S3Client s3, String bucket) {
    check(S3 + "bucket", () -> {
      var response = s3.headBucket(b -> b.bucket(bucket));
      String region = response.sdkHttpResponse().firstMatchingHeader("x-amz-bucket-region").orElseThrow();
      require(region.equals(s3.serviceClientConfiguration().region().id()));
    });
  }

  private static ObjectMapper strictJson() {
    return new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
  }

  static void verifyCatalog(Path path, String selection) throws IOException {
    var json = strictJson();
    readOnly(path);
    var fields = Map.of("SOURCE_SCHEMA", "sourceSchemaRef", "BUNDLE", "bundleRef",
        "SEMANTIC_PUBLICATION_SET", "semanticPublicationSetRef", "ADAPTER_PROFILE", "adapterProfileRef");
    Map<String, Object> refs = new HashMap<>();
    if (selection == null) {
      // The flat catalog encodes no relationships. Only a unique tuple is unambiguous.
      for (var entry : json.readValue(path.toFile(), HistoricalContractCatalog.Entry[].class)) {
        String field = fields.get(entry.kind());
        if (field == null || !"AVAILABLE".equals(entry.status())) continue;
        require(!refs.containsKey(field));
        refs.put(field, entry.ref());
      }
    } else {
      var tuple = json.readTree(selection);
      require(tuple.isObject() && tuple.size() == fields.size());
      for (String field : fields.values()) {
        var value = tuple.path(field);
        require(value.isTextual() && !value.textValue().isBlank());
        refs.put(field, value.textValue());
      }
    }
    // Construct the native reader without the runtime Gateway publication provider.
    var local = new HistoricalContractCatalog(json, path.toString());
    require(local.resolve(refs).ready());
  }

  static void verifyManifest(Path path, JdbcClient db) throws IOException {
    require(Files.size(readOnly(path)) <= 65536);
    byte[] bytes = Files.readAllBytes(path);
    var document = strictJson().readTree(bytes);
    var grids = document.path("grids");
    require(document.path("schemaVersion").isInt() && document.path("schemaVersion").intValue() == 1
        && grids.isObject() && grids.size() > 0 && grids.size() <= 100);
    for (var item : grids.properties()) {
      require(item.getKey().matches("[A-Za-z0-9_-]+\\.(tif|gsb|gtx)")
          && item.getValue().isTextual() && item.getValue().asText().matches("[a-f0-9]{64}"));
      var metadata = document.path("metadata").path(item.getKey());
      for (String key : List.of("version", "licenseRef", "provenanceRef", "areaOfUse"))
        require(metadata.path(key).isTextual() && !metadata.path(key).asText().isBlank());
    }
    require(RuntimeLakeApi.hash(bytes).equals(db.sql("select current_setting('ouf.proj_manifest_sha256',true)")
        .query(String.class).optional().orElse("")));
  }

  private static void require(boolean valid) {
    if (!valid) throw new IllegalArgumentException();
  }

  @FunctionalInterface private interface Check { void run() throws Exception; }

  private static void check(String field, Check action) {
    try {
      action.run();
    } catch (Exception failure) {
      throw new IllegalStateException("UDP_INSTALL_INVALID field=" + field);
    }
  }
}
