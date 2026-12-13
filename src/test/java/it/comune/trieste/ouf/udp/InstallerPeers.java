package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.*;
import com.sun.net.httpserver.*;
import java.io.IOException;
import java.net.*;
import java.nio.file.*;
import java.security.KeyStore;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.*;

/** Loopback OIDC issuer and a path-style S3 protocol double. No external credentials or DNS. */
final class InstallerPeers implements AutoCloseable {
  private final HttpsServer server;
  private final com.nimbusds.jose.jwk.RSAKey signingKey;
  private final ObjectMapper json = new ObjectMapper();
  private final Map<String, byte[]> objects = new ConcurrentHashMap<>();
  private final Map<String, String> hashes = new ConcurrentHashMap<>();
  final AtomicInteger writes = new AtomicInteger();
  final AtomicInteger reads = new AtomicInteger();
  final AtomicInteger requests = new AtomicInteger();
  final AtomicInteger publications = new AtomicInteger();
  final AtomicInteger crossTenantDenials = new AtomicInteger();
  volatile String region = "fixture-1";
  final String bucket;
  final String origin;
  final Path ca;
  final Path credentials;
  final Path otherCredentials;
  final SSLContext trust;
  private final Map<String, Session> sessions = new HashMap<>();

  private record Session(String tenant, String token) {}

  private Path issue(Path dir, String tenant) throws IOException {
    var session = new Session(tenant, UUID.randomUUID().toString());
    String access = UUID.randomUUID().toString();
    sessions.put(access, session);
    return readOnly(dir.resolve(tenant + ".properties"), "accessKeyId=" + access
        + "\nsecretAccessKey=" + UUID.randomUUID() + "\nsessionToken=" + session.token());
  }

  InstallerPeers(Path dir, String bucket) throws Exception {
    this(dir, bucket, InetAddress.getLoopbackAddress());
  }

  InstallerPeers(Path dir, String bucket, InetAddress loopback) throws Exception {
    if (!loopback.isLoopbackAddress()) throw new IllegalArgumentException();
    Files.createDirectories(dir);
    this.bucket = bucket;
    signingKey = new RSAKeyGenerator(2048).keyID("synthetic").generate();
    credentials = issue(dir, "fixture-a");
    otherCredentials = issue(dir, "fixture-b");
    var identity = keyPair(dir, loopback);
    var certificate = identity.certificate();
    ca = dir.resolve("ca.der");
    Files.write(ca, certificate.getEncoded());
    protect(ca);
    var anchors = KeyStore.getInstance("PKCS12");
    anchors.load(null, null);
    anchors.setCertificateEntry("test", certificate);
    var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    managers.init(anchors);
    trust = SSLContext.getInstance("TLS");
    trust.init(null, managers.getTrustManagers(), null);
    var tls = SSLContext.getInstance("TLS");
    tls.init(identity.managers(), null, null);
    server = HttpsServer.create(new InetSocketAddress(loopback, 0), 0);
    origin = new URI("https", null, loopback.getHostAddress(), server.getAddress().getPort(), null, null, null).toString();
    server.setHttpsConfigurator(new HttpsConfigurator(tls));
    server.createContext("/", this::handle);
    server.start();
  }

  private record Identity(java.security.cert.Certificate certificate, KeyManager[] managers) {}

  private static Identity keyPair(Path dir, InetAddress address) throws Exception {
    String suffix = System.getProperty("os.name").startsWith("Windows") ? ".exe" : "";
    Path tool = Path.of(System.getProperty("java.home"), "bin", "keytool" + suffix);
    Path file = dir.resolve("test.p12");
    Path passwordFile = dir.resolve("keytool-input");
    String password = UUID.randomUUID().toString();
    Files.writeString(passwordFile, password);
    try {
      var builder = new ProcessBuilder(tool.toString(), "-genkeypair", "-alias", "test",
          "-keystore", file.toString(), "-storetype", "PKCS12", "-storepass:file", passwordFile.toString(),
          "-keyalg", "RSA", "-keysize", "2048", "-dname", "CN=fixture.invalid",
          "-ext", "SAN=ip:" + address.getHostAddress(), "-ext", "bc=ca:true", "-validity", "1", "-noprompt");
      builder.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
      var process = builder.start();
      if (!process.waitFor(30, TimeUnit.SECONDS) || process.exitValue() != 0) {
        process.destroyForcibly();
        throw new IllegalStateException("INSTALLER_TEST_TLS_SETUP_FAILED");
      }
      var keys = KeyStore.getInstance(file.toFile(), password.toCharArray());
      var managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      managers.init(keys, password.toCharArray());
      return new Identity(keys.getCertificate("test"), managers.getKeyManagers());
    } finally {
      Files.deleteIfExists(passwordFile);
      Files.deleteIfExists(file);
    }
  }

  static Path readOnly(Path file, String text) throws IOException {
    Files.writeString(file, text);
    protect(file);
    return file;
  }

  static void protect(Path file) throws IOException {
    if (!file.toFile().setReadOnly()) throw new IOException("INSTALLER_TEST_FILE_MODE");
  }

  String bearer(String tenant, String audience) throws JOSEException {
    var claims = new JWTClaimsSet.Builder().issuer(origin).subject("fixture-service").audience(audience)
        .expirationTime(Date.from(Instant.now().plusSeconds(120))).issueTime(new Date())
        .claim("tenant_id", tenant).claim("client_id", "fixture-service").claim("ouf_actor_type", "SERVICE")
        .claim("acr", "fixture").claim("scope", "datalake.write").build();
    var token = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(signingKey.getKeyID()).build(), claims);
    token.sign(new RSASSASigner(signingKey));
    return token.serialize();
  }

  private void handle(HttpExchange exchange) throws IOException {
    try (exchange) {
      requests.incrementAndGet();
      String path = exchange.getRequestURI().getPath();
      if (path.startsWith("/api/onboarding/v1/runtime/publications/")) {
        publications.incrementAndGet();
        exchange.sendResponseHeaders(404, -1);
        return;
      }
      if (path.equals("/.well-known/openid-configuration")) {
        respond(exchange, json.writeValueAsBytes(Map.of("issuer", origin, "jwks_uri", origin + "/keys",
            "authorization_endpoint", origin + "/authorize", "token_endpoint", origin + "/token",
            "response_types_supported", List.of("code"), "subject_types_supported", List.of("public"),
            "id_token_signing_alg_values_supported", List.of("RS256"))));
        return;
      }
      if (path.equals("/keys")) {
        respond(exchange, json.writeValueAsBytes(Map.of("keys", List.of(signingKey.toPublicJWK().toJSONObject()))));
        return;
      }
      var headers = exchange.getRequestHeaders();
      String signature = headers.getFirst("Authorization");
      String root = "/" + bucket;
      String prefix = "AWS4-HMAC-SHA256 Credential=";
      int end = signature == null ? -1 : signature.indexOf('/');
      Session session = end > prefix.length() && signature.startsWith(prefix)
          ? sessions.get(signature.substring(prefix.length(), end)) : null;
      if (session == null || !signature.contains("/fixture-1/s3/aws4_request")
          || !session.token().equals(headers.getFirst("x-amz-security-token"))
          || !(path.equals(root) || path.startsWith(root + "/"))) {
        exchange.sendResponseHeaders(403, -1);
        return;
      }
      if ((path.equals(root) || path.equals(root + "/")) && exchange.getRequestMethod().equals("HEAD")) {
        if (!region.isEmpty()) exchange.getResponseHeaders().set("x-amz-bucket-region", region);
        exchange.sendResponseHeaders(200, -1);
        return;
      }
      if (!path.startsWith(root + "/lake/" + session.tenant() + "/")) {
        if (exchange.getRequestMethod().equals("GET") && objects.containsKey(path))
          crossTenantDenials.incrementAndGet();
        exchange.sendResponseHeaders(403, -1);
        return;
      }
      String metadata = "x-amz-meta-ouf-content-hash";
      if (exchange.getRequestMethod().equals("PUT")) {
        byte[] body = exchange.getRequestBody().readAllBytes();
        String hash = RuntimeLakeApi.hash(body);
        if (!hash.equals(headers.getFirst(metadata))) {
          exchange.sendResponseHeaders(400, -1);
          return;
        }
        writes.incrementAndGet();
        objects.put(path, body);
        hashes.put(path, hash);
        exchange.sendResponseHeaders(200, -1);
      } else if (!objects.containsKey(path)) {
        exchange.sendResponseHeaders(404, -1);
      } else if (exchange.getRequestMethod().equals("HEAD")) {
        exchange.getResponseHeaders().set(metadata, hashes.get(path));
        exchange.getResponseHeaders().set("Content-Length", Integer.toString(objects.get(path).length));
        exchange.sendResponseHeaders(200, -1);
      } else if (exchange.getRequestMethod().equals("GET")) {
        reads.incrementAndGet();
        respond(exchange, objects.get(path));
      } else exchange.sendResponseHeaders(405, -1);
    }
  }

  private void respond(HttpExchange exchange, byte[] bytes) throws IOException {
    exchange.getResponseHeaders().set("Content-Type", "application/json");
    exchange.sendResponseHeaders(200, bytes.length);
    exchange.getResponseBody().write(bytes);
  }

  @Override public void close() { server.stop(0); }
}
