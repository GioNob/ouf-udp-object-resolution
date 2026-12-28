package it.comune.trieste.ouf.udp;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.jwk.*;
import com.nimbusds.jose.jwk.source.ImmutableJWKSet;
import java.util.List;
import java.util.concurrent.*;
import java.nio.ByteBuffer;
import java.io.IOException;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.net.http.*;
import java.time.format.DateTimeFormatter;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.*;

/** Only the observer fetches OIDC metadata and public keys, including on key rotation. */
final class IamKeys implements JwtDecoder {
  interface Fetch { JsonNode get(String url); }
  private final String issuer;
  private final String audience;
  private final Fetch fetch;
  final StartupCheck check;
  private record Verified(JwtDecoder decoder, JWKSet keys, Instant expires) {}
  private volatile Verified active;
  private final Clock clock;
  private final Duration maxAge;

  IamKeys(String issuer, String audience, Clock clock, Duration maxAge) {
    this(issuer, audience, clock, new Transport(clock), maxAge);
  }

  IamKeys(String issuer, String audience, Clock clock, Fetch fetch, Duration maxAge) {
    if (!maxAge.isPositive()) throw new IllegalStateException("IAM key max age must be positive");
    this.clock = clock;
    this.maxAge = maxAge;
    this.issuer = endpoint(issuer);
    if (issuer.contains("?")) throw new IllegalStateException("Invalid IAM issuer");
    this.audience = audience;
    this.fetch = fetch;
    check = new StartupCheck("IAM", clock, (int)Math.clamp(maxAge.toSeconds()/2, 1, 60), this::refresh);
  }


  private static String endpoint(String value) {
    try {
      var uri = URI.create(value);
      if (uri.getHost() != null && uri.getPort() != 0 && uri.getPort() <= 65535 && uri.getUserInfo() == null && uri.getFragment() == null
          && ("https".equals(uri.getScheme()) || "http".equals(uri.getScheme()))) return value;
    } catch (IllegalArgumentException ignored) { }
    throw new IllegalStateException("Invalid IAM endpoint");
  }

  private String providerEndpoint(String value) {
    if (issuer.startsWith("https:") && !value.startsWith("https:"))
      throw new IllegalStateException("IAM endpoint requires HTTPS");
    return endpoint(value);
  }

  private void refresh() {
    try {
      loadKeys();
    } catch (StartupCheck.Waiting unavailable) {
      throw unavailable;
    } catch (RuntimeException invalid) {
      // Verified keys keep their own expiry: whoever can falsify an answer can also block it, so closing early protects nobody.
      if (invalid instanceof StartupCheck.Invalid response) throw response;
      throw new StartupCheck.Invalid(invalid);
    }
  }

  private void loadKeys() {
    var document = fetch.get(issuer.replaceFirst("/$", "") + "/.well-known/openid-configuration");
    if (!issuer.equals(document.path("issuer").asText())) throw new IllegalStateException("IAM issuer mismatch");
    var keys = fetch.get(providerEndpoint(document.path("jwks_uri").asText()));

    try {
      var set = JWKSet.parse(keys.toString());
      var signing = new JWKSet(set.getKeys().stream().filter(k -> k instanceof RSAKey && !k.isPrivate()
          && (k.getKeyUse() == null || KeyUse.SIGNATURE.equals(k.getKeyUse()))
          && (k.getAlgorithm() == null || "RS256".equals(k.getAlgorithm().getName()))).toList());
      if (signing.isEmpty()) {
        // The verified issuer itself says that no key can sign any more.
        if (keys.path("keys").isArray() && keys.path("keys").isEmpty()) active = null;
        throw new IllegalStateException("IAM signing key missing");
      }
      var decoder = NimbusJwtDecoder.withJwkSource(new ImmutableJWKSet<>(signing)).build();
      decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(JwtValidators.createDefaultWithIssuer(issuer),
          UdpIamSecurityConfiguration.requiredAudienceValidator(audience)));
      active = new Verified(decoder, signing, clock.instant().plus(maxAge));
    } catch (java.text.ParseException invalid) {
      throw new IllegalStateException("Invalid IAM public keys");
    }
  }

  private Verified usable() {
    var snapshot = active;
    return snapshot != null && clock.instant().isBefore(snapshot.expires()) ? snapshot : null;
  }

  boolean ready() { return usable() != null; }

  @Override public Jwt decode(String token) {
    var snapshot = usable();
    if (snapshot == null) throw new JwtException("IAM unavailable");
    try {
      return snapshot.decoder().decode(token);
    } catch (JwtException rejected) {
      try {
        var header = com.nimbusds.jwt.SignedJWT.parse(token).getHeader();
        var kid = header.getKeyID();
        if (kid != null && !kid.isBlank() && snapshot.keys().getKeyByKeyId(kid) == null)
          check.requestRefresh();
      } catch (java.text.ParseException ignored) { }
      throw rejected;
    }
  }

  static StartupCheck.Waiting failure(int status, List<String> values, Instant now) {
    if (status == 200) throw new IllegalArgumentException("Expected an IAM error response");
    Instant until = Instant.MIN;
    if (values.size() == 1) {
      String raw = values.getFirst().trim();
      try {
        until = raw.matches("[0-9]+")
            ? now.plusSeconds(Math.min(300, Long.parseLong(raw)))
            : Instant.from(DateTimeFormatter.RFC_1123_DATE_TIME.parse(raw));
        if (until.isAfter(now.plusSeconds(300))) until = now.plusSeconds(300);
      } catch (NumberFormatException | java.time.DateTimeException ignored) { }
    }
    return new StartupCheck.Waiting(until);
  }

  // Bound memory even for a chunked proxy error served with a successful status.
  private static final class Document implements HttpResponse.BodySubscriber<byte[]> {
    private final HttpResponse.BodySubscriber<byte[]> body = HttpResponse.BodySubscribers.ofByteArray();
    private Flow.Subscription subscription;
    private int remaining = 1048576;

    public CompletionStage<byte[]> getBody() { return body.getBody(); }
    public void onSubscribe(Flow.Subscription value) {
      subscription = value;
      body.onSubscribe(value);
    }
    public void onNext(List<ByteBuffer> buffers) {
      for (var buffer : buffers) {
        remaining -= buffer.remaining();
        if (remaining < 0) {
          subscription.cancel();
          body.onError(new IOException("IAM document too large"));
          return;
        }
      }
      body.onNext(buffers);
    }
    public void onError(Throwable error) { body.onError(error); }
    public void onComplete() { body.onComplete(); }
  }

  record Transport(Clock clock, HttpClient client, ObjectMapper json) implements Fetch {
    Transport(Clock clock) {
      this(clock, HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build(),
          new ObjectMapper().enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
              .enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS));
    }

    @Override public JsonNode get(String url) {
      var request = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(5)).build();
      var pending = client.sendAsync(request, info -> info.statusCode() == 200
          ? new Document() : HttpResponse.BodySubscribers.replacing(new byte[0]));
      try {
        var response = pending.get(5, TimeUnit.SECONDS);
        if (response.statusCode() != 200)
          throw failure(response.statusCode(), response.headers().allValues("Retry-After"), clock.instant());
        return json.readTree(response.body());
      } catch (InterruptedException stopped) {
        Thread.currentThread().interrupt();
        throw new StartupCheck.Waiting();
      } catch (IOException | ExecutionException | TimeoutException unavailable) {
        throw new StartupCheck.Waiting(unavailable);
      } finally {
        pending.cancel(true);
      }
    }
  }
}
