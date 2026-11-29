# CI overrides this empty stage with the runner's Maven dependency cache.
FROM scratch AS maven-repository
FROM maven:3.9.11-eclipse-temurin-21 AS build
ARG MAVEN_ARGS
WORKDIR /build
COPY --from=maven-repository / /root/.m2/repository/
COPY pom.xml .
COPY src src
COPY contracts contracts
COPY vendor/authorization-sdk vendor/authorization-sdk
COPY scripts/ci/maven-with-retry-jitter.sh /usr/local/bin/maven-with-retry-jitter.sh
RUN cd vendor/authorization-sdk && sha256sum -c SOURCE_SHA256SUMS && timeout --signal=TERM --kill-after=30s 10m bash /usr/local/bin/maven-with-retry-jitter.sh mvn -B -ntp clean install
RUN bash /usr/local/bin/maven-with-retry-jitter.sh mvn -B -ntp -Dtest=UdpIamSecurityConfigurationTest test
RUN bash /usr/local/bin/maven-with-retry-jitter.sh mvn -B -ntp -DskipTests package
FROM eclipse-temurin:21-jre-alpine
RUN apk upgrade --no-cache \
    && addgroup -g 10004 ouf \
    && adduser -S -D -H -u 10004 -G ouf ouf
WORKDIR /app
COPY --from=build /build/target/udp-object-resolution-*.jar app.jar
USER 10004:10004
STOPSIGNAL SIGTERM
ENTRYPOINT ["java","-jar","/app/app.jar"]
