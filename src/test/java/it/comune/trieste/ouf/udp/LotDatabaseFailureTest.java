package it.comune.trieste.ouf.udp;

import static org.assertj.core.api.Assertions.*;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.Mockito.*;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.net.*;
import java.sql.*;
import java.util.concurrent.CancellationException;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.postgresql.util.*;
import org.springframework.dao.*;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.support.SQLExceptionSubclassTranslator;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionTimedOutException;
import org.springframework.transaction.support.TransactionTemplate;

class LotDatabaseFailureTest {
  private static RuntimeException translated(SQLException failure) {
    return new SQLExceptionSubclassTranslator().translate("fixture", "select 1", failure);
  }

  private static RuntimeException cancelled(String reason) {
    var error = new PSQLException(new ServerErrorMessage(
        "SERROR\0C57014\0M" + reason + "\0Dstatement timeout\0\0"));
    var spring = translated(error);
    assertThat(spring).isInstanceOf(QueryTimeoutException.class).hasCause(error);
    return spring;
  }

  // Only the source of physical connections is fake. Hikari copies the SQLSTATE
  // and links the same driver exception through both cause and nextException.
  private static RuntimeException pool(PSQLException driver) throws SQLException {
    var source = mock(DataSource.class);
    when(source.getLoginTimeout()).thenReturn(2);
    when(source.getConnection()).thenThrow(driver);
    var config = new HikariConfig();
    config.setDataSource(source);
    config.setMaximumPoolSize(1);
    config.setMinimumIdle(0);
    config.setInitializationFailTimeout(-1);
    config.setConnectionTimeout(1000);
    try (var ds = new HikariDataSource(config)) {
      var tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
      var failure = catchThrowableOfType(CannotCreateTransactionException.class,
          () -> tx.executeWithoutResult(status -> fail("unexpected connection")));
      assertThat(failure).hasCauseInstanceOf(SQLTransientConnectionException.class);
      var timeout = (SQLException) failure.getCause();
      assertThat(timeout.getSQLState()).isEqualTo(driver.getSQLState());
      assertThat(timeout.getCause()).isSameAs(driver);
      assertThat((Throwable) timeout.getNextException()).isSameAs(driver);
      return failure;
    }
  }

  static Stream<Arguments> outages() throws SQLException {
    var read = translated(new PSQLException("read", PSQLState.CONNECTION_FAILURE, new SocketTimeoutException()));
    assertThat(read).isInstanceOf(DataAccessResourceFailureException.class);
    return Stream.of(
        arguments("transaction", new TransactionTimedOutException("timeout")),
        arguments("nested transaction", new RuntimeException(new TransactionTimedOutException("timeout"))),
        arguments("pg EOF", translated(new PSQLException("read", PSQLState.CONNECTION_FAILURE, new java.io.EOFException()))),
        arguments("driver timeout", pool(new PSQLException("Connection attempt timed out.", PSQLState.CONNECTION_UNABLE_TO_CONNECT))),
        arguments("57014", cancelled("canceling statement due to statement timeout")),
        arguments("08001", pool(new PSQLException("connect", PSQLState.CONNECTION_UNABLE_TO_CONNECT,
            new SocketTimeoutException()))),
        arguments("08006", read),
        arguments("pool", new CannotCreateTransactionException("tx",
            new org.springframework.jdbc.CannotGetJdbcConnectionException("acquire",
                new SQLTransientConnectionException()))));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("outages")
  void translatedOutagesResume(String state, RuntimeException failure) {
    assertThat(LotDatabaseFailure.transientDatabase(failure)).isTrue();
  }

  static Stream<Arguments> permanentConnections() {
    return Stream.of(
        arguments("TLS", new PSQLException(GT.tr("The hostname {0} could not be verified by hostnameverifier {1}.",
            "db.invalid", "PgjdbcHostnameVerifier"), PSQLState.CONNECTION_FAILURE)),
        arguments("sslmode", new PSQLException(GT.tr("Invalid sslmode value: {0}", "invalid"),
            PSQLState.CONNECTION_UNABLE_TO_CONNECT)),
        arguments("empty SCRAM", new PSQLException(GT.tr(
            "The server requested SCRAM-based authentication, but the password is an empty string."),
            PSQLState.CONNECTION_REJECTED)),
        arguments("missing SCRAM", new PSQLException(GT.tr(
            "The server requested SCRAM-based authentication, but no password was provided."),
            PSQLState.CONNECTION_REJECTED)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("permanentConnections")
  void permanentDriverDiagnosisSurvivesPoolAndTransactionTimeout(String label, PSQLException driver) throws Exception {
    var failure = pool(driver);
    assertThat(LotDatabaseFailure.transientDatabase(failure)).isFalse();
    assertThat(CsvOwnerFailures.database(failure).getHeaders().getFirst("Retry-After")).isNull();
    assertThat(LotDatabaseFailure.transientDatabase(new TransactionTimedOutException("deadline", failure))).isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {"08000","08001","08003","08004","08006","08007"})
  void copiedConnectionStateNeedsIndependentEvidence(String state) {
    var copy = new SQLTransientConnectionException("Connection attempt timed out.", state);
    assertThat(LotDatabaseFailure.transientDatabase(copy)).isFalse();
    copy.setNextException(new SQLException("read", state, new ConnectException()));
    assertThat(LotDatabaseFailure.transientDatabase(copy)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"This connection has been closed.", "Connection has been closed.", "PGStream is closed"})
  void driverClosedConnection(String message) {
    assertThat(LotDatabaseFailure.transientDatabase(
        new PSQLException(GT.tr(message), PSQLState.CONNECTION_DOES_NOT_EXIST))).isTrue();
  }

  @Test void onlyDriverResponseEofAndExactDiagnosticsCount() throws SQLException {
    var eof = new java.io.EOFException();
    assertThat(LotDatabaseFailure.transientDatabase(new SQLException("read", "08006", eof))).isFalse();
    assertThat(LotDatabaseFailure.transientDatabase(
        new PSQLException("connect", PSQLState.CONNECTION_UNABLE_TO_CONNECT, eof))).isFalse();
    assertThat(LotDatabaseFailure.transientDatabase(pool(
        new PSQLException("invalid configuration", PSQLState.CONNECTION_UNABLE_TO_CONNECT)))).isFalse();
    for (var veto : java.util.List.of(
        new PSQLException("Connection attempt timed out. extra", PSQLState.CONNECTION_UNABLE_TO_CONNECT),
        new PSQLException("unknown", PSQLState.CONNECTION_FAILURE),
        new PSQLException(new ServerErrorMessage("SFATAL\0C08004\0MConnection attempt timed out.\0\0")))) {
      var timeout = new TransactionTimedOutException("timeout", veto);
      assertThat(LotDatabaseFailure.transientDatabase(timeout)).isFalse();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"53000","53100","53200","53300",
      "53400","57P01","57P02","57P03","40001","40P01","55P03","HYT00","HYT01"})
  void arbitraryWrappersAndNextDoNotHideAnOutage(String state) {
    var batch = new BatchUpdateException();
    batch.setNextException(new SQLException("fixture", state));
    assertThat(LotDatabaseFailure.transientDatabase(new RuntimeException(new Exception(batch)))).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"22001","23505","28P01","3D000","3F000","42P01","0A000","XX001","F0000","08P01"})
  void permanentFactsWinOnEitherBranch(String state) {
    var denied = new SQLException("fixture", state);
    var outage = new SQLException("fixture", "08006", new SocketTimeoutException());
    outage.setNextException(denied);
    assertThat(LotDatabaseFailure.transientDatabase(outage)).isFalse();
    var batch = new SQLException("fixture", "53300", denied);
    batch.setNextException(new SQLTimeoutException());
    assertThat(LotDatabaseFailure.transientDatabase(batch)).isFalse();
  }

  @Test void noRetryOnCancellationUnknownReasonOrPoolAuthenticationFailure() throws Exception {
    assertThat(LotDatabaseFailure.transientDatabase(cancelled("canceling statement due to user request"))).isFalse();
    assertThat(LotDatabaseFailure.transientDatabase(cancelled("unproven"))).isFalse();
    assertThat(LotDatabaseFailure.transientDatabase(pool(new PSQLException(
        new ServerErrorMessage("SFATAL\0C28P01\0Mdenied\0\0"))))).isFalse();
  }

  @Test void copiedCancellationStateDoesNotHideTheServerDiagnostic() throws Exception {
    var timeout = new PSQLException(new ServerErrorMessage(
        "SERROR\0C57014\0Mcanceling statement due to statement timeout\0\0"));
    assertThat(LotDatabaseFailure.transientDatabase(pool(timeout))).isTrue();
    assertThat(LotDatabaseFailure.transientDatabase(translated(
        new PSQLException("statement timeout", PSQLState.QUERY_CANCELED)))).isTrue();
  }

  @Test void onlyProvenOutagesResume() {
    for (var fact : java.util.List.of(new SocketTimeoutException(), new ConnectException(),
        new SocketException("Connection reset"), new SQLTimeoutException()))
      assertThat(LotDatabaseFailure.transientDatabase(new RuntimeException(fact))).as(fact.getClass().getName()).isTrue();
    for (var fact : java.util.List.of(new CancellationException(), new InterruptedException(),
        new javax.net.ssl.SSLHandshakeException("invalid TLS"), new java.security.cert.CertificateException(),
        new java.security.DigestException(), new IllegalArgumentException(), new SQLInvalidAuthorizationSpecException()))
      assertThat(LotDatabaseFailure.transientDatabase(new SQLException("fixture", "08001", fact)))
          .as(fact.getClass().getName()).isFalse();
    assertThat(LotDatabaseFailure.transientDatabase(new SQLException("fixture", "ZZ999"))).isFalse();
    assertThat(LotDatabaseFailure.transientDatabase(new SQLTransientException())).isFalse();
    assertThat(LotDatabaseFailure.transientDatabase(new SocketException("unknown"))).isFalse();
  }

  @Test void malformedGraphsDoNotAuthorizeRetries() {
    var cycle = new SQLException("fixture", "53300");
    cycle.setNextException(new SQLException(cycle));
    assertThat(LotDatabaseFailure.transientDatabase(cycle)).isFalse();
    var deep = new SQLException("fixture", "53300");
    for (int i = 0; i < 64; i++) deep.setNextException(new SQLException());
    assertThat(LotDatabaseFailure.transientDatabase(deep)).isFalse();
  }
}
