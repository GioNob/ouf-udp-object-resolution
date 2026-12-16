package it.comune.trieste.ouf.udp;

import java.net.*;
import java.security.GeneralSecurityException;
import java.sql.*;
import java.util.IdentityHashMap;
import java.util.Locale;
import java.util.concurrent.CancellationException;
import javax.net.ssl.SSLException;
import org.postgresql.util.GT;
import org.postgresql.util.PSQLException;
import org.springframework.dao.*;
import org.springframework.transaction.TransactionTimedOutException;

/** CSV convention 51. A permanent diagnosis on either JDBC branch vetoes retry. */
final class LotDatabaseFailure {
  private static final int MAX_CAUSES = 16;
  private enum Fact {
    UNKNOWN, OUTAGE, STOP;

    Fact combine(Fact other) {
      if (this == STOP || other == STOP) return STOP;
      return this == OUTAGE || other == OUTAGE ? OUTAGE : UNKNOWN;
    }
  }

  private LotDatabaseFailure() {}

  static boolean database(Throwable error) {
    for (int i = 0; error != null && i < MAX_CAUSES; i++, error = error.getCause())
      if (error instanceof DataAccessException || error instanceof org.springframework.transaction.TransactionException
          || error instanceof SQLException) return true;
    return false;
  }

  // The database answered about this data: wrong value, violated constraint, size limit or our own
  // trigger. Configuration, permissions, schema and outages say nothing about it.
  static boolean rejectedData(Throwable error) {
    var pending = new java.util.ArrayDeque<Throwable>();
    var seen = java.util.Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
    if (error != null) pending.add(error);
    boolean noDiagnosis = true, unusable = false;
    while (!pending.isEmpty() && seen.size() < MAX_CAUSES) {
      var current = pending.remove();
      if (!seen.add(current)) continue;
      if (current instanceof SQLException sql) {
        String state = sql.getSQLState();
        if (state != null && state.length() == 5) {
          noDiagnosis = false;
          if (java.util.Set.of("21", "22", "23", "44", "54", "P0").contains(state.substring(0, 2))) return true;
        }
        if (sql.getNextException() != null) pending.add(sql.getNextException());
      }
      unusable |= current instanceof DataIntegrityViolationException || current instanceof IncorrectResultSizeDataAccessException
          || current instanceof TypeMismatchDataAccessException || current instanceof InvalidDataAccessApiUsageException;
      if (current.getCause() != null) pending.add(current.getCause());
    }
    return noDiagnosis && unusable;
  }

  static boolean transientDatabase(Throwable error) {
    return inspect(error, new IdentityHashMap<>()) == Fact.OUTAGE;
  }

  private static Fact inspect(Throwable error, IdentityHashMap<Throwable, Fact> seen) {
    if (error == null) return Fact.UNKNOWN;
    // A second edge to a completed node is normal in Hikari. A back edge to
    // an active node or an incomplete traversal cannot authorize a retry.
    if (seen.containsKey(error)) return seen.get(error);
    if (seen.size() >= MAX_CAUSES) return Fact.STOP;
    seen.put(error, Fact.STOP);
    var result = fact(error).combine(inspect(error.getCause(), seen));
    if (error instanceof SQLException sql) result = result.combine(inspect(sql.getNextException(), seen));
    seen.put(error, result);
    return result;
  }

  private static Fact fact(Throwable error) {
    if (error instanceof GeneralSecurityException || error instanceof SecurityException
        || error instanceof SSLException || error instanceof IllegalArgumentException
        || error instanceof InterruptedException || error instanceof CancellationException
        || error instanceof SQLInvalidAuthorizationSpecException || error instanceof SQLDataException
        || error instanceof SQLIntegrityConstraintViolationException || error instanceof SQLSyntaxErrorException
        || error instanceof SQLFeatureNotSupportedException || error instanceof DataIntegrityViolationException
        || error instanceof PermissionDeniedDataAccessException || error instanceof InvalidDataAccessResourceUsageException)
      return Fact.STOP;
    if (error instanceof SQLException sql) {
      String state = sql.getSQLState();
      if (state == null || state.isEmpty())
        return sql instanceof SQLTransientConnectionException || sql instanceof SQLTimeoutException
            ? Fact.OUTAGE : Fact.UNKNOWN;
      if (!state.matches("[0-9A-Z]{5}")) return Fact.UNKNOWN;
      return switch (state) {
        case "08P01" -> Fact.STOP;
        case "57014" -> cancellation(sql);
        case "57P01", "57P02", "57P03", "40001", "40P01", "55P03", "HYT00", "HYT01" -> Fact.OUTAGE;
        default -> switch (state.substring(0, 2)) {
          case "22", "23", "28", "3D", "3F", "42", "0A", "XX", "F0", "2B", "44" -> Fact.STOP;
          case "08" -> connection(sql);
          case "53" -> Fact.OUTAGE;
          default -> Fact.UNKNOWN;
        };
      };
    }
    if (error instanceof TransactionTimedOutException || error instanceof QueryTimeoutException
        || error instanceof SocketTimeoutException || error instanceof ConnectException) return Fact.OUTAGE;
    if (error instanceof SocketException socket && socket.getMessage() != null)
      return switch (socket.getMessage().toLowerCase(Locale.ROOT)) {
        case "connection reset", "connection reset by peer", "broken pipe",
             "connection aborted", "software caused connection abort" -> Fact.OUTAGE;
        default -> Fact.UNKNOWN;
      };
    return Fact.UNKNOWN;
  }

  // Hikari copies the SQLSTATE. Only the original pgJDBC diagnosis or a
  // separately inspected transport cause can establish an outage.
  private static Fact connection(SQLException sql) {
    if (!(sql instanceof PSQLException pg)) return Fact.UNKNOWN;
    if (pg.getServerErrorMessage() != null) return Fact.STOP;
    // PGStream.receiveChar() reached end of stream while reading a server response.
    if ("08006".equals(pg.getSQLState()) && pg.getCause() instanceof java.io.EOFException)
      return Fact.OUTAGE;
    if (pg.getCause() != null) return Fact.UNKNOWN;
    // pgJDBC: Driver.ConnectThread, PgConnection, PGPooledConnection
    // and QueryExecutorImpl. Other causeless failures include TLS and credentials.
    String message = pg.getMessage();
    boolean outage = switch (pg.getSQLState()) {
      case "08001" -> diagnostic(message, "Connection attempt timed out.");
      case "08003" -> diagnostic(message, "This connection has been closed.")
          || diagnostic(message, "Connection has been closed.") || diagnostic(message, "PGStream is closed");
      default -> false;
    };
    return outage ? Fact.OUTAGE : Fact.STOP;
  }

  private static boolean diagnostic(String message, String template) {
    return template.equals(message) || GT.tr(template).equals(message);
  }

  // Spring translates every PostgreSQL cancellation into QueryTimeoutException.
  // Read only the primary diagnostic, never SQL text, detail or hint.
  private static Fact cancellation(SQLException sql) {
    var server = sql instanceof PSQLException pg ? pg.getServerErrorMessage() : null;
    if (server != null)
      return "canceling statement due to statement timeout".equals(server.getMessage()) ? Fact.OUTAGE : Fact.STOP;
    if ("canceling statement due to user request".equals(sql.getMessage())) return Fact.STOP;
    // A copied SQLSTATE carries no independent diagnosis. Inspect the original.
    if (sql.getCause() instanceof SQLException cause && sql.getSQLState().equals(cause.getSQLState())
        || sql.getNextException() != null && sql.getSQLState().equals(sql.getNextException().getSQLState()))
      return Fact.UNKNOWN;
    return switch (sql.getMessage()) {
      case "canceling statement due to statement timeout", "statement timeout", "statement_timeout" -> Fact.OUTAGE;
      case null, default -> Fact.STOP;
    };
  }
}
