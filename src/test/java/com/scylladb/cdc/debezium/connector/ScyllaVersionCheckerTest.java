package com.scylladb.cdc.debezium.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.ExecutionInfo;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.servererrors.UnauthorizedException;
import io.debezium.config.Configuration;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link ScyllaVersionChecker}. */
public class ScyllaVersionCheckerTest {

  private static CqlSession sessionReturning(Row row) {
    CqlSession session = mock(CqlSession.class);
    ResultSet resultSet = mock(ResultSet.class);
    ExecutionInfo executionInfo = mock(ExecutionInfo.class);
    when(session.execute(ScyllaVersionChecker.VERSION_QUERY)).thenReturn(resultSet);
    when(resultSet.getExecutionInfo()).thenReturn(executionInfo);
    when(executionInfo.getCoordinator()).thenReturn(mock(Node.class));
    when(resultSet.one()).thenReturn(row);
    return session;
  }

  private static Row versionRow(String version) {
    Row row = mock(Row.class);
    when(row.getString("version")).thenReturn(version);
    return row;
  }

  @Test
  void queryVersion_parsesSystemVersions() {
    CqlSession session = sessionReturning(versionRow("2026.1.14-0.20260924.0dbea6201d67"));
    assertEquals(new ScyllaVersion(2026, 1, 14), ScyllaVersionChecker.queryVersion(session));
  }

  @Test
  void queryVersion_returnsNullWhenRowMissing() {
    assertNull(ScyllaVersionChecker.queryVersion(sessionReturning(null)));
  }

  @Test
  void queryVersion_returnsNullWhenUnparseable() {
    assertNull(ScyllaVersionChecker.queryVersion(sessionReturning(versionRow("unknown"))));
  }

  @Test
  void queryVersion_returnsNullWhenUnauthorized() {
    CqlSession session = mock(CqlSession.class);
    when(session.execute(ScyllaVersionChecker.VERSION_QUERY))
        .thenThrow(new UnauthorizedException(mock(Node.class), "no SELECT permission"));
    assertNull(ScyllaVersionChecker.queryVersion(session));
  }

  @Test
  void getVersion_returnsNullWhenTheClusterCannotBeReached() {
    // Nothing listens on port 1: the session cannot be built, which must not fail the connector.
    ScyllaConnectorConfig config =
        new ScyllaConnectorConfig(
            Configuration.create()
                .with("name", "test-connector")
                .with("topic.prefix", "test")
                .with("scylla.cluster.ip.addresses", "127.0.0.1:1")
                .with("scylla.table.names", "ks.table")
                .build());
    assertNull(new ScyllaVersionChecker(config).getVersion());
  }
}
