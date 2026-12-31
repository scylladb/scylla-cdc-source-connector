package com.scylladb.cdc.debezium.connector;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.NoNodeAvailableException;
import com.datastax.oss.driver.api.core.NodeUnavailableException;
import com.datastax.oss.driver.api.core.connection.BusyConnectionException;
import com.datastax.oss.driver.api.core.connection.ClosedConnectionException;
import com.datastax.oss.driver.api.core.connection.ConnectionInitException;
import com.datastax.oss.driver.api.core.connection.HeartbeatException;
import com.datastax.oss.driver.api.core.metadata.Node;
import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** Unit tests for transient exception detection in ScyllaStreamingChangeEventSource. */
public class ScyllaStreamingChangeEventSourceTest {

  private static final Node NODE = mock(Node.class);

  private static AllNodesFailedException allNodesFailed(Throwable... nodeErrors) {
    Map<Node, Throwable> errors = new HashMap<>();
    for (Throwable error : nodeErrors) {
      errors.put(mock(Node.class), error);
    }
    return AllNodesFailedException.fromErrors(errors);
  }

  @Nested
  class IsTransientTests {

    @Test
    void nodeUnavailableException_isTransient() {
      assertTrue(ScyllaStreamingChangeEventSource.isTransient(new NodeUnavailableException(NODE)));
    }

    @Test
    void busyConnectionException_isTransient() {
      assertTrue(ScyllaStreamingChangeEventSource.isTransient(new BusyConnectionException(1024)));
    }

    @Test
    void driverTimeoutException_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              new DriverTimeoutException("Query timed out after PT2S")));
    }

    @Test
    void closedConnectionException_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              new ClosedConnectionException("Lost connection to remote peer")));
    }

    @Test
    void connectionInitException_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              new ConnectionInitException("init failed", new RuntimeException("refused"))));
    }

    @Test
    void heartbeatException_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              new HeartbeatException(
                  new InetSocketAddress("127.0.0.1", 9042), "heartbeat failed", null)));
    }

    @Test
    void allNodesFailedException_withBusyConnectionInErrors_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              allNodesFailed(new BusyConnectionException(1024))));
    }

    @Test
    void allNodesFailedException_withNodeUnavailableInErrors_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              allNodesFailed(new NodeUnavailableException(NODE))));
    }

    @Test
    void runtimeException_wrappedAroundAllNodesFailedException_isTransient() {
      Exception wrapper =
          new RuntimeException("wrapped", allNodesFailed(new BusyConnectionException(1024)));
      assertTrue(ScyllaStreamingChangeEventSource.isTransient(wrapper));
    }

    @Test
    void allNodesFailedException_withoutTransientError_isNotTransient() {
      assertFalse(
          ScyllaStreamingChangeEventSource.isTransient(
              allNodesFailed(new RuntimeException("Connection refused"))));
    }

    @Test
    void noNodeAvailableException_isNotTransient() {
      // As a 3.x NoHostAvailableException without per-host errors.
      assertFalse(ScyllaStreamingChangeEventSource.isTransient(new NoNodeAvailableException()));
    }

    @Test
    void busyConnectionException_wrappedInRuntimeException_isTransient() {
      Exception wrapper = new RuntimeException("wrapped", new BusyConnectionException(1024));
      assertTrue(ScyllaStreamingChangeEventSource.isTransient(wrapper));
    }

    @Test
    void driverTimeoutException_wrappedInCauseChain_isTransient() {
      Exception wrapper = new RuntimeException("wrapper", new DriverTimeoutException("timeout"));
      assertTrue(ScyllaStreamingChangeEventSource.isTransient(wrapper));
    }

    @Test
    void genericRuntimeException_isNotTransient() {
      assertFalse(ScyllaStreamingChangeEventSource.isTransient(new RuntimeException("broke")));
    }

    @Test
    void nullPointerException_isNotTransient() {
      assertFalse(ScyllaStreamingChangeEventSource.isTransient(new NullPointerException("null")));
    }

    @Test
    void illegalStateException_isNotTransient() {
      assertFalse(
          ScyllaStreamingChangeEventSource.isTransient(new IllegalStateException("bad state")));
    }

    @Test
    void allNodesFailedException_withMultipleErrors_oneBusyConnection_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              allNodesFailed(
                  new RuntimeException("Connection refused"), new BusyConnectionException(1024))));
    }

    @Test
    void allNodesFailedException_withTimeoutInErrors_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              allNodesFailed(new DriverTimeoutException("timeout"))));
    }

    @Test
    void allNodesFailedException_withClosedConnection_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              allNodesFailed(new ClosedConnectionException("closed"))));
    }

    @Test
    void allNodesFailedException_withMultipleTimeouts_isTransient() {
      assertTrue(
          ScyllaStreamingChangeEventSource.isTransient(
              allNodesFailed(
                  new DriverTimeoutException("timeout 1"),
                  new DriverTimeoutException("timeout 2"))));
    }
  }
}
