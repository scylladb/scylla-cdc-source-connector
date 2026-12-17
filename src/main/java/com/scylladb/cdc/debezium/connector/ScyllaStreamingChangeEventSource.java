package com.scylladb.cdc.debezium.connector;

import com.datastax.oss.driver.api.core.AllNodesFailedException;
import com.datastax.oss.driver.api.core.DriverTimeoutException;
import com.datastax.oss.driver.api.core.NodeUnavailableException;
import com.datastax.oss.driver.api.core.connection.BusyConnectionException;
import com.datastax.oss.driver.api.core.connection.ClosedConnectionException;
import com.datastax.oss.driver.api.core.connection.ConnectionInitException;
import com.datastax.oss.driver.api.core.connection.HeartbeatException;
import com.scylladb.cdc.cql.driver4.Driver4Session;
import com.scylladb.cdc.cql.driver4.Driver4WorkerCQL;
import com.scylladb.cdc.model.GenerationId;
import com.scylladb.cdc.model.RetryBackoff;
import com.scylladb.cdc.model.StreamId;
import com.scylladb.cdc.model.TaskId;
import com.scylladb.cdc.model.worker.Worker;
import com.scylladb.cdc.model.worker.WorkerConfiguration;
import com.scylladb.cdc.transport.CoordinationGroup;
import com.scylladb.cdc.transport.GroupedTasks;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.StreamingChangeEventSource;
import io.debezium.schema.DatabaseSchema;
import io.debezium.util.Clock;
import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ScyllaStreamingChangeEventSource
    implements StreamingChangeEventSource<ScyllaPartition, ScyllaOffsetContext> {
  private static final Logger LOGGER =
      LoggerFactory.getLogger(ScyllaStreamingChangeEventSource.class);
  private final ScyllaConnectorConfig configuration;
  private ScyllaTaskContext taskContext;
  private final DatabaseSchema<CollectionId> schema;
  private final EventDispatcher<ScyllaPartition, CollectionId> dispatcher;
  private final Clock clock;
  private final Duration pollInterval;

  public ScyllaStreamingChangeEventSource(
      ScyllaConnectorConfig configuration,
      ScyllaTaskContext taskContext,
      DatabaseSchema<CollectionId> schema,
      EventDispatcher<ScyllaPartition, CollectionId> dispatcher,
      Clock clock) {
    this.configuration = configuration;
    this.taskContext = taskContext;
    this.schema = schema;
    this.dispatcher = dispatcher;
    this.clock = clock;
    this.pollInterval = configuration.getPollInterval();
  }

  @Override
  public void execute(
      ChangeEventSourceContext context,
      ScyllaPartition partition,
      ScyllaOffsetContext offsetContext)
      throws InterruptedException {
    ScyllaVersion scyllaVersion = configuration.getDetectedScyllaVersion();

    Driver4Session session = null;
    boolean sharedSession = false;
    try {
      if (configuration.isSharedSessionEnabled()) {
        // Tasks targeting the same cluster with identical connection parameters will share a
        // single session, reducing the aggregate number of connections and in-flight requests
        // to each ScyllaDB node.
        session = SharedSessionCache.acquire(configuration);
        sharedSession = true;
      } else {
        session = new ScyllaSessionBuilder(configuration).build();
      }

      Driver4WorkerCQL cql = new Driver4WorkerCQL(session);
      RetryBackoff workerRetryBackoff = configuration.createCDCWorkerRetryBackoff();
      // Create the appropriate consumer based on output format configuration
      WindowAwareChangeConsumer changeConsumer = createChangeConsumer(offsetContext, scyllaVersion);
      ScyllaWorkerTransport workerTransport =
          new ScyllaWorkerTransport(
              context,
              offsetContext,
              dispatcher,
              configuration.getHeartbeatIntervalMs(),
              changeConsumer);

      WorkerConfiguration workerConfiguration =
          WorkerConfiguration.builder()
              .withTransport(workerTransport)
              .withCQL(cql)
              .withConsumer(changeConsumer)
              .withQueryTimeWindowSizeMs(configuration.getQueryTimeWindowSizeMs())
              .withConfidenceWindowSizeMs(configuration.getConfidenceWindowSizeMs())
              .withWorkerRetryBackoff(workerRetryBackoff)
              .withMinimalWaitForWindowMs(configuration.getMinimalWaitForWindowMs())
              .build();
      var worker = new Worker(workerConfiguration);
      runWorker(context, taskContext, worker);
    } finally {
      if (sharedSession) {
        SharedSessionCache.release(configuration);
      } else if (session != null) {
        session.close();
      }
    }
  }

  /**
   * Creates the appropriate change consumer based on the output format configuration.
   *
   * @param offsetContext the offset context
   * @param scyllaVersion the detected Scylla version, may be null
   * @return the appropriate consumer implementation
   */
  private WindowAwareChangeConsumer createChangeConsumer(
      ScyllaOffsetContext offsetContext, ScyllaVersion scyllaVersion) {
    if (configuration.getCdcOutputFormat() == ScyllaConnectorConfig.CdcOutputFormat.LEGACY) {
      return new ScyllaChangesConsumerLegacy(
          dispatcher, offsetContext, (ScyllaSchemaLegacy) schema, clock, configuration);
    } else {
      return new ScyllaChangesConsumer(
          dispatcher, offsetContext, (ScyllaSchema) schema, clock, configuration, scyllaVersion);
    }
  }

  /**
   * Runs the CDC worker with tasks from the task context, retrying transient startup failures for
   * both shared and dedicated sessions.
   *
   * <p>Constructs one {@link GroupedTasks} per generation directly from the task context, avoiding
   * redundant database queries. A Kafka Connect task may contain assignments from several tablet
   * tables whose current generations differ, while each library task group must remain
   * generation-homogeneous.
   *
   * @param context the change event source context for checking if connector is still running
   * @param taskContext the task context containing assigned tasks
   * @param worker the CDC worker
   * @throws InterruptedException if the thread is interrupted
   * @throws ConnectException if the worker fails to execute after all retries
   */
  private void runWorker(
      ChangeEventSourceContext context, ScyllaTaskContext taskContext, Worker worker)
      throws InterruptedException {
    Collection<GroupedTasks> groupedTasks = createGroupedTasks(taskContext);

    RetryBackoff retryBackoff = configuration.createCDCWorkerRetryBackoff();
    int maxAttempts = configuration.getMaxWorkerAttempts();
    for (int retryCount = 0; maxAttempts < 0 || retryCount < maxAttempts; retryCount++) {
      int attempt = retryCount + 1;
      if (!context.isRunning()) {
        throw new InterruptedException("Connector shutdown requested during worker retry");
      }

      try {
        worker.runTaskGroups(groupedTasks);
        return;
      } catch (ExecutionException | RuntimeException e) {
        Throwable cause =
            (e instanceof ExecutionException && e.getCause() != null) ? e.getCause() : e;
        if (!isTransient(cause)) {
          throw new ConnectException("Failed to execute CDC worker tasks", cause);
        }
        if (maxAttempts >= 0 && attempt >= maxAttempts) {
          throw new ConnectException(
              "Failed to execute CDC worker tasks after " + attempt + " attempts", cause);
        }
        long backoffMs = retryBackoff.getRetryBackoffTimeMs(retryCount);
        LOGGER.warn(
            "Transient error starting CDC worker (attempt {}), retrying in {} ms: {}",
            attempt,
            backoffMs,
            cause.getMessage());
        if (attempt % 10 == 0) {
          LOGGER.error(
              "CDC worker has retried {} times - possible permanent failure. Last error: {}",
              attempt,
              cause.getMessage());
        }
        try {
          Thread.sleep(backoffMs);
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw ie;
        }
      }
    }
    throw new ConnectException("Failed to execute CDC worker tasks after exhausting all retries");
  }

  static List<GroupedTasks> createGroupedTasks(ScyllaTaskContext taskContext) {
    var taskList = taskContext.getTasks();
    if (taskList.isEmpty()) {
      throw new ConnectException("No tasks assigned to worker - cannot determine generation ID");
    }

    Map<GenerationId, Map<TaskId, SortedSet<StreamId>>> tasksByGeneration =
        taskList.stream()
            .collect(
                Collectors.groupingBy(
                    task -> task.getKey().getGenerationId(),
                    LinkedHashMap::new,
                    Collectors.toMap(Pair::getKey, Pair::getValue)));

    return tasksByGeneration.entrySet().stream()
        .map(
            entry -> {
              Set<TaskId> assignedTaskIds = entry.getValue().keySet();
              Set<CoordinationGroup<TaskId, TaskId>> coordinationGroups =
                  taskContext.getCoordinationGroups().stream()
                      .filter(
                          group ->
                              group.getKey().getGenerationId().equals(entry.getKey())
                                  && group.getParticipants().stream()
                                      .anyMatch(assignedTaskIds::contains))
                      .collect(Collectors.toSet());
              return new GroupedTasks(entry.getValue(), entry.getKey(), coordinationGroups);
            })
        .collect(Collectors.toList());
  }

  /**
   * Determines whether an exception represents a transient condition that is likely to resolve on
   * retry. This includes pool exhaustion ({@link NodeUnavailableException}, {@link
   * BusyConnectionException}) when multiple tasks compete for a shared session's connections, as
   * well as temporary node unavailability.
   *
   * <p>{@link AllNodesFailedException} is considered transient only if it wraps a known transient
   * per-node error: a busy node or connection, a closed or failed connection ({@link
   * ClosedConnectionException}, {@link ConnectionInitException}, {@link HeartbeatException}), or a
   * {@link DriverTimeoutException}. An {@code AllNodesFailedException} without per-node errors (the
   * driver's {@code NoNodeAvailableException}) is not transient, as a 3.x {@code
   * NoHostAvailableException} without errors was not.
   *
   * <p>These are the Java driver 4.x counterparts of the 3.x {@code BusyPoolException}, {@code
   * TransportException} and {@code OperationTimedOutException} the connector retried on.
   */
  static boolean isTransient(Throwable t) {
    // Walk the full cause chain looking for known transient indicators
    for (Throwable current = t; current != null; current = current.getCause()) {
      if (isTransientHostError(current)) {
        return true;
      }

      if (isTransientException(current)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Checks if the per-node errors of an {@link AllNodesFailedException} contain a transient
   * exception. The driver stores the errors of every attempt on every node in {@link
   * AllNodesFailedException#getAllErrors()}. This method inspects only the errors themselves;
   * nested causes are checked by {@link #isTransient(Throwable)}.
   */
  private static boolean containsTransientException(AllNodesFailedException e) {
    for (List<Throwable> nodeErrors : e.getAllErrors().values()) {
      for (Throwable hostError : nodeErrors) {
        if (isTransientHostError(hostError)) {
          return true;
        }
      }
    }
    return false;
  }

  private static boolean isTransientHostError(Throwable current) {
    return isBusyException(current)
        || isTimeoutException(current)
        || isConnectionException(current);
  }

  private static boolean isBusyException(Throwable current) {
    return current instanceof NodeUnavailableException
        || current instanceof BusyConnectionException;
  }

  private static boolean isTimeoutException(Throwable current) {
    return current instanceof DriverTimeoutException;
  }

  private static boolean isConnectionException(Throwable current) {
    return current instanceof ClosedConnectionException
        || current instanceof ConnectionInitException
        || current instanceof HeartbeatException;
  }

  private static boolean isTransientException(Throwable current) {
    return current instanceof AllNodesFailedException
        && containsTransientException((AllNodesFailedException) current);
  }
}
