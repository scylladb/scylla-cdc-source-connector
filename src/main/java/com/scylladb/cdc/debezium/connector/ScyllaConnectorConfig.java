package com.scylladb.cdc.debezium.connector;

import com.datastax.oss.driver.api.core.config.ClientRouteProxy;
import com.scylladb.cdc.cql.CQLConfiguration;
import com.scylladb.cdc.model.ExponentialRetryBackoffWithJitter;
import com.scylladb.cdc.model.TableName;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.ConfigDefinition;
import io.debezium.config.Configuration;
import io.debezium.config.EnumeratedValue;
import io.debezium.config.Field;
import io.debezium.connector.SourceInfoStructMaker;
import io.debezium.heartbeat.Heartbeat;
import io.netty.handler.ssl.SslProvider;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.EnumUtils;
import org.apache.kafka.common.config.ConfigDef;

public class ScyllaConnectorConfig extends CommonConnectorConfig {

  /**
   * Debezium 3.7 {@link Field#withEnum} accepts only {@link EnumeratedValue} enums. This keeps the
   * 2.x behaviour for third-party enums: lower-case names, checked case-insensitively.
   */
  private static <T extends Enum<T>> Field withPlainEnum(
      Field field, Class<T> enumType, T defaultOption) {
    PlainEnumRecommender recommender = new PlainEnumRecommender(enumType);
    return field
        .withType(ConfigDef.Type.STRING)
        .withRecommender(recommender)
        .withValidation(recommender)
        .withAllowedValues(recommender.literals)
        .withDefault(defaultOption.name().toLowerCase(Locale.ROOT));
  }

  private static final class PlainEnumRecommender implements Field.Recommender, Field.Validator {
    private final Set<String> literals;

    private PlainEnumRecommender(Class<? extends Enum<?>> enumType) {
      this.literals =
          Arrays.stream(enumType.getEnumConstants())
              .map(e -> e.name().toLowerCase(Locale.ROOT))
              .collect(Collectors.toCollection(LinkedHashSet::new));
    }

    @Override
    public List<Object> validValues(Field field, Configuration config) {
      return new ArrayList<>(literals);
    }

    @Override
    public boolean visible(Field field, Configuration config) {
      return true;
    }

    @Override
    public int validate(Configuration config, Field field, Field.ValidationOutput problems) {
      String value = config.getString(field);
      if (value == null || !literals.contains(value.trim().toLowerCase(Locale.ROOT))) {
        problems.accept(field, value, "Value must be one of " + String.join(", ", literals));
        return 1;
      }
      return 0;
    }
  }

  // Configuration key constants
  /** Configuration key for CDC output format. */
  public static final String CDC_OUTPUT_FORMAT_KEY = "cdc.output.format";

  /** Configuration key for CDC include before mode. */
  public static final String CDC_INCLUDE_BEFORE_KEY = "cdc.include.before";

  /** Configuration key for CDC include after mode. */
  public static final String CDC_INCLUDE_AFTER_KEY = "cdc.include.after";

  /** Configuration key for CDC include PK locations. */
  public static final String CDC_INCLUDE_PK_KEY = "cdc.include.primary-key.placement";

  /** Configuration key for CDC include PK payload key field name. */
  public static final String CDC_INCLUDE_PK_PAYLOAD_KEY_NAME_KEY =
      "cdc.include.primary-key.payload-key-name";

  /** Configuration key for ambiguous non-frozen collection null/empty representation. */
  public static final String CDC_NON_FROZEN_COLLECTION_EMPTY_REPRESENTATION_KEY =
      "cdc.non-frozen-collections.empty-representation";

  /** Default value for the payload key field name. */
  public static final String CDC_INCLUDE_PK_PAYLOAD_KEY_NAME_DEFAULT = "key";

  public static final Field WORKER_CONFIG =
      Field.create("scylla.worker.config")
          .withDescription("Internal use only")
          .withType(ConfigDef.Type.STRING)
          .withInvisibleRecommender();

  /** The ScyllaDB version {@link ScyllaConnector} detected, passed on to its tasks. */
  public static final Field DETECTED_SCYLLA_VERSION =
      Field.create("scylla.detected.version")
          .withDescription("Internal use only")
          .withType(ConfigDef.Type.STRING)
          .withInvisibleRecommender();

  /**
   * Leaves headroom below Kafka's default one-mebibyte request/record limit for the remaining
   * connector properties and the config-topic serialization envelope.
   */
  public static final int DEFAULT_MAX_WORKER_CONFIG_BYTES = 768 * 1024;

  public static final Field MAX_WORKER_CONFIG_BYTES =
      Field.create("scylla.worker.config.max.bytes")
          .withDisplayName("Maximum serialized worker configuration size")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withValidation(Field::isPositiveInteger)
          .withDefault(DEFAULT_MAX_WORKER_CONFIG_BYTES)
          .withDescription(
              "Maximum UTF-8 size of the internal tablet/vnode assignments placed in one Kafka "
                  + "Connect task configuration. Assignments use conservative byte-aware packing; "
                  + "increase tasks.max or split tables across connectors when this limit is "
                  + "reached. Raise this limit only when Kafka's producer and config-topic record "
                  + "limits are also increased.");

  public static final Field CLUSTER_IP_ADDRESSES =
      Field.create("scylla.cluster.ip.addresses")
          .withDisplayName("Hosts")
          .withType(ConfigDef.Type.LIST)
          .withWidth(ConfigDef.Width.LONG)
          .withImportance(ConfigDef.Importance.HIGH)
          .withValidation(ConfigSerializerUtil::validateClusterIpAddresses)
          .withDescription(
              "List of IP addresses of nodes in the Scylla cluster that the connector "
                  + "will use to open initial connections to the cluster. "
                  + "In the form of a comma-separated list of pairs <IP>:<PORT>");

  public static final Field SSL_ENABLED =
      Field.create("scylla.ssl.enabled")
          .withDisplayName("SSL")
          .withType(ConfigDef.Type.BOOLEAN)
          .withImportance(ConfigDef.Importance.HIGH)
          .withDescription("Flag to determine if SSL is enabled when connecting to ScyllaDB.");

  public static final Field SSL_PROVIDER =
      withPlainEnum(
              Field.create("scylla.ssl.provider").withDisplayName("SSL Provider"),
              SslProvider.class,
              SslProvider.JDK)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "The SSL Provider to use when connecting to ScyllaDB. "
                  + "Valid Values are JDK, OPENSSL, OPENSSL_REFCNT.");

  public static final Field SSL_TRUSTSTORE_PATH =
      Field.create("scylla.ssl.truststore.path")
          .withDisplayName("SSL Truststore Path")
          .withType(ConfigDef.Type.STRING)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withDescription("Path to the Java Truststore.");

  public static final Field SSL_TRUSTSTORE_PASSWORD =
      Field.create("scylla.ssl.truststore.password")
          .withDisplayName("SSL Truststore Password")
          .withType(ConfigDef.Type.STRING)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withDescription("Password to open the Java Truststore with.");

  public static final Field SSL_KEYSTORE_PATH =
      Field.create("scylla.ssl.keystore.path")
          .withDisplayName("SSL Keystore Path")
          .withType(ConfigDef.Type.STRING)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withDescription("Path to the Java Keystore.");

  public static final Field SSL_KEYSTORE_PASSWORD =
      Field.create("scylla.ssl.keystore.password")
          .withDisplayName("SSL Keystore Password")
          .withType(ConfigDef.Type.STRING)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withDescription("Password to open the Java Keystore with.");

  public static final Field SSL_CIPHER_SUITES =
      Field.create("scylla.ssl.cipherSuites")
          .withDisplayName("The cipher suites to enable")
          .withType(ConfigDef.Type.LIST)
          .withImportance(ConfigDef.Importance.HIGH)
          .withDescription(
              "The cipher suites to enable. "
                  + "Defaults to none, resulting in a ``minimal quality of service`` according to JDK documentation.");

  public static final Field SSL_OPENSLL_KEYCERTCHAIN =
      Field.create("scylla.ssl.openssl.keyCertChain")
          .withDisplayName("The path to the certificate chain file")
          .withType(ConfigDef.Type.STRING)
          .withImportance(ConfigDef.Importance.HIGH)
          .withDescription("Path to the SSL certificate file, when using OpenSSL.");

  public static final Field SSL_OPENSLL_PRIVATEKEY =
      Field.create("scylla.ssl.openssl.privateKey")
          .withDisplayName("The path to the private key file")
          .withType(ConfigDef.Type.STRING)
          .withImportance(ConfigDef.Importance.HIGH)
          .withDescription("Path to the private key file, when using OpenSSL.");

  public static final Field TABLE_NAMES =
      Field.create("scylla.table.names")
          .withDisplayName("Table Names")
          .withType(ConfigDef.Type.LIST)
          .withWidth(ConfigDef.Width.LONG)
          .withImportance(ConfigDef.Importance.HIGH)
          .withValidation(ConfigSerializerUtil::validateTableNames)
          .withDescription(
              "List of CDC-enabled table names for connector to read. "
                  + "Provided as a comma-separated list of pairs <keyspace name>.<table name>");

  public static final Field USER =
      Field.create("scylla.user")
          .withDisplayName("User")
          .withType(ConfigDef.Type.STRING)
          .withWidth(ConfigDef.Width.SHORT)
          .withImportance(ConfigDef.Importance.HIGH)
          .withDescription(
              "The username to connect to Scylla with. If not set, no authorization is done.");

  public static final Field PASSWORD =
      Field.create("scylla.password")
          .withDisplayName("Password")
          .withType(ConfigDef.Type.PASSWORD)
          .withWidth(ConfigDef.Width.SHORT)
          .withImportance(ConfigDef.Importance.HIGH)
          .withDescription(
              "The password to connect to Scylla with. If not set, no authorization is done.");

  public static final Field QUERY_TIME_WINDOW_SIZE =
      Field.create("scylla.query.time.window.size")
          .withDisplayName("Query Time Window Size (ms)")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "The size of windows queried by the connector. Changes are queried using SELECT statements "
                  + "with time restriction with width defined by this parameter. Value expressed in milliseconds.")
          .withValidation(Field::isPositiveInteger)
          .withDefault(30000);

  public static final Field CONFIDENCE_WINDOW_SIZE =
      Field.create("scylla.confidence.window.size")
          .withDisplayName("Confidence Window Size (ms)")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Minimum time between the end timestamp of a CDC query window and the connector host's current time "
                  + "before the connector reads and advances through that window. This helps prevent a late older write "
                  + "from being missed after a newer write becomes visible. Default: 30000 ms. For any setting, use a "
                  + "window longer than the effective end-to-end write latency for the original CDC-enabled base table, "
                  + "including service-level and CQL USING TIMEOUT overrides and client retries or speculative "
                  + "executions (which reuse driver-generated timestamps), with margin for clock skew between the connector "
                  + "and the host assigning write timestamps, and for late replica writes. ScyllaDB's default "
                  + "write_request_timeout_in_ms is 2000 ms; it is not a safety guarantee. A shorter confidence window "
                  + "can reduce latency but risks missing late entries. Query-window size and Debezium connector "
                  + "polling and queue settings affect delivery separately. Value expressed in milliseconds.")
          .withValidation(Field::isPositiveInteger)
          .withDefault(30000);

  public static final Field MINIMAL_WAIT_FOR_WINDOW_MS =
      Field.create("scylla.minimal.wait.for.window.time")
          .withDisplayName("Minimal 'waitForWindow' time (ms)")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Minimal time between reading consecutive CDC log windows. Meant to be used as a simple throttling mechanism "
                  + "in situations where driver has a lot of old data to catch up on and ends up hogging resources. "
                  + "Value expressed in milliseconds.")
          .withValidation(Field::isNonNegativeInteger)
          .withDefault(0);

  // Twice Kafka Connect's 60 s reconfiguration retry backoff cap.
  static final long MIN_TASK_RECONFIGURATION_INTERVAL_MS = 120000L;

  public static final Field TASK_RECONFIGURATION_INTERVAL_MS =
      Field.create("scylla.task.reconfiguration.interval.ms")
          .withDisplayName("Task reconfiguration interval (ms)")
          .withType(ConfigDef.Type.LONG)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "How long, in milliseconds, Kafka Connect may go without recomputing the connector's "
                  + "task configurations before the connector asks it to. Kafka Connect can silently drop "
                  + "the single reconfiguration request issued after CDC streams are discovered (for "
                  + "example during a rebalance), leaving the connector RUNNING with no tasks; repeating "
                  + "the request recovers once Kafka Connect processes one. Each request makes Kafka "
                  + "Connect call taskConfigs(), which rebuilds, serializes and packs all stream "
                  + "assignments and, while tablet migrations are pending, reads offset storage. No request "
                  + "is sent while a taskConfigs() call is in progress, and at most "
                  + TaskReconfigurationRefresher.MAX_REQUESTS_WITHOUT_SUCCESS
                  + " are sent until a taskConfigs() call succeeds; a request that throws, as in "
                  + "standalone mode when taskConfigs() fails, is not counted and is repeated after "
                  + "another interval. Default: 120000 ms. Set to 0 "
                  + "to disable; otherwise must be at least "
                  + MIN_TASK_RECONFIGURATION_INTERVAL_MS
                  + " ms, twice Kafka Connect's retry backoff cap.")
          .withValidation(ScyllaConnectorConfig::validateTaskReconfigurationInterval)
          .withDefault(120000L);

  public static final Field INITIAL_LOOKBACK_MS =
      Field.create("scylla.initial.lookback.ms")
          .withDisplayName("Initial lookback window (ms)")
          .withType(ConfigDef.Type.LONG)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withDescription(
              "Maximum time in milliseconds to look back when the connector starts without saved offsets. "
                  + "When set to a positive value, the connector will begin reading CDC changes from "
                  + "(current time - this value) instead of from the beginning of the first CDC generation. "
                  + "This prevents the connector from scanning through a potentially large number of empty "
                  + "windows on first start, reducing cluster load. Set to 0 to start from the beginning "
                  + "of the first CDC generation (original behavior). Value expressed in milliseconds.")
          .withValidation(Field::isNonNegativeLong)
          .withDefault(0L);

  public static final CQLConfiguration.ConsistencyLevel DEFAULT_CONSISTENCY_LEVEL =
      CQLConfiguration.ConsistencyLevel.LOCAL_QUORUM;
  public static final Field CONSISTENCY_LEVEL =
      withPlainEnum(
              Field.create("scylla.consistency.level").withDisplayName("Consistency Level"),
              CQLConfiguration.ConsistencyLevel.class,
              DEFAULT_CONSISTENCY_LEVEL)
          .withWidth(ConfigDef.Width.SHORT)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withDescription(
              "The consistency level of CDC table read queries. This consistency level is used only for read queries "
                  + "to the CDC log table. Defaults to LOCAL_QUORUM, which counts replicas in the query "
                  + "coordinator's datacenter. Set scylla.local.dc to the datacenter of base-table "
                  + "LOCAL_QUORUM writes for read/write overlap. For global QUORUM writers or other "
                  + "writers relying on QUORUM reads, set scylla.consistency.level=QUORUM; "
                  + "scylla.local.dc alone does not preserve their overlap guarantee.");
  public static final Field QUERY_OPTIONS_FETCH_SIZE =
      Field.create("scylla.query.options.fetch.size")
          .withDisplayName("Queries fetch size")
          .withType(ConfigDef.Type.INT)
          .withDefault(0)
          .withWidth(ConfigDef.Width.SHORT)
          .withImportance(ConfigDef.Importance.LOW)
          .withValidation(Field::isNonNegativeInteger)
          .withDescription(
              "The default page fetch size for all driver select queries. Value 0 means use driver "
                  + "defaults (usually 5000). Passed to "
                  + "driver's QueryOptions before session construction. Set this to an explicit value if "
                  + "experiencing too high memory usage.");

  public static final Field LOCAL_DC_NAME =
      Field.create("scylla.local.dc")
          .withDisplayName("Local DC Name")
          .withType(ConfigDef.Type.STRING)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "The datacenter used to coordinate CDC reads. With LOCAL_QUORUM reads, set this to the "
                  + "datacenter of base-table LOCAL_QUORUM writes for read/write overlap. If unset, "
                  + "coordinators may be in any datacenter and that overlap is not guaranteed; a warning "
                  + "is logged at startup for LOCAL_ONE or LOCAL_QUORUM reads. For global QUORUM writers "
                  + "or other writers relying on QUORUM reads, set scylla.consistency.level=QUORUM; "
                  + "setting this datacenter alone does not preserve their overlap guarantee.");

  public static final Field CLIENT_ROUTES =
      Field.create("scylla.client.routes")
          .withDisplayName("Client Routes")
          .withType(ConfigDef.Type.STRING)
          .withValidation(ScyllaConnectorConfig::validateClientRoutes)
          .withWidth(ConfigDef.Width.LONG)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Client routes for reaching a cluster through cloud private endpoints (for example "
                  + "AWS PrivateLink). A comma-separated list of connectionId or "
                  + "connectionId=host entries. The driver reads the routes of these connection "
                  + "IDs from system.client_routes and connects to the nodes through the "
                  + "addresses they map to; host, a hostname or IP address without a port, "
                  + "replaces the address stored in the table for that connection ID. "
                  + "scylla.cluster.ip.addresses is still required: the driver connects to it "
                  + "first to read the routes. Mutually exclusive with scylla.address.translator. "
                  + "Not set by default.");

  /**
   * Parses {@code scylla.client.routes}: comma-separated {@code connectionId} or {@code
   * connectionId=host} entries. Blank entries are skipped.
   *
   * @throws IllegalArgumentException if an entry is malformed or rejected by the driver
   */
  static List<CQLConfiguration.ClientRoute> parseClientRoutes(String value) {
    List<CQLConfiguration.ClientRoute> routes = new ArrayList<>();
    if (value == null) {
      return routes;
    }
    for (String entry : value.split(",")) {
      entry = entry.trim();
      if (entry.isEmpty()) {
        continue;
      }
      int eq = entry.indexOf('=');
      String connectionId = (eq < 0 ? entry : entry.substring(0, eq)).trim();
      String host = eq < 0 ? null : entry.substring(eq + 1).trim();
      if (host != null && host.isEmpty()) {
        host = null;
      }
      // The driver's own checks (no port in the override, valid characters) give the message.
      new ClientRouteProxy(connectionId, host);
      routes.add(new CQLConfiguration.ClientRoute(connectionId, host));
    }
    Set<String> ids = new LinkedHashSet<>();
    for (CQLConfiguration.ClientRoute route : routes) {
      if (!ids.add(route.getConnectionId())) {
        throw new IllegalArgumentException("Duplicate connection ID: " + route.getConnectionId());
      }
    }
    return routes;
  }

  private static int validateClientRoutes(
      Configuration config, Field field, Field.ValidationOutput problems) {
    String value = config.getString(field);
    if (value == null || value.trim().isEmpty()) {
      return 0;
    }
    try {
      if (parseClientRoutes(value).isEmpty()) {
        problems.accept(field, value, "At least one connection ID is required");
        return 1;
      }
    } catch (IllegalArgumentException | NullPointerException e) {
      problems.accept(
          field,
          value,
          "Expected connectionId[=host],... where host has no port: " + e.getMessage());
      return 1;
    }
    if (parseAddressTranslator(config.getString(ADDRESS_TRANSLATOR))
        .filter(t -> t != CQLConfiguration.AddressTranslatorType.NONE)
        .isPresent()) {
      problems.accept(field, value, "Mutually exclusive with scylla.address.translator");
      return 1;
    }
    return 0;
  }

  public static final CQLConfiguration.AddressTranslatorType DEFAULT_ADDRESS_TRANSLATOR =
      CQLConfiguration.AddressTranslatorType.NONE;
  private static final List<String> ADDRESS_TRANSLATOR_VALUES =
      Arrays.stream(CQLConfiguration.AddressTranslatorType.values())
          .map(type -> type.name().toLowerCase(Locale.ROOT))
          .collect(Collectors.toList());
  public static final Field ADDRESS_TRANSLATOR =
      Field.create("scylla.address.translator")
          .withDisplayName("Address Translator")
          .withType(ConfigDef.Type.STRING)
          .withDefault(DEFAULT_ADDRESS_TRANSLATOR.name().toLowerCase(Locale.ROOT))
          .withValidation(ScyllaConnectorConfig::validateAddressTranslator)
          .withAllowedValues(Set.copyOf(ADDRESS_TRANSLATOR_VALUES))
          .withRecommender(
              new Field.Recommender() {
                @Override
                public List<Object> validValues(Field field, Configuration config) {
                  return new ArrayList<>(ADDRESS_TRANSLATOR_VALUES);
                }

                @Override
                public boolean visible(Field field, Configuration config) {
                  return true;
                }
              })
          .withWidth(ConfigDef.Width.SHORT)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Translator applied to the rpc_address each node advertises. Values are "
                  + "case-insensitive. Set to EC2_MULTI_REGION to reach a cluster that advertises "
                  + "public addresses (e.g. Scylla Cloud) over VPC "
                  + "peering, translating each public address to its private IP. This requires DNS "
                  + "resolution from the peer VPC on the peering connection and DNS hostnames and "
                  + "DNS support in both VPCs. Defaults to NONE.");

  private static int validateAddressTranslator(
      Configuration config, Field field, Field.ValidationOutput problems) {
    String value = config.getString(field);
    if (parseAddressTranslator(value).isPresent()) {
      return 0;
    }
    problems.accept(
        field, value, "Value must be one of " + String.join(", ", ADDRESS_TRANSLATOR_VALUES));
    return 1;
  }

  private static Optional<CQLConfiguration.AddressTranslatorType> parseAddressTranslator(
      String value) {
    if (value == null) {
      return Optional.empty();
    }
    try {
      return Optional.of(
          CQLConfiguration.AddressTranslatorType.valueOf(value.trim().toUpperCase(Locale.ROOT)));
    } catch (IllegalArgumentException ex) {
      return Optional.empty();
    }
  }

  public static final Field CDC_INCLUDE_BEFORE =
      Field.create(CDC_INCLUDE_BEFORE_KEY)
          .withDisplayName("CDC Include Before")
          .withEnum(CdcIncludeMode.class, CdcIncludeMode.NONE)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withValidation(ConfigSerializerUtil::validateCdcIncludeBefore)
          .withDescription(
              "Specifies whether to include the 'before' state of the row in CDC messages. "
                  + "Set to 'full' to include the complete row before the change. "
                  + "Set to 'only-updated' to include only the columns that were modified by the operation. "
                  + "Requires the table to have preimage enabled (WITH cdc = {'preimage': true}). "
                  + "Only applicable when cdc.output.format=advanced. Default is 'none'.");

  public static final Field CDC_INCLUDE_AFTER =
      Field.create(CDC_INCLUDE_AFTER_KEY)
          .withDisplayName("CDC Include After")
          .withEnum(CdcIncludeMode.class, CdcIncludeMode.NONE)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withValidation(ConfigSerializerUtil::validateCdcIncludeAfter)
          .withDescription(
              "Specifies whether to include the 'after' state of the row in CDC messages. "
                  + "Set to 'full' to include the complete row after the change. "
                  + "Set to 'only-updated' to include only the columns that were modified by the operation. "
                  + "Requires the table to have postimage enabled (WITH cdc = {'postimage': true}). "
                  + "Only applicable when cdc.output.format=advanced. Default is 'none'.");

  public static final Field CDC_INCLUDE_PK =
      Field.create(CDC_INCLUDE_PK_KEY)
          .withDisplayName("CDC Include PK Locations")
          .withType(ConfigDef.Type.LIST)
          .withWidth(ConfigDef.Width.LONG)
          .withImportance(ConfigDef.Importance.MEDIUM)
          .withDefault("kafka-key,payload-after,payload-before")
          .withValidation(Field::isRequired, ConfigSerializerUtil::validateCdcIncludePk)
          .withDescription(
              "Specifies where primary key (PK) and clustering key (CK) columns should be included "
                  + "in the output. Provide as a comma-separated list of locations: "
                  + "'kafka-key' (Kafka record key for partitioning/ordering), "
                  + "'payload-after' (inside value.after), "
                  + "'payload-before' (inside value.before), "
                  + "'payload-key' (top-level key object in message value), "
                  + "'kafka-headers' (as Kafka message headers). "
                  + "Default is 'kafka-key,payload-after,payload-before'.");

  public static final Field CDC_INCLUDE_PK_PAYLOAD_KEY_NAME =
      Field.create(CDC_INCLUDE_PK_PAYLOAD_KEY_NAME_KEY)
          .withDisplayName("CDC Include PK Payload Key Field Name")
          .withType(ConfigDef.Type.STRING)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDefault(CDC_INCLUDE_PK_PAYLOAD_KEY_NAME_DEFAULT)
          .withDescription(
              "Specifies the field name for the primary key object in the message payload "
                  + "when 'payload-key' is included in cdc.include.primary-key.placement. "
                  + "Default is 'key'.");

  public static final Field CDC_NON_FROZEN_COLLECTION_EMPTY_REPRESENTATION =
      Field.create(CDC_NON_FROZEN_COLLECTION_EMPTY_REPRESENTATION_KEY)
          .withDisplayName("CDC Non-Frozen Collections Empty Representation")
          .withEnum(
              NonFrozenCollectionEmptyRepresentation.class,
              NonFrozenCollectionEmptyRepresentation.NULL)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Controls how null non-frozen list, set, and map values are emitted in before and "
                  + "after images. Use 'null' to preserve the existing behavior, or 'empty' to "
                  + "emit an empty array ([]). Only applicable when cdc.output.format=advanced. "
                  + "Default is 'null'.");

  public static final Field CDC_INCOMPLETE_TASK_TIMEOUT_MS =
      Field.create("cdc.incomplete.task.timeout.ms")
          .withDisplayName("Incomplete Task Timeout (ms)")
          .withType(ConfigDef.Type.LONG)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "In the advanced format, a warning is logged when a row of a CDC batch arrives this "
                  + "many milliseconds after the batch's first buffered row (an image the connector "
                  + "does not use is not buffered). The batch keeps waiting for its last row: a slow "
                  + "read does not split it. "
                  + "Default is 15000 (15 seconds).")
          .withValidation(Field::isPositiveLong)
          .withDefault(15000L);

  public static final Field CDC_OUTPUT_FORMAT =
      Field.create(CDC_OUTPUT_FORMAT_KEY)
          .withDisplayName("CDC Output Format")
          .withEnum(CdcOutputFormat.class, CdcOutputFormat.LEGACY)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.HIGH)
          .withDescription(
              "Output format for CDC messages. "
                  + "'legacy' uses the v1 format with Cell wrapper (e.g., {\"value\": <actual_value>}) "
                  + "for non-PK columns, and simple preimage handling with experimental.preimages.enabled. "
                  + "'advanced' uses direct values (no Cell wrapper) for non-PK columns, "
                  + "and supports cdc.include.before/after modes with preimage AND postimage. "
                  + "Default is 'legacy'.");

  public static final Field PREIMAGES_ENABLED =
      Field.create("experimental.preimages.enabled")
          .withDisplayName("Enable experimental preimages support (legacy mode only)")
          .withType(ConfigDef.Type.BOOLEAN)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDefault(false)
          .withValidation(ConfigSerializerUtil::validatePreimagesEnabled)
          .withDescription(
              "If enabled, connector will use PRE_IMAGE CDC entries to populate 'before' field of the "
                  + "Debezium Envelope. Only applicable when cdc.output.format=legacy. "
                  + "For the 'advanced' format, use cdc.include.before and cdc.include.after instead. "
                  + "See Scylla docs for more information about CDC preimages limitations.");

  /*
   * Scylla CDC Source Connector relies on heartbeats to move the offset,
   * because the offset determines if the generation ended, therefore HEARTBEAT_INTERVAL
   * should be positive (0 would disable heartbeats) and a default value is changed
   * (previously 0).
   */
  protected static final Field CUSTOM_HEARTBEAT_INTERVAL =
      Heartbeat.HEARTBEAT_INTERVAL
          .withDescription(
              "Length of an interval in milli-seconds in in which the connector periodically sends heartbeat messages "
                  + "to a heartbeat topic. In Scylla CDC Source Connector, a heartbeat message is used to record the last read "
                  + "CDC log row.")
          .withDefault(30000)
          .withValidation(Field::isRequired, Field::isPositiveInteger);

  public static final Field SOURCE_INFO_STRUCT_MAKER =
      CommonConnectorConfig.SOURCE_INFO_STRUCT_MAKER.withDefault(
          ScyllaSourceInfoStructMaker.class.getName());

  // Debezium 3.x adds four __debezium.context.* headers to every data change record by default;
  // off adds no headers beyond those of 2.0.x
  public static final Field EXTENDED_HEADERS_ENABLED =
      CommonConnectorConfig.EXTENDED_HEADERS_ENABLED.withDefault(false);

  public static final Field RETRY_BACKOFF_BASE_MS =
      Field.create("worker.retry.backoff.base")
          .withDisplayName("Worker's retry base backoff (ms)")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "The initial backoff in milliseconds that will be used for queries to Scylla. "
                  + "Each consecutive retry will increase exponentially by a factor of 2 up to configured max backoff.")
          .withValidation(Field::isNonNegativeInteger)
          .optional()
          .withDefault(50);

  public static final Field RETRY_MAX_BACKOFF_MS =
      Field.create("worker.maximum.backoff")
          .withDisplayName("Worker's retry maximum backoff (ms)")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Maximum backoff in milliseconds that will be used for queries to Scylla.")
          .withValidation(Field::isNonNegativeInteger)
          .optional()
          .withDefault(30000);

  public static final Field RETRY_BACKOFF_JITTER_PERCENTAGE =
      Field.create("worker.jitter.percentage")
          .withDisplayName("Worker's retry jitter percentage")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "The jitter applied to the retry backoffs to make them more spread out in case of the "
                  + "surges in retries performed. Setting 20 (20%) means that the backoff will have randomly up to 20% of its value "
                  + "subtracted before application. The jitter does not modify base backoff and has no impact on exponential rise. "
                  + "Minimal allowed value is 1. Max is 100.")
          .withValidation(Field::isPositiveInteger)
          .optional()
          .withDefault(20);

  public static final Field MAX_WORKER_ATTEMPTS =
      Field.create("worker.max.retries")
          .withDisplayName("Maximum worker execution attempts")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Maximum number of attempts to execute the CDC worker. "
                  + "Despite the config key, this controls total attempts, not retries: "
                  + "a value of 1 means the worker runs once with no retries on failure. "
                  + "Set to -1 for unlimited attempts (not recommended for production). "
                  + "Must be a positive integer or -1. Default is 20.")
          .withValidation(ScyllaConnectorConfig::validateMaxWorkerAttempts)
          .optional()
          .withDefault(20);

  public static final Field SHARED_SESSION_ENABLED =
      Field.create("worker.shared.session.enabled")
          .withDisplayName("Share worker CQL sessions across tasks")
          .withType(ConfigDef.Type.BOOLEAN)
          .withWidth(ConfigDef.Width.SHORT)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Whether Kafka Connect tasks in the same JVM should share a single CQL session when "
                  + "their connection settings match. Default false preserves the legacy behavior "
                  + "where each task creates its own dedicated session. When enabled, the pooling "
                  + "settings apply to the shared session and transient worker startup failures may "
                  + "be retried according to worker.max.retries.")
          .optional()
          .withDefault(false);

  public static final Field POOLING_CORE_POOL_LOCAL =
      Field.create("worker.pooling.core.pool.local")
          .withDisplayName("Number of connections to DB node")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Worker's target number of connections to a singular Scylla node within distance 'LOCAL'. "
                  + "Local nodes are the nodes of local datacenter. "
                  + "Driver session used by worker will aim to maintain this number of connections per local node.")
          .withValidation(Field::isNonNegativeInteger)
          .optional()
          .withDefault(1);

  public static final Field POOLING_MAX_POOL_LOCAL =
      Field.create("worker.pooling.max.pool.local")
          .withDisplayName("Max number of connections to DB node")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Worker's maximum number of connections to a singular Scylla node within distance 'LOCAL'. "
                  + "Worker will open additional connections up to this maximum whenever existing ones go above certain threshold"
                  + " of concurrent requests.")
          .withValidation(Field::isNonNegativeInteger)
          .optional()
          .withDefault(1);

  public static final Field POOLING_MAX_QUEUE_SIZE =
      Field.create("worker.pooling.max.queue.size")
          .withDisplayName("Max requests queue size")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Worker's maximum requests queue size per connection pool. Requests get enqueued if no connection "
                  + "is available. For some setups (many nodes, many shards, few connector tasks, few connections) it may "
                  + "be necessary to increase this to avoid BusyPoolException. Additional requests above this limit will be "
                  + "rejected. Requests that wait for longer than pool timeout value also will be rejected. "
                  + "Note: this limit is per Kafka Connect task. The aggregate queue size per Scylla node is "
                  + "tasks.max * this value.")
          .withValidation(Field::isNonNegativeInteger)
          .optional()
          .withDefault(256);

  public static final Field POOLING_MAX_REQUESTS_PER_CONNECTION =
      Field.create("worker.pooling.max.requests.per.connection")
          .withDisplayName("Max requests per DB connection")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Worker's maximum requests per connection to a Scylla node within distance 'LOCAL'. Requests above "
                  + "this quantity will be enqueued. Note: this limit is per Kafka Connect task. The aggregate "
                  + "concurrent requests per Scylla node is tasks.max * this value.")
          .withValidation(Field::isNonNegativeInteger)
          .optional()
          .withDefault(256);

  public static final Field POOLING_POOL_TIMEOUT_MS =
      Field.create("worker.pooling.pool.timeout.ms")
          .withDisplayName("Timeout for acquiring a DB connection")
          .withType(ConfigDef.Type.INT)
          .withWidth(ConfigDef.Width.MEDIUM)
          .withImportance(ConfigDef.Importance.LOW)
          .withDescription(
              "Worker's timeout for trying to acquire a connection from a host's pool.")
          .withValidation(Field::isNonNegativeInteger)
          .optional()
          .withDefault(5000);

  private static final ConfigDefinition CONFIG_DEFINITION =
      CommonConnectorConfig.CONFIG_DEFINITION
          .edit()
          .name("Scylla")
          // Debezium 3.7 replaced the type/connector/events sections with Field.Group
          .group(
              Field.Group.CONNECTION,
              CLUSTER_IP_ADDRESSES,
              USER,
              PASSWORD,
              TOPIC_PREFIX,
              CONSISTENCY_LEVEL,
              QUERY_OPTIONS_FETCH_SIZE,
              LOCAL_DC_NAME,
              ADDRESS_TRANSLATOR,
              CLIENT_ROUTES,
              SSL_ENABLED,
              SSL_PROVIDER,
              SSL_TRUSTSTORE_PATH,
              SSL_TRUSTSTORE_PASSWORD,
              SSL_KEYSTORE_PATH,
              SSL_KEYSTORE_PASSWORD,
              SSL_CIPHER_SUITES,
              SSL_OPENSLL_KEYCERTCHAIN,
              SSL_OPENSLL_PRIVATEKEY)
          .group(
              Field.Group.CONNECTOR,
              QUERY_TIME_WINDOW_SIZE,
              CONFIDENCE_WINDOW_SIZE,
              MINIMAL_WAIT_FOR_WINDOW_MS,
              MAX_WORKER_CONFIG_BYTES,
              TASK_RECONFIGURATION_INTERVAL_MS,
              INITIAL_LOOKBACK_MS,
              CDC_OUTPUT_FORMAT,
              PREIMAGES_ENABLED,
              CDC_INCLUDE_BEFORE,
              CDC_INCLUDE_AFTER,
              CDC_INCLUDE_PK,
              CDC_INCLUDE_PK_PAYLOAD_KEY_NAME,
              CDC_NON_FROZEN_COLLECTION_EMPTY_REPRESENTATION,
              CDC_INCOMPLETE_TASK_TIMEOUT_MS,
              RETRY_BACKOFF_BASE_MS,
              RETRY_MAX_BACKOFF_MS,
              RETRY_BACKOFF_JITTER_PERCENTAGE,
              MAX_WORKER_ATTEMPTS,
              SHARED_SESSION_ENABLED,
              POOLING_CORE_POOL_LOCAL,
              POOLING_MAX_POOL_LOCAL,
              POOLING_MAX_REQUESTS_PER_CONNECTION,
              POOLING_MAX_QUEUE_SIZE,
              POOLING_POOL_TIMEOUT_MS)
          .group(Field.Group.FILTERS, TABLE_NAMES)
          .excluding(Heartbeat.HEARTBEAT_INTERVAL)
          .group(Field.Group.ADVANCED_HEARTBEAT, CUSTOM_HEARTBEAT_INTERVAL)
          .group(Field.Group.ADVANCED, EXTENDED_HEADERS_ENABLED)
          // Exclude some Debezium options, which are not applicable/not supported by
          // the Scylla CDC Source Connector.
          .excluding(
              CommonConnectorConfig.PROVIDE_TRANSACTION_METADATA,
              CommonConnectorConfig.SNAPSHOT_DELAY_MS,
              CommonConnectorConfig.SNAPSHOT_MODE_TABLES,
              CommonConnectorConfig.SNAPSHOT_FETCH_SIZE,
              CommonConnectorConfig.SNAPSHOT_MAX_THREADS,
              CommonConnectorConfig.QUERY_FETCH_SIZE)
          .create();

  protected static Field.Set ALL_FIELDS = Field.setOf(CONFIG_DEFINITION.all());

  protected static Field.Set EXPOSED_FIELDS = ALL_FIELDS;

  private final Configuration config;
  private final CdcOutputFormat cdcOutputFormat;
  private final CdcIncludeMode cdcIncludeBefore;
  private final CdcIncludeMode cdcIncludeAfter;
  private final PkLocationConfig pkLocationConfig;
  private final NonFrozenCollectionEmptyRepresentation nonFrozenCollectionEmptyRepresentation;

  /** Pre-computed boolean flags for PK location configuration to avoid repeated EnumSet lookups. */
  public static class PkLocationConfig {
    public final boolean inKafkaKey;
    public final boolean inPayloadAfter;
    public final boolean inPayloadBefore;
    public final boolean inPayloadKey;
    public final boolean inKafkaHeaders;

    PkLocationConfig(EnumSet<CdcIncludePkLocation> locations) {
      this.inKafkaKey = locations.contains(CdcIncludePkLocation.KAFKA_KEY);
      this.inPayloadAfter = locations.contains(CdcIncludePkLocation.PAYLOAD_AFTER);
      this.inPayloadBefore = locations.contains(CdcIncludePkLocation.PAYLOAD_BEFORE);
      this.inPayloadKey = locations.contains(CdcIncludePkLocation.PAYLOAD_KEY);
      this.inKafkaHeaders = locations.contains(CdcIncludePkLocation.KAFKA_HEADERS);
    }
  }

  protected ScyllaConnectorConfig(Configuration config) {
    super(config, 0);
    this.config = config;
    this.cdcOutputFormat =
        CdcOutputFormat.parse(config.getString(ScyllaConnectorConfig.CDC_OUTPUT_FORMAT));
    this.cdcIncludeBefore =
        CdcIncludeMode.parse(config.getString(ScyllaConnectorConfig.CDC_INCLUDE_BEFORE));
    this.cdcIncludeAfter =
        CdcIncludeMode.parse(config.getString(ScyllaConnectorConfig.CDC_INCLUDE_AFTER));
    this.pkLocationConfig =
        new PkLocationConfig(
            CdcIncludePkLocation.parseList(config.getList(ScyllaConnectorConfig.CDC_INCLUDE_PK)));
    this.nonFrozenCollectionEmptyRepresentation =
        NonFrozenCollectionEmptyRepresentation.parse(
            config.getString(CDC_NON_FROZEN_COLLECTION_EMPTY_REPRESENTATION));
  }

  @Override
  public boolean isExtendedHeadersEnabled() {
    // CommonConnectorConfig reads Debezium's own field, whose default is true
    return config.getBoolean(EXTENDED_HEADERS_ENABLED);
  }

  public static ConfigDef configDef() {
    return CONFIG_DEFINITION.configDef();
  }

  public List<InetSocketAddress> getContactPoints() {
    return ConfigSerializerUtil.deserializeClusterIpAddresses(
        config.getString(ScyllaConnectorConfig.CLUSTER_IP_ADDRESSES));
  }

  public boolean getSslEnabled() {
    return config.getBoolean(SSL_ENABLED);
  }

  public SslProvider getSslProvider() {
    String value = config.getString(SSL_PROVIDER);
    if (value == null) {
      return SslProvider.JDK;
    }
    // Validation trims and ignores case, as Debezium 2.x did, so parse the same way
    return EnumUtils.getEnum(SslProvider.class, value.trim().toUpperCase(Locale.ROOT));
  }

  public String getTrustStorePath() {
    return config.getString(SSL_TRUSTSTORE_PATH);
  }

  public String getTrustStorePassword() {
    return config.getString(SSL_TRUSTSTORE_PASSWORD);
  }

  public String getKeyStorePath() {
    return config.getString(SSL_KEYSTORE_PATH);
  }

  public String getKeyStorePassword() {
    return config.getString(SSL_KEYSTORE_PASSWORD);
  }

  public List<String> getCipherSuite() {
    return config.getList(SSL_CIPHER_SUITES);
  }

  public String getCertPath() {
    return config.getString(SSL_OPENSLL_KEYCERTCHAIN);
  }

  public String getPrivateKeyPath() {
    return config.getString(SSL_OPENSLL_PRIVATEKEY);
  }

  public Set<TableName> getTableNames() {
    return ConfigSerializerUtil.deserializeTableNames(
        config.getString(ScyllaConnectorConfig.TABLE_NAMES));
  }

  public String getUser() {
    return config.getString(ScyllaConnectorConfig.USER);
  }

  public String getPassword() {
    return config.getString(ScyllaConnectorConfig.PASSWORD);
  }

  public long getQueryTimeWindowSizeMs() {
    return config.getInteger(ScyllaConnectorConfig.QUERY_TIME_WINDOW_SIZE);
  }

  public long getConfidenceWindowSizeMs() {
    return config.getInteger(ScyllaConnectorConfig.CONFIDENCE_WINDOW_SIZE);
  }

  public long getMinimalWaitForWindowMs() {
    return config.getInteger(ScyllaConnectorConfig.MINIMAL_WAIT_FOR_WINDOW_MS);
  }

  public long getTaskReconfigurationIntervalMs() {
    return config.getLong(ScyllaConnectorConfig.TASK_RECONFIGURATION_INTERVAL_MS);
  }

  public long getInitialLookbackMs() {
    return config.getLong(ScyllaConnectorConfig.INITIAL_LOOKBACK_MS);
  }

  /** A task's configuration: the connector's, plus its share of the CDC tasks and the version. */
  static Map<String, String> taskConfig(
      Configuration config, String workerConfig, ScyllaVersion scyllaVersion) {
    Configuration.Builder builder =
        config
            .edit()
            .with(ScyllaConnectorConfig.WORKER_CONFIG, workerConfig)
            .withDefault(
                ScyllaConnectorConfig.CUSTOM_HEARTBEAT_INTERVAL,
                ScyllaConnectorConfig.CUSTOM_HEARTBEAT_INTERVAL.defaultValue());
    if (scyllaVersion != null) {
      builder.with(ScyllaConnectorConfig.DETECTED_SCYLLA_VERSION, scyllaVersion.toString());
    }
    return builder.build().asMap();
  }

  /** The ScyllaDB version the connector detected, or null if it could not. */
  public ScyllaVersion getDetectedScyllaVersion() {
    String version = config.getString(DETECTED_SCYLLA_VERSION);
    return version == null ? null : ScyllaVersion.parse(version);
  }

  public long getHeartbeatIntervalMs() {
    return config.getInteger(Heartbeat.HEARTBEAT_INTERVAL);
  }

  public CQLConfiguration.ConsistencyLevel getConsistencyLevel() {
    String consistencyLevelValue = config.getString(ScyllaConnectorConfig.CONSISTENCY_LEVEL);
    try {
      return CQLConfiguration.ConsistencyLevel.valueOf(
          consistencyLevelValue.trim().toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException ex) {
      return DEFAULT_CONSISTENCY_LEVEL;
    }
  }

  public String getLocalDCName() {
    return config.getString(ScyllaConnectorConfig.LOCAL_DC_NAME);
  }

  public CQLConfiguration.AddressTranslatorType getAddressTranslator() {
    return parseAddressTranslator(config.getString(ScyllaConnectorConfig.ADDRESS_TRANSLATOR))
        .orElse(DEFAULT_ADDRESS_TRANSLATOR);
  }

  public List<CQLConfiguration.ClientRoute> getClientRoutes() {
    return parseClientRoutes(config.getString(ScyllaConnectorConfig.CLIENT_ROUTES));
  }

  public CdcOutputFormat getCdcOutputFormat() {
    return cdcOutputFormat;
  }

  public boolean getPreimagesEnabled() {
    return config.getBoolean(ScyllaConnectorConfig.PREIMAGES_ENABLED);
  }

  public CdcIncludeMode getCdcIncludeBefore() {
    return cdcIncludeBefore;
  }

  public CdcIncludeMode getCdcIncludeAfter() {
    return cdcIncludeAfter;
  }

  public PkLocationConfig getCdcIncludePk() {
    return pkLocationConfig;
  }

  public String getCdcIncludePkPayloadKeyName() {
    return config.getString(ScyllaConnectorConfig.CDC_INCLUDE_PK_PAYLOAD_KEY_NAME);
  }

  public NonFrozenCollectionEmptyRepresentation getNonFrozenCollectionEmptyRepresentation() {
    return nonFrozenCollectionEmptyRepresentation;
  }

  public long getIncompleteTaskTimeoutMs() {
    return config.getLong(ScyllaConnectorConfig.CDC_INCOMPLETE_TASK_TIMEOUT_MS);
  }

  public int getQueryOptionsFetchSize() {
    return config.getInteger(ScyllaConnectorConfig.QUERY_OPTIONS_FETCH_SIZE);
  }

  public int getRetryBackoffBaseMs() {
    return config.getInteger(ScyllaConnectorConfig.RETRY_BACKOFF_BASE_MS);
  }

  public int getRetryMaxBackoffMs() {
    return config.getInteger(ScyllaConnectorConfig.RETRY_MAX_BACKOFF_MS);
  }

  public int getRetryBackoffJitterPercentage() {
    return config.getInteger(ScyllaConnectorConfig.RETRY_BACKOFF_JITTER_PERCENTAGE);
  }

  public int getMaxWorkerAttempts() {
    return config.getInteger(ScyllaConnectorConfig.MAX_WORKER_ATTEMPTS);
  }

  public boolean isSharedSessionEnabled() {
    return config.getBoolean(ScyllaConnectorConfig.SHARED_SESSION_ENABLED);
  }

  public ExponentialRetryBackoffWithJitter createCDCWorkerRetryBackoff() {
    int backoffMs = getRetryBackoffBaseMs();
    int maxBackoffMs = getRetryMaxBackoffMs();
    double jitter = getRetryBackoffJitterPercentage() / 100.0;
    return new ExponentialRetryBackoffWithJitter(backoffMs, maxBackoffMs, jitter);
  }

  public int getPoolingCorePoolLocal() {
    return config.getInteger(POOLING_CORE_POOL_LOCAL);
  }

  public int getPoolingMaxPoolLocal() {
    return config.getInteger(POOLING_MAX_POOL_LOCAL);
  }

  public int getPoolingMaxRequestsPerConnection() {
    return config.getInteger(POOLING_MAX_REQUESTS_PER_CONNECTION);
  }

  public int getPoolingMaxQueueSize() {
    return config.getInteger(POOLING_MAX_QUEUE_SIZE);
  }

  public int getPoolingPoolTimeoutMs() {
    return config.getInteger(POOLING_POOL_TIMEOUT_MS);
  }

  public int getDefaultPort() {
    for (InetSocketAddress cp : this.getContactPoints()) {
      if (cp.getPort() != 0) {
        return cp.getPort();
      }
    }
    return 9042;
  }

  @Override
  public String getContextName() {
    return "Scylla";
  }

  @Override
  public String getConnectorName() {
    return "scylla";
  }

  public enum SnapshotMode implements EnumeratedValue {
    INITIAL("initial");

    private final String value;

    SnapshotMode(String value) {
      this.value = value;
    }

    @Override
    public String getValue() {
      return value;
    }
  }

  /**
   * Enum representing the output format for CDC messages.
   *
   * <ul>
   *   <li>{@code LEGACY} - v1 format with Cell wrapper for non-PK columns ({@code {"value":
   *       <actual_value>}}), simple preimage handling via {@code experimental.preimages.enabled}
   *   <li>{@code ADVANCED} - v2 format with direct values (no Cell wrapper), supports {@code
   *       cdc.include.before/after} modes with both preimage and postimage
   * </ul>
   */
  public enum CdcOutputFormat implements EnumeratedValue {
    LEGACY("legacy"),
    ADVANCED("advanced");

    private final String value;

    CdcOutputFormat(String value) {
      this.value = value;
    }

    @Override
    public String getValue() {
      return value;
    }

    public static CdcOutputFormat parse(String value) {
      if (value == null) {
        return LEGACY;
      }
      String normalized = value.trim().toLowerCase(Locale.ROOT);
      for (CdcOutputFormat format : values()) {
        if (format.getValue().equals(normalized)) {
          return format;
        }
      }
      return LEGACY;
    }
  }

  public enum CdcIncludeMode implements EnumeratedValue {
    NONE("none"),
    FULL("full"),
    ONLY_UPDATED("only-updated");

    private final String value;

    CdcIncludeMode(String value) {
      this.value = value;
    }

    @Override
    public String getValue() {
      return value;
    }

    /**
     * Returns true if this mode requires preimage/postimage data.
     *
     * @return true for FULL and ONLY_UPDATED modes, false for NONE
     */
    public boolean requiresImage() {
      return this == FULL || this == ONLY_UPDATED;
    }

    public static CdcIncludeMode parse(String value) {
      if (value == null) {
        return NONE;
      }
      String normalized = value.trim().toLowerCase(Locale.ROOT);
      for (CdcIncludeMode mode : values()) {
        if (mode.getValue().equals(normalized)) {
          return mode;
        }
      }
      return NONE;
    }
  }

  public enum NonFrozenCollectionEmptyRepresentation implements EnumeratedValue {
    NULL("null"),
    EMPTY("empty");

    private final String value;

    NonFrozenCollectionEmptyRepresentation(String value) {
      this.value = value;
    }

    @Override
    public String getValue() {
      return value;
    }

    public static NonFrozenCollectionEmptyRepresentation parse(String value) {
      if (value == null) {
        return NULL;
      }
      String normalized = value.trim().toLowerCase(Locale.ROOT);
      for (NonFrozenCollectionEmptyRepresentation representation : values()) {
        if (representation.getValue().equals(normalized)) {
          return representation;
        }
      }
      return NULL;
    }
  }

  /**
   * Enum representing possible locations where PK/CK values can be included in the output.
   *
   * <p>Each location controls a specific placement of primary key and clustering key values:
   *
   * <ul>
   *   <li>{@code KAFKA_KEY} - Include in Kafka record key (for partitioning/ordering/compaction)
   *   <li>{@code PAYLOAD_AFTER} - Include in the 'after' image within the message value
   *   <li>{@code PAYLOAD_BEFORE} - Include in the 'before' image within the message value
   *   <li>{@code PAYLOAD_DIFF} - Reserved for future use (not yet implemented)
   *   <li>{@code PAYLOAD_KEY} - Include in a top-level 'key' object within the message value
   *   <li>{@code KAFKA_HEADERS} - Include as Kafka message headers
   * </ul>
   */
  public enum CdcIncludePkLocation implements EnumeratedValue {
    KAFKA_KEY("kafka-key"),
    PAYLOAD_AFTER("payload-after"),
    PAYLOAD_BEFORE("payload-before"),
    PAYLOAD_DIFF("payload-diff"),
    PAYLOAD_KEY("payload-key"),
    KAFKA_HEADERS("kafka-headers");

    private final String value;

    CdcIncludePkLocation(String value) {
      this.value = value;
    }

    @Override
    public String getValue() {
      return value;
    }

    public static CdcIncludePkLocation parse(String value) {
      if (value == null) {
        return null;
      }
      String normalized = value.trim().toLowerCase(Locale.ROOT);
      for (CdcIncludePkLocation location : values()) {
        if (location.getValue().equals(normalized)) {
          return location;
        }
      }
      return null;
    }

    /**
     * Parses a comma-separated list of location values into an EnumSet.
     *
     * @param values comma-separated list of location values
     * @return EnumSet containing the parsed locations, or empty set if none valid
     */
    public static EnumSet<CdcIncludePkLocation> parseList(List<String> values) {
      EnumSet<CdcIncludePkLocation> result = EnumSet.noneOf(CdcIncludePkLocation.class);
      if (values == null) {
        return result;
      }
      for (String value : values) {
        CdcIncludePkLocation location = parse(value);
        if (location != null) {
          result.add(location);
        }
      }
      return result;
    }
  }

  @Override
  public EnumeratedValue getSnapshotMode() {
    return SnapshotMode.INITIAL;
  }

  /**
   * Validates that the task reconfiguration interval is 0 (disabled) or at least {@link
   * #MIN_TASK_RECONFIGURATION_INTERVAL_MS}.
   */
  private static int validateTaskReconfigurationInterval(
      Configuration config, Field field, Field.ValidationOutput problems) {
    String stringValue = config.getString(field);
    if (stringValue == null || stringValue.isEmpty()) {
      return 0; // will use default
    }
    long value;
    try {
      value = Long.parseLong(stringValue);
    } catch (NumberFormatException e) {
      // Field.validate also runs the LONG type check, which reports it.
      return 0;
    }
    if (value != 0 && value < MIN_TASK_RECONFIGURATION_INTERVAL_MS) {
      problems.accept(
          field,
          value,
          "Must be 0 (disabled) or at least " + MIN_TASK_RECONFIGURATION_INTERVAL_MS + " ms");
      return 1;
    }
    return 0;
  }

  /**
   * Validates that worker.max.retries is a positive integer or -1 (unlimited). Rejects 0 and
   * negative values other than -1 at config time so they don't cause runtime crashes.
   */
  private static int validateMaxWorkerAttempts(
      Configuration config, Field field, Field.ValidationOutput problems) {
    String stringValue = config.getString(field);
    if (stringValue == null || stringValue.isEmpty()) {
      return 0; // will use default
    }
    try {
      int value = Integer.parseInt(stringValue);
      if (value == 0 || value < -1) {
        problems.accept(field, value, "Must be a positive integer or -1 for unlimited");
        return 1;
      }
      return 0;
    } catch (NumberFormatException e) {
      problems.accept(field, stringValue, "Must be a valid integer");
      return 1;
    }
  }

  @Override
  public Optional<? extends EnumeratedValue> getSnapshotLockingMode() {
    return Optional.empty();
  }

  @Override
  protected SourceInfoStructMaker<?> getSourceInfoStructMaker(Version version) {
    return getSourceInfoStructMaker(
        SOURCE_INFO_STRUCT_MAKER, Module.name(), Module.version(), this);
  }
}
