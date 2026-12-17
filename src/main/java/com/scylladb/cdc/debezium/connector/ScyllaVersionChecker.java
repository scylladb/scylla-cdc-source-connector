package com.scylladb.cdc.debezium.connector;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.metadata.Node;
import com.datastax.oss.driver.api.core.servererrors.UnauthorizedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility class to detect the Scylla cluster version.
 *
 * <p>Connects to the cluster and reads the ScyllaDB version of the coordinator node from {@code
 * system.versions}. The connection uses the connector's contact points, credentials, address
 * translator, and SSL/TLS settings.
 */
public class ScyllaVersionChecker {
  private static final Logger logger = LoggerFactory.getLogger(ScyllaVersionChecker.class);

  // system.local.release_version is the CQL-compatibility version (3.0.8 on every ScyllaDB
  // release), so the real version has to come from system.versions.
  static final String VERSION_QUERY = "SELECT version FROM system.versions WHERE key = 'local'";

  private final ScyllaConnectorConfig config;

  public ScyllaVersionChecker(ScyllaConnectorConfig config) {
    this.config = config;
  }

  /**
   * Gets the Scylla version from the cluster.
   *
   * @return the detected ScyllaVersion, or null if detection fails
   */
  public ScyllaVersion getVersion() {
    try (MetadataSession session =
        new MetadataSession(new ScyllaSessionBuilder(config).cqlConfiguration())) {
      return queryVersion(session.cqlSession());
    } catch (Exception e) {
      logger.warn("Failed to detect Scylla version: {}", e.getMessage());
      return null;
    }
  }

  /**
   * Reads the ScyllaDB version through the given session.
   *
   * @return the parsed version, or null if the row is missing, cannot be parsed, or the role may
   *     not read it; other driver errors propagate
   */
  static ScyllaVersion queryVersion(CqlSession session) {
    ResultSet resultSet;
    try {
      resultSet = session.execute(VERSION_QUERY);
    } catch (UnauthorizedException e) {
      // Unlike system.local, system.versions is not readable by every role.
      logger.warn(
          "Cannot read the Scylla version; GRANT SELECT ON system.versions to the connector's"
              + " role: {}",
          e.getMessage());
      return null;
    }
    Node host = resultSet.getExecutionInfo().getCoordinator();
    Row row = resultSet.one();
    if (row == null) {
      logger.warn("No local row in system.versions on host {}", host);
      return null;
    }

    String rawVersion = row.getString("version");
    ScyllaVersion version = ScyllaVersion.parse(rawVersion);
    if (version == null) {
      logger.warn("Failed to parse Scylla version from: {} on host {}", rawVersion, host);
    } else {
      logger.info("Detected Scylla version: {} from host {}", rawVersion, host);
    }
    return version;
  }
}
