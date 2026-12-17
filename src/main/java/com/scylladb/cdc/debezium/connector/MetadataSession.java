package com.scylladb.cdc.debezium.connector;

import com.datastax.oss.driver.api.core.CqlSession;
import com.scylladb.cdc.cql.CQLConfiguration;
import com.scylladb.cdc.cql.driver4.Driver4Session;

/**
 * A short-lived session for the connector's own metadata and version queries; it exposes the driver
 * session that {@link Driver4Session} keeps to the library.
 */
class MetadataSession extends Driver4Session {
  MetadataSession(CQLConfiguration configuration) {
    super(configuration);
  }

  CqlSession cqlSession() {
    return getDriverSession();
  }
}
