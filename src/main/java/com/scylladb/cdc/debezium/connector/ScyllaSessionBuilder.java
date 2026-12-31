package com.scylladb.cdc.debezium.connector;

import com.scylladb.cdc.cql.CQLConfiguration;
import com.scylladb.cdc.cql.SslConfig;
import com.scylladb.cdc.cql.driver4.Driver4Session;

public class ScyllaSessionBuilder {
  private final ScyllaConnectorConfig configuration;

  public ScyllaSessionBuilder(ScyllaConnectorConfig configuration) {
    this.configuration = configuration;
  }

  public Driver4Session build() {
    return new Driver4Session(cqlConfiguration());
  }

  /** The library configuration the connector's sessions are built from. */
  CQLConfiguration cqlConfiguration() {
    CQLConfiguration.Builder builder = CQLConfiguration.builder();
    builder.withDefaultPort(configuration.getDefaultPort());
    builder.addContactPoints(configuration.getContactPoints());
    if (configuration.getUser() != null && configuration.getPassword() != null) {
      builder.withCredentials(configuration.getUser(), configuration.getPassword());
    }
    builder.withConsistencyLevel(configuration.getConsistencyLevel());
    if (configuration.getLocalDCName() != null) {
      builder.withLocalDCName(configuration.getLocalDCName());
    }
    builder.withAddressTranslator(configuration.getAddressTranslator());
    builder.withClientRoutes(configuration.getClientRoutes());
    if (configuration.getSslEnabled()) {
      SslConfig.Builder sslBuilder = SslConfig.builder();
      sslBuilder.withSslProviderString(configuration.getSslProvider().toString());
      sslBuilder.withTrustStorePath(configuration.getTrustStorePath());
      sslBuilder.withTrustStorePassword(configuration.getTrustStorePassword());
      sslBuilder.withKeyStorePath(configuration.getKeyStorePath());
      sslBuilder.withKeyStorePassword(configuration.getKeyStorePassword());
      if (configuration.getCipherSuite() != null) {
        configuration.getCipherSuite().stream().forEach(sslBuilder::withCipher);
      }
      sslBuilder.withCertPath(configuration.getCertPath());
      sslBuilder.withPrivateKeyPath(configuration.getPrivateKeyPath());
      builder.withSslConfig(sslBuilder.build());
    }
    builder.withQueryOptionsFetchSize(configuration.getQueryOptionsFetchSize());
    builder.withCorePoolLocal(configuration.getPoolingCorePoolLocal());
    builder.withMaxPoolLocal(configuration.getPoolingMaxPoolLocal());
    builder.withPoolingMaxRequestsPerConnectionLocal(
        configuration.getPoolingMaxRequestsPerConnection());
    builder.withPoolingMaxQueueSize(configuration.getPoolingMaxQueueSize());
    builder.withPoolTimeoutMillis(configuration.getPoolingPoolTimeoutMs());

    return builder.build();
  }
}
