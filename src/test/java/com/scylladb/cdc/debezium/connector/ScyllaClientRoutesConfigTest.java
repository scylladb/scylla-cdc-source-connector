package com.scylladb.cdc.debezium.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mockConstruction;

import com.scylladb.cdc.cql.CQLConfiguration;
import com.scylladb.cdc.cql.CQLConfiguration.ClientRoute;
import com.scylladb.cdc.cql.driver4.Driver4Session;
import io.debezium.config.Configuration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

public class ScyllaClientRoutesConfigTest {
  private Configuration.Builder baseConfig() {
    return Configuration.create()
        .with("name", "test-connector")
        .with("topic.prefix", "test")
        .with("scylla.cluster.ip.addresses", "127.0.0.1:9042")
        .with("scylla.table.names", "ks.table");
  }

  private static List<String> errors(Configuration config) {
    return config
        .validate(ScyllaConnectorConfig.EXPOSED_FIELDS)
        .get(ScyllaConnectorConfig.CLIENT_ROUTES.name())
        .errorMessages();
  }

  @Test
  public void testDefaultsToNoRoutes() {
    assertTrue(new ScyllaConnectorConfig(baseConfig().build()).getClientRoutes().isEmpty());
  }

  @Test
  public void testParsesIdsWithAndWithoutHost() {
    ScyllaConnectorConfig config =
        new ScyllaConnectorConfig(
            baseConfig()
                .with(
                    "scylla.client.routes", " conn-1=proxy.example.com , conn-2, conn-3=10.0.0.5 ")
                .build());
    assertEquals(
        List.of(
            new ClientRoute("conn-1", "proxy.example.com"),
            new ClientRoute("conn-2"),
            new ClientRoute("conn-3", "10.0.0.5")),
        config.getClientRoutes());
  }

  @Test
  public void testValidationAcceptsRoutes() {
    assertTrue(
        errors(baseConfig().with("scylla.client.routes", "conn-1=proxy.example.com").build())
            .isEmpty());
  }

  @Test
  public void testValidationRejectsPortInHost() {
    assertFalse(
        errors(baseConfig().with("scylla.client.routes", "conn-1=proxy.example.com:9042").build())
            .isEmpty());
  }

  @Test
  public void testValidationRejectsDuplicateIds() {
    assertFalse(
        errors(baseConfig().with("scylla.client.routes", "conn-1,conn-1=h").build()).isEmpty());
  }

  @Test
  public void testValidationRejectsEmptyId() {
    assertFalse(errors(baseConfig().with("scylla.client.routes", "=host").build()).isEmpty());
  }

  @Test
  public void testValidationRejectsAddressTranslator() {
    assertFalse(
        errors(
                baseConfig()
                    .with("scylla.client.routes", "conn-1")
                    .with("scylla.address.translator", "EC2_MULTI_REGION")
                    .build())
            .isEmpty());
  }

  @Test
  public void testParseRejectsMalformedEntries() {
    assertThrows(
        IllegalArgumentException.class,
        () -> ScyllaConnectorConfig.parseClientRoutes("conn-1=host:9042"));
  }

  @Test
  public void testRoutesReachTheSession() {
    AtomicReference<CQLConfiguration> sessionConfiguration = new AtomicReference<>();
    try (var sessions =
        mockConstruction(
            Driver4Session.class,
            (session, context) ->
                sessionConfiguration.set((CQLConfiguration) context.arguments().get(0)))) {
      new ScyllaSessionBuilder(
              new ScyllaConnectorConfig(
                  baseConfig().with("scylla.client.routes", "conn-1=proxy.example.com").build()))
          .build();
      assertEquals(
          List.of(new ClientRoute("conn-1", "proxy.example.com")),
          sessionConfiguration.get().getClientRoutes());
    }
  }
}
