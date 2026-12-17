package com.scylladb.cdc.debezium.connector;

import com.datastax.oss.driver.api.core.CqlIdentifier;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.metadata.schema.KeyspaceMetadata;
import com.datastax.oss.driver.api.core.metadata.schema.TableMetadata;
import com.scylladb.cdc.debezium.connector.ScyllaConnectorConfig.CdcIncludeMode;
import com.scylladb.cdc.model.TableName;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Validates that Scylla table CDC options match the connector configuration requirements.
 *
 * <p>This validator checks:
 *
 * <ul>
 *   <li>If cdc.include.before=full or only-updated, the table must have 'preimage':true in CDC
 *       options
 *   <li>If cdc.include.after=full or only-updated, the table must have 'postimage':true in CDC
 *       options
 * </ul>
 */
public class CdcTableOptionsValidator {

  /** Result of table validation */
  public static class ValidationResult {
    private final List<String> errors;
    private final List<String> missingTables;

    public ValidationResult() {
      this.errors = new ArrayList<>();
      this.missingTables = new ArrayList<>();
    }

    public void addError(String error) {
      errors.add(error);
    }

    public void addMissingTable(String tableName) {
      missingTables.add(tableName);
    }

    public boolean hasErrors() {
      return !errors.isEmpty();
    }

    public boolean hasMissingTables() {
      return !missingTables.isEmpty();
    }

    public List<String> getErrors() {
      return errors;
    }

    public List<String> getMissingTables() {
      return missingTables;
    }

    public String getErrorMessage() {
      return String.join("; ", errors);
    }
  }

  private final CdcIncludeMode includeBefore;
  private final CdcIncludeMode includeAfter;

  public CdcTableOptionsValidator(CdcIncludeMode includeBefore, CdcIncludeMode includeAfter) {
    this.includeBefore = includeBefore;
    this.includeAfter = includeAfter;
  }

  /**
   * Validates that all tables have the required CDC options enabled.
   *
   * @param session the session connected to the Scylla cluster
   * @param tableNames the set of table names to validate
   * @return ValidationResult containing any errors or missing tables
   */
  public ValidationResult validate(CqlSession session, Set<TableName> tableNames) {
    ValidationResult result = new ValidationResult();

    for (TableName tableName : tableNames) {
      validateTable(session, tableName, result);
    }

    return result;
  }

  private void validateTable(CqlSession session, TableName tableName, ValidationResult result) {
    String keyspaceName = tableName.keyspace;
    String table = tableName.name;

    KeyspaceMetadata keyspaceMetadata =
        session.getMetadata().getKeyspace(CqlIdentifier.fromInternal(keyspaceName)).orElse(null);
    if (keyspaceMetadata == null) {
      result.addMissingTable(tableName.keyspace + "." + tableName.name);
      return;
    }

    TableMetadata tableMetadata =
        keyspaceMetadata.getTable(CqlIdentifier.fromInternal(table)).orElse(null);
    if (tableMetadata == null) {
      result.addMissingTable(tableName.keyspace + "." + tableName.name);
      return;
    }

    // Get CDC options from table options
    Optional<Map<String, String>> cdcOptions = getCdcOptions(tableMetadata);

    if (cdcOptions.isEmpty()) {
      // Table doesn't have CDC enabled at all
      if (includeBefore.requiresImage() || includeAfter.requiresImage()) {
        result.addError(
            String.format(
                "Table '%s.%s' does not have CDC enabled. "
                    + "Enable CDC with: ALTER TABLE %s.%s WITH cdc = {'enabled': true}",
                keyspaceName, table, keyspaceName, table));
      }
      return;
    }

    Map<String, String> options = cdcOptions.get();

    // Check preimage requirement
    if (includeBefore.requiresImage()) {
      String preimageValue = options.get("preimage");
      if (!"true".equalsIgnoreCase(preimageValue)) {
        result.addError(
            String.format(
                "Table '%s.%s' requires preimage for 'cdc.include.before=%s' but table has "
                    + "'preimage'=%s. Enable with: ALTER TABLE %s.%s WITH cdc = {'preimage': true}",
                keyspaceName, table, includeBefore.getValue(), preimageValue, keyspaceName, table));
      }
    }

    // Check postimage requirement
    if (includeAfter.requiresImage()) {
      String postimageValue = options.get("postimage");
      if (!"true".equalsIgnoreCase(postimageValue)) {
        result.addError(
            String.format(
                "Table '%s.%s' requires postimage for 'cdc.include.after=%s' but table has "
                    + "'postimage'=%s. Enable with: ALTER TABLE %s.%s WITH cdc = {'postimage': true}",
                keyspaceName, table, includeAfter.getValue(), postimageValue, keyspaceName, table));
      }
    }
  }

  /**
   * Extracts CDC options from the table's {@code cdc} extension.
   *
   * <p>As in the 3.x driver's {@code isScyllaCDC()}, the presence of the extension is the check: a
   * table with CDC disabled still has one, and its options simply lack the image options. The
   * options are a map containing keys like 'enabled', 'preimage', 'postimage', etc.
   *
   * @param tableMetadata the table metadata
   * @return Optional containing the CDC options map, or empty if CDC is not configured
   */
  private Optional<Map<String, String>> getCdcOptions(TableMetadata tableMetadata) {
    @SuppressWarnings("unchecked")
    Map<String, ByteBuffer> extensions =
        (Map<String, ByteBuffer>)
            tableMetadata.getOptions().get(CqlIdentifier.fromInternal("extensions"));
    if (extensions == null) {
      return Optional.empty();
    }
    ByteBuffer cdcExtension = extensions.get("cdc");
    if (cdcExtension == null) {
      return Optional.empty();
    }

    Map<String, String> cdcOptions = parseMapExtension(cdcExtension);
    if (cdcOptions.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(cdcOptions);
  }

  /**
   * Decodes a ScyllaDB map extension: a little-endian 32-bit entry count, then each key and value
   * as a little-endian 32-bit length and UTF-8 bytes.
   */
  static Map<String, String> parseMapExtension(ByteBuffer raw) {
    ByteBuffer data = raw.slice().order(ByteOrder.LITTLE_ENDIAN);
    int count = data.getInt();
    if (count < 0) {
      throw new IllegalArgumentException("Negative entry count in a map extension: " + count);
    }
    Map<String, String> result = new HashMap<>();
    for (int i = 0; i < count; i++) {
      result.put(readString(data), readString(data));
    }
    return result;
  }

  private static String readString(ByteBuffer data) {
    int length = data.getInt();
    if (length < 0 || length > data.remaining()) {
      throw new IllegalArgumentException("Invalid string length in a map extension: " + length);
    }
    byte[] bytes = new byte[length];
    data.get(bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }
}
