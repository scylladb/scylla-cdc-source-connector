# Scylla CDC Source Connector

## Overview

Scylla CDC Source Connector is a source connector capturing row-level changes in the tables of a Scylla cluster. It is a Debezium connector, compatible with Kafka Connect running on Java 17+ and built on top of scylla-cdc-java library.

The connector reads the CDC log for specified tables and produces Kafka messages for each row-level `INSERT`, `UPDATE` or `DELETE` operation. The connector is able to split reading the CDC log accross multiple processes: the connector can start a separate Kafka Connect task for reading each [Vnode of Scylla cluster](https://docs.scylladb.com/architecture/ringarchitecture/) allowing for high throughput. You can limit the number of started tasks by using `tasks.max` property.

Scylla CDC Source Connector seamlessly handles schema changes and topology changes (adding, removing nodes from Scylla cluster). The connector is fault-tolerant, retrying reading data from Scylla in case of failure. It periodically saves the current position in Scylla CDC log using Kafka Connect offset tracking (configurable by `offset.flush.interval.ms` parameter). If the connector is stopped, it is able to resume reading from previously saved offset. Scylla CDC Source Connector has at-least-once semantics.

The connector has the following capabilities:
- Kafka Connect connector using Debezium framework
- Replication of row-level changes from Scylla using [Scylla CDC](https://docs.scylladb.com/using-scylla/cdc/):
    - `INSERT`
    - `UPDATE`
    - `DELETE` (single row deletes)
- High scalability - able to split work accross multiple Kafka Connect workers
- Fault tolerant - connector periodically saves its progress and can resume from previously saved offset (with at-least-once semantics)
- Support for many standard Kafka Connect converters, such as JSON and Avro
- Compatible with standard Kafka Connect transformations
- Metadata about CDC events - each generated Kafka message contains information about source, such as timestamp and table name
- Seamless handling of schema changes and topology changes (adding, removing nodes from Scylla cluster)
- Preimage and postimage support ([optional](#preimagepostimage-configuration)) - messages generated for row-level changes can have their [`before`](#data-change-event-value) and/or [`after`](#data-change-event-value) fields filled with complete row state from corresponding preimage/postimage rows.
- Full support for collection types (`LIST`, `SET`, `MAP`) and User Defined Types (`UDT`) - see [Collection and UDT Type Support](#collection-and-udt-type-support)

The connector has the following limitations:
- From 2.1.0, the Kafka Connect worker must run on Java 17 or newer (see [Compatibility](#compatibility))
- Only row-level operations are produced (`INSERT`, `UPDATE`, `DELETE`):
    - Row range deletes - those changes are ignored
    - Partition deletes - see [Partition Delete Support](#partition-delete-support) section below
- By default, changes only contain those columns that were modified, not the entire row before/after change. To include full row state, configure [preimage/postimage support](#preimagepostimage-configuration). More information [here](#cell-representation)

### Compatibility

[![Integration testing](https://github.com/scylladb/scylla-cdc-source-connector/actions/workflows/pr-verify.yml/badge.svg?branch=master)](https://github.com/scylladb/scylla-cdc-source-connector/actions/workflows/pr-verify.yml?query=branch%3Amaster)

CI runs the integration tests on Confluent Platform, Apache Kafka and Debezium Kafka Connect
images; [`pr-verify.yml`](.github/workflows/pr-verify.yml) lists the versions, as aliases resolved
at run time.

From 2.1.0 the connector is built on Debezium 3.7.0.Final and needs a Kafka Connect worker running
on Java 17 or newer. It is tested on Confluent Platform 7.7+ and Apache Kafka 4.0+. The stock
`cp-kafka-connect` images 6.0 to 7.6 ship Java 11; use 2.0.x with them. The 5.x images ship
Java 8, which neither 2.0.x nor 2.1.0 supports. 2.1.0 is also the first release that runs on Kafka
Connect 4.4+ / Confluent Platform 8.4+, where 2.0.x tasks fail at start with
`NoClassDefFoundError: org/apache/kafka/common/utils/Sanitizer`. When upgrading to 2.1.0, replace
the old plugin JARs instead of adding the new ones next to them: Debezium 2.7 and 3.x JARs must not
share the connector's plugin directory.

Below is a summary of the Debezium and Kafka (Connect API) dependency versions used by the last few tagged connector releases.

| Connector version | Debezium version    | Connect API |
|-------------------|---------------------|-------------|
| v2.1.0            | 3.7.0.Final         | 8.1.1-ccs   |
| v2.0.8            | 2.7.4.Final         | 8.1.1-ccs   |
| v2.0.7            | 2.7.4.Final         | 8.1.1-ccs   |
| v2.0.6            | 2.7.4.Final         | 8.1.1-ccs   |
| v2.0.5            | 2.7.4.Final         | 8.1.1-ccs   |
| v2.0.4            | 2.7.4.Final         | 8.1.1-ccs   |
| v2.0.3            | 2.7.4.Final         | 8.1.1-ccs   |
| v2.0.2            | 2.7.4.Final         | 8.1.1-ccs   |
| v2.0.1            | 2.7.4.Final         | 8.1.1-ccs   |
| v2.0.0            | 2.7.4.Final         | 8.1.1-ccs   |
| v1.3.0            | 2.7.4.Final         | 8.1.1-ccs   |
| v1.2.7            | 2.7.4.Final         | 8.1.1-ce    |
| v1.2.6            | 2.6.2.Final         | 3.9.1       |
| v1.2.5            | 2.6.2.Final         | 3.3.1       |
| v1.2.4            | 2.6.2.Final         | 3.3.1       |
| v1.2.3            | 2.6.2.Final         | 3.3.1       |
| v1.2.2            | 1.4.1.Final         | 3.3.1       |

For older releases, consult the corresponding tag's `pom.xml` for the `<debezium.version>` and `<kafka.version>` properties.

#### Upgrading a Connect cluster

CDC log reads now default to `LOCAL_QUORUM` instead of `QUORUM`. Before upgrading a
multi-datacenter connector that omits `scylla.consistency.level`, check the base-table write
consistency. For base-table `LOCAL_QUORUM` writes, set `scylla.local.dc` to the writes'
datacenter so the default `LOCAL_QUORUM` reads overlap those writes. `LOCAL_QUORUM` counts
replicas in the query coordinator's datacenter; without `scylla.local.dc`, CDC reads may be
coordinated in any datacenter. The connector logs a startup warning when `scylla.local.dc`
is unset and the effective read level is `LOCAL_ONE` or `LOCAL_QUORUM`.

For global `QUORUM` writers, or other writers that relied on `QUORUM` reads for overlap,
explicitly set `scylla.consistency.level=QUORUM` to retain the previous read behavior.
Setting `scylla.local.dc` alone does not preserve that guarantee: with RF 3+3, a `QUORUM`
write can be acknowledged by three remote replicas and one local replica, while a
`LOCAL_QUORUM` read can select the other two local replicas and miss the write.

Upgrade the connector plugin on every Kafka Connect worker before resuming a connector that reads a
tablet-enabled table. Such a connector generates task configurations containing tablet coordination
manifests, which older connector versions cannot parse: a task still running an older plugin fails
to start with a `NumberFormatException`. Stop the connector, upgrade all workers, then resume it.

Versions before 2.1.0 could commit an offset in the middle of a CDC batch
([#340](https://github.com/scylladb/scylla-cdc-source-connector/issues/340)); 2.1.0 and later
advance it only at the end of a batch. When upgrading from an earlier version, each Vnode whose
last committed offset is mid-batch still skips the rest of that batch on the first start, once and
without an error. The offset format is unchanged, so existing offsets stay valid.

## Connector installation

### Prebuilt images

You can download the connector as a prebuilt package:
1. JAR with dependencies from [github releases](https://github.com/scylladb/scylla-cdc-source-connector/releases) (fat JAR)
2. [Confluent Hub](https://www.confluent.io/hub/scylladb/scylla-cdc-source-connector) package (ZIP)

The artifacts are also available in [Maven Central Repository](https://central.sonatype.com/artifact/com.scylladb/scylla-cdc-source-connector) - we recommend using the "JAR with dependencies" file there.

#### Building from source

You can also build the connector from source by using the following commands:
```bash
git clone https://github.com/scylladb/scylla-cdc-source-connector.git
cd scylla-cdc-source-connector
mvn clean package
```

The connector JAR file will be available in `target/fat-jar` directory.


### Installation

Copy the JAR file with connector into your Kafka Connect deployment and append the directory containing the connector to your Kafka Connect's plugin path (`plugin.path` configuration property).

#### Debezium Docker image

When building a Debezium-based Kafka Connect image, use a Debezium image version that matches the connector release line in the compatibility table. For the 2.1.x connector releases, use the Debezium 3.7.0.Final images from Quay, as below. For 2.0.x, use the 2.7.4.Final images with the [2.0.x Dockerfile](https://github.com/scylladb/scylla-cdc-source-connector/blob/v2.0.8/examples/docker/debezium-connect-base/Dockerfile), setting `SCYLLA_CDC_VERSION` to your release: on those images the bundled CloudEvents converter fails to load during plugin discovery, and that Dockerfile removes it.

```dockerfile
FROM quay.io/debezium/connect-base:3.7.0.Final

USER root

ARG SCYLLA_CDC_VERSION=2.1.0
ENV SCYLLA_CDC_VERSION=${SCYLLA_CDC_VERSION}

RUN curl -fSL -o /tmp/scylla-cdc-source-connector.zip \
        "https://github.com/scylladb/scylla-cdc-source-connector/releases/download/v${SCYLLA_CDC_VERSION}/scylladb-scylla-cdc-source-connector-${SCYLLA_CDC_VERSION}.zip" && \
    unzip -q /tmp/scylla-cdc-source-connector.zip -d "${KAFKA_CONNECT_PLUGINS_DIR}" && \
    mv "${KAFKA_CONNECT_PLUGINS_DIR}/scylladb-scylla-cdc-source-connector-${SCYLLA_CDC_VERSION}" \
        "${KAFKA_CONNECT_PLUGINS_DIR}/scylla-cdc-source-connector" && \
    rm -f /tmp/scylla-cdc-source-connector.zip "${KAFKA_HOME}/config/log4j.properties" && \
    chown -R kafka:kafka "${KAFKA_CONNECT_PLUGINS_DIR}/scylla-cdc-source-connector"

USER kafka
```

The same Dockerfile is available at `examples/docker/debezium-connect-base/Dockerfile`. It installs the release ZIP package rather than the fat JAR so Kafka Connect can use its own runtime classes. The `rm -f` line avoids startup failures from Debezium base images that already contain `${KAFKA_HOME}/config/log4j.properties` and abort with `cp: not replacing '/kafka/config/log4j.properties'`.

## Configuration

Scylla CDC Source Connector exposes many configuration properties. These are the most important:

| Property                                                   | Required | Description |
|------------------------------------------------------------| --- | --- |
| (until 1.2.2)`scylla.name`<br/>(since 1.2.3)`topic.prefix` | **Yes** | A unique name that identifies the Scylla cluster and that is used as a prefix for all schemas, topics. The logical name allows you to easily differentiate between your different Scylla cluster deployments. Each distinct Scylla installation should have a separate namespace and be monitored by at most one Scylla CDC Source Connector. It should consist of alphanumeric or underscore (`_`) characters. |
| `scylla.cluster.ip.addresses`                              | **Yes** | List of IP addresses of nodes in the Scylla cluster that the connector will use to open initial connections to the cluster. In the form of a comma-separated list of pairs <IP>:<PORT> (`host1:port1,host2:port2`). |
| `scylla.table.names`                                       | **Yes** | List of CDC-enabled table names for connector to read. See [Change Data Capture (CDC)](https://docs.scylladb.com/using-scylla/cdc/) for more information about configuring CDC on Scylla. Provided as a comma-separated list of pairs `<keyspace name>.<table name>`. |
| `scylla.user`                                              | No | The username to connect to Scylla with. If not set, no authorization is done. The connector logs the ScyllaDB version at startup only if this role has `SELECT` on `system.versions`. |
| `scylla.password`                                          | No | The password to connect to Scylla with. If not set, no authorization is done. |

### Choosing an Output Format

> **⚠️ Deprecation Warning:** The legacy output format is deprecated and will be removed in version 3.0.0. New deployments should use the advanced format (`cdc.output.format=advanced`). Existing deployments using legacy format should plan to migrate before upgrading to 3.0.0.

The connector supports two output formats. Choose based on your requirements:

| Feature | Legacy Format (Default) | Advanced Format |
|---------|------------------------|-----------------|
| Configuration | `cdc.output.format=legacy` | `cdc.output.format=advanced` |
| Column value representation | Wrapped in Cell structs (`{"value": ...}`) | Direct values |
| Preimage support | `experimental.preimages.enabled=true` | `cdc.include.before=full\|only-updated` |
| Postimage support | **Not supported** | `cdc.include.after=full\|only-updated` |
| Primary key placement options | Fixed | Configurable via `cdc.include.primary-key.placement` |
| Recommended for | Existing deployments, backward compatibility | New deployments, cleaner message structure |

See [Legacy Format Details](#legacy-format-details) and [Advanced Format Details](#advanced-format-details) for complete documentation.

See additional configuration properties in the ["Advanced administration"](#advanced-administration) section.

Example configuration (as `.properties` file):
```
name=ScyllaCDCSourceConnector
connector.class=com.scylladb.cdc.debezium.connector.ScyllaConnector
# use scylla.name instead for versions < 1.2.3
topic.prefix=MyScyllaCluster
scylla.cluster.ip.addresses=127.0.0.1:9042,127.0.0.2:9042
scylla.table.names=ks.my_table

tasks.max=10
key.converter=org.apache.kafka.connect.json.JsonConverter
value.converter=org.apache.kafka.connect.json.JsonConverter
key.converter.schemas.enable=true
value.converter.schemas.enable=true

auto.create.topics.enable=true
```

This configuration will capture row-level changes in the `ks.my_table` table from Scylla cluster (`127.0.0.1`, `127.0.0.2`). Change data capture events will appear on `MyScyllaCluster.ks.my_table` Kafka topic encoded as JSONs with schema information.

Note that some of the unspecified properties will be set according to the defaults or your common connector configuration
defined by your Kafka Connect installation. For example if you skip converter settings, they can be different depending
on the Kafka Connect version you're using.

Scylla CDC Source Connector writes events to a separate Kafka topic for each source Scylla table. The topic name will be: `logicalName.keyspaceName.tableName` (logical name configured by `topic.prefix` property). You can turn on automatic topic creation by using the `auto.create.topics.enable` property.

## Data change events
Scylla CDC Source Connector generates a data change event for each row-level `INSERT`, `UPDATE` or `DELETE` operation. Each event consists of key and value.

Debezium and Kafka Connect are designed around continuous streams of event messages, and the structure of these events may change over time. This could be difficult for consumers to deal with, so to make it easy Kafka Connect makes each event self-contained. Every message key and value has two parts: a schema and payload. The schema describes the structure of the payload, while the payload contains the actual data.

> **Important:** The connector supports two output formats: **Legacy** (default) and **Advanced**. The format affects the structure of messages, particularly how non-primary-key column values are represented. See [Output Format Configuration](#output-format-configuration) for details on choosing a format.

### Data change event key
The data change event's key will contain a field for each column in the primary key (partition key and clustering key).

For example, given this Scylla table and `INSERT` operation:
```
CREATE TABLE ks.t(
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true};

INSERT INTO ks.t(pk, ck, v) VALUES (1, 1, 'example row');
```

The data change event's key will look like this (with JSON serializer and schema enabled):
```json
{
  "schema": {
    "type": "struct",
    "fields": [
      {
        "type": "int32",
        "optional": true,
        "field": "ck"
      },
      {
        "type": "int32",
        "optional": true,
        "field": "pk"
      }
    ],
    "optional": false,
    "name": "MyScyllaCluster.ks.my_table.Key"
  },
  "payload": {
    "ck": 1,
    "pk": 1
  }
}
```

### Data change event value
Data change event's value consists of a schema and a payload section. The payload of every data change events contains the following fields:

- `op`: type of operation. `c` for `INSERT`, `u` for `UPDATE`, `d` for `DELETE`.
- `before`: an optional field with state of the row before the event occurred. Present in `DELETE` data change events.
- `after`: an optional field with state of the row after the event occurred. Present in `UPDATE` and `INSERT` data change events.
- `ts_ms`: time at which connector processed the event.
- `source`: metadata about the source of event:
    - `name`: logical name of Scylla cluster (`scylla.name`).
    - `ts_ms`: the time that the change was made in the database (in milliseconds). You can compute a difference between `source.ts_ms` and (top-level) `ts_ms` to determine the lag between the source Scylla change and the connector.
    - `ts_us`: the time that the change was made in the database (in microseconds).
    - `keyspace_name`, `table_name`: the name of keyspace and table this data change event originated from. 

### Data change event headers
From 2.1.0 the connector runs on Debezium 3.x, which can add four headers to every data change
record: `__debezium.context.connectorLogicalName`, `__debezium.context.taskId`,
`__debezium.context.connectorName` and `__debezium.context.runId`. The connector turns them off
by default, so records carry no headers beyond those of 2.0.x. Set `extended.headers.enabled=true`
(default `false`) to add them. `taskId` is always `"0"`, and `runId` changes on every task start.

The `source` field's schema changes with Debezium 3.x, its values do not: the schema gets version
`1`, and the `snapshot` enum lists `true`, `first`, `first_in_data_collection`,
`last_in_data_collection`, `last`, `false` and `incremental` (2.0.x: `true`, `last`, `false`,
`incremental`). With a schema registry, the first record after the upgrade registers a new
value schema version for each topic.

---

## Legacy Format Details

> **⚠️ Deprecation Warning:** The legacy output format is deprecated and will be removed in version 3.0.0. Please migrate to the advanced format. See [Migrating from Legacy to Advanced Format](#migrating-from-legacy-to-advanced-format).

This section describes the message structure and behavior specific to the **legacy output format** (`cdc.output.format=legacy`, the default). For advanced format, see [Advanced Format Details](#advanced-format-details).

### Cell Representation

Operations in Scylla, such as `INSERT` or `UPDATE`, do not have to modify all columns of a row. In the legacy output format, to differentiate between non-modification of column and inserting/updating `NULL`, all non-primary-key columns are wrapped with structure containing a single `value` field. For example, given this Scylla table and `UPDATE` operation:

```
CREATE TABLE ks.t(
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true};

INSERT INTO ks.t(pk, ck, v) VALUES (1, 1, 'example row');
UPDATE ks.t SET v = 'new value' WHERE pk = 1 AND ck = 1;
```

The `v` column will be represented as:
```json
...
    "v": {
        "value": "new value"
    }
...
```

In case of `UPDATE` setting `v` to `NULL`:
```
UPDATE ks.t SET v = NULL WHERE pk = 1 AND ck = 1;
```

The `v` column will be represented as:
```json
...
    "v": {
        "value": null
    }
...
```

If the operation did not modify the `v` column, the data event will contain the following representation of `v`:
```json
...
    "v": null
...
```

See `UPDATE` example for full data change event's value.

### Legacy Format Preimage Support

To enable preimage support in legacy format, use the `experimental.preimages.enabled` configuration option:

```properties
experimental.preimages.enabled=true
```

> **Note:** Legacy format does not support postimages. For postimage support, use the [advanced format](#advanced-format-details) with `cdc.include.after` configuration. Postimage rows are skipped, so on a table with `postimage` enabled a batch that ends with one has its offset committed only with the next record or heartbeat (`heartbeat.interval.ms`) for the same Vnode, and a restart before then re-emits that batch. These are duplicates, not data loss, consistent with the connector's at-least-once semantics.

### Single Message Transformations (SMTs) for Legacy Format

The connector provides two single message transformations (SMTs) that are primarily useful for the legacy format: `ScyllaExtractNewRecordState` and `ScyllaFlattenColumns`.

#### `ScyllaExtractNewRecordState`
`ScyllaExtractNewRecordState` (class: `com.scylladb.cdc.debezium.connector.transforms.ScyllaExtractNewRecordState`) works exactly like `io.debezium.transforms.ExtractNewRecordState` (in fact it is called underneath), but also flattens structure by extracting values from Cell structs (the `{"value": ...}` wrapper used in legacy format).

> **Note:** This transform works with both output formats. For legacy format (the default), it unwraps Cell structs. For advanced format (where values are already direct), it is effectively a pass-through for the value extraction part.

Delete and tombstone handling is configured with these options:

| Property | Default | Values | Description |
|----------|---------|--------|-------------|
| `drop.tombstones` | `true` | `true`, `false` | Debezium 2.x option, kept for compatibility: drop tombstones. Ignored when `delete.tombstone.handling.mode` is set. |
| `delete.handling.mode` | `drop` | `drop`, `rewrite`, `none` (any case) | Debezium 2.x option, kept for compatibility: how to handle delete records. `drop` removes them; `rewrite` emits the `before` state with a string field `__deleted` set to `"true"`, and adds `__deleted` set to `"false"` to other records; `none` emits a record with a null value. Ignored when `delete.tombstone.handling.mode` is set. |
| `delete.tombstone.handling.mode` | unset | `drop`, `tombstone`, `rewrite`, `rewrite-with-tombstone`, `delete-to-tombstone` | Debezium 3.x option. When set, Debezium's handling applies and the two options above are ignored: `drop` removes the delete and its tombstone; `tombstone` drops the tombstone and emits the delete with a null value but its value schema, which with schema-enabled JSON is not a Kafka tombstone; `rewrite` adds `__deleted` (`"true"` on deletes, `"false"` otherwise) and drops the tombstone; `rewrite-with-tombstone` does the same and keeps the tombstone; `delete-to-tombstone` turns the delete into a tombstone (null value and value schema) and drops the original one. |

> **Upgrading to 2.1.0:** Debezium 3.2 removed `drop.tombstones` and `delete.handling.mode`; `ScyllaExtractNewRecordState` keeps them with the 2.x defaults, so existing configurations produce the same records. In the advanced format, a `DELETE` without a preimage has neither `before` nor `after`, which Debezium handles as a truncate and drops in every mode; to see such deletes downstream, keep the tombstone the connector emits with `tombstones.on.delete=true` (the default): set `drop.tombstones=false` with `delete.tombstone.handling.mode` unset, or use `delete.tombstone.handling.mode=rewrite-with-tombstone`. Legacy-format deletes always carry the primary key in `before`, so they follow the delete handling above.

Such transformation makes message structure simpler (and easier to use with e.g. Elasticsearch), but when used with legacy format, it makes it impossible to differentiate between NULL value and non-modification.
If the message is as following:
```json
{
  "schema": {
    "type": "struct",
    "fields": [
      {
        "type": "int32",
        "optional": true,
        "field": "ck"
      },
      {
        "type": "int32",
        "optional": true,
        "field": "pk"
      },
      {
        "type": "struct",
        "fields": [
          {
            "type": "int32",
            "optional": true,
            "field": "value"
          }
        ],
        "optional": true,
        "name": "NS2.ks.t.v.Cell",
        "field": "v"
      }
    ],
    "optional": false,
    "name": "NS2.ks.t.After"
  },
  "payload": {
    "ck": 2,
    "pk": 20,
    "v": {
      "value": 3
    }
  }
}
```
then the same message transformed by `ScyllaExtractNewRecordState` would be:
```json
{
  "schema": {
    "type": "struct",
    "fields": [
      {
        "type": "int32",
        "optional": true,
        "field": "ck"
      },
      {
        "type": "int32",
        "optional": true,
        "field": "pk"
      },
      {
        "type": "int32",
        "optional": true,
        "field": "v"
      }
    ],
    "optional": false,
    "name": "NS2.ks.t.After"
  },
  "payload": {
    "ck": 2,
    "pk": 20,
    "v": 3
  }
}
```
Notice how `v` field is no longer packed in `value`.

#### `ScyllaFlattenColumns`

`ScyllaFlattenColumns` (class: `com.scylladb.cdc.debezium.connector.transforms.ScyllaFlattenColumns`) flattens columns that are wrapped in Cell structures (the `{"value": ...}` wrapper used in legacy format), such as:
```json
"v": {
  "value": 3
}
```
transforming it into:
```json
"v": 3
```

Compared to `ScyllaExtractNewRecordState` transformation, `ScyllaFlattenColumns` does not remove any additional metadata or modify the message in any other way.

For example, running the transformation on this message:
```json
{
  "source": {
    "version": "1.1.4",
    "connector": "scylla",
    "name": "SMTExample",
    "ts_ms": 1706890860030,
    "snapshot": {
      "string": "false"
    },
    "db": "ks",
    "keyspace_name": "ks",
    "table_name": "t",
    "ts_us": 1706890860030414
  },
  "before": null,
  "after": {
    "SMTExample.ks.t.Before": {
      "ck": 7,
      "pk": 1,
      "v": {
        "value": 7
      }
    }
  },
  "op": {
    "string": "c"
  },
  "ts_ms": {
    "long": 1706890892952
  },
  "transaction": null
}
```
will result in the following message:
```json
{
  "source": {
    "version": "1.1.4",
    "connector": "scylla",
    "name": "SMTExample",
    "ts_ms": 1706890860030,
    "snapshot": {
      "string": "false"
    },
    "db": "ks",
    "keyspace_name": "ks",
    "table_name": "t",
    "ts_us": 1706890860030414
  },
  "before": null,
  "after": {
    "SMTExample.ks.t.Before": {
      "ck": 7,
      "pk": 1,
      "v": 7
    }
  },
  "op": {
    "string": "c"
  },
  "ts_ms": {
    "long": 1706890892952
  },
  "transaction": null
}
```
while `ScyllaExtractNewRecordState` would produce:
```json
{
  "ck": 7,
  "pk": 1,
  "v": 7
}
```

### Legacy Format Examples

The following examples show data change events in **legacy format** (the default). Notice how non-primary-key columns like `v` are wrapped in Cell structs (`{"value": ...}`).

#### `INSERT` example (Legacy Format)
Given this Scylla table and `INSERT` operation:
```
CREATE TABLE ks.t(
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true};

INSERT INTO ks.t(pk, ck, v) VALUES (1, 1, 'example row');
```

The connector will generate the following data change event's value (with JSON serializer and schema enabled):
```json
{
  "schema": {
    "type": "struct",
    "fields": [
      {
        "type": "struct",
        "fields": [
          {
            "type": "string",
            "optional": false,
            "field": "version"
          },
          {
            "type": "string",
            "optional": false,
            "field": "connector"
          },
          {
            "type": "string",
            "optional": false,
            "field": "name"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "ts_ms"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "ts_us"
          },
          {
            "type": "string",
            "optional": true,
            "name": "io.debezium.data.Enum",
            "version": 1,
            "parameters": {
              "allowed": "true,last,false"
            },
            "default": "false",
            "field": "snapshot"
          },
          {
            "type": "string",
            "optional": false,
            "field": "db"
          },
          {
            "type": "string",
            "optional": false,
            "field": "keyspace_name"
          },
          {
            "type": "string",
            "optional": false,
            "field": "table_name"
          }
        ],
        "optional": false,
        "name": "com.scylladb.cdc.debezium.connector",
        "field": "source"
      },
      {
        "type": "struct",
        "fields": [
          {
            "type": "int32",
            "optional": true,
            "field": "ck"
          },
          {
            "type": "int32",
            "optional": true,
            "field": "pk"
          },
          {
            "type": "struct",
            "fields": [
              {
                "type": "string",
                "optional": true,
                "field": "value"
              }
            ],
            "optional": true,
            "name": "MyScyllaCluster.ks.my_table.v.Cell",
            "field": "v"
          }
        ],
        "optional": true,
        "name": "MyScyllaCluster.ks.my_table.Before",
        "field": "before"
      },
      {
        "type": "struct",
        "fields": [
          {
            "type": "int32",
            "optional": true,
            "field": "ck"
          },
          {
            "type": "int32",
            "optional": true,
            "field": "pk"
          },
          {
            "type": "struct",
            "fields": [
              {
                "type": "string",
                "optional": true,
                "field": "value"
              }
            ],
            "optional": true,
            "name": "MyScyllaCluster.ks.my_table.v.Cell",
            "field": "v"
          }
        ],
        "optional": true,
        "name": "MyScyllaCluster.ks.my_table.After",
        "field": "after"
      },
      {
        "type": "string",
        "optional": true,
        "field": "op"
      },
      {
        "type": "int64",
        "optional": true,
        "field": "ts_ms"
      },
      {
        "type": "struct",
        "fields": [
          {
            "type": "string",
            "optional": false,
            "field": "id"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "total_order"
          },
          {
            "type": "int64",
            "optional": false,
            "field": "data_collection_order"
          }
        ],
        "optional": true,
        "field": "transaction"
      }
    ],
    "optional": false,
    "name": "MyScyllaCluster.ks.my_table.Envelope"
  },
  "payload": {
    "source": {
      "version": "1.0.1-SNAPSHOT",
      "connector": "scylla",
      "name": "MyScyllaCluster",
      "ts_ms": 1611578778701,
      "ts_us": 1611578778701813,
      "snapshot": "false",
      "db": "ks",
      "keyspace_name": "ks",
      "table_name": "my_table"
    },
    "before": null,
    "after": {
      "ck": 1,
      "pk": 1,
      "v": {
        "value": "example row"
      }
    },
    "op": "c",
    "ts_ms": 1611578838754,
    "transaction": null
  }
}
```

#### `UPDATE` example (Legacy Format)
Given this Scylla table and `UPDATE` operations:
```
CREATE TABLE ks.t(
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true};

UPDATE ks.t SET v = 'new value' WHERE pk = 1 AND ck = 1;
UPDATE ks.t SET v = NULL WHERE pk = 1 AND ck = 1;
```

The connector will generate the following data change event's value (with JSON serializer and schema enabled) for the first `UPDATE`. Note that `schema` is ommitted as it is the same as in `INSERT` example:
```json
{
  "schema": {},
  "payload": {
    "source": {
      "version": "1.0.1-SNAPSHOT",
      "connector": "scylla",
      "name": "MyScyllaCluster",
      "ts_ms": 1611578808701,
      "ts_us": 1611578808701321,
      "snapshot": "false",
      "db": "ks",
      "keyspace_name": "ks",
      "table_name": "my_table"
    },
    "before": null,
    "after": {
      "ck": 1,
      "pk": 1,
      "v": {
        "value": "new value"
      }
    },
    "op": "u",
    "ts_ms": 1611578868758,
    "transaction": null
  }
}
```

Data change event's value for the second `UPDATE`:
```json
{
  "schema": {},
  "payload": {
    "source": {
      "version": "1.0.1-SNAPSHOT",
      "connector": "scylla",
      "name": "MyScyllaCluster",
      "ts_ms": 1611578808701,
      "ts_us": 1611578808701341,
      "snapshot": "false",
      "db": "ks",
      "keyspace_name": "ks",
      "table_name": "my_table"
    },
    "before": null,
    "after": {
      "ck": 1,
      "pk": 1,
      "v": {
        "value": null
      }
    },
    "op": "u",
    "ts_ms": 1611578868758,
    "transaction": null
  }
}
```

#### `DELETE` example (Legacy Format)
Given this Scylla table and `DELETE` operation:
```
CREATE TABLE ks.t(
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true};

DELETE FROM ks.t WHERE pk = 1 AND ck = 1;
```

The connector will generate the following data change event's value (with JSON serializer and schema enabled). Note that `schema` is ommitted as it is the same as in `INSERT` example:
```json
{
  "schema": {},
  "payload": {
    "source": {
      "version": "1.0.1-SNAPSHOT",
      "connector": "scylla",
      "name": "MyScyllaCluster",
      "ts_ms": 1611578808701,
      "ts_us": 1611578808701919,
      "snapshot": "false",
      "db": "ks",
      "keyspace_name": "ks",
      "table_name": "my_table"
    },
    "before": {
      "ck": 1,
      "pk": 1,
      "v": null
    },
    "after": null,
    "op": "d",
    "ts_ms": 1611578868759,
    "transaction": null
  }
}
```

---

## Advanced Format Details

This section describes the message structure and behavior specific to the **advanced output format** (`cdc.output.format=advanced`). For legacy format details, see [Legacy Format Details](#legacy-format-details).

### Message Structure

In the advanced format, non-primary-key column values are emitted **directly** without the Cell struct wrapper. This results in cleaner, more compact messages.

### Advanced Format Examples

The following examples show data change events in **advanced format**. Notice how non-primary-key columns like `v` contain values directly (no `{"value": ...}` wrapper).

The examples assume `cdc.include.after=full` for `INSERT` and `UPDATE`, and `cdc.include.before=full` for `DELETE`. With the defaults (`none`), these fields are `null`; see [Behavior by Operation Type](#behavior-by-operation-type).

#### `INSERT` example (Advanced Format)

Given this Scylla table and `INSERT` operation:
```sql
CREATE TABLE ks.t(
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true, 'preimage': true, 'postimage': true};

INSERT INTO ks.t(pk, ck, v) VALUES (1, 1, 'example row');
```

The connector will generate the following data change event's value (payload only, schema omitted for brevity):
```json
{
  "payload": {
    "source": {
      "version": "1.0.1-SNAPSHOT",
      "connector": "scylla",
      "name": "MyScyllaCluster",
      "ts_ms": 1611578778701,
      "ts_us": 1611578778701813,
      "snapshot": "false",
      "db": "ks",
      "keyspace_name": "ks",
      "table_name": "my_table"
    },
    "before": null,
    "after": {
      "ck": 1,
      "pk": 1,
      "v": "example row"
    },
    "op": "c",
    "ts_ms": 1611578838754,
    "transaction": null
  }
}
```

Note: The `v` column value is `"example row"` directly, not `{"value": "example row"}` as in legacy format.

#### `UPDATE` example (Advanced Format)

Given an `UPDATE` operation:
```sql
UPDATE ks.t SET v = 'new value' WHERE pk = 1 AND ck = 1;
```

The connector will generate:
```json
{
  "payload": {
    "source": {
      "version": "1.0.1-SNAPSHOT",
      "connector": "scylla",
      "name": "MyScyllaCluster",
      "ts_ms": 1611578808701,
      "ts_us": 1611578808701321,
      "snapshot": "false",
      "db": "ks",
      "keyspace_name": "ks",
      "table_name": "my_table"
    },
    "before": null,
    "after": {
      "ck": 1,
      "pk": 1,
      "v": "new value"
    },
    "op": "u",
    "ts_ms": 1611578868758,
    "transaction": null
  }
}
```

#### `DELETE` example (Advanced Format)

Given a `DELETE` operation:
```sql
DELETE FROM ks.t WHERE pk = 1 AND ck = 1;
```

The connector will generate:
```json
{
  "payload": {
    "source": {
      "version": "1.0.1-SNAPSHOT",
      "connector": "scylla",
      "name": "MyScyllaCluster",
      "ts_ms": 1611578808701,
      "ts_us": 1611578808701919,
      "snapshot": "false",
      "db": "ks",
      "keyspace_name": "ks",
      "table_name": "my_table"
    },
    "before": {
      "ck": 1,
      "pk": 1,
      "v": "new value"
    },
    "after": null,
    "op": "d",
    "ts_ms": 1611578868759,
    "transaction": null
  }
}
```

### Advanced Format Preimage/Postimage Support

The advanced format supports flexible preimage and postimage configuration through the `cdc.include.before` and `cdc.include.after` options. See [Preimage/Postimage Configuration](#preimagepostimage-configuration) for detailed documentation.

Example configuration:
```properties
cdc.output.format=advanced
cdc.include.before=full
cdc.include.after=full
```

#### `UPDATE` with Preimage/Postimage (Advanced Format)

With `cdc.include.before=full` and `cdc.include.after=full`, an `UPDATE` will include complete row state:
```json
{
  "payload": {
    "source": { ... },
    "before": {
      "ck": 1,
      "pk": 1,
      "v": "old value"
    },
    "after": {
      "ck": 1,
      "pk": 1,
      "v": "new value"
    },
    "op": "u",
    "ts_ms": 1611578868758,
    "transaction": null
  }
}
```

---

## Static Column Support

ScyllaDB stores static columns in a separate *static row* within the partition. A single CQL statement that writes a static column **and** clustered columns is therefore recorded as **two** entries in the CDC log, sharing one `cdc$time` and distinguished by `cdc$batch_seq_no`, with `cdc$end_of_batch` set only on the last.

The legacy format emits one Kafka record per CDC log change entry, and the advanced format one per row within a batch (preimage and postimage entries are folded in, not emitted separately). A batch that upserts and then deletes a row, or sets one of its columns twice (two collection additions with different TTLs), gives that row several records. But the static row and the clustered row are different rows, so in both the legacy and advanced output formats **one statement produces two change events**. The split originates in ScyllaDB's CDC log, so it affects any CDC consumer.

### Example

```sql
CREATE TABLE ks.t (
  pk int, ck int,
  s text STATIC,
  v text, w text,
  PRIMARY KEY (pk, ck)
) WITH cdc = {'enabled': true};

INSERT INTO ks.t (pk, ck, v) VALUES (1, 0, 'v0');
UPDATE ks.t SET w = 'w1', s = 'static1' WHERE pk = 1 AND ck = 0;
```

Two statements produce three CDC log entries:

| `cdc$time` | `cdc$batch_seq_no` | `cdc$end_of_batch` | operation | `ck` | columns set |
|---|---|---|---|---|---|
| t1 | 0 | true | ROW_INSERT | 0 | `v` |
| t2 | 0 | — | ROW_UPDATE | **null** | **`s` only** |
| t2 | 1 | true | ROW_UPDATE | 0 | `w` |

The connector turns these into three Kafka records.

### What the static event looks like

* The clustering key column(s) are **null**; the partition key is present.
* Only the static column carries a value. Every other regular column is null.
* The operation is `u` (update), even when the statement was an `INSERT`.
* **Its Kafka message key is `{"pk": 1, "ck": null}`** (in legacy format, and in advanced format whenever `cdc.include.primary-key.placement` includes `kafka-key`, as it does by default) — a different key from the row's other events. A sink that upserts by message key will therefore create and maintain a **separate row** with a null clustering key. This is the most common way the behaviour is noticed.
* Because the key differs, the two events may hash to different topic partitions. Do not assume ordering between them.
* Both events carry the same `source.ts_us`, derived from the shared `cdc$time`. Together with the partition key this is currently the only way to correlate them, but it is not a statement identifier: every entry of a same-partition `BATCH` shares it too, and `source.ts_ms` is too coarse. See [#342](https://github.com/scylladb/scylla-cdc-source-connector/issues/342).

### Detecting static events

There is no schema flag for this. The underlying `scylla-cdc-java` library reports static columns as ordinary regular columns — its column kinds are only `PARTITION_KEY`, `CLUSTERING_KEY` and `REGULAR` — so the connector does not mark the event as static.

**Detect these events by their null clustering key.**

### Handling them

* Treat an event with a null clustering key as a *partition-level* update, not a row update.
* Do not write it into a sink as a row. Either apply the static value to all rows of the partition, or keep a separate per-partition record, depending on your sink's model.
* Filter or route these events before an upsert sink, with a custom SMT or a sink-side filter on the null clustering key. Kafka Connect's built-in predicates cannot test field values.
* Do not read the other columns' nulls as "set to NULL". In the legacy format an explicit NULL is `{"value": null}`, whereas an untouched column is `null` (see [Cell Representation](#cell-representation)).
* To avoid the split, write static columns in a statement of their own, separate from clustered columns. The static write still produces its own event with a null clustering key.

### Static events without a preimage

With `cdc.include.before=full` (or `only-updated`), a static event for which ScyllaDB produces no preimage is emitted with `before` set to `null`. ScyllaDB produces a preimage only where prior state exists, so the first write to a partition's static row has none. Static writes for which a preimage is produced carry it as usual. See [#341](https://github.com/scylladb/scylla-cdc-source-connector/issues/341).

---

## Collection and UDT Type Support

The connector fully supports Scylla collection types (`LIST`, `SET`, `MAP`) and User Defined Types (`UDT`). Both frozen and non-frozen collections are supported, with different CDC behavior for each.

### Frozen vs Non-Frozen Collections

| Type | Frozen | Non-Frozen |
|------|--------|------------|
| **CDC Behavior** | Entire collection is replaced atomically | Element-level changes (add, remove, update) |
| **Message Content** | Complete collection value | Only the modified elements |
| **Use Case** | Small, rarely modified collections | Large collections with frequent element updates |

### Collection Type Representations

#### LIST

Lists are represented as JSON arrays:

```json
{
  "after": {
    "pk": 1,
    "my_list": ["item1", "item2", "item3"]
  }
}
```

For non-frozen lists, Scylla CDC tracks element-level changes. The connector reconstructs the list from the CDC log entries.

#### SET

Sets are represented as JSON arrays (order is not guaranteed):

```json
{
  "after": {
    "pk": 1,
    "my_set": ["value1", "value2", "value3"]
  }
}
```

#### MAP

Maps are represented as arrays of key-value structs:

```json
{
  "after": {
    "pk": 1,
    "my_map": [
      {"key": "key1", "value": "value1"},
      {"key": "key2", "value": "value2"}
    ]
  }
}
```

This representation is used instead of a JSON object to support non-string key types.

### Non-Frozen Empty and Null Collections

In the advanced output format (`cdc.output.format=advanced`), null non-frozen collection values in `before` and `after` images are emitted as `null` by default. Scylla CDC cannot always distinguish explicit `NULL` from an empty non-frozen collection.

To emit null non-frozen collection values as empty arrays instead, set:

```properties
cdc.non-frozen-collections.empty-representation=empty
```

The default value is `null`. The `empty` mode emits `[]` for null non-frozen lists, sets, and maps in emitted image fields. Maps are still represented as arrays of key-value structs, so an empty map is also `[]`. Only applicable when `cdc.output.format=advanced`; the default legacy format ignores this setting.

### User Defined Types (UDT)

UDTs are represented as structs with fields matching the UDT definition:

```sql
CREATE TYPE ks.address (
    street text,
    city text,
    zip int
);

CREATE TABLE ks.users (
    id int PRIMARY KEY,
    home_address frozen<address>
) WITH cdc = {'enabled': true};
```

The resulting message:

```json
{
  "after": {
    "id": 1,
    "home_address": {
      "street": "123 Main St",
      "city": "Springfield",
      "zip": 12345
    }
  }
}
```

### Nested Collections and UDTs

The connector supports nested structures such as:
- `LIST<frozen<UDT>>`
- `MAP<text, frozen<LIST<int>>>`
- UDTs containing collection fields

Nested types are represented using the same conventions as top-level types.

### Scylla Table Configuration

To enable CDC for tables with collections:

```sql
-- Frozen collection (atomic updates only)
CREATE TABLE ks.with_frozen (
    pk int PRIMARY KEY,
    data frozen<list<text>>
) WITH cdc = {'enabled': true};

-- Non-frozen collection (element-level tracking)
CREATE TABLE ks.with_non_frozen (
    pk int PRIMARY KEY,
    data list<text>
) WITH cdc = {'enabled': true};
```

---

## Advanced administration

### Advanced configuration parameters

In addition to the configuration parameters described in the ["Configuration"](#configuration) section, Scylla CDC Source Connector exposes the following (non-required) configuration parameters:

| Property                         | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|----------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `scylla.query.time.window.size`  | The size of windows queried by the connector. Changes are queried using `SELECT` statements with time restriction with width defined by this parameter. Value expressed in milliseconds.                                                                                                                                                                                                                                                                                                                              |
| `scylla.confidence.window.size`  | Minimum age of a CDC query window before the connector reads it. Default: `30000` ms. See [Choosing the confidence window](#choosing-the-confidence-window) for sizing and limitations. |
| `scylla.worker.config.max.bytes` | Maximum UTF-8 size of the internal stream assignments placed in one Kafka Connect task configuration. The default is `786432` (768 KiB), leaving headroom below Kafka's default 1 MiB request and record limits. Assignments use conservative byte-aware packing; if this limit is reached, increase `tasks.max` or split tables across connectors. Tablet migration manifests that do not fit are dropped with a warning instead of failing the reconfiguration, which only defers the retirement of the pre-tablet checkpoints. Raise this setting only after increasing the corresponding Kafka limits. |
| `scylla.task.reconfiguration.interval.ms` | How long, in milliseconds, Kafka Connect may go without recomputing the connector's task configurations before the connector asks it to. Kafka Connect can silently drop the single reconfiguration request issued after CDC streams are discovered (for example during a rebalance), leaving the connector `RUNNING` with no tasks; repeating the request recovers once Kafka Connect processes one. Each request makes Kafka Connect call `taskConfigs()`, which rebuilds, serializes and packs all stream assignments and, while tablet migrations are pending, reads offset storage. No request is sent while a `taskConfigs()` call is in progress, and at most 3 are sent until a `taskConfigs()` call succeeds; a request that throws, as in standalone mode when `taskConfigs()` fails, is not counted and is repeated after another interval. Default: `120000`. Set to `0` to disable; otherwise must be at least `120000`, twice Kafka Connect's 60 s retry backoff cap. |
| `scylla.consistency.level` | The consistency level of CDC log table reads; defaults to `LOCAL_QUORUM`. For overlap with base-table `LOCAL_QUORUM` writes, set `scylla.local.dc` to the writes' datacenter. For global `QUORUM` writers or other writers relying on `QUORUM` reads, explicitly set `scylla.consistency.level=QUORUM` to retain the previous read behavior; setting `scylla.local.dc` alone does not preserve their overlap guarantee. |
| `scylla.local.dc` | The datacenter used to coordinate CDC reads. For `LOCAL_QUORUM` reads to overlap base-table `LOCAL_QUORUM` writes, set this to the writes' datacenter. If unset, CDC coordinators may be in any datacenter and that overlap is not guaranteed; the connector logs a startup warning for `LOCAL_ONE` or `LOCAL_QUORUM` reads. For global `QUORUM` writers or other writers relying on `QUORUM` reads, set `scylla.consistency.level=QUORUM`; this datacenter setting alone does not preserve their overlap guarantee. |
| `scylla.address.translator`      | Translator applied to the `rpc_address` each node advertises during peer discovery. Values are case-insensitive. `NONE` (default) connects to the advertised addresses as-is. `EC2_MULTI_REGION` installs the driver's `EC2MultiRegionAddressTranslator`, which reverse-DNS resolves each address to its regional EC2 public hostname (for example, `ec2-<ip>.compute-1.amazonaws.com` in us-east-1 or `ec2-<ip>.<region>.compute.amazonaws.com` elsewhere). AWS DNS then resolves that hostname to the private IP from a peered VPC when DNS resolution from the peer VPC is enabled on the peering connection and both VPCs enable DNS hostnames and DNS support. Without those settings, the hostname resolves to the public IP. Use `EC2_MULTI_REGION` to reach a cluster that advertises public addresses (e.g. Scylla Cloud) over VPC peering. |
| `scylla.client.routes`           | Client routes for reaching a cluster through cloud private endpoints, such as AWS PrivateLink. A comma-separated list of `connectionId` or `connectionId=host` entries. The driver reads the routes of these connection IDs from `system.client_routes` and connects to the nodes through the addresses they map to; `host` (a hostname or IP address, **without a port**) replaces the address stored in the table for that connection ID. `scylla.cluster.ip.addresses` is still required: the driver connects to it first to read the routes. Mutually exclusive with `scylla.address.translator`. Not set by default. |
| `scylla.initial.lookback.ms`     | Maximum time in milliseconds to look back when the connector starts without saved offsets. When set to a positive value, the connector will begin reading CDC changes from (current time - this value) instead of from the beginning of the first CDC generation. This prevents the connector from scanning through a potentially large number of empty windows on first start, reducing cluster load. Set to `0` to start from the beginning of the first CDC generation (default behavior). |

#### Java driver 4.x differences

The connector uses the ScyllaDB Java driver 4.x (`scylla-cdc-driver4`). Settings that the 4.x driver cannot honour are ignored and a warning is logged when a session is built:

* `worker.pooling.max.queue.size` and `worker.pooling.pool.timeout.ms`: 4.x has no per-node request queue. A node without a free connection is skipped, and the request goes to the next node.
* `worker.pooling.core.pool.local`: 4.x has a single pool size per node, taken from `worker.pooling.max.pool.local`.
* The default port is not applied to discovered nodes: 4.x uses the port a node advertises or, when it advertises none, the port of its first control connection.
* Without `scylla.local.dc`, 4.x uses the datacenter of the first contact point it reaches instead of balancing over all datacenters.

The version probe and the CDC table options validation open a regular session with the connector's settings (credentials, TLS, address translator, client routes); the version probe no longer restricts itself to the contact points.

#### Choosing the confidence window

`scylla.confidence.window.size` defaults to **30000 ms**. The connector waits until the end
of a CDC query window is older than the connector host's clock by this amount before reading
it and advancing to the next window. This allows an older CDC entry to become visible before
the reader passes its timestamp.

For any confidence-window setting, make sure it exceeds the effective end-to-end write
latency for the original CDC-enabled **base table**, not the CDC log table. Check ScyllaDB's
`write_request_timeout_in_ms` (2000 ms by default), applicable service levels, and the
original CQL write queries for `USING TIMEOUT`. Include client retries and speculative
executions: with driver-generated timestamps, they reuse the original write timestamp.
Leave additional margin for clock skew between the connector host and whichever host
assigns write timestamps (the application or a ScyllaDB node), and for late replica writes.
No timeout or confidence-window setting guarantees visibility. A successful base-table write
is guaranteed visible to a CDC read only when the acknowledged write replicas and the read
replicas overlap: write CL + read CL > replication factor. With the default `LOCAL_QUORUM`
reads, set `scylla.local.dc` to the datacenter of the base-table `LOCAL_QUORUM` writes
to provide that overlap. `LOCAL_QUORUM` counts replicas in the query coordinator's datacenter.
When `scylla.local.dc` is unset, CDC reads may be coordinated in different datacenters and
that overlap is not guaranteed; the connector logs a startup warning for `LOCAL_ONE` or
`LOCAL_QUORUM` reads. Global `QUORUM` writers, or other writers that relied on `QUORUM`
reads for overlap, must explicitly set `scylla.consistency.level=QUORUM` to retain the
previous read behavior; setting `scylla.local.dc` alone is insufficient. With RF 3+3,
a global `QUORUM` write can be acknowledged by three remote replicas and one local replica,
while a `LOCAL_QUORUM` read can select the other two local replicas and miss the write.
The old global `QUORUM` reads overlap global `QUORUM` writes (4 + 4 > 6).
`LOCAL_QUORUM` writes in another datacenter do not provide the overlap. For example, `ONE` writes and
`QUORUM` reads do not guarantee overlap. Neither do `LOCAL_QUORUM` writes and `QUORUM` reads
with replication factor 3 in each of two data centers (2 + 4 = 6, not greater than 6).
Without overlap, entries can remain invisible past any window until hints or repair deliver
them. An explicit old `USING TIMESTAMP` also puts `cdc$time` in a window the connector may
have already read. Timed-out writes may complete later with their original timestamp,
including through hints or batchlog replay, after the connector has passed that window.

A shorter confidence window can reduce latency but increases the risk of missing late entries.
CDC query windows advance in fixed steps of `scylla.query.time.window.size` (30000 ms by
default) and are read only after the window end plus the confidence window. Thus the
worst-case windowing delay is approximately the query-window size plus the confidence window
(about 60 seconds with both defaults), before query and delivery time. The Debezium connector
properties `poll.interval.ms`, `max.batch.size`, and `max.queue.size` also affect delivery
(the last through backpressure); see
[Throttling the connector on first start](#throttling-the-connector-on-first-start).

### SSL Configuration

The connector supports SSL/TLS connections to Scylla. The following properties configure SSL:

| Property                         | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|----------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `scylla.ssl.enabled`             | Flag to determine if SSL is enabled when connecting to Scylla. Default: `false`. |
| `scylla.ssl.provider`            | The SSL provider to use. Valid values: `JDK`, `OPENSSL`, `OPENSSL_REFCNT`. Default: `JDK`. |
| `scylla.ssl.truststore.path`     | Path to the Java truststore. |
| `scylla.ssl.truststore.password` | Password to open the Java truststore with. |
| `scylla.ssl.keystore.path`       | Path to the Java keystore. |
| `scylla.ssl.keystore.password`   | Password to open the Java keystore with. |
| `scylla.ssl.cipherSuites`        | The cipher suites to enable (comma-separated list). Defaults to none, resulting in a minimal quality of service according to JDK documentation. |
| `scylla.ssl.openssl.keyCertChain` | Path to the SSL certificate chain file, when using OpenSSL provider. |
| `scylla.ssl.openssl.privateKey`  | Path to the private key file, when using OpenSSL provider. |

### Worker Connection Pool and Retry Configuration

These properties control how the connector's worker tasks connect to Scylla and handle retries:

| Property                                  | Default | Description |
|-------------------------------------------|---------|-------------|
| `worker.retry.backoff.base`               | `50`    | Initial backoff in milliseconds for retried queries to Scylla. Each consecutive retry increases exponentially by a factor of 2 up to the configured max backoff. |
| `worker.maximum.backoff`                  | `30000` | Maximum backoff in milliseconds for retried queries to Scylla. |
| `worker.jitter.percentage`                | `20`    | Jitter percentage applied to retry backoffs to spread out retry surges. A value of 20 means the backoff will have randomly up to 20% of its value subtracted. Min: 1, Max: 100. |
| `worker.shared.session.enabled`           | `false` | Enables the shared CQL session cache for tasks in the same JVM when their Scylla connection settings match. The default `false` preserves the legacy behavior where each task creates its own dedicated session. |
| `worker.max.retries`                      | `20`    | Maximum number of CDC worker attempts before failing the task when `worker.shared.session.enabled=true`. This is a total attempt count, not a retry count: `1` means one run with no retries on failure, `-1` means unlimited attempts. |
| `worker.pooling.core.pool.local`          | `1`     | Target number of connections per local Scylla node. The driver session will aim to maintain this many connections per node. |
| `worker.pooling.max.pool.local`           | `1`     | Maximum number of connections per local Scylla node. Additional connections are opened when existing ones exceed the concurrent request threshold. |
| `worker.pooling.max.queue.size`           | `512`   | Maximum request queue size per connection pool. Requests are enqueued when no connection is available. Increase this for setups with many nodes/shards but few connector tasks. |
| `worker.pooling.max.requests.per.connection` | `1024` | Maximum concurrent requests per connection to a local Scylla node. Requests above this limit are enqueued. |
| `worker.pooling.pool.timeout.ms`          | `5000`  | Timeout in milliseconds for acquiring a connection from a host's pool. |


### Output Format Configuration

The connector supports two output formats for CDC messages, controlled by the `cdc.output.format` configuration option.

For detailed documentation with examples, see:
- [Legacy Format Details](#legacy-format-details) - Default format with Cell struct wrappers
- [Advanced Format Details](#advanced-format-details) - Direct values, advanced preimage/postimage support

#### Configuration Options

| Property            | Default | Values | Description |
|---------------------|---------|--------|-------------|
| `cdc.output.format` | `legacy` | `legacy`, `advanced` | Specifies the output format for CDC messages. See format descriptions below. |
| `cdc.non-frozen-collections.empty-representation` | `null` | `null`, `empty` | Controls whether null non-frozen collections in advanced `before` and `after` images are emitted as `null` or `[]`. Only applicable when `cdc.output.format=advanced`. |
| `cdc.incomplete.task.timeout.ms` | `15000` | Positive integer (milliseconds) | A warning is logged when a row of a CDC batch arrives this long after the batch's first buffered row (an image the connector does not use is not buffered). The batch keeps waiting for its last row: a slow read does not split it. Only applicable when `cdc.output.format=advanced`. |
| `experimental.preimages.enabled` | `false` | `true`, `false` | Enable preimage support in legacy mode only. For advanced mode, use `cdc.include.before` instead. |

#### Format Descriptions

| Format | Description |
|--------|-------------|
| `legacy` | **Default.** V1 format where non-PK column values are wrapped in Cell structs (`{"value": <actual_value>}`). Uses `experimental.preimages.enabled` for simple preimage support. Does not support postimages or advanced configuration options. |
| `advanced` | Non-PK column values are emitted directly without wrapping. Supports advanced preimage/postimage configuration via `cdc.include.before` and `cdc.include.after`. Supports flexible primary key placement via `cdc.include.primary-key.placement`. |

#### Legacy Format (Default) - Deprecated

> **⚠️ Deprecated:** Will be removed in version 3.0.0. Use advanced format for new deployments.

The legacy format wraps non-PK column values in Cell structs:
```json
{
  "after": {
    "pk": 1,
    "ck": 1,
    "v": {
      "value": "example value"
    }
  }
}
```

Key characteristics:
- Non-PK columns are wrapped in `{"value": <actual_value>}` structs
- Use `experimental.preimages.enabled=true` for preimage support (not `cdc.include.before`)
- **Postimages are not supported** in legacy mode
- The `cdc.include.*` configuration options do not apply in legacy mode

#### Advanced Format

The advanced format emits column values directly:
```json
{
  "after": {
    "pk": 1,
    "ck": 1,
    "v": "example value"
  }
}
```

This format supports:
- Preimage and postimage configuration via `cdc.include.before` and `cdc.include.after`
- Flexible primary key placement via `cdc.include.primary-key.placement`
- Cleaner message structure without Cell wrappers

#### Migrating from Legacy to Advanced Format

If you want to migrate from the legacy format to the advanced format:

1. **Schema changes**: The advanced format has a different message schema (no Cell wrappers). Downstream consumers may need updates.
2. **Table changes**: `full` or `only-updated` in `cdc.include.before` needs preimage on each table, and in `cdc.include.after` needs postimage; otherwise the connector's configuration check rejects the setting. Enable what you use, for example `ALTER TABLE ks.my_table WITH cdc = {'enabled': true, 'preimage': true, 'postimage': true};` (see [Scylla Table Configuration](#scylla-table-configuration)).
3. **Configuration changes**:
   - Add `cdc.output.format=advanced`
   - Remove `experimental.preimages.enabled=true`
   - Add `cdc.include.before=full` (or `only-updated`) if you need preimages
   - Add `cdc.include.after=full` (or `only-updated`) if you need the row's values after `INSERT` and `UPDATE`; the default `none` emits none
4. **SMT changes**: If using `ScyllaExtractNewRecordState` or `ScyllaFlattenColumns` transforms, they will work with both formats (they are no-ops for advanced format since values aren't wrapped).

#### Advanced Format Example Configuration

```properties
# Use advanced output format
cdc.output.format=advanced

# Include the row before and after each change (advanced mode)
cdc.include.before=full
cdc.include.after=full
```

### Preimage/Postimage Configuration (Advanced Format Only)

> **Note:** This section applies to the **advanced output format** (`cdc.output.format=advanced`). For legacy format (the default), use `experimental.preimages.enabled` instead. See [Legacy Format Details](#legacy-format-details).

The connector supports including the complete row state before and/or after a change in CDC messages. This is useful when you need the full context of a row, not just the columns that were modified.

#### Configuration Options

| Property            | Default | Values | Description |
|---------------------|---------|--------|-------------|
| `cdc.include.before` | `none`  | `none`, `full`, `only-updated` | Specifies whether to include the 'before' state of the row in CDC messages. Requires the Scylla table to have preimage enabled (`WITH cdc = {'preimage': true}`) for `full` or `only-updated` modes. |
| `cdc.include.after`  | `none`  | `none`, `full`, `only-updated` | Specifies whether to include the 'after' state of the row in CDC messages. Requires the Scylla table to have postimage enabled (`WITH cdc = {'postimage': true}`) for `full` or `only-updated` modes. |
| `cdc.include.primary-key.placement` | `kafka-key,payload-after,payload-before` | Comma-separated list of: `kafka-key`, `payload-after`, `payload-before`, `payload-key`, `kafka-headers` | Specifies where primary key (PK) and clustering key (CK) columns should be included in the output. See [Primary Key Placement](#primary-key-placement) for details. |
| `cdc.include.primary-key.payload-key-name` | `key` | Any valid field name | Specifies the field name for the primary key object in the message payload when `payload-key` is included in `cdc.include.primary-key.placement`. |

#### Mode Descriptions

| Mode | Description |
|------|-------------|
| `none` | The field (`before` or `after`) will be `null`. No preimage/postimage data is fetched from Scylla. |
| `full` | The field will contain the complete row state with all columns. For `before`, this shows the full row before the change. For `after`, this shows the full row after the change. |
| `only-updated` | The field will contain only the columns that were modified by the operation (plus primary key columns based on `cdc.include.primary-key.placement`). This reduces message size when you only care about what changed. |

#### Behavior by Operation Type

| Operation | `before` field | `after` field |
|-----------|----------------|---------------|
| **INSERT** | Always `null` (no previous state) | `full` or `only-updated` = full image (all columns with values), `none` = null |
| **UPDATE** | Depends on mode: `full` = all columns, `only-updated` = only modified columns, `none` = null | Depends on mode: `full` = all columns, `only-updated` = only modified columns, `none` = null |
| **DELETE** | `full` or `only-updated` = full preimage (all columns), `none` = null | Always `null` (row was deleted) |

With both modes left at `none`, the default, a record carries the key, the operation and the source metadata, but no column values. A consumer that applies the changes elsewhere needs `cdc.include.after=full`, and `cdc.include.before` set to `full` or `only-updated` to see a deleted row's values.

ScyllaDB logs a preimage only for a row that existed before the change. An UPDATE or DELETE of a row with no prior state, such as an upsert of a new row, therefore has `before` set to `null` even with `cdc.include.before=full`.

Some batches give a row several records: an upsert followed by a delete, or two additions to one collection with different TTLs. ScyllaDB logs the row's state only before and after the whole batch, so each record's `before` is the row before the batch and each upsert's `after` is the row after it. A batch that ends by deleting the row has no postimage, so its upsert record has `after` set to `null` with `full` or `only-updated`.

#### Scylla Table Configuration

To use preimage/postimage support, you must enable the corresponding CDC options on your Scylla table:

```sql
-- Enable preimage only
CREATE TABLE ks.my_table (
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true, 'preimage': true};

-- Enable postimage only
CREATE TABLE ks.my_table (
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true, 'postimage': true};

-- Enable both preimage and postimage
CREATE TABLE ks.my_table (
    pk int, ck int, v text, PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true, 'preimage': true, 'postimage': true};
```

#### Connector Configuration Examples

```properties
# Include full row state before and after changes
cdc.include.before=full
cdc.include.after=full

# Include only modified columns (reduces message size for UPDATE operations)
cdc.include.before=only-updated
cdc.include.after=only-updated

# Mixed mode: full before state, only modified columns after
cdc.include.before=full
cdc.include.after=only-updated
```

#### Use Cases for `only-updated` Mode

The `only-updated` mode is particularly useful when:
- **Reducing message size**: When tables have many columns but updates typically modify only a few, `only-updated` significantly reduces Kafka message sizes.
- **Change-focused consumers**: When downstream consumers only need to know what changed rather than the complete row state.
- **Audit trails**: When combined with `cdc.include.before=full`, you get complete "before" state for auditing while keeping "after" minimal.

#### Validation

The connector validates that the Scylla table's CDC options match the connector configuration:
- If you configure `cdc.include.before=full` or `cdc.include.before=only-updated` but the table does not have preimage enabled, the connector will report a configuration error at startup.
- If you configure `cdc.include.after=full` or `cdc.include.after=only-updated` but the table does not have postimage enabled, the connector will report a configuration error at startup.

#### Primary Key Placement (Advanced Format Only)

The `cdc.include.primary-key.placement` option controls where the primary key (partition key and clustering key) columns appear in the generated Kafka messages. This provides flexibility for different consumption patterns and downstream system requirements.

> **Note:** This option only applies to the advanced output format (`cdc.output.format=advanced`).

##### Available Locations

| Location | Description |
|----------|-------------|
| `kafka-key` | Include PK/CK columns in the Kafka record key. This is essential for proper message partitioning, ordering, and log compaction. |
| `payload-after` | Include PK/CK columns inside the `after` field in the message value. Useful when consumers need complete row data in the after image. |
| `payload-before` | Include PK/CK columns inside the `before` field in the message value. Useful when consumers need complete row data in the before image. |
| `payload-key` | Include PK/CK columns as a top-level `key` object in the message value. The field name can be customized using `cdc.include.primary-key.payload-key-name`. |
| `kafka-headers` | Include PK/CK columns as Kafka message headers. Useful for routing or filtering without parsing the message body. |

##### Configuration Examples

```properties
# Default: PK in Kafka key and both before/after payloads
cdc.include.primary-key.placement=kafka-key,payload-after,payload-before

# Minimal: Only in Kafka key (for partitioning/compaction)
cdc.include.primary-key.placement=kafka-key

# Include PK as separate top-level field named "primaryKey"
cdc.include.primary-key.placement=kafka-key,payload-key
cdc.include.primary-key.payload-key-name=primaryKey

# Include PK in headers for routing without message parsing
cdc.include.primary-key.placement=kafka-key,kafka-headers
```

##### Use Cases

- **Log compaction**: Always include `kafka-key` to ensure proper compaction behavior based on the row's primary key.
- **Simplified consumers**: Use `payload-key` to provide a dedicated key object separate from the before/after images.
- **Header-based routing**: Use `kafka-headers` when downstream systems need to route or filter messages based on PK values without deserializing the message body.
- **Minimal message size**: Remove `payload-after` and `payload-before` if PK columns are only needed in the Kafka key.

### Partition Delete Support

The connector's handling of partition deletes (`DELETE FROM table WHERE pk = ?`) depends on the table schema and Scylla version.

#### Tables with Clustering Keys

For tables that have clustering keys, partition deletes are **not supported** and are ignored by the connector. This is because a partition delete in such tables can affect multiple rows, and Scylla CDC does not provide individual row-level information for these operations.

```sql
-- Table with clustering key - partition deletes are IGNORED
CREATE TABLE ks.with_ck (
    pk int,
    ck int,
    v text,
    PRIMARY KEY(pk, ck)
) WITH cdc = {'enabled': true};

DELETE FROM ks.with_ck WHERE pk = 1;  -- This delete is IGNORED by the connector
```

#### Tables without Clustering Keys (Scylla 2026.1.0+)

For tables that have **only a partition key** (no clustering key), partition deletes are effectively single-row deletes. Starting with **Scylla 2026.1.0**, these operations are fully supported:

- The connector emits a `DELETE` event (`op: "d"`) for the operation
- When preimage is enabled on the table and `cdc.include.before` is set to `full` or `only-updated`, the `before` field will be populated with the row state before deletion
- Scylla generates a `PRE_IMAGE` record for these operations, allowing the connector to include the complete row data

```sql
-- Table without clustering key - partition deletes ARE SUPPORTED (Scylla 2026.1.0+)
CREATE TABLE ks.without_ck (
    pk int PRIMARY KEY,
    v text
) WITH cdc = {'enabled': true, 'preimage': true};

DELETE FROM ks.without_ck WHERE pk = 1;  -- This delete IS captured with preimage data
```

**Connector configuration for partition delete preimage:**
```properties
cdc.include.before=full
# or
cdc.include.before=only-updated
```

#### Version Compatibility

| Scylla Version | Table Type | Partition Delete Support |
|----------------|------------|-------------------------|
| All versions | With clustering key | Not supported (ignored) |
| < 2026.1.0 | Without clustering key | Supported, but no preimage data |
| >= 2026.1.0 | Without clustering key | Fully supported with preimage data |

### Configuration for large Scylla clusters
#### Offset (progress) storage
Scylla CDC Source Connector reads the CDC log by quering on [Vnode](https://docs.scylladb.com/architecture/ringarchitecture/) granularity level. It uses Kafka Connect to store current progress (offset) for each Vnode. By default, there are 256 Vnodes per each Scylla node. Kafka Connect stores those offsets in its `connect-offsets` internal topic, but it could grow large in case of big Scylla clusters. You can minimize this topic size, by adjusting the following configuration options on this topic:

1. `segment.bytes` or `segment.ms` - lowering them will make the compaction process trigger more often.
2. `cleanup.policy=delete` and setting `retention.ms` to at least the TTL value of your Scylla CDC table (in milliseconds; Scylla default is 24 hours). Using this configuration, older offsets will be deleted. By setting `retention.ms` to at least the TTL value of your Scylla CDC table, we make sure to delete only those offsets that have already expired in the source Scylla CDC table.

#### `tasks.max` property
By adjusting `tasks.max` property, you can configure how many Kafka Connect worker tasks will be started. By scaling up the number of nodes in your Kafka Connect cluster (and `tasks.max` number), you can achieve higher throughput. In general, the `tasks.max` property should be greater or equal the number of nodes in Kafka Connect cluster, to allow the connector to start on each node. `tasks.max` property should also be greater or equal the number of nodes in your Scylla cluster, especially if those nodes have high shard count (32 or greater) as they have a large number of [CDC Streams](https://docs.scylladb.com/using-scylla/cdc/cdc-streams/).

### Throttling the connector on first start

When the connector starts for the first time, it may need to catch up on a large backlog of historical CDC data. During this catch-up phase the connector can issue rapid-fire queries to Scylla, consuming significant cluster resources. The following configuration parameters allow you to throttle the connector and control the rate at which it reads data.

#### How the connector reads CDC data

The connector reads the CDC log in a series of **time windows**. Each window is a `SELECT` query covering a slice of the CDC log defined by `scylla.query.time.window.size` (default: `30000` ms). After reading one window, the connector moves to the next one. When it reaches data that is too recent (within `scylla.confidence.window.size` of the present), it waits before proceeding. On first start the connector has many windows to read through sequentially, and this is where throttling matters.

#### Configuration parameters

| Property | Default | Description |
| --- | --- | --- |
| `scylla.minimal.wait.for.window.time` | `0` (disabled) | Minimum time in milliseconds between reading consecutive CDC log windows. This is the **primary throttling knob**. Setting it to a positive value introduces a mandatory pause after each window read. |
| `scylla.query.time.window.size` | `30000` | Size of each query window in milliseconds. Smaller windows mean less data per query. |
| `scylla.query.options.fetch.size` | `0` (driver default, typically `5000`) | Number of rows fetched per CQL page within each query. A smaller value reduces per-query memory usage but increases the number of network round trips. |
| `poll.interval.ms` | `500` | How often (in milliseconds) Kafka Connect polls the connector's internal queue for records. Higher values reduce how frequently batches are sent to Kafka. |
| `max.batch.size` | `2048` | Maximum number of records returned per poll cycle. Smaller values cap the throughput on the Kafka side. |
| `max.queue.size` | `8192` | Maximum size of the internal in-memory queue between the CDC reader and Kafka Connect. When the queue is full, the CDC reader blocks, creating backpressure toward Scylla. |

#### Calculating throttle values

To estimate the right values, start from the **target throughput** you want to allow and work backwards.

**Step 1: Decide your target read rate.**

For example, you want the connector to read at most **R = 1 window per second** during catch-up.

**Step 2: Set `scylla.minimal.wait.for.window.time`.**

This parameter directly controls the pause between windows. If each window read takes approximately `T_read` milliseconds, set:

```
scylla.minimal.wait.for.window.time = (1000 / R) - T_read
```

For example, if each window read takes ~200 ms and you want 1 window/s:

```
scylla.minimal.wait.for.window.time = 1000 - 200 = 800
```

If you are unsure how long a window read takes, start with `scylla.minimal.wait.for.window.time = 1000` and adjust down from there.

**Step 3: Adjust the window size if needed.**

Each window covers `scylla.query.time.window.size` milliseconds of CDC log data. The default of 30 seconds is reasonable for most workloads. If your tables have a very high write rate and each window returns a large amount of data, reduce the window size:

```
scylla.query.time.window.size = 10000
```

This makes each query smaller, which reduces per-query load on Scylla. The trade-off is that the connector needs more windows to cover the same time span.

**Step 4: Limit the output side.**

To prevent bursts on the Kafka side, reduce batch and queue sizes:

```
poll.interval.ms = 1000
max.batch.size = 512
max.queue.size = 2048
```

When `max.queue.size` is small, the internal queue fills up faster and the CDC reader blocks until Kafka Connect drains it. This creates natural backpressure.

**Step 5: Reduce CQL page size for memory-constrained environments.**

If Scylla nodes are under memory pressure, limit how many rows the driver fetches per network round trip:

```
scylla.query.options.fetch.size = 1000
```

#### Example: gentle first-start configuration

The following configuration keeps the connector well-behaved during initial catch-up:

```properties
# Pause 1 second between each window read
scylla.minimal.wait.for.window.time=1000

# Read 10-second windows instead of 30-second
scylla.query.time.window.size=10000

# Fetch 1000 rows per CQL page
scylla.query.options.fetch.size=1000

# Slow down the Kafka output side
poll.interval.ms=1000
max.batch.size=512
max.queue.size=2048
```

Once the connector has caught up with the real-time CDC stream, these throttles remain in effect but have minimal impact since the connector naturally waits for new data to appear. You can relax the values after catch-up by updating the connector configuration.

## Releasing

Maintainers: see [release signing and recovery](scripts/release/SIGNING.md) for
protected environment setup, local commands, signature verification, key rotation,
and partial-release recovery. Releases require Java 17 and Maven 3.9.16.
