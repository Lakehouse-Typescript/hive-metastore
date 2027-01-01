# Compatibility

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Interface](#interface) · [Metadata services](#metadata-services) · [Names, locations, and filters](#names-locations-and-filters) · [Hive client behavior](#hive-client-behavior) · [Integration points](#integration-points) · [Reference material](#reference-material)

## Interface

The bundled IDL comes from Apache Hive 4.1.0 and Hive 3.1.3. The service registers every method in the combined interface. The generated TypeScript types and protocol schema are checked in under `src/generated`.

The server accepts binary and compact Thrift protocols with buffered and framed transports. The client supports the same combinations. SASL PLAIN connections use framed transport.

The Java interoperability suite compiles and runs Hive 3.1.3 and 4.1.0 generated clients against the server. It also runs the TypeScript client against a Java Thrift server. Both directions cover each protocol and transport combination.

## Metadata services

| Area | Available operations |
| --- | --- |
| Catalogs | Catalog and database lifecycle, names and object listings |
| Tables | Creation, alteration, deletion, projections, filtering, and truncation |
| Partitions | Add, alter, rename, exchange, drop, list, filter, and event tracking |
| Statistics | Table and partition column statistics, engine separation, and aggregation |
| Security metadata | Roles, grants, privilege sets, and authorization tokens through a provider |
| Schemas | Functions, types, constraints, SerDes, schema versions, and stored procedures |
| Transactions | Transaction lifecycle, locks, heartbeats, write IDs, and snapshot information |
| Maintenance | Compaction queues, materialization state, replication events, and workload plans |
| Scheduling | Scheduled queries, execution progress, and Quartz calendar expressions |
| Events | Notification IDs, JSON event messages, and write notification logs |

## Names, locations, and filters

These rules were compared with a running Hive 4.1.0 metastore.

| Subject | Behavior |
| --- | --- |
| Names | Table and database names can hold any printable ASCII character except a backslash. They are trimmed and lowercased. A table directory replaces special characters with their code, so `a/b` is stored in `a-47-b`. |
| Locations | Stored as Hadoop paths, such as `file:/warehouse/analytics.db/day=a%2Fb`. Repeated slashes, trailing slashes, and `..` are resolved. A relative location is an error. |
| Name patterns | `*` matches any text, `.` matches one character, and `\|` separates alternatives |
| Partition filters | Comparisons in either order, `LIKE`, `BETWEEN`, `IN`, date and timestamp literals, and quoted column names |
| Column types | Hive's type names are required in a table definition. Unknown types such as `json` are an error. |

`LIKE` in a partition filter accepts SQL wildcards and the `.*` form that Spark sends.

## Hive client behavior

- Partition filters also accept `NOT`, `IS NULL`, `NOT IN`, and quoted numbers for numeric columns.
- Changing a column to an incompatible type is allowed. Set `metastore.disallow.incompatible.col.type.changes` to `true` in the server configuration or with `setMetaConf` to refuse it as Hive does by default.
- Truncating an external table requires `external.table.purge`. The Hive service leaves this check to its client.
- Omit the storage descriptor when adding a partition to inherit its table’s descriptor.
- Regular expressions refuse nested character classes and `&&` inside a class.
- A range that wraps around in a schedule, such as `22-2` hours, runs at every value of the range. Hive runs only at its first value.
- Managed tables keep their type. Hive 4 rewrites some of them to external tables through its translation layer.
- Commits include a write-conflict check when clients omit `exclWriteEnabled`, including clients from before Hive 4. Hive 4 skips this check for those clients and accepts the later commit.
- Changing several partitions writes one `ALTER_PARTITION` event for each, as Hive does when `metastore.alterPartitions.notification.v2.enabled` is `false`.
- ACID writes appear in the general event log as `ACID_WRITE` as well as through `get_all_write_event_info`, and changes to catalogs are logged. Hive logs neither.

Spark 4.1 with its Hive 2.3 client was checked against the service as well. It creates, loads, partitions, renames, repairs, and drops tables in the Parquet, ORC, and text formats.

## Integration points

Hive deployments can extend the service for their storage and identity environment.

| Integration | Behavior |
| --- | --- |
| Warehouse files | Local filesystem and WebHDFS operations are built in. `WarehouseFileIO` connects other filesystems and object storage. Locations outside the configured adapters stay in metadata. |
| Partition expressions | The built-in evaluator handles serialized Hive comparisons, BETWEEN, LIKE, Boolean operators, membership, and null checks. It reports unknown candidates through `hasUnknownPartitions`. Supply `evaluatePartitionExpression` to extend the supported expressions. |
| File metadata | File metadata is persisted by file ID. Expression-based file filtering and footer caching report `isSupported: false`, allowing the client to use its own reader. |
| Delegation tokens | `delegationTokens` connects issuance, renewal, and cancellation to an authenticated authority. |
| Change management | `WarehouseFileIO.recycle` connects recycle requests to a change-management store. |
| Authentication | TLS client certificates and SASL PLAIN over TLS establish principals. An authorization callback can apply deployment rules. |
| Operations | The remote shutdown method returns a metastore error. Service shutdown is handled by process signals or `close()`. |

Partition and table filters support Hive metastore comparisons and Boolean forms. Serialized partition expressions support strings, Booleans, numeric primitives, dates, timestamps, decimals, and char and varchar values in the Hive 3.1 and 4.1 Kryo formats. LIKE supports Unicode values and patterns within the basic multilingual plane. Line breaks, supplementary characters in patterns, and oversized matches are reported as unknown across Hive versions. Expressions with unknown results retain candidate partitions, and expression-based drops require a definitive result. Expression complexity and regular-expression work are bounded.

Property predicates support read-only JEXL expressions with comparisons, Boolean operators, conditions, collection membership, regular expressions, and arithmetic. Property values are text, and numbers in them are converted by the rules of JEXL. For example, `10 / 4` is 2 and `flag == true` holds for the text `true`. The filter skips rows with incompatible operands. Use JEXL operators in place of method calls.

Table renames preserve associated statistics, grants, constraints, locks, and write IDs. Schema changes retain statistics for columns whose names and types still match.

Partition exchanges validate table schemas, move individual data locations, clear source column statistics, and inherit destination grants when partition-level privileges are enabled. Shared and archived locations can be separated before an exchange. Partition-name requests support Hive's key-position ordering and default-partition marker.

Partition specs group standard partitions by storage descriptor and return full partition lists for custom locations. Shared specs can be added back with `add_partitions_pspec`.

Transaction replay maps source transaction IDs to target IDs and preserves source write IDs.

Notification messages use Hive's `json-0.2` format and event names. They cover databases, tables, partitions, constraints, column statistics, functions, transactions, inserts, and refresh requests.

Column-statistics aggregation combines scalar values and linearly extrapolates columns with statistics from at least two of the requested partitions. The requested partition order determines the extrapolation. The NDV tuner is available through `metastore.stats.ndv.tuner`. Set `metastore.stats.ndv.densityfunction` to `true` to use Hive’s density estimator for numeric, date, timestamp, and decimal columns.

Statistics responses include stored sketches and histograms when `metastore.stats.fetch.bitvector` and `metastore.stats.fetch.kll` are enabled. Both settings default to `false`.

Compatible Hive HLL and FM bit vectors and Apache DataSketches KLL histograms are merged during aggregation. If the sketches are absent or incompatible, aggregation falls back to scalar estimates and retains any compatible histogram.

Statistics requests honor valid-write-ID snapshots. Table responses expose compliance when Hive does, and statistics requests omit data that falls outside the requested snapshot. Transactional statistics updates use the supplied write ID and snapshot.

The optional live comparison suite checks representative catalog, partition, statistics, and exchange operations against a dedicated Hive metastore. See the development section of the README for setup.

## Reference material

- [Hive 4.1.0 Thrift definition](https://github.com/apache/hive/blob/rel/release-4.1.0/standalone-metastore/metastore-common/src/main/thrift/hive_metastore.thrift)
- [Hive 3.1.3 Thrift definition](https://github.com/apache/hive/blob/rel/release-3.1.3/standalone-metastore/src/main/thrift/hive_metastore.thrift)
- [Hive 4.1.0 metastore handler](https://github.com/apache/hive/blob/rel/release-4.1.0/standalone-metastore/metastore-server/src/main/java/org/apache/hadoop/hive/metastore/HMSHandler.java)
- [Apache Commons JEXL syntax](https://commons.apache.org/proper/commons-jexl/reference/syntax.html)

The checked-in IDL files provide the exact wire definitions used by the generator.
