# Hive Metastore features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

## Browse metadata

- Look up catalogs, databases, tables and partitions through a typed Thrift client.
- Read column statistics, constraints, functions and schema information.

## Coordinate writes

- Manage transactions, locks and write IDs for warehouse operations.
- Track compaction requests, notifications and replication metadata.

## Deploy a metastore

- Run a standalone or embedded server with local or WebHDFS warehouse storage.
- Choose binary or compact Thrift and configure TLS and per-method authorization.

[Look up a table](GUIDE.md#look-up-a-table) · [Embedded server](GUIDE.md#embedded-server) · [Deployment guide](docs/deployment.md)
