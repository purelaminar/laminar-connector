# laminar-connector

A Java library of database and storage connectors for moving data between systems: export a table from one store, import it into another, copy it directly, and check that the two sides match.

Every connector implements the same small interface. You hand it a **work unit** that names one table, two targets and one operation, and it hands back a **result** with an outcome plus metrics (ops issued, bytes moved, p50 and p99 latency, throttle signals). That uniform shape lets a scheduler or a script drive a migration across many engines the same way.

Direct copies are **adaptive**: writes go through a pump whose concurrency is set by a pluggable rate controller. Throttled items are retried with backoff, and every batch is reported back so the controller can speed up or back off.

These connectors come from [Laminar](https://purelaminar.com), an adaptive data-movement platform.

Pre-Print Research paper: https://www.papermark.com/view/cmxind3nv0003ju07jmgk6si2

## Supported engines

Amazon DynamoDB, Amazon S3, Amazon EBS, PostgreSQL, MySQL, Oracle, MongoDB, Cassandra, Redis, Azure Cosmos DB and Google Bigtable.

| Engine | Moves data by |
|---|---|
| PostgreSQL, MySQL, MongoDB, DynamoDB | Direct copy, export and import, or live sync |
| Oracle, Cassandra, Redis | Direct copy or live sync |
| Cosmos DB, Bigtable | Export and import, or live sync |
| S3, EBS | Export and import |

- **SQL databases and DynamoDB:** the destination table must already exist. MongoDB creates its collection.
- **Oracle:** table names are matched exactly, so usually upper case.
- **Cassandra:** counter tables and static columns are refused.
- **Redis:** the table name is a key prefix, or `*` for every key. Redis Cluster is refused.

An operation a connector doesn't support returns `WorkUnitOutcome.FAILED` with a `failureReason`. It never throws.

### Export and import

Exports go through an S3 bucket you configure with `laminar.aws.staging-bucket` and `laminar.aws.staging-region`. Without one, the connectors that can also copy directly offer only that.

- **PostgreSQL, MySQL, MongoDB, Bigtable, Cosmos DB:** `<engine>/<operationId>/<table>.gz` holds the table's values, written and read through the driver. It never contains commands, so importing one cannot run anything. It appears only once the export is complete, up to 160 GB compressed. Definitions such as indexes are not included.
- **DynamoDB:** AWS's own export and import; each work unit ends when AWS has finished. The source needs point-in-time recovery, and the destination table must not exist: the import creates it, with the same key and global indexes. A table with local indexes is refused. The targets' roles need access to `dynamodb/<tenant id>/*` in the bucket. Tested against a mocked AWS only.
- **EBS:** a snapshot per operation, copied to the destination's region. An import or validation looks up its own operation's snapshot by description. Each work unit ends when AWS has finished, however long that takes, or when it is cancelled. Tested against a mocked AWS only.
- Importing PostgreSQL, MySQL or MongoDB data twice skips rows whose key is already there.
- Nothing deletes the files. They hold your data, so give the bucket a lifecycle rule, and let only this service and those roles write to it.

### Live sync

PostgreSQL 13, MySQL 8.0, MongoDB 6.0 or Redis 6, or later, Oracle, DynamoDB, Cassandra, Cosmos DB or Bigtable. The source stays in use while its tables are copied; writes stop only for the cutover. Run these
work units with the same `operationId`, and `tableNames` set to every table:

1. `SYNC_START` checks both sides and makes the source keep its changes. It waits for transactions open on the source.
   MySQL, MongoDB, DynamoDB, Oracle and Cosmos DB do not remember how far the sync is, so `DispatchParams.cursorListener` is told. Save the latest cursor, and give it
   back as `resumeAfter` to every later `SYNC` and `SYNC_CUTOVER`, which report newer ones.
2. `COPY`, once for each table, with `tableName` as well.
3. `SYNC` applies the changes until `RateController.cancelled()` is true. It can be stopped or killed, and run again, at any
   time. `DispatchParams.syncListener` is told how many bytes of log it is behind, or for
   MongoDB, DynamoDB, Oracle, Cassandra, Redis, Cosmos DB and Bigtable how many seconds, and how many bytes the source is keeping.
4. Stop the writes, and the `SYNC`. Then `SYNC_CUTOVER` applies what is left and sets the destination's sequences or `AUTO_INCREMENT`. It fails if it
   sees the source still being written to; run it again after stopping the writes. It cannot see a write that comes later.
5. `VALIDATE` each table, then `SYNC_STOP`.

A lost connection is retried for 10 minutes.

#### PostgreSQL

**Always run `SYNC_STOP`, also for a sync you give up.** Until then the source keeps every change that is not yet applied, which
can fill its disk. `max_slot_wal_keep_size` on the source limits that; if the limit is reached, the sync has to start over.

- **Source:** `wal_level=logical`, and a login that has replication rights, owns the tables and may create a publication.
- **Destination:** the same tables, empty, with the same columns and primary keys. Remove or disable triggers and foreign keys until after the cutover.
- **Refused:** a table with no primary key, or with a generated column outside it.
- **Not followed:** a change to a table's structure stops the sync with a `failureReason`. Attaching, detaching, dropping or truncating a single partition is not noticed, so avoid it.

#### MySQL

**The source must keep its binary logs for longer than the copy, or any time the sync is stopped.** See `binlog_expire_logs_seconds`.
If a log that is still needed is gone, the sync has to start over. `SYNC_STOP` has nothing to do, and the bytes kept are always 0.

- **Source settings:** `log_bin=ON`, `binlog_format=ROW`, `binlog_row_image=FULL`, `binlog_row_value_options` empty,
  `binlog_transaction_compression=OFF`, `log_slave_updates=ON`, and no `binlog_do_db` or `binlog_ignore_db`. MariaDB is refused.
- **Source login:** `SELECT` and `LOCK TABLES` on the database, `REPLICATION SLAVE` and `REPLICATION CLIENT`.
- **Destination:** the same tables, empty, with the same columns, collations and primary keys, and no triggers or foreign keys until
  after the cutover. The login needs all rights on its database; without `TRIGGER` it cannot see triggers.
- **Writes wait for a moment** at the start and at the cutover, while the tables are locked for reading. Getting the lock is given
  up after 3 seconds: the start tries again for 10 minutes, and the cutover fails.
- **Refused:** a table that has no primary key, is not InnoDB, has a generated or invisible column, or has a foreign key with
  `CASCADE` or `SET NULL` on the source, because MySQL does not log what those change.
- **Has to start over:** after a change to a table's structure, a rename, a dropped partition, an XA transaction, a session that
  writes with other log settings, or a failover to another server. `TRUNCATE TABLE` is followed.
- Tested with MySQL 8.0 and 8.4, not with hosted ones such as Amazon RDS or Aurora.

#### MongoDB

**The source must keep its oplog for longer than the copy, or any time the sync is stopped.** If a change that is still needed is
gone, the sync has to start over. `SYNC_STOP` has nothing to do, and the bytes kept are always 0.

- **Source:** a replica set, which can have one member, and a login with the `read` role. Sharded clusters are refused.
- **Destination:** the collections must be empty or not exist. The login needs the `readWrite` role. A unique or expiring index is refused if
  the source does not have it too. Indexes are not copied; create the others before or after the cutover.
- **Both hosts must be the primary** at the start. If an election makes another member the primary, the sync stops writing, or
  cannot cut over, until the configured host is primary again.
- **Refused:** views, time series and capped collections, and a collection with another collation on the destination.
- **Has to start over:** after a collection is dropped or renamed, or replaced with `$out`.
- **The cutover cannot see a transaction that is still open** on the source. It watches for changes for 2 seconds, and then it is up
  to you that nothing writes any more. MongoDB ends a transaction after 60 seconds, unless it is set up otherwise.
- Tested with MongoDB 6.0 and 8.0, not with Atlas. Amazon DocumentDB and Azure Cosmos DB cannot be the source.

#### DynamoDB

**AWS keeps changes for 24 hours.** The copy, or any time the sync is stopped, has to be shorter than that, or the sync has to
start over. `SYNC_STOP` has nothing to do, and the bytes kept are always 0.

- **Source:** each table needs a stream with the view type `NEW_IMAGE` or `NEW_AND_OLD_IMAGES`. The sync does not turn it on. No more than
  one other consumer should read it, as AWS allows two for each shard.
- **Destination:** the same tables, empty, with the same primary key. Turn on Time to Live there only after the cutover: items
  that it deletes are missing in the comparison.
- **Permissions on the source:** `dynamodb:DescribeTable` and `Scan` on the tables, `DescribeStream`, `GetShardIterator` and `GetRecords` on their
  streams. **On the destination:** `DescribeTable`, `Scan` and `BatchWriteItem`.
- **The copy uses consistent reads,** at twice the usual read cost.
- **The cutover compares the contents of the tables,** because AWS does not say whether a stream was read up to its end. So it takes as long
  as reading both sides in full, at twice the usual read cost, and writes have to stay stopped. It fails if an item differs.
- **Has to start over:** after a source table is deleted and created again, or its stream is turned off.
- Tested with DynamoDB Local and a simulated stream with splits, not with AWS.

#### Oracle

**The source must keep its archived redo logs for longer than the copy, or any time the sync is stopped, and longer than its longest
transaction.** If a log that is still needed is gone, the sync has to start over. `SYNC_STOP` has nothing to do, and the bytes kept are always 0.

- **Source database:** `ARCHIVELOG` mode, which needs a restart to turn on, and `ALTER DATABASE ADD SUPPLEMENTAL LOG DATA`.
- **Each source table:** `ALTER TABLE … ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS`, and no `NOLOGGING`.
- **Source login:** `LOGMINING`, `SELECT ANY TRANSACTION`, `EXECUTE` on `DBMS_LOGMNR`, `SELECT` on `V_$LOGMNR_CONTENTS`, `V_$DATABASE`,
  `GV_$LOCKED_OBJECT` and `GV_$TRANSACTION`, and if it does not own the tables `SELECT` and `FLASHBACK` on them.
- **Destination:** the same tables, empty, with the same columns and primary keys, and no triggers, foreign keys or deferrable constraints
  until after the cutover. Identity columns must be `GENERATED BY DEFAULT`, and the cutover continues their numbers, with a gap.
- **Sequences that are not part of an identity column are not touched.** Set them on the destination after the cutover.
- **Refused:** a table that has no primary key, is index-organized, clustered or temporary, or has a virtual or invisible column; names of
  tables, schemas and key columns that are not plain upper case; and types other than numbers, text, dates, timestamps, intervals, `RAW`, `CLOB` and `BLOB`.
- **Has to start over:** after a change to a table's structure or to one of its partitions. `TRUNCATE TABLE` is followed.
- **Changes arrive about 2 seconds late,** and the cutover takes at least 5 seconds, as part of the log is read twice.
- Tested with Oracle 23ai Free, not with 19c, RAC, Data Guard or hosted ones such as Amazon RDS.

#### Cassandra

**The sync reads both sides in full, over and over,** and writes what differs, as Cassandra keeps its log of changes only in files on its
nodes. It rests for as long as each pass took. So how far it is behind, and how long the cutover takes, depend on the size of the
tables: the cutover needs at least two passes while writes are stopped. On a laptop, a pass took about 3 seconds for 500,000 small rows.

- **It never has to start over,** however long it was stopped. `SYNC_STOP` has nothing to do, and the bytes kept are always 0.
- **Source:** a login with `SELECT` on the tables. `localDatacenter` must be the one your application writes to.
- **Destination:** the same tables, empty, with the same columns and primary keys, and a login with `SELECT` and `MODIFY`.
  **Nothing else may write to them:** rows that the source does not have are deleted.
- **Both sides** need the `Murmur3Partitioner`, which is the default. Their clocks must be right.
- **Refused:** tables with counters or static columns.
- **Write times and expiry are kept,** except in collections that are not frozen: these get the time of the sync, and do not expire.
- After a column is added on the source, add it on the destination and the sync goes on. `TRUNCATE` and `DELETE` are followed.
- Tested with one node of Cassandra 4.1 and 5.0, not with a cluster, Amazon Keyspaces or ScyllaDB.

#### Redis

The source pushes the name of every key that changes, as it does for clients that cache values (`CLIENT TRACKING`), and the key is then copied
whole. What changed without a connection is not known, so each `SYNC`, lost connection and `SYNC_CUTOVER` starts by comparing all keys.

- **It never has to start over,** however long it was stopped. `SYNC_STOP` has nothing to do, and the bytes kept are always 0.
- **`tableNames` are key prefixes, or `*` for every key.** None may begin with another.
- **Source:** Redis 6 or later, with `CLIENT`, `DUMP`, `PTTL`, `SCAN`, `EXISTS`, `INFO` and `PING` allowed.
- **Destination:** the same version or a later one, without keys for these prefixes. **Nothing else may write to them:** keys that the source
  does not have are deleted.
- **Large values that change often are costly:** one new list element copies the whole list.
- **Expiry is kept.** Keys that only expire do not stop a cutover.
- Redis Cluster is refused. Tested with Redis 6.2 and 7, not with Valkey or hosted ones such as Amazon ElastiCache.

#### Cosmos DB

For the NoSQL API. Changes come from the change feed that every container has. **It does not tell of deletions:** items deleted on the source
stay on the destination until the cutover, which compares the keys of both sides and deletes them.

- **It never has to start over,** however long it was stopped. Without a cursor, or if a container was created again, all items are read again.
  `SYNC_STOP` has nothing to do, and the bytes kept are always 0.
- **Source:** nothing to turn on. Reading uses its request units.
- **Destination:** the same containers, empty, with the same partition key paths and without unique keys. **Nothing else may write to them:**
  items that the source does not have are deleted.
- **The cutover's time depends on the number of items,** as it reads every key on both sides. It needs 8 bytes of memory for each item of the source.
- **Time to live starts again** when an item is written to the destination. Items that expire during the cutover make the row counts differ.
- Indexing policies, stored procedures, triggers and the like are not copied.
- Tested with Microsoft's emulator only, not with a real account, several write regions or direct connections.

#### Bigtable

**The sync reads both sides in full, over and over,** and writes the rows that differ. It rests for as long as each pass took. So how far it is
behind, and how long the cutover takes, depend on the size of the tables: the cutover needs at least two passes while writes are stopped.
Change streams are not used, and need not be turned on.

- **It never has to start over,** however long it was stopped. `SYNC_STOP` has nothing to do, and the bytes kept are always 0.
- **Destination:** the same tables, empty, with the same column families and garbage collection rules. **Nothing else may write to them:** rows
  that the source does not have are deleted.
- **Both sides:** use an app profile with single-cluster routing. With another, a read may not see the last writes.
- Cells keep their timestamps. All versions are copied that the source has not collected yet.
- Rows with 100,000 cells or more, and aggregate column families, cannot be written.
- Tested with Google's emulator only, not with a real instance.

## Validation

A `VALIDATE` work unit compares row or item counts, which is quick but misses a row whose contents changed. Set `checksum(true)` on it to read both sides in full and compare every value. `itemsDiffering` is then 0 if they match, and otherwise a lower bound on how many items differ; it is `null` when only counts were compared.

- Run it once writes have stopped. Anything written meanwhile shows up as a difference.
- It reads everything: on DynamoDB with consistent reads, at twice the usual read cost.
- Values are compared as the same engine returns them, so both sides need the same column types.
- Not compared: Cassandra write times and expiry, and when a Redis key expires (only whether it does).
- S3 compares one object. EBS cannot do it; `CapabilitySet.supportsChecksum` tells you which connectors can.

## Requirements

- JDK 17+
- An S3 staging bucket for export/import
- Docker, only to run the integration tests

## Build

There's no published artifact yet. Build from source:

```sh
./gradlew build                          # compile + full test suite (needs Docker)
./gradlew test -PexcludeTestcontainers   # unit tests only, no Docker
./gradlew publishToMavenLocal            # installs both artifacts below, version 0.4.0
```

| Artifact | What it is |
|---|---|
| `io.laminarplatform:laminar-connector-api` | The interface and the types it uses. No Spring, no database drivers. All you need to write a connector |
| `io.laminarplatform:laminar-connector` | The connectors listed above, built on that interface |

## Core concepts

| Type | Package | What it is |
|---|---|---|
| `LaminarConnector` | `connector` | The interface every connector implements. |
| `WorkUnit` | `connector.spi` | One unit of work: `type` (`EXPORT`, `IMPORT`, `VALIDATE`, `COPY`, `REMEDIATE`, `RIGHTSIZE`, `BOOTSTRAP`, and the `SYNC_` types), `tableName`, or `tableNames` for a live sync, `operationId`, `sourceConnectionRef`, `destConnectionRef`, for remediation an `action`, and for validation `checksum`. |
| `DispatchParams` | `connector` | How to run it: `concurrency`, `issueRateOpsPerSec`, `leaseTimeout`, and for `COPY` a `rateController` plus an optional `resumeAfter` cursor and `cursorListener` for checkpointing. |
| `WorkUnitResult` | `connector` | `outcome` (`SUCCESS`, `FAILED`, `THROTTLED`, `LEASE_EXPIRED`), counts, latencies, `throttleSignalReceived`, `failureReason`. |
| `Target` / `TargetRegistry` | `connector.spi` | A named endpoint: `connectorType`, a `connectionConfig` map and a `credentialRef`. Work units refer to targets by id. |
| `CredentialResolver<C>` | `connector` | Turns a `credentialRef` into engine credentials. |
| `ConnectorRegistry` | `connector` | Looks up a connector by type key. Can be restricted to an allow-list. |
| `RateController` | `connector` | Supplies copy concurrency and receives an `OpSample` (items, latency, throttled) after each batch. `RateController.fixed(n)` gives a constant. |
| `AdaptiveBatchPump`, `JdbcCopy` | `connector` | Building blocks for adaptive copy, including keyset-paginated JDBC reads with resumable cursors. |

## Usage

### Plain Java

```java
TargetRegistry targets = new TargetRegistry();
targets.register(Target.builder()
        .targetId("orders-src")
        .connectorType("POSTGRESQL")
        .connectionConfig(Map.of("host", "src.db.internal", "port", "5432", "database", "shop"))
        .credentialRef("prod/orders-src")
        .build());
targets.register(Target.builder()
        .targetId("orders-dst")
        .connectorType("POSTGRESQL")
        .connectionConfig(Map.of("host", "dst.db.internal", "port", "5432", "database", "shop"))
        .credentialRef("prod/orders-dst")
        .build());

CredentialResolver<PostgreSQLCredentials> credentials =
        ref -> new PostgreSQLCredentials(System.getenv("PGUSER"), System.getenv("PGPASSWORD"));

ConnectorRegistry registry = new ConnectorRegistry();
registry.register("POSTGRESQL", new PostgreSQLConnector(targets, credentials, registry));

WorkUnit unit = WorkUnit.builder()
        .workUnitId(UUID.randomUUID().toString())
        .operationId("orders-migration")
        .tableName("orders")
        .type(WorkUnitType.COPY)
        .sourceConnectionRef("orders-src")
        .destConnectionRef("orders-dst")
        .status(WorkUnitStatus.PENDING)
        .build();

WorkUnitResult result = registry.get("POSTGRESQL").execute(unit, DispatchParams.builder()
        .concurrency(8)
        .leaseTimeout(Duration.ofMinutes(30))
        .rateController(RateController.fixed(8))
        .build());

System.out.println(result.getOutcome() + " " + result.getOpsCompleted() + " rows");
```

### Spring

Connectors are ordinary Spring `@Component`s. They only need `spring-context`, not Spring Boot. Component-scan `io.laminarplatform.connector` and each connector registers itself with `ConnectorRegistry` on startup. You supply these beans:

- `AwsCredentialsProvider` beans named `sourceAwsCredentials` and `destinationAwsCredentials`
- `FeatureFlags`
- `ObjectMapper`
- `VaultTemplate`, only if a secret is read from Vault

`TargetRegistry` is provided with no tenant scoping. Replace it with `new TargetRegistry(currentTenantSupplier)` to make each tenant see only its own targets.

| Property | Default | Meaning |
|---|---|---|
| `laminar.aws.staging-bucket` / `staging-region` | none | S3 bucket where exports are staged |
| `laminar.aws.dynamodb-endpoint` | AWS | Point DynamoDB clients elsewhere, e.g. DynamoDB Local |
| `laminar.aws.tenant-role-required` | `false` | `true` refuses an AWS target that has no `roleArn` |
| `laminar.vault.enabled` | `false` | `false` resolves credentials from AWS Secrets Manager; `true` from HashiCorp Vault. PostgreSQL ignores it and uses Vault for each credential the `vault-credential-resolver` feature flag is on for |
| `laminar.vault.kv-backend` | `secret` | Vault KV mount |
| `laminar.connectors.allowed` | all | Comma-separated type keys to register; others are skipped |

## Target configuration

| Engine | `connectionConfig` keys |
|---|---|
| PostgreSQL | `host`, `port` (5432), `database`, `sslMode` (`verify-full`) |
| MySQL | `host`, `port`, `database`, `sslMode`, `enabledTlsProtocols` |
| MongoDB | `host`, `port`, `database`, `authSource`, `tls` |
| Oracle | `host`, `port` (1521), `serviceName`, `protocol` (`tcps`, or `tcp` for no TLS) |
| Cassandra | `contactPoint`, `port` (9042), `localDatacenter`, `keyspace`, `tls` (on unless `false`) |
| Redis | `host`, `port` (6379), `database` (0), `tls` (on unless `false`) |
| S3 | `bucket`, `region`, `roleArn` |
| EBS | `volumeId`, `region`, `roleArn` |
| Cosmos DB | `endpoint`, `database`, `partitionKeyPath` (`/id`, for imports only), `gatewayMode` (`true` if only the endpoint's own port can be reached) |
| Bigtable | `projectId`, `instanceId`, `appProfileId`, `emulatorHost`, `emulatorPort` |
| DynamoDB | `region`, `roleArn`. A work unit can also name a region, such as `us-east-1`, in place of a target. |

`roleArn` is a role to assume in the account that owns the resource, with the target's tenant id as the external id. Without it the connector uses its own AWS credentials.

Under Spring, `CredentialConfig` provides a credential resolver for every engine. It reads the secret named by `credentialRef` from Secrets Manager, or that path under the Vault KV mount, and expects a JSON object with `username` and `password` (`serviceAccountJson` for Bigtable, `accountKey` for Cosmos DB; Redis may leave out `username`). To resolve one another way, declare your own resolver as `@Primary`.

## Adaptive copy

For `COPY`, the connector reads the source in key order and pushes batches through `AdaptiveBatchPump`:

1. It calls `rateController.onSourceDescribed(itemCount, sizeBytes)` once, so the controller can size its first guess.
2. It keeps at most `rateController.concurrency()` batches in flight.
3. After every batch it reports `onOp(new OpSample(items, latencyMs, throttled))`. Throttled items are retried with backoff.
4. It passes the last key written to the `cursorListener`, so a crashed copy can restart with `resumeAfter` instead of starting over.

Implement `RateController` to supply your own control policy, or use `RateController.fixed(n)` for constant concurrency.

## Running a connector in its own process

`IsolatedConnector` wraps another connector and runs each work unit in a new Java process. A crash or a memory leak then fails that work unit and nothing else.

```java
LaminarConnector postgres = new IsolatedConnector(
        new IsolatedConnector.Code(PostgreSQLConnector.class.getName(), null), // or a class name and its jar
        targets, credentials, new IsolatedConnector.Limits("512m", true, Duration.ofHours(24), Duration.ofMinutes(30), List.of()));
```

- **What the process gets:** the work unit, its source and destination targets, their logins (over stdin, never the environment or the command line), and `PATH`-like variables. Not the rest of the environment, and no other target.
- **Direct copies work as usual.** The rate controller stays in your process and steers the copy from there.
- **The sandbox**, the second argument of `Limits`, contains hostile code. Linux's Landlock then refuses the process every file but Java's, its own code, system libraries and certificates, and an empty directory; also your process's memory and environment. It needs Linux 6.2 or later and util-linux's `setpriv` with `--landlock-access` (Debian 13 and Alpine's `setpriv` package have it). Where it cannot work, nothing is run; pass `false` to do without, as on macOS.
- **Hostile code can still** misuse the logins and data it was given, use the network, which includes a cloud's metadata service, and kill your process.
- **A process that hangs is killed**, and its work unit fails. The third and fourth arguments are how long it may go without reporting a batch: before its first, and after that. Only a copy reports batches, so the third is also all the time a validation has.
- **Cancelling:** once `rateController.cancelled()` returns true the process is killed. Without isolation a copy stops at its next batch instead, unless the database has stopped answering.
- The last argument is a command to put in front, such as `nice`.
- **Which connectors:** any whose public constructor takes only a `TargetRegistry`, a `CredentialResolver` and a `ConnectorRegistry`. That is PostgreSQL, MySQL, MongoDB, Oracle, Cassandra and Redis, for direct copy and live sync, and your own.
- **Cost:** starting Java, up to a second or two for each work unit, and up to the heap limit plus Java's own overhead in memory for each one running.
- `healthCheck()` and `readTelemetry()` report nothing, because no process is left running to ask.

## Writing a connector

Depend on `laminar-connector-api` and implement two methods:

```java
package com.acme;

import java.util.List;
import java.util.Map;

import io.laminarplatform.connector.*;
import io.laminarplatform.connector.spi.*;

public class AcmeConnector implements LaminarConnector {

    private final TargetRegistry targets;
    private final CredentialResolver<Map<String, Object>> credentials;

    public AcmeConnector(TargetRegistry targets, CredentialResolver<Map<String, Object>> credentials) {
        this.targets = targets;
        this.credentials = credentials;
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .migrationModes(List.of(MigrationMode.ITEM_COPY))
                .supportedProbeShapes(List.of())
                .maxConcurrentOps(10)
                .build();
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        Target source = targets.require(unit.getSourceConnectionRef());
        Map<String, Object> login = credentials.resolve(source.getCredentialRef());
        return switch (unit.getType()) {
            // case COPY -> copy the table; AdaptiveBatchPump writes the batches at the speed params asks for
            // case VALIDATE -> set sourceCount and destCount; if unit.isChecksum(), return
            //                  WorkUnitResult.compared with a ContentDigest of each side
            default -> WorkUnitResult.unsupported("ACME_DB", unit);
        };
    }
}
```

For `ITEM_COPY`, Laminar sends each table a `COPY` work unit and then a `VALIDATE`. For `EXPORT_IMPORT` it sends
`EXPORT`, `IMPORT` and `VALIDATE`. Declare `supportsChecksum(true)` only if you handle `checksum`. Return `FAILED` with a `failureReason` for anything you did not do.

**Running it in Laminar.** Laminar runs on this same API, so a connector built against it can be installed from
Laminar's marketplace once the operator has reviewed and signed it. Ship one jar with your own libraries inside
and `laminar-connector-api` left out. Laminar runs it with `IsolatedConnector`, so nothing it keeps in memory lasts from one work unit to the next. Laminar calls only the constructor, which may take the two types shown
above, then `declareCapabilities()` and `execute()`. Describe the connector in the jar's manifest:

| Attribute | Example |
|---|---|
| `Laminar-Connector-Type` | `ACME_DB` |
| `Laminar-Connector-Class` | `com.acme.AcmeConnector` |
| `Implementation-Vendor` | `Acme` |
| `Implementation-Version` | `1.0` |

The other methods are optional. Laminar does not call them; they are for programs that use this library directly:

- `readTelemetry()`, `queryJobStatus(jobId)` and `healthCheck()` report on a running connector.
- `capabilityManifest()` is the permission set it is allowed to use. `ConnectorRegistry.register` rejects a connector whose capabilities exceed its manifest.

To test against real infrastructure, extend `ConnectorTestHarness` (in the test sources) and tag the test `@Tag("testcontainers")`.

## Contributing

Issues and pull requests are welcome. Before opening a PR, run `./gradlew build`. The build compiles with `-Xlint:all -Werror`, so warnings fail it. It also refuses a time limit, size or thread count typed straight into a call: make it a setting if whoever runs the connector may need another value, otherwise a named constant.

## License

Apache License 2.0. See [LICENSE](LICENSE).
