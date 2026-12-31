# laminar-connector

A Java library of database and storage connectors for moving data between systems: export a table from one store, import it into another, copy it directly, and check that the two sides match.

Every connector implements the same small interface. You hand it a **work unit** that names one table, two targets and one operation, and it hands back a **result** with an outcome plus metrics (ops issued, bytes moved, p50 and p99 latency, throttle signals). That uniform shape lets a scheduler or a script drive a migration across many engines the same way.

Direct copies are **adaptive**: writes go through a pump whose concurrency is set by a pluggable rate controller. Throttled items are retried with backoff, and every batch is reported back so the controller can speed up or back off.

These connectors come from [Laminar](https://purelaminar.com), an adaptive data-movement platform.

Pre-Print Research paper: https://www.papermark.com/view/cmxind3nv0003ju07jmgk6si2

## Supported engines

Amazon DynamoDB, Amazon S3, Amazon EBS, PostgreSQL, MySQL, Oracle, MongoDB, Cassandra, Redis, Azure Cosmos DB and Google Bigtable.

An operation a connector doesn't support returns `WorkUnitOutcome.FAILED` with a `failureReason`. It never throws.

Exports are staged in an S3 bucket you configure, under `<engine>/<operationId>/<table>`, and imports read them back from there. Validation compares the source and destination; for databases it compares row or item counts.

## Requirements

- JDK 17+
- For export/import, the engine's own dump tools on `PATH` (e.g. `pg_dump`/`psql`, `mysqldump`/`mysql`, `mongodump`/`mongorestore`)
- An S3 staging bucket for export/import
- Docker, only to run the integration tests

## Build

There's no published artifact yet. Build from source:

```sh
./gradlew build                          # compile + full test suite (needs Docker)
./gradlew test -PexcludeTestcontainers   # unit tests only, no Docker
./gradlew publishToMavenLocal            # installs both artifacts below, version 0.2.0
```

| Artifact | What it is |
|---|---|
| `io.laminarplatform:laminar-connector-api` | The interface and the types it uses. No Spring, no database drivers. All you need to write a connector |
| `io.laminarplatform:laminar-connector` | The connectors listed above, built on that interface |

## Core concepts

| Type | Package | What it is |
|---|---|---|
| `LaminarConnector` | `connector` | The interface every connector implements. |
| `WorkUnit` | `connector.spi` | One unit of work: `type` (`EXPORT`, `IMPORT`, `VALIDATE`, `COPY`, `REMEDIATE`, `RIGHTSIZE`, `BOOTSTRAP`), `tableName`, `operationId`, `sourceConnectionRef`, `destConnectionRef`, and for remediation an `action`. |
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

// Use the bundled Secrets Manager or Vault resolver, or any lambda.
CredentialResolver<PostgreSQLCredentials> credentials =
        ref -> new PostgreSQLCredentials(System.getenv("PGUSER"), System.getenv("PGPASSWORD"));

AwsClientProvider aws = new AwsClientProvider(
        DefaultCredentialsProvider.create(), DefaultCredentialsProvider.create(),
        "my-staging-bucket", "us-east-1");

ObjectMapper json = new ObjectMapper().registerModule(new JavaTimeModule()).registerModule(new Jdk8Module());
ConnectorProcessSupervisor supervisor = new ConnectorProcessSupervisor(
        new ConnectorSandbox("512M", "200%"), json, "/tmp", "my-staging-bucket", "us-east-1");

ConnectorRegistry registry = new ConnectorRegistry();
FeatureFlags flags = (flag, subject) -> false;
registry.register("POSTGRESQL",
        new PostgreSQLConnector(targets, credentials, aws, registry, flags, supervisor));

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

`TargetRegistry` is provided with no tenant scoping. Replace it with `new TargetRegistry(currentTenantSupplier)` to make each tenant see only its own targets.

| Property | Default | Meaning |
|---|---|---|
| `laminar.aws.staging-bucket` / `staging-region` | none | S3 bucket where exports are staged |
| `laminar.aws.dynamodb-endpoint` | AWS | Point DynamoDB clients elsewhere, e.g. DynamoDB Local |
| `laminar.vault.enabled` | `false` | `false` resolves credentials from AWS Secrets Manager; `true` from HashiCorp Vault |
| `laminar.vault.kv-backend` | `secret` | Vault KV mount |
| `laminar.connectors.allowed` | all | Comma-separated type keys to register; others are skipped |

## Target configuration

| Engine | `connectionConfig` keys |
|---|---|
| PostgreSQL | `host`, `port` (5432), `database`, `sslMode` (`verify-full`) |
| MySQL | `host`, `port`, `database`, `sslMode`, `enabledTlsProtocols` |
| MongoDB | `host`, `port`, `database`, `authSource`, `tls` |
| Oracle | `host`, `port`, `serviceName`, `protocol` |
| Cassandra | `contactPoint`, `port`, `localDatacenter`, `dataDirectory`, `tls` |
| Redis | `host`, `port`, `tls`, `rdbFilePath` |
| S3 | `bucket`, `region` |
| EBS | `volumeId`, `region` |
| Cosmos DB | `endpoint`, `database`, `partitionKeyPath` |
| Bigtable | `projectId`, `instanceId`, `appProfileId`, `emulatorHost`, `emulatorPort` |
| DynamoDB | none. The table name comes from the work unit and the region from the AWS client. |

Bundled credential resolvers read a secret with `username` and `password` fields. Secrets Manager reads the secret named by `credentialRef`. Vault reads that path under the KV mount.

## Adaptive copy

For `COPY`, the connector reads the source in key order and pushes batches through `AdaptiveBatchPump`:

1. It calls `rateController.onSourceDescribed(itemCount, sizeBytes)` once, so the controller can size its first guess.
2. It keeps at most `rateController.concurrency()` batches in flight.
3. After every batch it reports `onOp(new OpSample(items, latencyMs, throttled))`. Throttled items are retried with backoff.
4. It passes the last key written to the `cursorListener`, so a crashed copy can restart with `resumeAfter` instead of starting over.

Implement `RateController` to supply your own control policy, or use `RateController.fixed(n)` for constant concurrency.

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
            // case VALIDATE -> set sourceCount and destCount
            default -> WorkUnitResult.unsupported("ACME_DB", unit);
        };
    }
}
```

For `ITEM_COPY`, Laminar sends each table a `COPY` work unit and then a `VALIDATE`. For `EXPORT_IMPORT` it sends
`EXPORT`, `IMPORT` and `VALIDATE`. Return `FAILED` with a `failureReason` for anything you did not do.

**Running it in Laminar.** Laminar runs on this same API, so a connector built against it can be installed from
Laminar's marketplace once the operator has reviewed and signed it. Ship one jar with your own libraries inside
and `laminar-connector-api` left out. Laminar calls only the constructor, which may take the two types shown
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
- For subprocess isolation, implement `subprocess.ConnectorSubprocessWorker` and run it through `ConnectorProcessSupervisor`. This runs connector code in a separate, memory- and CPU-limited JVM, and credentials reach it only through the environment. See `PostgreSQLSubprocessWorker`.

To test against real infrastructure, extend `ConnectorTestHarness` (in the test sources) and tag the test `@Tag("testcontainers")`.

## Contributing

Issues and pull requests are welcome. Before opening a PR, run `./gradlew build`. The build compiles with `-Xlint:all -Werror`, so warnings fail it.

## License

Apache License 2.0. See [LICENSE](LICENSE).
