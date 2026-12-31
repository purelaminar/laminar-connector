package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.lang.reflect.Constructor;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.subprocess.ConnectorOp;

class ConnectorCapabilityManifestTest {

    private static LaminarConnector connector(CapabilityManifest manifest, CapabilitySet capabilities) {
        LaminarConnector connector = mock(LaminarConnector.class);
        when(connector.capabilityManifest()).thenReturn(manifest);
        when(connector.declareCapabilities()).thenReturn(capabilities);
        return connector;
    }

    private static CapabilitySet caps(boolean telemetry, List<RemediationAction> remediation, int maxOps) {
        return CapabilitySet.builder().supportsOutOfBandTelemetry(telemetry)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE)).maxConcurrentOps(maxOps)
                .supportedRemediationActions(remediation).build();
    }

    private static final CapabilityManifest NARROW = new CapabilityManifest("ACME",
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK), Set.of(ProbeShape.READ_PROBE), Set.of(), 10);

    @Test
    void connectorWithinItsManifestLoads() {
        ConnectorRegistry registry = new ConnectorRegistry("", true);
        LaminarConnector c = connector(NARROW, caps(false, List.of(), 10));

        registry.register("acme", c);

        assertThat(registry.get("ACME")).isSameAs(c);
    }

    @Test
    void connectorRequestingMoreThanDeclaredIsRefusedAtLoad() {
        ConnectorRegistry registry = new ConnectorRegistry();
        LaminarConnector greedy = connector(NARROW, caps(true,
                List.of(RemediationAction.builder().actionName("DROP_TABLE").tier(ReversibilityTier.TIER_2).build()), 50));

        assertThatThrownBy(() -> registry.register("ACME", greedy))
                .isInstanceOf(ConnectorManifestViolationException.class)
                .hasMessageContaining("op READ_TELEMETRY")
                .hasMessageContaining("remediationAction DROP_TABLE")
                .hasMessageContaining("maxConcurrentOps 50");
        assertThat(registry.find("ACME")).isEmpty();
    }

    @Test
    void manifestForAnotherConnectorTypeIsRefused() {
        assertThatThrownBy(() -> new ConnectorRegistry().register("OTHER", connector(NARROW, caps(false, List.of(), 1))))
                .isInstanceOf(ConnectorManifestViolationException.class)
                .hasMessageContaining("connectorType");
    }

    @Test
    void missingManifestIsRefusedOnlyInAirgapMode() {
        LaminarConnector undeclared = mock(LaminarConnector.class);

        new ConnectorRegistry("", false).register("ACME", undeclared);
        assertThatThrownBy(() -> new ConnectorRegistry("", true).register("ACME", undeclared))
                .isInstanceOf(ConnectorManifestViolationException.class)
                .hasMessageContaining("no capability manifest");
    }

    /** Every built-in loads under the strictest (air-gap) registry, and its manifest is exactly what it requests. */
    @ParameterizedTest
    @ValueSource(strings = {
            "bigtable.BigtableConnector", "cassandra.CassandraConnector", "cosmosdb.CosmosDBConnector",
            "dynamodb.DynamoDBConnector", "ebs.EbsConnector", "mongodb.MongoDBConnector", "mysql.MySQLConnector",
            "oracle.OracleConnector", "postgresql.PostgreSQLConnector", "redis.RedisConnector", "s3.S3Connector" })
    void builtInConnectorLoadsWithAManifestThatPermitsExactlyWhatItRequests(String name) throws Exception {
        Class<?> type = Class.forName("io.laminarplatform.connector." + name);
        Constructor<?> ctor = Arrays.stream(type.getConstructors()).max(Comparator.comparing(Constructor::getParameterCount)).orElseThrow();
        Object[] args = new Object[ctor.getParameterCount()];
        for (int i = 0; i < args.length; i++) {
            args[i] = mock(ctor.getParameterTypes()[i]);
        }
        LaminarConnector connector = (LaminarConnector) ctor.newInstance(args);
        String connectorType = (String) type.getField("CONNECTOR_TYPE").get(null);
        ConnectorRegistry registry = new ConnectorRegistry("", true);

        registry.register(connectorType, connector);

        assertThat(registry.get(connectorType)).isSameAs(connector);
        assertThat(connector.capabilityManifest())
                .isEqualTo(CapabilityManifest.requestedBy(connectorType, connector.declareCapabilities()));
    }
}
