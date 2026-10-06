package io.laminarplatform.connector;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import io.laminarplatform.connector.subprocess.ConnectorOp;

/**
 * What a connector is allowed to do. Declared per connector (in code for built-ins, as
 * {@code <artifact>.manifest.json} in an air-gap bundle) and compared against what the connector
 * actually asks for: {@link #requestedBy} at load, and each subprocess IPC op at run time.
 * Missing JSON fields deserialize to empty sets / 0, so an incomplete manifest grants nothing.
 */
public record CapabilityManifest(String connectorType, Set<ConnectorOp> ops, Set<ProbeShape> probeShapes,
        Set<String> remediationActions, int maxConcurrentOps) {

    public CapabilityManifest {
        ops = ops == null ? Set.of() : Set.copyOf(ops);
        probeShapes = probeShapes == null ? Set.of() : Set.copyOf(probeShapes);
        remediationActions = remediationActions == null ? Set.of() : Set.copyOf(remediationActions);
    }

    /** The permissions a connector requests by registering as connectorType with these capabilities. */
    public static CapabilityManifest requestedBy(String connectorType, CapabilitySet capabilities) {
        Set<ConnectorOp> ops = EnumSet.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK);
        if (capabilities.isSupportsOutOfBandTelemetry()) {
            ops.add(ConnectorOp.READ_TELEMETRY); // TelemetryPoller only polls connectors that advertise it
        }
        return new CapabilityManifest(connectorType, ops,
                capabilities.getSupportedProbeShapes() == null ? null : Set.copyOf(capabilities.getSupportedProbeShapes()),
                capabilities.getSupportedRemediationActions().stream().map(RemediationAction::getActionName)
                        .collect(Collectors.toSet()),
                capabilities.getMaxConcurrentOps());
    }

    /** Every permission in requested that this manifest does not grant; empty means requested fits. */
    public List<String> violationsOf(CapabilityManifest requested) {
        List<String> violations = new ArrayList<>();
        if (connectorType == null || !connectorType.equalsIgnoreCase(requested.connectorType())) {
            violations.add("connectorType " + requested.connectorType() + " (manifest declares " + connectorType + ")");
        }
        notGranted("op", requested.ops(), ops, violations);
        notGranted("probeShape", requested.probeShapes(), probeShapes, violations);
        notGranted("remediationAction", requested.remediationActions(), remediationActions, violations);
        if (requested.maxConcurrentOps() > maxConcurrentOps) {
            violations.add("maxConcurrentOps " + requested.maxConcurrentOps() + " (manifest declares " + maxConcurrentOps + ")");
        }
        return violations;
    }

    private static <T> void notGranted(String kind, Set<T> requested, Set<T> declared, List<String> violations) {
        requested.stream().filter(r -> !declared.contains(r)).forEach(r -> violations.add(kind + " " + r));
    }
}
