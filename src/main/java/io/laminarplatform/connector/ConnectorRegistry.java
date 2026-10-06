package io.laminarplatform.connector;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import io.laminarplatform.connector.support.StructuredLog;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class ConnectorRegistry {

    private final ConcurrentMap<String, LaminarConnector> connectors = new ConcurrentHashMap<>();
    private final Set<String> allowed;
    private final boolean airgap;

    public ConnectorRegistry() {
        this("", false);
    }

    /**
     * laminar.connectors.allowed, comma-separated, limits which connector types exist at all. A
     * public demo sets it to DYNAMODB: that connector's clients all point at the sandbox, while the
     * others connect wherever a visitor's target says. Blank allows every type.
     */
    @org.springframework.beans.factory.annotation.Autowired
    public ConnectorRegistry(@org.springframework.beans.factory.annotation.Value("${laminar.connectors.allowed:}") String allowed,
            @org.springframework.beans.factory.annotation.Value("${laminar.deployment.airgap:false}") boolean airgap) {
        this.airgap = airgap;
        this.allowed = java.util.Arrays.stream(StringUtils.split(StringUtils.defaultString(allowed), ','))
                .map(this::normalize).filter(StringUtils::isNotBlank).collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    public void register(String connectorType, LaminarConnector connector) {
        String type = normalize(connectorType);
        if (!allowed.isEmpty() && !allowed.contains(type)) {
            return;
        }
        checkManifest(type, connector);
        connectors.put(type, connector);
    }

    /**
     * Refuses a connector whose capabilities ask for more than its manifest grants, or, in air-gap
     * mode, one with no manifest at all.
     */
    private void checkManifest(String type, LaminarConnector connector) {
        CapabilityManifest declared = connector.capabilityManifest();
        if (declared == null) {
            if (airgap) {
                refuse(type, "no capability manifest declared (required in air-gap mode)");
            }
            return;
        }
        List<String> violations = declared.violationsOf(CapabilityManifest.requestedBy(type, connector.declareCapabilities()));
        if (!violations.isEmpty()) {
            refuse(type, "requests permissions its manifest does not declare: " + violations);
        }
    }

    /**
     * Air-gap: a bundle's checksummed manifest bounds what the registered connector of that type may
     * declare. A connector declaring more is removed and the bundle refused.
     */
    public void enforceBundledManifest(CapabilityManifest bundled) {
        String type = normalize(bundled.connectorType());
        LaminarConnector connector = connectors.get(type);
        if (connector == null) {
            return;
        }
        CapabilityManifest declared = connector.capabilityManifest();
        List<String> violations = declared == null ? List.of("no capability manifest declared") : bundled.violationsOf(declared);
        if (!violations.isEmpty()) {
            connectors.remove(type);
            refuse(type, "declares permissions its bundled manifest does not grant: " + violations);
        }
    }

    private void refuse(String type, String reason) {
        log.error(StructuredLog.of("event", "connector_manifest_violation", "connectorType", type, "reason", reason));
        throw new ConnectorManifestViolationException("Connector " + type + " refused: " + reason);
    }

    public LaminarConnector get(String connectorType) {
        return find(connectorType)
                .orElseThrow(() -> new ConnectorNotFoundException(
                        "No connector registered for connectorType " + connectorType));
    }

    public Optional<LaminarConnector> find(String connectorType) {
        return Optional.ofNullable(connectors.get(normalize(connectorType)));
    }

    public List<String> registeredTypes() {
        return List.copyOf(connectors.keySet());
    }

    private String normalize(String connectorType) {
        return StringUtils.upperCase(StringUtils.trim(connectorType));
    }
}
