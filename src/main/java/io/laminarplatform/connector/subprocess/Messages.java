package io.laminarplatform.connector.subprocess;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.RateController.OpSample;
import io.laminarplatform.connector.SyncStatus;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.WorkUnit;

/**
 * What an IsolatedConnector and its process say to each other, one JSON object per line. The host sends a
 * Start and then a number whenever a copy's concurrency changes; the process sends Events, the last of which
 * has capabilities, a result or an error.
 */
final class Messages {

    static final ObjectMapper JSON = JsonMapper.builder()
            .disable(StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION) // an error message would quote the logins
            .build().registerModule(new JavaTimeModule()).registerModule(new Jdk8Module())
            .setSerializationInclusion(JsonInclude.Include.NON_NULL);

    private Messages() {
    }

    /** jar is null for a class on the class path. unit is null to ask only what the connector can do. */
    record Start(String className, String jar, Map<String, String> systemProperties, List<Target> targets,
            Map<String, JsonNode> logins, WorkUnit unit, Params params) {
    }

    /** The parts of DispatchParams that are data. controller is null when nothing steers the work unit. */
    record Params(int concurrency, double issueRateOpsPerSec, Duration leaseTimeout, String resumeAfter, Controller controller) {
    }

    record Controller(int concurrency, int maxConcurrency) {
    }

    record Described(long itemCount, long sizeBytes) {
    }

    record Cursor(String cursor, long itemsCovered) {
    }

    record Event(OpSample sample, Described described, Cursor cursor, WorkUnitResult result, CapabilitySet capabilities,
            CapabilityManifest manifest, String error, SyncStatus sync) {

        static Event of(OpSample sample) {
            return new Event(sample, null, null, null, null, null, null, null);
        }

        static Event of(Described described) {
            return new Event(null, described, null, null, null, null, null, null);
        }

        static Event of(Cursor cursor) {
            return new Event(null, null, cursor, null, null, null, null, null);
        }

        static Event of(SyncStatus sync) {
            return new Event(null, null, null, null, null, null, null, sync);
        }

        static Event of(WorkUnitResult result) {
            return new Event(null, null, null, result, null, null, null, null);
        }

        static Event of(CapabilitySet capabilities, CapabilityManifest manifest) {
            return new Event(null, null, null, null, capabilities, manifest, null, null);
        }

        static Event error(Throwable error) {
            return new Event(null, null, null, null, null, null, error.toString(), null);
        }
    }
}
