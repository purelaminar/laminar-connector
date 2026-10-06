package io.laminarplatform.connector.subprocess;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.UnixDomainSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.support.StructuredLog;
import lombok.extern.slf4j.Slf4j;

/**
 * Sockets live in /tmp, not java.io.tmpdir: Unix socket paths are limited to about 104 bytes on
 * macOS and 108 on Linux. Known gap: the child reuses java.class.path, which under `java -jar` (the
 * Docker image) is only the fat jar and can't see BOOT-INF/lib.
 */
@Slf4j
@Component
public class ConnectorProcessSupervisor {

    private static final Duration SOCKET_CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration PROCESS_EXIT_TIMEOUT = Duration.ofMinutes(30);

    public static final String STAGING_BUCKET_ENV = "LAMINAR_STAGING_BUCKET";
    public static final String STAGING_REGION_ENV = "LAMINAR_STAGING_REGION";

    private final ConnectorSandbox sandbox;
    private final ObjectMapper objectMapper;
    private final Path runtimeDir;
    private final String stagingBucket;
    private final String stagingRegion;
    private final Map<String, Set<ConnectorOp>> permittedOps = new ConcurrentHashMap<>();

    @Autowired
    public ConnectorProcessSupervisor(ConnectorSandbox sandbox, ObjectMapper objectMapper,
            @Value("${laminar.connector.subprocess-isolation.socket-dir:/tmp}") String socketDir,
            @Value("${laminar.aws.staging-bucket:}") String stagingBucket,
            @Value("${laminar.aws.staging-region:}") String stagingRegion) {
        this(sandbox, objectMapper, Path.of(socketDir), stagingBucket, stagingRegion);
    }

    ConnectorProcessSupervisor(ConnectorSandbox sandbox, ObjectMapper objectMapper, Path runtimeDir) {
        this(sandbox, objectMapper, runtimeDir, null, null);
    }

    ConnectorProcessSupervisor(ConnectorSandbox sandbox, ObjectMapper objectMapper, Path runtimeDir,
            String stagingBucket, String stagingRegion) {
        this.sandbox = sandbox;
        this.objectMapper = objectMapper;
        this.runtimeDir = runtimeDir;
        this.stagingBucket = stagingBucket;
        this.stagingRegion = stagingRegion;
    }

    /** Lets workerClassName be launched for the manifest's ops only. Unpermitted workers never launch. */
    public void permit(String workerClassName, CapabilityManifest manifest) {
        permittedOps.put(workerClassName, manifest.ops());
    }

    public WorkUnitResult execute(String workerClassName, WorkUnit unit, Map<String, String> sourceConnectionConfig,
            SubprocessCredentials sourceCredentials, Map<String, String> destConnectionConfig,
            SubprocessCredentials destCredentials) {
        ConnectorIpcRequest request = ConnectorIpcRequest.builder()
                .op(ConnectorOp.EXECUTE)
                .workUnit(unit)
                .sourceConnectionConfig(sourceConnectionConfig)
                .destConnectionConfig(destConnectionConfig)
                .build();
        ConnectorIpcResponse response = dispatch(workerClassName, request, sourceCredentials, destCredentials);
        if (response.getErrorMessage() != null) {
            // Same failure shape as the in-process connectors' execute().
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason(response.getErrorMessage()).build();
        }
        return response.getWorkUnitResult();
    }

    public HealthStatus healthCheck(String workerClassName, Map<String, String> connectionConfig,
            SubprocessCredentials credentials) {
        ConnectorIpcRequest request = ConnectorIpcRequest.builder()
                .op(ConnectorOp.HEALTH_CHECK)
                .sourceConnectionConfig(connectionConfig)
                .build();
        ConnectorIpcResponse response = dispatch(workerClassName, request, credentials, null);
        if (response.getErrorMessage() != null) {
            return HealthStatus.builder().healthy(false).detail(response.getErrorMessage()).build();
        }
        return response.getHealthStatus();
    }

    public Optional<TelemetrySample> readTelemetry(String workerClassName, Map<String, String> connectionConfig,
            SubprocessCredentials credentials) {
        ConnectorIpcRequest request = ConnectorIpcRequest.builder()
                .op(ConnectorOp.READ_TELEMETRY)
                .sourceConnectionConfig(connectionConfig)
                .build();
        ConnectorIpcResponse response = dispatch(workerClassName, request, credentials, null);
        if (response.getErrorMessage() != null) {
            log.warn("Isolated connector subprocess ({}) telemetry read failed: {}", workerClassName,
                    response.getErrorMessage());
            return Optional.empty();
        }
        return Optional.ofNullable(response.getTelemetrySample());
    }

    private ConnectorIpcResponse dispatch(String workerClassName, ConnectorIpcRequest request,
            SubprocessCredentials sourceCredentials, SubprocessCredentials destCredentials) {
        if (!permittedOps.getOrDefault(workerClassName, Set.of()).contains(request.getOp())) {
            log.error(StructuredLog.of("event", "connector_op_denied", "worker", workerClassName,
                    "op", String.valueOf(request.getOp())));
            throw new ConnectorSubprocessException(
                    "Op " + request.getOp() + " is not in the capability manifest for " + workerClassName);
        }
        Path socketPath = runtimeDir.resolve("laminar-connector-" + UUID.randomUUID() + ".sock");
        List<String> command = buildCommand(workerClassName, socketPath);
        if (sandbox.isAvailable()) {
            command = sandbox.wrapWithSystemdRun(command);
        }

        ProcessBuilder builder = new ProcessBuilder(command);
        applyCredentialEnv(builder.environment(), sourceCredentials, destCredentials);
        putIfNotNull(builder.environment(), STAGING_BUCKET_ENV, stagingBucket);
        putIfNotNull(builder.environment(), STAGING_REGION_ENV, stagingRegion);

        Process process = null;
        try {
            log.debug("Launching isolated connector subprocess for worker {}", workerClassName);
            process = builder.start();
            try (SocketChannel channel = connectWithRetry(socketPath, process)) {
                channel.write(ByteBuffer.wrap(
                        (objectMapper.writeValueAsString(request) + "\n").getBytes(StandardCharsets.UTF_8)));
                String responseLine = readLine(channel);
                if (responseLine == null) {
                    throw new ConnectorSubprocessException(
                            "Isolated connector subprocess for " + workerClassName + " closed the socket without responding");
                }
                awaitExit(process, workerClassName);
                return objectMapper.readValue(responseLine, ConnectorIpcResponse.class);
            }
        } catch (IOException e) {
            throw new ConnectorSubprocessException(
                    "IPC exchange with isolated connector subprocess for " + workerClassName + " failed", e);
        } finally {
            if (process != null) {
                process.destroyForcibly();
            }
            try {
                Files.deleteIfExists(socketPath);
            } catch (IOException ignored) {
            }
        }
    }

    private void awaitExit(Process process, String workerClassName) {
        try {
            boolean exited = process.waitFor(PROCESS_EXIT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            if (!exited) {
                throw new ConnectorSubprocessException(
                        "Isolated connector subprocess for " + workerClassName + " did not exit within " + PROCESS_EXIT_TIMEOUT);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ConnectorSubprocessException(
                    "Interrupted waiting for isolated connector subprocess for " + workerClassName + " to exit", e);
        }
    }

    private List<String> buildCommand(String workerClassName, Path socketPath) {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");
        return List.of(javaBin, "-cp", classpath, ConnectorSubprocessMain.class.getName(),
                workerClassName, socketPath.toString());
    }

    private void applyCredentialEnv(Map<String, String> env, SubprocessCredentials source, SubprocessCredentials dest) {
        // Never log env or the command: they carry credentials.
        if (source != null) {
            putIfNotNull(env, "LAMINAR_CRED_SOURCE_USERNAME", source.username());
            putIfNotNull(env, "LAMINAR_CRED_SOURCE_PASSWORD", source.password());
        }
        if (dest != null) {
            putIfNotNull(env, "LAMINAR_CRED_DEST_USERNAME", dest.username());
            putIfNotNull(env, "LAMINAR_CRED_DEST_PASSWORD", dest.password());
        }
    }

    private void putIfNotNull(Map<String, String> env, String key, String value) {
        if (value != null) {
            env.put(key, value);
        }
    }

    private SocketChannel connectWithRetry(Path socketPath, Process process) throws IOException {
        Instant deadline = Instant.now().plus(SOCKET_CONNECT_TIMEOUT);
        IOException lastFailure = null;
        while (Instant.now().isBefore(deadline)) {
            if (!process.isAlive()) {
                throw new ConnectorSubprocessException(
                        "Isolated connector subprocess exited before binding its IPC socket (exit code "
                                + process.exitValue() + ")");
            }
            try {
                return SocketChannel.open(UnixDomainSocketAddress.of(socketPath));
            } catch (IOException e) {
                lastFailure = e;
                try {
                    Thread.sleep(20);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new ConnectorSubprocessException(
                            "Interrupted waiting to connect to isolated connector subprocess", ie);
                }
            }
        }
        throw new ConnectorSubprocessException(
                "Timed out waiting for isolated connector subprocess to bind its IPC socket", lastFailure);
    }

    private String readLine(SocketChannel channel) throws IOException {
        BufferedReader reader = new BufferedReader(
                new InputStreamReader(Channels.newInputStream(channel), StandardCharsets.UTF_8));
        return reader.readLine();
    }
}
