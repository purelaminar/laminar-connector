package io.laminarplatform.connector.subprocess;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.StandardProtocolFamily;
import java.net.UnixDomainSocketAddress;
import java.nio.channels.Channels;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Optional;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.TelemetrySample;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.WorkUnitOutcome;

public final class ConnectorSubprocessMain {

    private ConnectorSubprocessMain() {
    }

    public static void main(String[] args) throws IOException {
        if (args.length != 2) {
            System.err.println("Usage: ConnectorSubprocessMain <workerClassName> <unixSocketPath>");
            System.exit(2);
            return;
        }
        String workerClassName = args[0];
        Path socketPath = Path.of(args[1]);

        ObjectMapper objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .registerModule(new Jdk8Module());

        UnixDomainSocketAddress address = UnixDomainSocketAddress.of(socketPath);
        try (ServerSocketChannel serverChannel = ServerSocketChannel.open(StandardProtocolFamily.UNIX)) {
            serverChannel.bind(address);
            try (SocketChannel client = serverChannel.accept()) {
                handleOneRequest(client, workerClassName, objectMapper);
            }
        }
    }

    private static void handleOneRequest(SocketChannel client, String workerClassName, ObjectMapper objectMapper)
            throws IOException {
        BufferedReader reader = new BufferedReader(
                new InputStreamReader(Channels.newInputStream(client), StandardCharsets.UTF_8));
        OutputStream out = Channels.newOutputStream(client);

        String requestLine = reader.readLine();
        ConnectorIpcResponse response;
        try {
            ConnectorIpcRequest request = objectMapper.readValue(requestLine, ConnectorIpcRequest.class);
            response = dispatch(request, workerClassName);
        } catch (Exception e) {
            response = ConnectorIpcResponse.builder()
                    .errorMessage(e.getClass().getSimpleName() + ": " + e.getMessage())
                    .build();
        }

        out.write(objectMapper.writeValueAsBytes(response));
        out.write('\n');
        out.flush();
    }

    private static ConnectorIpcResponse dispatch(ConnectorIpcRequest request, String workerClassName)
            throws ReflectiveOperationException {
        ConnectorSubprocessWorker worker = (ConnectorSubprocessWorker)
                Class.forName(workerClassName).getDeclaredConstructor().newInstance();

        return switch (request.getOp()) {
            case EXECUTE -> {
                WorkUnitResult result;
                try {
                    result = worker.execute(request.getWorkUnit(), request.getSourceConnectionConfig(),
                            credentialsFromEnv("LAMINAR_CRED_SOURCE_USERNAME", "LAMINAR_CRED_SOURCE_PASSWORD"),
                            request.getDestConnectionConfig(),
                            credentialsFromEnv("LAMINAR_CRED_DEST_USERNAME", "LAMINAR_CRED_DEST_PASSWORD"));
                } catch (RuntimeException e) {
                    // Same failure shape as the in-process connectors' execute().
                    result = WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                            .failureReason(e.getMessage()).build();
                }
                yield ConnectorIpcResponse.builder().workUnitResult(result).build();
            }
            case HEALTH_CHECK -> {
                HealthStatus status = worker.healthCheck(request.getSourceConnectionConfig(),
                        credentialsFromEnv("LAMINAR_CRED_SOURCE_USERNAME", "LAMINAR_CRED_SOURCE_PASSWORD"));
                yield ConnectorIpcResponse.builder().healthStatus(status).build();
            }
            case READ_TELEMETRY -> {
                Optional<TelemetrySample> sample = worker.readTelemetry(request.getSourceConnectionConfig(),
                        credentialsFromEnv("LAMINAR_CRED_SOURCE_USERNAME", "LAMINAR_CRED_SOURCE_PASSWORD"));
                yield ConnectorIpcResponse.builder().telemetrySample(sample.orElse(null)).build();
            }
        };
    }

    private static SubprocessCredentials credentialsFromEnv(String usernameVar, String passwordVar) {
        String username = System.getenv(usernameVar);
        String password = System.getenv(passwordVar);
        if (username == null && password == null) {
            return null;
        }
        return new SubprocessCredentials(username, password);
    }
}
