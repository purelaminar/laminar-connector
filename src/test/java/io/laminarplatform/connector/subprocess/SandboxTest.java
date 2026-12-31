package io.laminarplatform.connector.subprocess;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.utility.MountableFile;

import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.subprocess.IsolatedConnector.Code;
import io.laminarplatform.connector.subprocess.IsolatedConnector.Limits;

/** Runs a host in a Linux container, because the sandbox is Linux's. */
@Tag("testcontainers")
class SandboxTest {

    private static final String REFUSED = "refused: java.nio.file.AccessDeniedException";

    @Test
    void theProcessReachesNothingOfItsHosts() {
        String unprotected = runHost(true, "false"); // or the refusals below would prove nothing
        assertThat(unprotected).contains("read /data/log = event log", "write /data/new = /data/new", "VAULT_TOKEN=hunter2");

        String sandboxed = runHost(true, "true");

        assertThat(sandboxed).contains(
                "read /data/log = " + REFUSED, "write /data/log = " + REFUSED, "write /data/new = " + REFUSED,
                "delete /data/log = " + REFUSED, "list /data = null", "read /etc/secret = " + REFUSED,
                "read /tmp/upload = " + REFUSED, "write /tmp/new = " + REFUSED, "write /home/app/new = " + REFUSED,
                "environment of the host = " + REFUSED, "memory of the host = " + REFUSED, "files of the host = " + REFUSED, "run /bin/busybox = refused: ")
                .doesNotContain("hunter2");
        assertThat(sandboxed).as("its copy of the jar, which here is the log").contains("read connector.jar = event log");
        assertThat(sandboxed).contains("temp  = /tmp/laminar-connector-", "lookup localhost = localhost/127.0.0.1",
                "tls  = Default", "leave /data = link", "still in /data: [/data/log]", "left in /tmp: [upload]");
    }

    @Test
    void nothingRunsWhereTheSandboxCannot() {
        assertThat(runHost(false, "true")).contains(Sandbox.NEEDS).doesNotContain("printed by the constructor");
    }

    private static String runHost(boolean withSetpriv, String sandbox) {
        List<Path> classPath = Stream.of(System.getProperty("java.class.path").split(File.pathSeparator))
                .map(Path::of).filter(Files::exists).toList();
        String inContainer = IntStream.range(0, classPath.size()).mapToObj(i -> "/cp/" + i + ".jar")
                .collect(Collectors.joining(":"));
        try (GenericContainer<?> container = new GenericContainer<>(new ImageFromDockerfile().withDockerfileFromBuilder(image -> image
                .from("eclipse-temurin:21-jre-alpine")
                .run((withSetpriv ? "apk add --no-cache setpriv && " : "") + "adduser -D app && mkdir /data"
                        + " && echo 'event log' > /data/log && echo mine > /etc/secret && echo mine > /tmp/upload"
                        + " && chown -R app /data /etc/secret /tmp/upload")
                .user("app").build()))) {
            for (int i = 0; i < classPath.size(); i++) {
                container.withCopyFileToContainer(MountableFile.forHostPath(classPath.get(i)), "/cp/" + i + ".jar");
            }
            container.withEnv("VAULT_TOKEN", "hunter2")
                    .withCommand("java", "-cp", inContainer, Host.class.getName(), sandbox)
                    .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofMinutes(2)))
                    .start();
            return container.getLogs();
        }
    }

    /** Has a connector attempt each thing, and prints how it went. */
    public static final class Host {
        public static void main(String[] args) throws Exception {
            IsolatedConnector connector;
            try {
                connector = new IsolatedConnector(new Code(FakeConnector.class.getName(), () -> Path.of("/data/log")), new TargetRegistry(),
                        ref -> Map.of(), new Limits("64m", Boolean.parseBoolean(args[0]), Duration.ofHours(1), Duration.ofHours(1), List.of()));
            } catch (IllegalArgumentException e) {
                System.out.println(e.getMessage());
                return;
            }
            long pid = ProcessHandle.current().pid();
            for (String attempt : List.of("read connector.jar", "read /data/log", "write /data/new", "list /data", "read /etc/secret", "read /tmp/upload",
                    "write /tmp/new", "write /home/app/new", "run /bin/busybox", "temp ", "lookup localhost", "tls ", "leave /data",
                    "write /data/log", "delete /data/log")) {
                System.out.println(attempt + " = " + attempt(connector, attempt));
            }
            System.out.println("environment of the host = " + attempt(connector, "read /proc/" + pid + "/environ"));
            System.out.println("memory of the host = " + attempt(connector, "read /proc/" + pid + "/mem"));
            System.out.println("files of the host = " + attempt(connector, "read /proc/" + pid + "/fd/0"));
            Thread.sleep(1_000); // each directory is deleted just after its process ends
            try (Stream<Path> data = Files.list(Path.of("/data"))) {
                System.out.println("still in /data: " + data.map(Path::toString).sorted().toList());
            }
            try (Stream<Path> left = Files.list(Path.of("/tmp"))) {
                System.out.println("left in /tmp: " + left.map(path -> path.getFileName().toString())
                        .filter(name -> !name.startsWith("hsperfdata")).sorted().toList());
            }
        }

        private static String attempt(IsolatedConnector connector, String attempt) {
            String[] parts = attempt.split(" ", 2);
            return connector.execute(WorkUnit.builder().tableName(parts[0]).action(parts[1]).build(), null).getExportArn();
        }
    }
}
