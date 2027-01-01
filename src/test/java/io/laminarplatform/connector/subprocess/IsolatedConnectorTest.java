package io.laminarplatform.connector.subprocess;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.cassandra.CassandraConnector;
import io.laminarplatform.connector.mongodb.MongoDBConnector;
import io.laminarplatform.connector.mysql.MySQLConnector;
import io.laminarplatform.connector.oracle.OracleConnector;
import io.laminarplatform.connector.postgresql.PostgreSQLConnector;
import io.laminarplatform.connector.redis.RedisConnector;
import io.laminarplatform.connector.s3.S3Connector;
import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.spi.WorkUnitType;
import io.laminarplatform.connector.subprocess.IsolatedConnector.Code;
import io.laminarplatform.connector.subprocess.IsolatedConnector.Limits;

class IsolatedConnectorTest {

    private static final Limits LIMITS = new Limits("64m", false, Duration.ofHours(1), Duration.ofHours(1), List.of());
    private static final TargetRegistry TARGETS = new TargetRegistry();
    private static final List<String> RESOLVED = new ArrayList<>();

    private static IsolatedConnector connector;

    @BeforeAll
    static void start() {
        for (String id : List.of("src", "dst", "other")) {
            TARGETS.register(Target.builder().targetId(id).connectorType("FAKE").credentialRef(id + "-login")
                    .connectionConfig(Map.of("host", id + ".test")).build());
        }
        connector = isolate(FakeConnector.class, LIMITS);
    }

    private static IsolatedConnector isolate(Class<?> type, Limits limits) {
        return new IsolatedConnector(new Code(type.getName(), null), TARGETS, ref -> {
            RESOLVED.add(ref);
            return Map.of("password", "secret of " + ref);
        }, limits);
    }

    @Test
    void knowsWhatTheConnectorCanDo() {
        assertThat(connector.declareCapabilities()).isEqualTo(new FakeConnector(null, null).declareCapabilities());
        assertThat(connector.capabilityManifest()).isNull();
    }

    @Test
    void theProcessHasOnlyItsOwnWorkUnitsTargetsAndLogins() {
        assertThat(run("login").getExportArn()).isEqualTo("src.test secret of src-login");
        assertThat(run("targets").getExportArn()).isEqualTo("[dst, src]");
        assertThat(run("other login").getFailureReason()).contains("other-login is not the login");
        assertThat(RESOLVED).containsOnly("src-login", "dst-login");
    }

    @Test
    void theProcessDoesNotInheritTheEnvironmentButKeepsTheTrustStore() {
        assertThat(System.getenv()).containsKey("USER"); // or whichever, so the next line proves something
        assertThat(run("environment").getExportArn()).contains("PATH").doesNotContain(" USER");

        System.setProperty("javax.net.ssl.trustStore", "/etc/trust.jks");
        try {
            assertThat(run("trust store").getExportArn()).isEqualTo("/etc/trust.jks");
        } finally {
            System.clearProperty("javax.net.ssl.trustStore");
        }
    }

    @Test
    void aConnectorThatDiesFailsOnlyItsWorkUnit() {
        assertThat(run("crash").getFailureReason()).contains("exit code 9");
        assertThat(run("memory").getFailureReason()).contains("out of memory");
        assertThat(run("throw").getFailureReason()).contains("thrown on purpose");
        assertThat(run("overflow").getFailureReason()).contains("StackOverflowError");
        assertThat(run("targets").getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
    }

    @Test
    @Timeout(20)
    void aMessageWithoutEndIsRefusedBeforeItFillsTheMemory() {
        assertThat(run("endless message").getFailureReason()).contains("more than 1048576 characters");
        assertThat(run("targets").getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
    }

    @Test
    void theHostSteersACopyAndHearsItsProgress() {
        List<String> heard = new ArrayList<>();
        RateController controller = new RateController() {
            private int concurrency = 2;

            @Override
            public int concurrency() {
                return concurrency;
            }

            @Override
            public int maxConcurrency() {
                return 32;
            }

            @Override
            public void onOp(OpSample sample) {
                heard.add("wrote " + sample.itemsCompleted());
                concurrency *= 2;
            }

            @Override
            public void onSourceDescribed(long itemCount, long sizeBytes) {
                heard.add("source " + itemCount + " " + sizeBytes);
            }
        };

        WorkUnitResult result = connector.execute(unit("copy"), DispatchParams.builder().concurrency(1).resumeAfter("L:9")
                .rateController(controller).cursorListener((cursor, items) -> heard.add(cursor + " " + items)).build());

        assertThat(result.getExportArn()).isEqualTo("L:9 max 32: 2 4 8 16");
        assertThat(heard).containsExactly("source 100 5000", "wrote 1", "key1 1", "wrote 2", "key2 2", "wrote 3", "key3 3");
    }

    @Test
    void theProcessEndsWhenItsHostDies(@TempDir Path temp) throws Exception {
        Path pidFile = temp.resolve("pid");
        Process host = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", System.getProperty("java.class.path"), DyingHost.class.getName(), pidFile.toString()).inheritIO().start();
        try {
            await().atMost(Duration.ofSeconds(30)).until(() -> Files.exists(pidFile) && Files.size(pidFile) > 0);
            ProcessHandle child = ProcessHandle.of(Long.parseLong(Files.readString(pidFile))).orElseThrow();

            host.destroyForcibly();

            await().atMost(Duration.ofSeconds(10)).until(() -> !child.isAlive());
        } finally {
            host.destroyForcibly();
        }
    }

    /** A server in the middle of a work unit, to be killed. */
    public static final class DyingHost {
        public static void main(String[] args) {
            isolate(FakeConnector.class, LIMITS).execute(WorkUnit.builder().tableName("stay").action(args[0]).build(), null);
        }
    }

    @Test
    @Timeout(40) // each hang is a minute long
    void aProcessThatStopsGettingAnywhereIsKilled() {
        IsolatedConnector impatient = isolate(FakeConnector.class,
                new Limits("64m", false, Duration.ofSeconds(8), Duration.ofSeconds(2), List.of()));
        DispatchParams params = DispatchParams.builder().concurrency(1).rateController(RateController.fixed(1)).build();

        assertThat(impatient.execute(unit("hang"), params).getFailureReason()).contains("nothing for PT8S");
        assertThat(impatient.execute(unit("hang after a batch"), params).getFailureReason()).contains("nothing for PT2S");
        // four seconds in all, but never two without a batch
        assertThat(impatient.execute(unit("slow"), params).getExportArn()).isEqualTo("finished");
    }

    @Test
    @Timeout(20)
    void cancellingKillsTheProcess() {
        AtomicBoolean cancelled = new AtomicBoolean();
        RateController controller = new RateController() {
            @Override
            public int concurrency() {
                return 1;
            }

            @Override
            public int maxConcurrency() {
                return 1;
            }

            @Override
            public void onOp(OpSample sample) {
                cancelled.set(true);
            }

            @Override
            public boolean cancelled() {
                return cancelled.get();
            }
        };

        WorkUnitResult result = connector.execute(unit("hang after a batch"),
                DispatchParams.builder().concurrency(1).rateController(controller).build());

        assertThat(result.getOutcome()).isEqualTo(WorkUnitOutcome.FAILED);
        assertThat(result.getFailureReason()).isEqualTo("Cancelled");
    }

    @Test
    void theWrapperRunsInFrontOfJava() {
        IsolatedConnector wrapped = isolate(FakeConnector.class, new Limits("64m", false, Duration.ofHours(1), Duration.ofHours(1), List.of("/usr/bin/env", "WRAPPED=yes")));

        assertThat(wrapped.execute(unit("environment"), null).getExportArn()).contains("WRAPPED");
        assertThatThrownBy(() -> isolate(FakeConnector.class, new Limits("64m", false, Duration.ofHours(1), Duration.ofHours(1), List.of("/no/such/command"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(classes = {PostgreSQLConnector.class, MySQLConnector.class, MongoDBConnector.class, OracleConnector.class,
            CassandraConnector.class, RedisConnector.class})
    void theDatabaseConnectorsRunInAProcess(Class<?> type) {
        assertThat(isolate(type, LIMITS).declareCapabilities().getMigrationModes()).contains(MigrationMode.ITEM_COPY).doesNotContain(MigrationMode.EXPORT_IMPORT);
    }

    @Test
    void refusesClassesItCannotRunInAProcess() {
        assertThatThrownBy(() -> isolate(String.class, LIMITS)).hasMessageContaining("does not implement");
        assertThatThrownBy(() -> isolate(S3Connector.class, LIMITS)).hasMessageContaining("no public constructor");
    }

    private static WorkUnitResult run(String table) {
        return connector.execute(unit(table), DispatchParams.builder().concurrency(1).build());
    }

    private static WorkUnit unit(String table) {
        return WorkUnit.builder().operationId("op").tableName(table).type(WorkUnitType.COPY)
                .sourceConnectionRef("src").destConnectionRef("dst").build();
    }
}
