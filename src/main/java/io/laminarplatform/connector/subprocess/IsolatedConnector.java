package io.laminarplatform.connector.subprocess;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.io.Reader;
import java.lang.reflect.Constructor;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;

import com.fasterxml.jackson.databind.JsonNode;

import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.subprocess.Messages.Controller;
import io.laminarplatform.connector.subprocess.Messages.Event;
import io.laminarplatform.connector.subprocess.Messages.Params;
import io.laminarplatform.connector.subprocess.Messages.Start;

/**
 * Runs another connector in a process of its own, a new one for each work unit. A connector that crashes or
 * runs out of memory then fails only its work unit, and its process is given only that unit's targets and
 * logins, none of this process's environment, and a memory limit.
 *
 * <p>Without Limits.sandbox this does not contain hostile code: the process has the same user as this one, so it
 * can read the same files, and this process's environment. With it, hostile code can still use the network and the
 * logins it was given, and can kill this process.
 */
public final class IsolatedConnector implements LaminarConnector {

    /**
     * maxHeap is a java -Xmx value, for each process. A process is killed when it has not finished or reported a
     * batch within firstProgress, or nextProgress after a report. Only a copy or a sync can report, so firstProgress is all the
     * time that a validation has. sandbox leaves the process no files but Java's, its own code
     * and an empty directory; where that cannot be done, nothing is run. wrapper is put in front of the whole
     * command, for example nice or systemd-run with their options; it must pass on stdin and stdout. One that
     * changes the user cannot be combined with sandbox, whose directory only this user can open.
     */
    public record Limits(String maxHeap, boolean sandbox, Duration firstProgress, Duration nextProgress, List<String> wrapper) {
    }

    /** The class, and the jar it is in, or null if it is on this process's class path. The jar is asked for at every start. */
    public record Code(String className, Supplier<Path> jar) {
    }

    private static final Set<Class<?>> SUPPLIED = Set.of(TargetRegistry.class, CredentialResolver.class, ConnectorRegistry.class);
    private static final Set<String> KEPT_ENVIRONMENT = Set.of("PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "TZ", "LD_LIBRARY_PATH");
    /** Trust stores and TLS versions, which must be the same on both sides. Not this process's own key store. */
    private static final List<String> KEPT_PROPERTIES = List.of("javax.net.ssl.trustStore", "jdk.tls.");
    /** For a constructor that hangs, which must not stop this server from starting. */
    private static final Duration DESCRIBE_LIMIT = Duration.ofSeconds(60);
    private static final ScheduledExecutorService WATCHDOG = Executors.newSingleThreadScheduledExecutor(task -> {
        Thread thread = new Thread(task, "connector-watchdog");
        thread.setDaemon(true);
        return thread;
    });
    /** A sandboxed process has its own copy of the jar, in the directory it is started in. */
    private static final String OWN_JAR = "connector.jar";
    private static final int EXIT_TIMEOUT_SECONDS = 5;
    /** Far above any real message. Without a limit, a hostile connector could fill this process's memory with one. */
    private static final int MAX_MESSAGE_CHARS = 1 << 20;
    private static final int OUT_OF_MEMORY = 3; // what -XX:+ExitOnOutOfMemoryError exits with
    private static final String BOOT_LAUNCHER = "org.springframework.boot.loader.launch.PropertiesLauncher";

    private final Code code;
    private final TargetRegistry targets;
    private final CredentialResolver<?> credentialResolver;
    private final Limits limits;
    private final CapabilitySet capabilities;
    private final CapabilityManifest manifest;

    /**
     * Starts the connector once to ask what it can do. Throws IllegalArgumentException if it does not load.
     * credentialResolver must give what the connector's own constructor takes, in a form Jackson can write and read.
     */
    public IsolatedConnector(Code code, TargetRegistry targets, CredentialResolver<?> credentialResolver, Limits limits) {
        this.code = code;
        this.targets = targets;
        this.credentialResolver = credentialResolver;
        this.limits = limits;
        Event described;
        try {
            Path jar = jar();
            described = run(start(jar, List.of(), Map.of(), null, null), jar, null);
        } catch (IOException e) {
            throw new IllegalArgumentException(code.className() + " did not start in its own process: " + e.getMessage()
                    + (limits.sandbox() ? ". If nothing else explains it: " + Sandbox.NEEDS : ""), e);
        }
        Validate.isTrue(described.error() == null, "%s does not load: %s", code.className(), described.error());
        Validate.isTrue(described.capabilities() != null, "%s declares no capabilities", code.className());
        this.capabilities = described.capabilities();
        this.manifest = described.manifest();
    }

    /** The constructor used in the connector's process: the longest that takes only what can be supplied there. */
    public static Optional<Constructor<?>> constructorOf(Class<?> connector) {
        return Stream.of(connector.getConstructors())
                .filter(c -> SUPPLIED.containsAll(Arrays.asList(c.getParameterTypes())))
                .max(Comparator.comparingInt(Constructor::getParameterCount));
    }

    /** The login class a constructor parameter of type CredentialResolver asks for. */
    static Type loginType(Type resolver) {
        return resolver instanceof ParameterizedType type ? type.getActualTypeArguments()[0] : Map.class;
    }

    /** The connector's own class. */
    public String className() {
        return code.className();
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return capabilities;
    }

    @Override
    public CapabilityManifest capabilityManifest() {
        return manifest;
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            List<Target> used = Stream.of(unit.getSourceConnectionRef(), unit.getDestConnectionRef()).filter(Objects::nonNull)
                    .distinct().map(targets::find).flatMap(Optional::stream).toList();
            Map<String, JsonNode> logins = new HashMap<>();
            for (Target target : used) {
                if (StringUtils.isNotBlank(target.getCredentialRef())) {
                    logins.put(target.getCredentialRef(),
                            Messages.JSON.valueToTree(credentialResolver.resolve(target.getCredentialRef())));
                }
            }
            DispatchParams dispatch = params == null ? DispatchParams.builder().concurrency(1).build() : params;
            RateController controller = dispatch.getRateController();
            Path jar = jar();
            Event last = run(start(jar, used, logins, unit, new Params(dispatch.getConcurrency(), dispatch.getIssueRateOpsPerSec(),
                    dispatch.getLeaseTimeout(), dispatch.getResumeAfter(), controller == null ? null
                            : new Controller(controller.concurrency(), controller.maxConcurrency()))), jar, dispatch);
            if (last.result() != null) {
                return last.result();
            }
            return failed(StringUtils.defaultIfBlank(last.error(), "The connector returned no result"));
        } catch (IOException | RuntimeException e) {
            return failed(e.getMessage());
        }
    }

    private static WorkUnitResult failed(String reason) {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(reason).build();
    }

    private Path jar() {
        return code.jar() == null ? null : code.jar().get().toAbsolutePath();
    }

    private Start start(Path jar, List<Target> used, Map<String, JsonNode> logins, WorkUnit unit, Params params) {
        Map<String, String> properties = System.getProperties().stringPropertyNames().stream()
                .filter(name -> KEPT_PROPERTIES.stream().anyMatch(name::startsWith))
                .collect(Collectors.toMap(name -> name, System::getProperty));
        String path = jar == null ? null : limits.sandbox() ? OWN_JAR : jar.toString();
        return new Start(code.className(), path, properties, used, logins, unit, params);
    }

    /** Returns the process's last event. params is null when only asking what the connector can do. */
    private Event run(Start start, Path jar, DispatchParams params) throws IOException {
        Process process = launch(jar);
        RateController controller = params == null ? null : params.getRateController();
        Watch watch = new Watch(process, controller, params == null ? DESCRIBE_LIMIT : limits.firstProgress());
        ScheduledFuture<?> watching = WATCHDOG.scheduleWithFixedDelay(watch::check, 1, 1, TimeUnit.SECONDS);
        try (OutputStream toProcess = process.getOutputStream();
                BufferedReader events = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            try {
                send(toProcess, start);
            } catch (IOException e) {
                throw new IOException(ended(process), e); // it is gone, so its exit code says more
            }
            int concurrency = controller == null ? 0 : start.params().controller().concurrency();
            for (String line = readLine(events); line != null; line = readLine(events)) {
                Event event = Messages.JSON.readValue(line, Event.class);
                if (event.result() != null || event.capabilities() != null || event.error() != null) {
                    return event;
                }
                if (event.sample() != null || event.cursor() != null || event.sync() != null) {
                    watch.progress(limits.nextProgress());
                }
                report(event, params);
                if (controller != null && controller.concurrency() != concurrency) {
                    concurrency = controller.concurrency();
                    send(toProcess, concurrency);
                }
            }
            throw new IOException(ended(process));
        } catch (IOException e) { // killing the process also ends a read or a write that was waiting for it
            throw watch.killed == null ? e : new IOException(watch.killed, e);
        } finally {
            watching.cancel(false);
            process.destroyForcibly();
        }
    }

    /** Kills a process that is no longer wanted, or that has stopped getting anywhere. */
    private static final class Watch {
        private final Process process;
        private final RateController controller;
        private volatile Duration limit;
        private volatile long since = System.nanoTime();
        /** Why it was killed, or null. */
        private volatile String killed;

        Watch(Process process, RateController controller, Duration limit) {
            this.process = process;
            this.controller = controller;
            this.limit = limit;
        }

        void progress(Duration next) {
            since = System.nanoTime();
            limit = next;
        }

        void check() {
            Duration allowed = limit; // before since, so that a report in between cannot pair a new limit with an old time
            if (controller != null && controller.cancelled()) {
                killed = "Cancelled";
            } else if (System.nanoTime() - since > allowed.toNanos()) {
                killed = "The connector reported nothing for " + allowed + " and was stopped";
            } else {
                return;
            }
            process.destroyForcibly();
        }
    }

    private Process launch(Path jar) throws IOException {
        ProcessBuilder builder = new ProcessBuilder().redirectError(ProcessBuilder.Redirect.INHERIT);
        builder.environment().keySet().retainAll(KEPT_ENVIRONMENT);
        if (!limits.sandbox()) {
            return builder.command(command(null)).start();
        }
        Path directory = Files.createTempDirectory("laminar-connector-").toRealPath();
        builder.environment().put("TMPDIR", directory.toString());
        try {
            if (jar != null) {
                // Landlock cannot open up a file on every file system, such as a folder that Docker Desktop shares.
                Files.copy(jar, directory.resolve(OWN_JAR));
            }
            Process process = builder.command(command(directory)).directory(directory.toFile()).start();
            process.onExit().thenRun(() -> Sandbox.delete(directory));
            return process;
        } catch (IOException e) {
            Sandbox.delete(directory);
            throw e;
        }
    }

    /** The next line, or null at the end. */
    private static String readLine(Reader events) throws IOException {
        StringBuilder line = new StringBuilder();
        for (int c = events.read(); c != '\n'; c = events.read()) {
            if (c < 0) {
                return null; // a line cut short by the end is no message
            }
            if (line.length() == MAX_MESSAGE_CHARS) {
                throw new IOException("The connector sent a message of more than " + MAX_MESSAGE_CHARS + " characters and was stopped");
            }
            line.append((char) c);
        }
        return line.toString();
    }

    private static void report(Event event, DispatchParams params) {
        if (event.sample() != null && params.getRateController() != null) {
            params.getRateController().onOp(event.sample());
        } else if (event.described() != null && params.getRateController() != null) {
            params.getRateController().onSourceDescribed(event.described().itemCount(), event.described().sizeBytes());
        } else if (event.cursor() != null && params.getCursorListener() != null) {
            params.getCursorListener().advanced(event.cursor().cursor(), event.cursor().itemsCovered());
        } else if (event.sync() != null && params.getSyncListener() != null) {
            params.getSyncListener().accept(event.sync());
        }
    }

    private static void send(OutputStream out, Object message) throws IOException {
        out.write((Messages.JSON.writeValueAsString(message) + "\n").getBytes(StandardCharsets.UTF_8));
        out.flush();
    }

    private static String ended(Process process) {
        try {
            if (!process.waitFor(EXIT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                return "The connector's process stopped answering";
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "Interrupted";
        }
        return process.exitValue() == OUT_OF_MEMORY ? "The connector ran out of memory"
                : "The connector's process ended early, with exit code " + process.exitValue();
    }

    /** directory is the only place the process may write, or null if it has no sandbox. */
    private List<String> command(Path directory) {
        List<Path> classPath = Stream.of(System.getProperty("java.class.path").split(File.pathSeparator))
                .map(entry -> Path.of(entry).toAbsolutePath()).toList();
        List<String> command = new ArrayList<>(limits.wrapper());
        if (directory != null) {
            command.addAll(Sandbox.command(directory, classPath));
        }
        command.addAll(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                // The serial collector copies and compares at least as fast as Java's default here, in less memory.
                "-Xmx" + limits.maxHeap(), "-XX:+UseSerialGC", "-XX:+ExitOnOutOfMemoryError",
                "-XX:+DisplayVMOutputToStderr", // stdout carries the messages
                "-Dlogback.configurationFile=laminar-connector-process-logback.xml",
                "-cp", classPath.stream().map(Path::toString).collect(Collectors.joining(File.pathSeparator))));
        if (directory != null) {
            command.addAll(List.of("-Djava.io.tmpdir=" + directory, "-XX:-UsePerfData")); // the latter writes in /tmp
        }
        String main = ConnectorProcess.class.getName();
        if (ClassLoader.getSystemResource(BOOT_LAUNCHER.replace('.', '/') + ".class") != null) {
            // Under java -jar the class path is one Spring Boot jar; only its launcher can read the jars inside.
            command.addAll(List.of("-Dloader.main=" + main, BOOT_LAUNCHER));
        } else {
            command.add(main);
        }
        return command;
    }
}
