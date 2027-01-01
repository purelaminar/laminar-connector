package io.laminarplatform.connector.subprocess;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Type;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.commons.lang3.Validate;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;

import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.subprocess.Messages.Cursor;
import io.laminarplatform.connector.subprocess.Messages.Described;
import io.laminarplatform.connector.subprocess.Messages.Event;
import io.laminarplatform.connector.subprocess.Messages.Params;
import io.laminarplatform.connector.subprocess.Messages.Start;

/** The main class of an IsolatedConnector's process: runs one work unit, then exits. */
final class ConnectorProcess {

    private static final int HOST_GONE = 4;

    private final PrintStream toHost;
    private final AtomicInteger concurrency = new AtomicInteger();

    private ConnectorProcess(PrintStream toHost) {
        this.toHost = toHost;
    }

    public static void main(String[] args) throws IOException {
        ConnectorProcess process = new ConnectorProcess(System.out);
        System.setOut(System.err); // whatever a connector prints must not get in among the messages
        BufferedReader fromHost = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line = fromHost.readLine();
        if (line == null) {
            return;
        }
        Start start = Messages.JSON.readValue(line, Start.class);
        start.systemProperties().forEach(System::setProperty);
        if (start.params() != null && start.params().controller() != null) {
            process.concurrency.set(start.params().controller().concurrency());
        }
        Thread listener = new Thread(() -> process.listen(fromHost), "host");
        listener.setDaemon(true);
        listener.start();
        int exitCode = 1;
        try {
            process.send(process.answer(start));
            exitCode = 0;
        } catch (RuntimeException | Error e) {
            e.printStackTrace();
        } finally {
            Runtime.getRuntime().halt(exitCode); // the connector may have left threads running
        }
    }

    /** Follows concurrency changes. The end of the stream means the host is gone, however it ended. */
    private void listen(BufferedReader fromHost) {
        try {
            for (String line = fromHost.readLine(); line != null; line = fromHost.readLine()) {
                concurrency.set(Integer.parseInt(line));
            }
        } catch (IOException | NumberFormatException e) {
            e.printStackTrace();
        }
        Runtime.getRuntime().halt(HOST_GONE);
    }

    private Event answer(Start start) {
        try {
            LaminarConnector connector = load(start);
            return start.unit() == null
                    ? Event.of(connector.declareCapabilities(), connector.capabilityManifest())
                    : Event.of(connector.execute(start.unit(), params(start.params())));
        } catch (InvocationTargetException e) {
            return Event.error(e.getCause());
        } catch (IOException | ReflectiveOperationException | RuntimeException | Error e) {
            return Event.error(e);
        }
    }

    private static LaminarConnector load(Start start) throws IOException, ReflectiveOperationException {
        ClassLoader loader = ConnectorProcess.class.getClassLoader();
        if (start.jar() != null) {
            loader = new URLClassLoader(new URL[] {Path.of(start.jar()).toUri().toURL()}, loader);
            Thread.currentThread().setContextClassLoader(loader);
        }
        Class<?> type = loader.loadClass(start.className());
        Validate.isTrue(LaminarConnector.class.isAssignableFrom(type), "%s does not implement %s", start.className(),
                LaminarConnector.class.getName());
        Constructor<?> constructor = IsolatedConnector.constructorOf(type).orElseThrow(() -> new IllegalArgumentException(
                "It has no public constructor that takes only a TargetRegistry and a CredentialResolver"));
        TargetRegistry targets = new TargetRegistry();
        start.targets().forEach(targets::register);
        Class<?>[] parameters = constructor.getParameterTypes();
        Object[] arguments = new Object[parameters.length];
        for (int i = 0; i < arguments.length; i++) {
            if (parameters[i] == TargetRegistry.class) {
                arguments[i] = targets;
            } else if (parameters[i] == ConnectorRegistry.class) {
                arguments[i] = new ConnectorRegistry();
            } else {
                arguments[i] = logins(start, IsolatedConnector.loginType(constructor.getGenericParameterTypes()[i]));
            }
        }
        return (LaminarConnector) constructor.newInstance(arguments);
    }

    private static CredentialResolver<Object> logins(Start start, Type type) {
        return ref -> {
            JsonNode login = start.logins().get(ref);
            Validate.isTrue(login != null, "%s is not the login of this work unit's source or destination", ref);
            try {
                return Messages.JSON.convertValue(login, Messages.JSON.constructType(type));
            } catch (IllegalArgumentException e) { // no cause: Jackson's message can quote the secret
                throw new IllegalStateException("The secret " + ref + " does not have the fields of a " + type.getTypeName());
            }
        };
    }

    private DispatchParams params(Params params) {
        return DispatchParams.builder().concurrency(params.concurrency()).issueRateOpsPerSec(params.issueRateOpsPerSec())
                .leaseTimeout(params.leaseTimeout()).resumeAfter(params.resumeAfter())
                .rateController(params.controller() == null ? null : new HostRateController(params.controller().maxConcurrency()))
                .cursorListener((cursor, items) -> send(Event.of(new Cursor(cursor, items))))
                .syncListener(status -> send(Event.of(status))).build();
    }

    private void send(Event event) {
        try {
            String line = Messages.JSON.writeValueAsString(event);
            synchronized (toHost) {
                toHost.write((line + "\n").getBytes(StandardCharsets.UTF_8));
                toHost.flush();
            }
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("The connector returned something that cannot be sent: " + e.getOriginalMessage(), e);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The host's controller, one message away. */
    private final class HostRateController implements RateController {
        private final int maxConcurrency;

        HostRateController(int maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
        }

        @Override
        public int concurrency() {
            return concurrency.get();
        }

        @Override
        public int maxConcurrency() {
            return maxConcurrency;
        }

        @Override
        public void onOp(OpSample sample) {
            send(Event.of(sample));
        }

        @Override
        public void onSourceDescribed(long itemCount, long sizeBytes) {
            send(Event.of(new Described(itemCount, sizeBytes)));
        }
    }
}
