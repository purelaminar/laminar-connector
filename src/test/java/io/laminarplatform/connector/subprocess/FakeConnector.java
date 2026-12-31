package io.laminarplatform.connector.subprocess;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;

/** Does what the work unit's table name says. */
public class FakeConnector implements LaminarConnector {

    private final TargetRegistry targets;
    private final CredentialResolver<Map<String, Object>> logins;

    public FakeConnector(TargetRegistry targets, CredentialResolver<Map<String, Object>> logins) {
        this.targets = targets;
        this.logins = logins;
        System.out.println("printed by the constructor");
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder().maxConcurrentOps(7).supportsChecksum(true).build();
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        System.out.println("printed while running");
        return switch (unit.getTableName()) {
            case "crash" -> {
                Runtime.getRuntime().halt(9);
                yield null;
            }
            case "memory" -> {
                List<byte[]> kept = new ArrayList<>();
                while (true) {
                    kept.add(new byte[10_000_000]);
                }
            }
            case "throw" -> throw new IllegalStateException("thrown on purpose");
            case "overflow" -> overflow(1);
            case "stay" -> { // until the host is gone
                try {
                    Files.writeString(Path.of(unit.getAction()), String.valueOf(ProcessHandle.current().pid()));
                    Thread.sleep(60_000);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                yield said("still here");
            }
            case "copy" -> copy(params);
            case "login" -> said(targets.require("src").getConnectionConfig().get("host") + " "
                    + logins.resolve("src-login").get("password"));
            case "other login" -> said(logins.resolve("other-login").toString());
            case "targets" -> said(targets.list().stream().map(t -> t.getTargetId()).sorted().toList().toString());
            case "environment" -> said(new TreeSet<>(System.getenv().keySet()).toString());
            case "trust store" -> said(System.getProperty("javax.net.ssl.trustStore"));
            default -> throw new IllegalArgumentException(unit.getTableName());
        };
    }

    private static WorkUnitResult overflow(int depth) {
        return overflow(depth + 1);
    }

    /** Reports the concurrency it was given after each sample. */
    private static WorkUnitResult copy(DispatchParams params) {
        RateController controller = params.getRateController();
        controller.onSourceDescribed(100, 5_000);
        StringBuilder seen = new StringBuilder(params.getResumeAfter() + " max " + controller.maxConcurrency() + ": ");
        for (int i = 1; i <= 3; i++) {
            int before = controller.concurrency();
            seen.append(before).append(' ');
            controller.onOp(new RateController.OpSample(i, 1.5, false));
            params.getCursorListener().advanced("key" + i, i);
            for (int wait = 0; wait < 500 && controller.concurrency() == before; wait++) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
            }
        }
        return said(seen.append(controller.concurrency()).toString());
    }

    private static WorkUnitResult said(String text) {
        return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).exportArn(text).build();
    }
}
