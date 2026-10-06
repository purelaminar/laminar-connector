package io.laminarplatform.connector.subprocess;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class ConnectorSandbox {

    private final String memoryMax;
    private final String cpuQuota;
    private volatile Boolean available;
    private volatile boolean warnedOnce;

    public ConnectorSandbox(
            @Value("${laminar.connector.subprocess-isolation.memory-max:512M}") String memoryMax,
            @Value("${laminar.connector.subprocess-isolation.cpu-quota:200%}") String cpuQuota) {
        this.memoryMax = memoryMax;
        this.cpuQuota = cpuQuota;
    }

    public boolean isAvailable() {
        Boolean result = available;
        if (result == null) {
            synchronized (this) {
                result = available;
                if (result == null) {
                    result = detectSystemdRun();
                    available = result;
                    if (!result) {
                        warnUnavailableOnce();
                    }
                }
            }
        }
        return result;
    }

    List<String> wrapWithSystemdRun(List<String> command) {
        List<String> wrapped = new ArrayList<>();
        wrapped.add("systemd-run");
        wrapped.add("--user");
        wrapped.add("--scope");
        wrapped.add("--quiet");
        wrapped.add("--collect");
        wrapped.add("-p");
        wrapped.add("MemoryMax=" + memoryMax);
        wrapped.add("-p");
        wrapped.add("CPUQuota=" + cpuQuota);
        wrapped.add("-p");
        wrapped.add("RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6");
        wrapped.add("--");
        wrapped.addAll(command);
        return wrapped;
    }

    private boolean detectSystemdRun() {
        if (!System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("linux")) {
            return false;
        }
        try {
            // Probe with the exact wrapper a real launch uses. A partial probe (MemoryMax only)
            // passed on hosts that reject CPUQuota or RestrictAddressFamilies for a scope unit,
            // so every sandboxed launch there failed while isAvailable() reported true.
            Process probe = new ProcessBuilder(wrapWithSystemdRun(List.of("true")))
                    .redirectErrorStream(true).start();
            boolean exited = probe.waitFor(3, TimeUnit.SECONDS);
            return exited && probe.exitValue() == 0;
        } catch (IOException e) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private synchronized void warnUnavailableOnce() {
        if (warnedOnce) {
            return;
        }
        warnedOnce = true;
        log.warn("Connector subprocess sandboxing (systemd-run --scope: seccomp address-family "
                + "restriction + cgroups memory/CPU limits) is not available on this host. Isolated "
                + "connector subprocesses run OS-unconfined. ConnectorProcessSupervisor's process- and "
                + "credential-environment isolation still applies; there is no kernel-enforced boundary on "
                + "top. Expected on local macOS/Windows dev and any Linux without systemd, including this "
                + "project's own Alpine-based Docker image. See HANDOFF.md.");
    }
}
