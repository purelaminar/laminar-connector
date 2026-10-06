package io.laminarplatform.connector.subprocess;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

class ConnectorSandboxTest {

    @Test
    void wrapWithSystemdRunProducesTheExpectedCommandShape() {
        ConnectorSandbox sandbox = new ConnectorSandbox("256M", "150%");

        List<String> wrapped = sandbox.wrapWithSystemdRun(List.of("java", "-cp", "app.jar", "Main"));

        assertThat(wrapped).containsExactly(
                "systemd-run", "--user", "--scope", "--quiet", "--collect",
                "-p", "MemoryMax=256M",
                "-p", "CPUQuota=150%",
                "-p", "RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6",
                "--", "java", "-cp", "app.jar", "Main");
    }

    @Test
    void isAvailableOnlyWhenTheRealWrappedCommandRuns() throws Exception {
        // A host can accept a bare scope but reject the properties a real launch sets.
        ConnectorSandbox sandbox = new ConnectorSandbox("512M", "200%");
        boolean linux = System.getProperty("os.name", "").toLowerCase(java.util.Locale.ROOT).contains("linux");

        if (!linux) {
            assertThat(sandbox.isAvailable()).isFalse();
            return;
        }
        if (sandbox.isAvailable()) {
            Process p = new ProcessBuilder(sandbox.wrapWithSystemdRun(List.of("true")))
                    .redirectErrorStream(true).start();
            assertThat(p.waitFor(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            assertThat(p.exitValue()).isZero();
        }
    }
}
