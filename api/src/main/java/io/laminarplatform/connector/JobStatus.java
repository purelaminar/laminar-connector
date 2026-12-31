package io.laminarplatform.connector;

public enum JobStatus {
    RUNNING,
    COMPLETED,
    FAILED,
    UNKNOWN;

    /** For connectors whose job id is the process id of a tool they started; UNKNOWN once that process is gone. */
    public static JobStatus ofProcess(String pid) {
        try {
            return ProcessHandle.of(Long.parseLong(pid))
                    .map(process -> process.isAlive() ? RUNNING : COMPLETED)
                    .orElse(UNKNOWN);
        } catch (NumberFormatException e) {
            return UNKNOWN;
        }
    }
}
