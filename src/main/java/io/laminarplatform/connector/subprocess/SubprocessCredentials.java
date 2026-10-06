package io.laminarplatform.connector.subprocess;

/**
 * Read from the child's environment, never the IPC JSON, so credentials never reach the socket or
 * logs.
 */
public record SubprocessCredentials(String username, String password) {
}
