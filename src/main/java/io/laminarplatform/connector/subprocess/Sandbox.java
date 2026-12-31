package io.laminarplatform.connector.subprocess;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.apache.commons.lang3.StringUtils;

import lombok.extern.slf4j.Slf4j;

/**
 * Has Linux (Landlock) refuse a process every file except Java, the code it runs and a directory of its own.
 * Landlock also keeps it out of the memory and environment of every process outside the sandbox.
 */
@Slf4j
final class Sandbox {

    static final String NEEDS = "its sandbox needs Linux 6.2 or later with Landlock on, and a setpriv that has --landlock-access";

    /** All that setpriv knows except ioctl-dev, which needs Linux 6.10. Without truncate, files could still be emptied. */
    private static final String REFUSED = "fs:execute,write-file,read-file,read-dir,remove-dir,remove-file,make-char,make-dir,"
            + "make-reg,make-sock,make-fifo,make-block,make-sym,refer,truncate";
    private static final String OWN_DIRECTORY = "write-file,read-file,read-dir,remove-dir,remove-file,make-dir,make-reg,make-sock,"
            + "make-fifo,make-sym,refer,truncate";

    /** Not all of /etc, where an operator may keep secrets. */
    private static final List<String> SYSTEM = List.of("/proc", "/sys/fs/cgroup", "/etc/ssl", "/etc/ca-certificates", "/etc/pki",
            "/etc/crypto-policies", "/etc/java-" + Runtime.version().feature() + "-openjdk", "/etc/resolv.conf", "/etc/hosts",
            "/etc/nsswitch.conf", "/etc/host.conf", "/etc/gai.conf", "/etc/services", "/etc/passwd", "/etc/group", "/etc/localtime",
            "/etc/ld.so.cache", "/dev/random", "/dev/urandom");

    private Sandbox() {
    }

    /** The command to put in front of java. code is what the process may read besides the system's own files. */
    static List<String> command(Path ownDirectory, List<Path> code) {
        List<String> command = new ArrayList<>(List.of("setpriv", "--no-new-privs", "--landlock-access", REFUSED));
        Stream.of("/lib", "/lib64", "/usr/lib", "/usr/lib64", System.getProperty("java.home"))
                .forEach(path -> allow(command, Path.of(path), "execute,read-file,read-dir"));
        Stream.of(StringUtils.split(StringUtils.defaultString(System.getenv("LD_LIBRARY_PATH")), File.pathSeparator))
                .forEach(path -> allow(command, Path.of(path), "read-file,read-dir"));
        SYSTEM.forEach(path -> allow(command, Path.of(path), "read-file,read-dir"));
        String trustStore = System.getProperty("javax.net.ssl.trustStore");
        if (StringUtils.isNotBlank(trustStore)) {
            allow(command, Path.of(trustStore).toAbsolutePath(), "read-file");
        }
        // where the PostgreSQL driver looks for the certificate authority to trust
        allow(command, Path.of(System.getProperty("user.home"), ".postgresql", "root.crt"), "read-file");
        code.forEach(path -> allow(command, path, "read-file,read-dir"));
        allow(command, Path.of("/dev/null"), "read-file,write-file");
        allow(command, ownDirectory, OWN_DIRECTORY);
        return command;
    }

    /**
     * Whatever is in the directory is deleted from inside a sandbox too: hostile code that is still running could
     * put a link there at the wrong moment, and this process would follow it to its own files.
     */
    static void delete(Path ownDirectory) {
        try {
            try {
                Files.delete(ownDirectory);
            } catch (DirectoryNotEmptyException e) {
                List<String> command = command(ownDirectory, List.of());
                Stream.of("/bin", "/usr/bin").forEach(path -> allow(command, Path.of(path), "execute,read-file,read-dir"));
                command.addAll(List.of("find", ownDirectory.toString(), "-mindepth", "1", "-delete"));
                new ProcessBuilder(command).inheritIO().start().waitFor();
                Files.delete(ownDirectory);
            }
        } catch (IOException e) {
            log.warn("Cannot delete {}, which a connector's process used", ownDirectory, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Linux refuses a rule for a path that is not there, and rights over a directory's contents for a file. */
    private static void allow(List<String> command, Path path, String rights) {
        if (Files.exists(path)) {
            command.add("--landlock-rule");
            command.add("path-beneath:" + (Files.isDirectory(path) ? rights : rights.replace(",read-dir", "")) + ":" + path);
        }
    }
}
