package io.laminarplatform.connector;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.function.Function;

import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;

/** EXPORT and IMPORT for SQL databases: the database's own tool writes or reads a dump file staged in S3. */
public record SqlDump(S3Client s3, String bucket, String prefix) {

    /** command builds the dump tool's command line for the file it must write. */
    public WorkUnitResult export(WorkUnit unit, Function<Path, ProcessBuilder> command) {
        return withTempFile(file -> {
            WorkUnitResult result = run(command.apply(file));
            if (result.getOutcome() != WorkUnitOutcome.SUCCESS) {
                return result;
            }
            s3.putObject(b -> b.bucket(bucket).key(key(unit)), RequestBody.fromFile(file));
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).jobId(result.getJobId())
                    .bytesTransferred(Files.size(file)).exportArn("s3://" + bucket + "/" + key(unit)).build();
        });
    }

    /** command builds the client's command line for the dump it must load. */
    public WorkUnitResult load(WorkUnit unit, Function<Path, ProcessBuilder> command) {
        return withTempFile(file -> {
            Files.delete(file); // getObject refuses to overwrite a file
            s3.getObject(b -> b.bucket(bucket).key(key(unit)), file);
            return run(command.apply(file));
        });
    }

    private String key(WorkUnit unit) {
        return prefix + "/" + unit.getOperationId() + "/" + unit.getTableName() + ".sql";
    }

    private static WorkUnitResult run(ProcessBuilder builder) throws IOException, InterruptedException {
        // Unread output would fill the pipe and hang the tool. Errors go to this process's own log.
        Process process = builder.redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        int exitCode = process.waitFor();
        WorkUnitResult.WorkUnitResultBuilder result = WorkUnitResult.builder()
                .jobId(Optional.of(String.valueOf(process.pid())));
        return exitCode == 0
                ? result.outcome(WorkUnitOutcome.SUCCESS).build()
                : result.outcome(WorkUnitOutcome.FAILED)
                        .failureReason(new File(builder.command().get(0)).getName() + " exited with code " + exitCode).build();
    }

    private interface Step {
        WorkUnitResult run(Path file) throws IOException, InterruptedException;
    }

    private static WorkUnitResult withTempFile(Step step) {
        try {
            Path file = Files.createTempFile("laminar-dump-", ".sql");
            try {
                return step.run(file);
            } finally {
                Files.deleteIfExists(file);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Dump failed: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the dump tool", e);
        }
    }
}
