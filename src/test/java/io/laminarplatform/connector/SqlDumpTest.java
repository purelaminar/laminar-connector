package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

class SqlDumpTest {

    private static final WorkUnit UNIT = WorkUnit.builder().operationId("op").tableName("orders").build();

    private final Map<String, byte[]> bucket = new HashMap<>();
    private final S3Client s3 = mock(S3Client.class);
    private final SqlDump dump = new SqlDump(s3, "staging", "postgresql");

    @TempDir
    Path dir;

    @BeforeEach
    void keepObjectsInMemory() {
        when(s3.putObject(anyPut(), any(RequestBody.class))).thenAnswer(call -> {
            PutObjectRequest.Builder request = PutObjectRequest.builder();
            call.<Consumer<PutObjectRequest.Builder>>getArgument(0).accept(request);
            bucket.put(request.build().key(), call.<RequestBody>getArgument(1).contentStreamProvider().newStream().readAllBytes());
            return null;
        });
        when(s3.getObject(anyGet(), any(Path.class))).thenAnswer(call -> {
            GetObjectRequest.Builder request = GetObjectRequest.builder();
            call.<Consumer<GetObjectRequest.Builder>>getArgument(0).accept(request);
            Files.write(call.getArgument(1), bucket.get(request.build().key()), java.nio.file.StandardOpenOption.CREATE_NEW);
            return null;
        });
    }

    private static Consumer<PutObjectRequest.Builder> anyPut() {
        return any();
    }

    private static Consumer<GetObjectRequest.Builder> anyGet() {
        return any();
    }

    private static ProcessBuilder sh(String script, Path file) {
        return new ProcessBuilder("sh", "-c", script, "sh", file.toString());
    }

    @Test
    void whatOneToolWritesTheOtherReads() throws Exception {
        Path loaded = dir.resolve("loaded");

        WorkUnitResult exported = dump.export(UNIT, file -> sh("echo rows > \"$1\"", file));
        WorkUnitResult imported = dump.load(UNIT, file -> sh("cp \"$1\" '" + loaded + "'", file));

        assertThat(exported.getExportArn()).isEqualTo("s3://staging/postgresql/op/orders.sql");
        assertThat(exported.getJobId()).isPresent();
        assertThat(imported.getOutcome()).isEqualTo(WorkUnitOutcome.SUCCESS);
        assertThat(loaded).hasContent("rows");
    }

    @Test
    void aFailedToolUploadsNothing() {
        WorkUnitResult result = dump.export(UNIT, file -> sh("echo half > \"$1\"; exit 3", file));

        assertThat(result.getFailureReason()).isEqualTo("sh exited with code 3");
        verifyNoInteractions(s3);
    }

    @Test
    @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD, unit = TimeUnit.SECONDS)
    void aToolThatPrintsALotDoesNotHang() {
        assertThat(dump.export(UNIT, file -> sh("head -c 1000000 /dev/zero; : > \"$1\"", file)).getOutcome())
                .isEqualTo(WorkUnitOutcome.SUCCESS);
    }
}
