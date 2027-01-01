package io.laminarplatform.connector;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CompletedPart;

/**
 * EXPORT and IMPORT through S3, for connectors that write a table's data themselves. The data is one compressed
 * object, prefix/operationId/table.gz, which appears only once the whole export has been written. It holds values,
 * never commands, so importing one from an untrusted source can store wrong data but cannot run anything.
 */
public record Staging(S3Client s3, String bucket, String prefix) {

    // shortcut: S3 allows 10,000 parts, so a table may take 160 GB compressed; use bigger parts beyond that
    static final int PART_BYTES = 16 * 1024 * 1024;

    @FunctionalInterface
    public interface TableWriter {
        void writeTo(DataOutputStream out) throws IOException, SQLException;
    }

    public WorkUnitResult export(WorkUnit unit, TableWriter table) throws SQLException {
        String key = key(unit);
        try (Upload upload = new Upload(key); GZIPOutputStream gzip = new GZIPOutputStream(upload, 1 << 16)) {
            DataOutputStream out = new DataOutputStream(gzip);
            table.writeTo(out);
            gzip.finish();
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).bytesTransferred(upload.complete())
                    .jobId(Optional.of(key)).exportArn("s3://" + bucket + "/" + key).build();
        } catch (IOException e) {
            throw new IllegalStateException("Writing the export failed: " + e.getMessage(), e);
        }
    }

    /** Reads back what export wrote, a part at a time, so a slow destination does not hold an S3 connection open. */
    public DataInputStream open(WorkUnit unit) throws IOException {
        String key = key(unit);
        long size = s3.headObject(b -> b.bucket(bucket).key(key)).contentLength();
        return new DataInputStream(new GZIPInputStream(new SequenceInputStream(new Enumeration<InputStream>() {
            private long next;

            @Override
            public boolean hasMoreElements() {
                return next < size;
            }

            @Override
            public InputStream nextElement() {
                if (!hasMoreElements()) {
                    throw new NoSuchElementException();
                }
                String range = "bytes=" + next + "-" + (Math.min(size, next + PART_BYTES) - 1);
                next += PART_BYTES;
                return s3.getObjectAsBytes(b -> b.bucket(bucket).key(key).range(range)).asInputStream();
            }
        }), 1 << 16));
    }

    @FunctionalInterface
    public interface ToBytes<T> {
        byte[] apply(T item) throws IOException;
    }

    /** An export that is one value per item, then a null. Stops when the controller is cancelled. */
    public <T> WorkUnitResult exportValues(WorkUnit unit, Iterator<T> items, ToBytes<T> toBytes, RateController controller) {
        try {
            return export(unit, out -> {
                while (items.hasNext()) {
                    requireNotCancelled(controller);
                    writeValue(out, toBytes.apply(items.next()));
                }
                writeValue(out, null);
            });
        } catch (SQLException e) {
            throw new IllegalStateException(e); // nothing here uses SQL
        }
    }

    /** What exportValues wrote, read as it is asked for. Stops when the controller is cancelled. */
    public static Iterator<byte[]> values(DataInputStream export, RateController controller) throws IOException {
        byte[] first = readValue(export);
        return new Iterator<>() {
            private byte[] next = first;

            @Override
            public boolean hasNext() {
                return next != null;
            }

            @Override
            public byte[] next() {
                if (next == null) {
                    throw new NoSuchElementException();
                }
                requireNotCancelled(controller);
                byte[] value = next;
                try {
                    next = readValue(export);
                } catch (IOException e) {
                    throw new IllegalStateException("Reading the export failed: " + e, e);
                }
                return value;
            }
        };
    }

    private static void requireNotCancelled(RateController controller) {
        if (controller.cancelled()) {
            throw new CancellationException("Cancelled");
        }
    }

    /** Null is written as a length of -1. */
    public static void writeValue(DataOutputStream out, byte[] value) throws IOException {
        out.writeInt(value == null ? -1 : value.length);
        if (value != null) {
            out.write(value);
        }
    }

    public static byte[] readValue(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length == -1) {
            return null;
        }
        if (length < 0) {
            throw new IOException("Not an export: a value of length " + length);
        }
        byte[] value = in.readNBytes(length); // allocates as it reads, so a false length cannot exhaust memory
        if (value.length < length) {
            throw new EOFException();
        }
        return value;
    }

    private String key(WorkUnit unit) {
        return prefix + "/" + unit.getOperationId() + "/" + unit.getTableName() + ".gz";
    }

    /** A multipart upload; closing it before complete() discards what was sent. */
    private final class Upload extends OutputStream {
        private final String key;
        private final String id;
        private final ByteArrayOutputStream part = new ByteArrayOutputStream();
        private final List<CompletedPart> sent = new ArrayList<>();
        private long bytes;
        private boolean closed;

        Upload(String key) {
            this.key = key;
            this.id = s3.createMultipartUpload(b -> b.bucket(bucket).key(key)).uploadId();
        }

        @Override
        public void write(int b) {
            write(new byte[] {(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] data, int offset, int length) {
            part.write(data, offset, length);
            if (part.size() >= PART_BYTES) {
                send();
            }
        }

        private void send() {
            int number = sent.size() + 1;
            String tag = s3.uploadPart(b -> b.bucket(bucket).key(key).uploadId(id).partNumber(number),
                    RequestBody.fromBytes(part.toByteArray())).eTag();
            sent.add(CompletedPart.builder().partNumber(number).eTag(tag).build());
            bytes += part.size();
            part.reset();
        }

        long complete() {
            if (part.size() > 0) {
                send();
            }
            s3.completeMultipartUpload(b -> b.bucket(bucket).key(key).uploadId(id).multipartUpload(m -> m.parts(sent)));
            closed = true;
            return bytes;
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                s3.abortMultipartUpload(b -> b.bucket(bucket).key(key).uploadId(id));
            }
        }
    }
}
