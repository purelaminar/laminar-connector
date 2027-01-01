package io.laminarplatform.connector.redis;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.SyncStatus;
import io.laminarplatform.connector.redis.RedisConnector.KeyIterator;
import io.laminarplatform.connector.redis.RedisConnector.Session;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisFuture;
import io.lettuce.core.TrackingArgs;
import io.lettuce.core.api.push.PushMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;

/**
 * Keeps keys equal while the source is written to. The source pushes the name of every key that changes, as it does for
 * clients that cache values, and the key is then copied whole. What changed without a connection is not known, so
 * each one starts with a comparison of all keys.
 */
@Slf4j
@RequiredArgsConstructor
final class RedisLiveSync {

    private static final int BATCH_KEYS = 100;
    /** What DUMP ends with: the version of its format, and a checksum that includes it. */
    private static final int DUMP_FOOTER_BYTES = 10;
    private static final long IDLE_MS = 200;
    private static final long QUIET_MS = 2_000;
    private static final long RETRY_MS = 1_000;
    private static final long RETRY_LIMIT_NANOS = Duration.ofMinutes(10).toNanos();

    private final Supplier<Session> source;
    private final Supplier<Session> dest;
    private final List<String> prefixes;
    private final DispatchParams params;
    /** Filled by the connection's own thread. */
    private Set<ByteBuffer> changed = new LinkedHashSet<>();
    private boolean flushed;
    /** Everything written before this is on the destination. Null if that is not known for any moment. */
    private Long equalSince;
    private Long failingSince;

    void check() {
        try (Session src = source.get(); Session dst = dest.get()) {
            track(src);
            for (String prefix : prefixes) {
                Validate.validState(!new KeyIterator(dst, prefix).hasNext(), "The destination already has keys for %s", prefix);
            }
        }
    }

    void follow(boolean cutover) {
        while (true) {
            try (Session src = source.get(); Session dst = dest.get()) {
                long began = System.nanoTime();
                track(src);
                compareAll(src, dst);
                equalSince = began;
                if (cutover) {
                    Validate.validState(!writtenWithin(src, dst, QUIET_MS), "The source was written to after the cutover began. Stop the writes and cut over again.");
                    return;
                }
                while (true) {
                    writtenWithin(src, dst, IDLE_MS);
                }
            } catch (RedisException | IllegalStateException e) {
                failingSince = failingSince == null ? Long.valueOf(System.nanoTime()) : failingSince;
                if (!passing(e instanceof IllegalStateException && e.getCause() != null ? e.getCause() : e)
                        || System.nanoTime() - failingSince > RETRY_LIMIT_NANOS) {
                    throw e;
                }
                log.warn("Live sync of {} connects again: {}", prefixes, e.getMessage());
            }
            pause(RETRY_MS);
        }
    }

    private static boolean passing(Throwable e) {
        return e instanceof RedisCommandExecutionException ? StringUtils.startsWithAny(e.getMessage(), "LOADING", "READONLY", "MASTERDOWN")
                : e instanceof RedisException || e instanceof TimeoutException;
    }

    private void track(Session src) {
        synchronized (this) {
            changed = new LinkedHashSet<>();
            flushed = false;
        }
        src.connection().addListener(this::invalidated);
        TrackingArgs every = TrackingArgs.Builder.enabled().bcast();
        try {
            src.connection().sync().clientTracking(prefixes.contains(RedisConnector.ALL_KEYS) ? every : every.prefixes(prefixes.toArray(String[]::new)));
        } catch (RedisCommandExecutionException e) {
            throw new IllegalStateException("The source cannot tell which keys change. That needs Redis 6 or later, and prefixes of which none begins with another: " + e.getMessage());
        }
    }

    private synchronized void invalidated(PushMessage message) {
        if ("invalidate".equals(message.getType())) {
            Object keys = message.getContent(bytes -> ByteBuffer.wrap(bytesOf(bytes))).get(1);
            if (keys instanceof List<?> some) {
                some.forEach(key -> changed.add((ByteBuffer) key));
            } else {
                flushed = true;
            }
        }
    }

    private static byte[] bytesOf(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    /** Applies what changes for so long, or until a key was written, and not just deleted or expired. Whether one was. */
    private boolean writtenWithin(Session src, Session dst, long millis) {
        boolean written = false;
        long start = System.nanoTime();
        do {
            long began = System.nanoTime();
            // Changes are pushed after the answers of the same moment, so the second one is certain to come after them.
            src.connection().sync().ping();
            src.connection().sync().ping();
            List<byte[]> keys;
            boolean all;
            synchronized (this) {
                keys = changed.stream().map(ByteBuffer::array).toList();
                all = flushed;
                changed = new LinkedHashSet<>();
                flushed = false;
            }
            if (all) {
                compareAll(src, dst);
            }
            for (int i = 0; i < keys.size(); i += BATCH_KEYS) {
                written |= copy(src, dst, keys.subList(i, Math.min(i + BATCH_KEYS, keys.size())));
                proceed();
            }
            equalSince = began;
            failingSince = null;
            pause(IDLE_MS);
        } while (!written && System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(millis));
        return written;
    }

    private record Value(RedisFuture<byte[]> dump, RedisFuture<Long> ttl) {

        static Value of(Session session, byte[] key) {
            return new Value(session.connection().async().dump(key), session.connection().async().pttl(key));
        }

        /** Null if there is no such key. */
        byte[] bytes() {
            byte[] bytes = RedisConnector.await(dump);
            return ttlMs() == -2 ? null : bytes;
        }

        long ttlMs() {
            return RedisConnector.await(ttl);
        }

        /** The same value may have another form on another version. It is then copied again, which does no harm. */
        boolean sameAs(Value other) {
            byte[] mine = bytes();
            byte[] theirs = other.bytes();
            return mine != null && theirs != null && ttlMs() == -1 == (other.ttlMs() == -1) && Math.abs(ttlMs() - other.ttlMs()) <= RedisConnector.SAME_TTL_MS
                    && Arrays.equals(mine, 0, mine.length - DUMP_FOOTER_BYTES, theirs, 0, theirs.length - DUMP_FOOTER_BYTES);
        }
    }

    /** Whether any of the keys is on the source. */
    private static boolean copy(Session src, Session dst, List<byte[]> keys) {
        return write(dst, keys, keys.stream().map(key -> Value.of(src, key)).toList());
    }

    private static boolean write(Session dst, List<byte[]> keys, List<Value> values) {
        List<RedisFuture<?>> writes = new ArrayList<>();
        boolean any = false;
        for (int i = 0; i < keys.size(); i++) {
            byte[] value = values.get(i).bytes();
            any |= value != null;
            writes.add(value == null ? dst.connection().async().unlink(keys.get(i))
                    : dst.connection().async().restore(keys.get(i), value, RedisConnector.lifetime(values.get(i).ttlMs()).replace()));
        }
        writes.forEach(RedisConnector::await);
        return any;
    }

    private void compareAll(Session src, Session dst) {
        for (String prefix : prefixes) {
            inBatches(new KeyIterator(src, prefix), keys -> {
                List<Value> here = keys.stream().map(key -> Value.of(src, key)).toList();
                List<Value> there = keys.stream().map(key -> Value.of(dst, key)).toList();
                List<byte[]> differing = new ArrayList<>();
                List<Value> values = new ArrayList<>();
                for (int i = 0; i < keys.size(); i++) {
                    if (!here.get(i).sameAs(there.get(i))) {
                        differing.add(keys.get(i));
                        values.add(here.get(i));
                    }
                }
                write(dst, differing, values);
            });
            inBatches(new KeyIterator(dst, prefix), keys -> {
                List<RedisFuture<Long>> here = keys.stream().map(key -> src.connection().async().exists(key)).toList();
                List<byte[]> gone = new ArrayList<>();
                for (int i = 0; i < keys.size(); i++) {
                    if (RedisConnector.await(here.get(i)) == 0) {
                        gone.add(keys.get(i));
                    }
                }
                copy(src, dst, gone);
            });
        }
    }

    private interface Batch {
        void accept(List<byte[]> keys);
    }

    private void inBatches(Iterator<byte[]> keys, Batch batch) {
        List<byte[]> some = new ArrayList<>();
        while (keys.hasNext()) {
            some.add(keys.next());
            if (some.size() == BATCH_KEYS || !keys.hasNext()) {
                batch.accept(some);
                some = new ArrayList<>();
                proceed();
            }
        }
    }

    private void proceed() {
        if (params.controller().cancelled()) {
            throw new CancellationException("Cancelled");
        }
        if (equalSince != null && params.getSyncListener() != null) {
            params.getSyncListener().accept(new SyncStatus(null, 0, TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - equalSince)));
        }
    }

    private void pause(long millis) {
        proceed();
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted");
        }
    }
}
