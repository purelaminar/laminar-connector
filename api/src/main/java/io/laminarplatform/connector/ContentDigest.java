package io.laminarplatform.connector;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * A checksum of a table's contents that does not depend on the order items are read in. Add each item's
 * fields, call endItem, and compare the digests of the two sides with differingItems. Memory use is fixed.
 *
 * <p>Each item is hashed with SHA-256 and its hash added to one of 65,536 sums that the hash picks. An item
 * that is missing, extra or changed alters the one or two sums it belongs to.
 */
public final class ContentDigest {

    private static final int BUCKETS = 1 << 16;

    private final long[] sums = new long[BUCKETS * 2];
    private final MessageDigest item;
    private long count;

    public ContentDigest() {
        try {
            item = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e); // every Java platform has it
        }
    }

    /** A field of the current item; null is different from empty. */
    public ContentDigest add(byte[] field) {
        // The length keeps ("ab", "c") apart from ("a", "bc").
        item.update(ByteBuffer.allocate(Integer.BYTES).putInt(field == null ? -1 : field.length).flip());
        if (field != null) {
            item.update(field);
        }
        return this;
    }

    public ContentDigest add(String field) {
        return add(field == null ? null : field.getBytes(StandardCharsets.UTF_8));
    }

    public void endItem() {
        ByteBuffer hash = ByteBuffer.wrap(item.digest());
        int bucket = Short.toUnsignedInt(hash.getShort(0));
        sums[2 * bucket] += hash.getLong(8);
        sums[2 * bucket + 1] += hash.getLong(16);
        count++;
    }

    public long count() {
        return count;
    }

    /** 0 if both sides hold the same items; otherwise at least this many differ, and possibly more. */
    public static long differingItems(ContentDigest source, ContentDigest dest) {
        int changed = 0;
        for (int i = 0; i < source.sums.length; i += 2) {
            if (source.sums[i] != dest.sums[i] || source.sums[i + 1] != dest.sums[i + 1]) {
                changed++;
            }
        }
        // A changed item alters up to two sums: the one it left and the one it moved to.
        return Math.max((changed + 1) / 2, Math.abs(source.count - dest.count));
    }
}
