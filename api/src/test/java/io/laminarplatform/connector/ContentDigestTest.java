package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

class ContentDigestTest {

    private static long differing(List<String[]> source, List<String[]> dest) {
        return ContentDigest.differingItems(digest(source), digest(dest));
    }

    private static ContentDigest digest(List<String[]> items) {
        ContentDigest digest = new ContentDigest();
        for (String[] item : items) {
            Arrays.stream(item).forEach(digest::add);
            digest.endItem();
        }
        return digest;
    }

    private static List<String[]> items(int count) {
        return new java.util.ArrayList<>(IntStream.range(0, count).mapToObj(i -> new String[] {"id-" + i, "v"}).toList());
    }

    @Test
    void theSameItemsInAnotherOrderMatch() {
        List<String[]> shuffled = items(5_000);
        Collections.shuffle(shuffled);

        assertThat(differing(items(5_000), shuffled)).isZero();
    }

    @Test
    void oneChangedMissingExtraOrRepeatedItemIsFound() {
        List<String[]> changed = items(5_000);
        changed.set(17, new String[] {"id-17", "w"});
        List<String[]> repeated = items(5_000);
        repeated.set(17, repeated.get(18)); // the count is still right

        assertThat(differing(items(5_000), changed)).isEqualTo(1);
        assertThat(differing(items(5_000), items(4_999))).isEqualTo(1);
        assertThat(differing(items(5_000), items(5_001))).isEqualTo(1);
        assertThat(differing(items(5_000), repeated)).isPositive();
    }

    @Test
    void itNeverReportsMoreDifferencesThanThereAre() {
        List<String[]> changed = items(5_000);
        for (int i = 0; i < 3_000; i++) {
            changed.set(i, new String[] {"id-" + i, "w"});
        }

        assertThat(differing(items(5_000), changed)).isBetween(1_000L, 3_000L);
    }

    @Test
    void fieldsAreKeptApart() {
        assertThat(differing(List.<String[]>of(new String[] {"ab", "c"}), List.<String[]>of(new String[] {"a", "bc"}))).isEqualTo(1);
        assertThat(differing(List.<String[]>of(new String[] {"a", null}), List.<String[]>of(new String[] {"a", ""}))).isEqualTo(1);
    }
}
