package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.UUID;

import org.junit.jupiter.api.Test;

class JdbcCopyCursorTest {

    @Test
    void keysRoundTripAsTheSameKindOfValue() {
        UUID id = UUID.randomUUID();
        assertThat(JdbcCopy.decodeKey(JdbcCopy.encodeKey(42))).isEqualTo(42L);
        assertThat(JdbcCopy.decodeKey(JdbcCopy.encodeKey(Long.MAX_VALUE))).isEqualTo(Long.MAX_VALUE);
        assertThat(JdbcCopy.decodeKey(JdbcCopy.encodeKey(new BigInteger("18446744073709551615"))))
                .isEqualTo(new BigDecimal("18446744073709551615"));
        assertThat(JdbcCopy.decodeKey(JdbcCopy.encodeKey(new BigDecimal("1E+3")))).isEqualTo(new BigDecimal("1000"));
        assertThat(JdbcCopy.decodeKey(JdbcCopy.encodeKey("item-0000042"))).isEqualTo("item-0000042");
        assertThat(JdbcCopy.decodeKey(JdbcCopy.encodeKey("S:has:colons"))).isEqualTo("S:has:colons");
        assertThat(JdbcCopy.decodeKey(JdbcCopy.encodeKey(id))).isEqualTo(id);
    }

    @Test
    void unsupportedKeyTypesGetNoCursor() {
        assertThat(JdbcCopy.encodeKey(new byte[] {1})).isNull();
        assertThat(JdbcCopy.encodeKey(java.sql.Timestamp.valueOf("2026-01-01 00:00:00"))).isNull();
        assertThat(JdbcCopy.encodeKey(null)).isNull();
    }
}
