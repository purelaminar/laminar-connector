package io.laminarplatform.connector.postgresql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.Test;

import org.springframework.vault.core.VaultTemplate;
import org.springframework.vault.core.VaultVersionedKeyValueOperations;
import org.springframework.vault.support.Versioned;

class VaultCredentialResolverTest {

    private static final String KV_BACKEND = "secret";

    @Test
    void resolvesUsernameAndPasswordFromTheKvV2Secret() {
        VaultTemplate vaultTemplate = mock(VaultTemplate.class);
        VaultVersionedKeyValueOperations kvOps = mock(VaultVersionedKeyValueOperations.class);
        when(vaultTemplate.opsForVersionedKeyValue(KV_BACKEND)).thenReturn(kvOps);
        when(kvOps.get("db/postgres-primary"))
                .thenReturn(Versioned.create(Map.of("username", "laminar_app", "password", "s3cr3t")));

        VaultCredentialResolver resolver = new VaultCredentialResolver(vaultTemplate, KV_BACKEND);
        PostgreSQLCredentials credentials = resolver.resolve("db/postgres-primary");

        assertThat(credentials.getUsername()).isEqualTo("laminar_app");
        assertThat(credentials.getPassword()).isEqualTo("s3cr3t");
    }

    @Test
    void throwsWhenNoSecretExistsAtThePath() {
        VaultTemplate vaultTemplate = mock(VaultTemplate.class);
        VaultVersionedKeyValueOperations kvOps = mock(VaultVersionedKeyValueOperations.class);
        when(vaultTemplate.opsForVersionedKeyValue(KV_BACKEND)).thenReturn(kvOps);
        when(kvOps.get("missing")).thenReturn(null);

        VaultCredentialResolver resolver = new VaultCredentialResolver(vaultTemplate, KV_BACKEND);

        assertThatThrownBy(() -> resolver.resolve("missing")).isInstanceOf(IllegalStateException.class);
    }
}
