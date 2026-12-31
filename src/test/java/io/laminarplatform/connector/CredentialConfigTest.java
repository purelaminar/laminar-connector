package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.SecretReader.Secret;
import io.laminarplatform.connector.postgresql.PostgreSQLCredentials;
import io.laminarplatform.connector.spi.FeatureFlags;
import org.springframework.vault.core.VaultTemplate;
import org.springframework.vault.core.VaultVersionedKeyValueOperations;
import org.springframework.vault.support.Versioned;

class CredentialConfigTest {

    private final VaultVersionedKeyValueOperations kv = mock(VaultVersionedKeyValueOperations.class);

    private SecretReader vaultReader() {
        VaultTemplate vault = mock(VaultTemplate.class);
        when(vault.opsForVersionedKeyValue("secret")).thenReturn(kv);
        return new SecretReader(null, vault, "secret");
    }

    @Test
    void readsALoginFromVault() {
        when(kv.get("db/one")).thenReturn(Versioned.create(Map.of("username", "app", "password", "pw")));

        var login = new CredentialConfig(vaultReader(), true).mysqlCredentials().resolve("db/one");

        assertThat(login.getUsername()).isEqualTo("app");
        assertThat(login.getPassword()).isEqualTo("pw");
    }

    @Test
    void aMissingSecretOrFieldIsAnErrorNotTheTextNull() {
        when(kv.get("db/no-password")).thenReturn(Versioned.create(Map.of("username", "app")));
        var resolver = new CredentialConfig(vaultReader(), true).mysqlCredentials();

        assertThatThrownBy(() -> resolver.resolve("db/no-password")).hasMessageContaining("no password");
        assertThatThrownBy(() -> resolver.resolve("db/absent")).hasMessageContaining("No Vault secret");
    }

    @Test
    void postgresUsesVaultOnlyForCredentialsTheFlagCovers() {
        SecretReader reader = mock(SecretReader.class);
        when(reader.read("aws-ref", false)).thenReturn(new Secret("aws-ref", Map.of("username", "aws", "password", "p")));
        when(reader.read("vault-ref", true)).thenReturn(new Secret("vault-ref", Map.of("username", "vault", "password", "p")));
        FeatureFlags flags = mock(FeatureFlags.class);
        when(flags.isEnabled(CredentialConfig.POSTGRES_VAULT_FLAG, "vault-ref")).thenReturn(true);

        CredentialResolver<PostgreSQLCredentials> resolver = new CredentialConfig(reader, true).postgresCredentials(flags);

        assertThat(resolver.resolve("aws-ref").getUsername()).isEqualTo("aws");
        assertThat(resolver.resolve("vault-ref").getUsername()).isEqualTo("vault");
    }
}
