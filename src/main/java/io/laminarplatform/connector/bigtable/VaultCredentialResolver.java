package io.laminarplatform.connector.bigtable;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import io.laminarplatform.connector.CredentialResolver;
import org.springframework.vault.core.VaultTemplate;
import org.springframework.vault.support.Versioned;

@Component("bigtableVaultCredentialResolver")
@ConditionalOnProperty(name = "laminar.vault.enabled", havingValue = "true")
public class VaultCredentialResolver implements CredentialResolver<BigtableCredentials> {

    private final VaultTemplate vaultTemplate;
    private final String kvBackend;

    public VaultCredentialResolver(VaultTemplate vaultTemplate,
            @Value("${laminar.vault.kv-backend:secret}") String kvBackend) {
        this.vaultTemplate = vaultTemplate;
        this.kvBackend = kvBackend;
    }

    @Override
    public BigtableCredentials resolve(String credentialRef) {
        Map<String, Object> data = readSecret(credentialRef);
        return new BigtableCredentials(String.valueOf(data.get("serviceAccountJson")));
    }

    private Map<String, Object> readSecret(String credentialRef) {
        Versioned<Map<String, Object>> response = vaultTemplate.opsForVersionedKeyValue(kvBackend).get(credentialRef);
        if (response == null || response.getData() == null) {
            throw new IllegalStateException("No Vault secret found at " + kvBackend + "/" + credentialRef);
        }
        return response.getData();
    }
}
