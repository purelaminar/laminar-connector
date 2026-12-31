package io.laminarplatform.connector;

import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.lang.Nullable;
import org.springframework.stereotype.Component;
import org.springframework.vault.core.VaultTemplate;
import org.springframework.vault.support.Versioned;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;

/** Reads a secret's fields from AWS Secrets Manager or Vault. A missing or blank field is an error, never an empty login. */
@Component
public class SecretReader {

    /** One secret's fields. */
    public record Secret(String credentialRef, Map<String, Object> fields) {
        public String get(String field) {
            Object value = fields.get(field);
            if (value == null || StringUtils.isBlank(value.toString())) {
                throw new IllegalStateException("Secret " + credentialRef + " has no " + field);
            }
            return value.toString();
        }
    }

    private final ObjectMapper objectMapper;
    private final VaultTemplate vaultTemplate;
    private final String kvBackend;

    /** vaultTemplate may be null if no secret is read from Vault. */
    public SecretReader(ObjectMapper objectMapper, @Nullable VaultTemplate vaultTemplate,
            @Value("${laminar.vault.kv-backend:secret}") String kvBackend) {
        this.objectMapper = objectMapper;
        this.vaultTemplate = vaultTemplate;
        this.kvBackend = kvBackend;
    }

    public Secret read(String credentialRef, boolean fromVault) {
        return new Secret(credentialRef, fromVault ? vault(credentialRef) : secretsManager(credentialRef));
    }

    private Map<String, Object> vault(String credentialRef) {
        Validate.validState(vaultTemplate != null, "Reading %s needs a VaultTemplate bean", credentialRef);
        Versioned<Map<String, Object>> response = vaultTemplate.opsForVersionedKeyValue(kvBackend).get(credentialRef);
        if (response == null || response.getData() == null) {
            throw new IllegalStateException("No Vault secret found at " + kvBackend + "/" + credentialRef);
        }
        return response.getData();
    }

    private Map<String, Object> secretsManager(String credentialRef) {
        try (SecretsManagerClient client = SecretsManagerClient.create()) {
            String json = client.getSecretValue(
                    GetSecretValueRequest.builder().secretId(credentialRef).build()).secretString();
            return objectMapper.readValue(json, new TypeReference<Map<String, Object>>() { });
        } catch (JsonProcessingException e) {
            // No cause: Jackson's message can quote the secret.
            throw new IllegalStateException("Secret " + credentialRef + " is not a JSON object");
        } catch (RuntimeException e) {
            throw new IllegalStateException("Unable to read secret " + credentialRef, e);
        }
    }
}
