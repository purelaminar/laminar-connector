package io.laminarplatform.connector.bigtable;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.laminarplatform.connector.CredentialResolver;
import lombok.RequiredArgsConstructor;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;

@Component("bigtableSecretsManagerCredentialResolver")
@ConditionalOnProperty(name = "laminar.vault.enabled", havingValue = "false", matchIfMissing = true)
@RequiredArgsConstructor
public class SecretsManagerCredentialResolver implements CredentialResolver<BigtableCredentials> {

    private final ObjectMapper objectMapper;

    public BigtableCredentials resolve(String credentialRef) {
        try (SecretsManagerClient client = SecretsManagerClient.builder().build()) {
            String secretJson = client.getSecretValue(
                    GetSecretValueRequest.builder().secretId(credentialRef).build()).secretString();
            JsonNode node = objectMapper.readTree(secretJson);
            return new BigtableCredentials(node.path("serviceAccountJson").asText());
        } catch (Exception e) {
            throw new IllegalStateException("Unable to resolve Bigtable credentials for " + credentialRef, e);
        }
    }
}
