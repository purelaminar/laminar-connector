package io.laminarplatform.connector.cosmosdb;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.laminarplatform.connector.CredentialResolver;
import lombok.RequiredArgsConstructor;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;

@Component("cosmosdbSecretsManagerCredentialResolver")
@ConditionalOnProperty(name = "laminar.vault.enabled", havingValue = "false", matchIfMissing = true)
@RequiredArgsConstructor
public class SecretsManagerCredentialResolver implements CredentialResolver<CosmosDBCredentials> {

    private final ObjectMapper objectMapper;

    public CosmosDBCredentials resolve(String credentialRef) {
        try (SecretsManagerClient client = SecretsManagerClient.builder().build()) {
            String secretJson = client.getSecretValue(
                    GetSecretValueRequest.builder().secretId(credentialRef).build()).secretString();
            JsonNode node = objectMapper.readTree(secretJson);
            return new CosmosDBCredentials(node.path("accountKey").asText());
        } catch (Exception e) {
            throw new IllegalStateException("Unable to resolve Cosmos DB credentials for " + credentialRef, e);
        }
    }
}
