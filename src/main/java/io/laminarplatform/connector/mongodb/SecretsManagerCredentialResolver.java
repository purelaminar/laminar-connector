package io.laminarplatform.connector.mongodb;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.laminarplatform.connector.CredentialResolver;
import lombok.RequiredArgsConstructor;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;

// Explicit bean name: each connector package has a resolver with this simple name, and Spring's
// default bean names ignore the package.
@Component("mongodbSecretsManagerCredentialResolver")
@ConditionalOnProperty(name = "laminar.vault.enabled", havingValue = "false", matchIfMissing = true)
@RequiredArgsConstructor
public class SecretsManagerCredentialResolver implements CredentialResolver<MongoDBCredentials> {

    private final ObjectMapper objectMapper;

    public MongoDBCredentials resolve(String credentialRef) {
        try (SecretsManagerClient client = SecretsManagerClient.builder().build()) {
            String secretJson = client.getSecretValue(
                    GetSecretValueRequest.builder().secretId(credentialRef).build()).secretString();
            JsonNode node = objectMapper.readTree(secretJson);
            return new MongoDBCredentials(node.path("username").asText(), node.path("password").asText());
        } catch (Exception e) {
            throw new IllegalStateException("Unable to resolve MongoDB credentials for " + credentialRef, e);
        }
    }
}
