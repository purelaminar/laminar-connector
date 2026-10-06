package io.laminarplatform.connector.postgresql;

import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.laminarplatform.connector.CredentialResolver;
import lombok.RequiredArgsConstructor;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;

// Explicit bean name: each connector package has a resolver with this simple name, and Spring's
// default bean names ignore the package.
@Component("postgresqlSecretsManagerCredentialResolver")
@RequiredArgsConstructor
public class SecretsManagerCredentialResolver implements CredentialResolver<PostgreSQLCredentials> {

    private final ObjectMapper objectMapper;

    public PostgreSQLCredentials resolve(String credentialRef) {
        try (SecretsManagerClient client = SecretsManagerClient.builder().build()) {
            String secretJson = client.getSecretValue(
                    GetSecretValueRequest.builder().secretId(credentialRef).build()).secretString();
            JsonNode node = objectMapper.readTree(secretJson);
            return new PostgreSQLCredentials(node.path("username").asText(), node.path("password").asText());
        } catch (Exception e) {
            throw new IllegalStateException("Unable to resolve PostgreSQL credentials for " + credentialRef, e);
        }
    }
}
