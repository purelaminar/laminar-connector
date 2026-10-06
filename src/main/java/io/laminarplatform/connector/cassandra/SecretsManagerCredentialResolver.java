package io.laminarplatform.connector.cassandra;

import org.apache.commons.lang3.StringUtils;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.laminarplatform.connector.CredentialResolver;
import lombok.RequiredArgsConstructor;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;

/**
 * Unlike the other resolvers, a blank credentialRef is valid: the cluster may run without an
 * authenticator.
 */
// Explicit bean name: each connector package has a resolver with this simple name, and Spring's
// default bean names ignore the package.
@Component("cassandraSecretsManagerCredentialResolver")
@ConditionalOnProperty(name = "laminar.vault.enabled", havingValue = "false", matchIfMissing = true)
@RequiredArgsConstructor
public class SecretsManagerCredentialResolver implements CredentialResolver<CassandraCredentials> {

    private final ObjectMapper objectMapper;

    public CassandraCredentials resolve(String credentialRef) {
        if (StringUtils.isBlank(credentialRef)) {
            return new CassandraCredentials(null, null);
        }
        try (SecretsManagerClient client = SecretsManagerClient.builder().build()) {
            String secretJson = client.getSecretValue(
                    GetSecretValueRequest.builder().secretId(credentialRef).build()).secretString();
            JsonNode node = objectMapper.readTree(secretJson);
            return new CassandraCredentials(node.path("username").asText(), node.path("password").asText());
        } catch (Exception e) {
            throw new IllegalStateException("Unable to resolve Cassandra credentials for " + credentialRef, e);
        }
    }
}
