package io.laminarplatform.connector;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import io.laminarplatform.connector.CredentialResolver;
import io.laminarplatform.connector.SecretReader.Secret;
import io.laminarplatform.connector.bigtable.BigtableCredentials;
import io.laminarplatform.connector.cassandra.CassandraCredentials;
import io.laminarplatform.connector.cosmosdb.CosmosDBCredentials;
import io.laminarplatform.connector.mongodb.MongoDBCredentials;
import io.laminarplatform.connector.mysql.MySQLCredentials;
import io.laminarplatform.connector.oracle.OracleCredentials;
import io.laminarplatform.connector.postgresql.PostgreSQLCredentials;
import io.laminarplatform.connector.redis.RedisCredentials;
import io.laminarplatform.connector.spi.FeatureFlags;

/** How each connector's login is built from its secret. To resolve one another way, declare your own resolver bean as @Primary. */
@Configuration
public class CredentialConfig {

    static final String POSTGRES_VAULT_FLAG = "vault-credential-resolver";

    private final SecretReader secrets;
    private final boolean vaultEnabled;

    public CredentialConfig(SecretReader secrets, @Value("${laminar.vault.enabled:false}") boolean vaultEnabled) {
        this.secrets = secrets;
        this.vaultEnabled = vaultEnabled;
    }

    /** PostgreSQL moves to Vault one credential at a time, by feature flag; laminar.vault.enabled does not apply to it. */
    @Bean
    public CredentialResolver<PostgreSQLCredentials> postgresCredentials(FeatureFlags flags) {
        return ref -> {
            Secret secret = secrets.read(ref, flags.isEnabled(POSTGRES_VAULT_FLAG, ref));
            return new PostgreSQLCredentials(secret.get("username"), secret.get("password"));
        };
    }

    @Bean
    public CredentialResolver<MySQLCredentials> mysqlCredentials() {
        return ref -> {
            Secret secret = secrets.read(ref, vaultEnabled);
            return new MySQLCredentials(secret.get("username"), secret.get("password"));
        };
    }

    @Bean
    public CredentialResolver<MongoDBCredentials> mongoCredentials() {
        return ref -> {
            Secret secret = secrets.read(ref, vaultEnabled);
            return new MongoDBCredentials(secret.get("username"), secret.get("password"));
        };
    }

    @Bean
    public CredentialResolver<OracleCredentials> oracleCredentials() {
        return ref -> {
            Secret secret = secrets.read(ref, vaultEnabled);
            return new OracleCredentials(secret.get("username"), secret.get("password"));
        };
    }

    @Bean
    public CredentialResolver<CassandraCredentials> cassandraCredentials() {
        return ref -> {
            Secret secret = secrets.read(ref, vaultEnabled);
            return new CassandraCredentials(secret.get("username"), secret.get("password"));
        };
    }

    /** Redis logs in as "default" when the secret names no user. */
    @Bean
    public CredentialResolver<RedisCredentials> redisCredentials() {
        return ref -> {
            Secret secret = secrets.read(ref, vaultEnabled);
            String username = secret.fields().containsKey("username") ? secret.get("username") : "default";
            return new RedisCredentials(username, secret.get("password"));
        };
    }

    @Bean
    public CredentialResolver<BigtableCredentials> bigtableCredentials() {
        return ref -> new BigtableCredentials(secrets.read(ref, vaultEnabled).get("serviceAccountJson"));
    }

    @Bean
    public CredentialResolver<CosmosDBCredentials> cosmosCredentials() {
        return ref -> new CosmosDBCredentials(secrets.read(ref, vaultEnabled).get("accountKey"));
    }

    /** Every field of the secret, for connectors with no credential type of their own. */
    @Bean
    public CredentialResolver<Map<String, Object>> secretFields() {
        return ref -> secrets.read(ref, vaultEnabled).fields();
    }
}
