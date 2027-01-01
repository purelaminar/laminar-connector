package io.laminarplatform.connector.aws;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import io.laminarplatform.connector.spi.MigrationMode;
import io.laminarplatform.connector.spi.Target;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClientBuilder;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClient;
import software.amazon.awssdk.services.dynamodb.streams.DynamoDbStreamsClientBuilder;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;

/**
 * Every connector stages dumps in one S3 bucket, set by laminar.aws.staging-bucket and
 * laminar.aws.staging-region. Both are checked on first use, so a deployment that never stages
 * through S3 doesn't need them.
 *
 * <p>A tenant's S3, EBS and DynamoDB resources are reached through the IAM role its target names
 * (connectionConfig.roleArn), assumed with the tenant id as ExternalId, never with the platform's
 * own identity, when laminar.aws.tenant-role-required=true. A service that runs work for several
 * tenants must set it: by default a target with no roleArn uses the platform identity.
 */
@Slf4j
@Component
public class AwsClientProvider {

    private static final int MIN_CONNECTIONS = 50; // the SDK's own default

    private final AwsCredentialsProvider sourceCredentials;
    private final AwsCredentialsProvider destinationCredentials;
    private final String stagingBucket;
    private final String stagingRegion;
    private final URI dynamoDbEndpoint;
    private final boolean tenantRoleRequired;

    private final Map<Key, DynamoDbClient> sourceDynamoDbClients = new ConcurrentHashMap<>();
    private final Map<Key, DynamoDbClient> destinationDynamoDbClients = new ConcurrentHashMap<>();
    private final Map<Key, DynamoDbClient> destinationNoRetryDynamoDbClients = new ConcurrentHashMap<>();
    private final Map<Key, DynamoDbStreamsClient> sourceDynamoDbStreamsClients = new ConcurrentHashMap<>();
    private final Map<Key, S3Client> sourceS3Clients = new ConcurrentHashMap<>();
    private final Map<Key, S3Client> destinationS3Clients = new ConcurrentHashMap<>();
    private final Map<Key, Ec2Client> sourceEc2Clients = new ConcurrentHashMap<>();
    private final Map<Key, Ec2Client> destinationEc2Clients = new ConcurrentHashMap<>();

    /** The role a tenant's target names, assumed with the tenant id as ExternalId. */
    public record TenantRole(String roleArn, String externalId) {
    }

    private record Key(Region region, TenantRole role) {
    }

    /** Single-tenant: a target without roleArn uses the platform identity. For tests and self-hosting. */
    public AwsClientProvider(AwsCredentialsProvider sourceCredentials, AwsCredentialsProvider destinationCredentials,
            String stagingBucket, String stagingRegion) {
        this(sourceCredentials, destinationCredentials, stagingBucket, stagingRegion, "", false);
    }

    /** laminar.aws.dynamodb-endpoint points every DynamoDB client elsewhere, e.g. DynamoDB Local. */
    @Autowired
    public AwsClientProvider(
            @Qualifier("sourceAwsCredentials") AwsCredentialsProvider sourceCredentials,
            @Qualifier("destinationAwsCredentials") AwsCredentialsProvider destinationCredentials,
            @Value("${laminar.aws.staging-bucket:}") String stagingBucket,
            @Value("${laminar.aws.staging-region:}") String stagingRegion,
            @Value("${laminar.aws.dynamodb-endpoint:}") String dynamoDbEndpoint,
            @Value("${laminar.aws.tenant-role-required:false}") boolean tenantRoleRequired) {
        this.tenantRoleRequired = tenantRoleRequired;
        this.sourceCredentials = sourceCredentials;
        this.destinationCredentials = destinationCredentials;
        this.stagingBucket = stagingBucket;
        this.stagingRegion = stagingRegion;
        this.dynamoDbEndpoint = StringUtils.isBlank(dynamoDbEndpoint) ? null : URI.create(dynamoDbEndpoint);
    }

    public String getStagingBucket() {
        return requireSet(stagingBucket, "laminar.aws.staging-bucket");
    }

    public Region getStagingRegion() {
        return Region.of(requireSet(stagingRegion, "laminar.aws.staging-region"));
    }

    public S3Client getStagingS3Client() {
        return getSourceS3Client(getStagingRegion());
    }

    /**
     * What a connector that can also copy directly offers: export and import need somewhere to put the export.
     * Item copy is first, the default, because it needs nothing set up. aws may be null.
     */
    public static List<MigrationMode> migrationModes(AwsClientProvider aws) {
        return aws == null || StringUtils.isBlank(aws.stagingBucket)
                ? List.of(MigrationMode.ITEM_COPY)
                : List.of(MigrationMode.ITEM_COPY, MigrationMode.EXPORT_IMPORT);
    }

    /** The account this service runs as, which must own the staging bucket. DynamoDB asks when a role of another account uses it. */
    public String getStagingBucketOwner() {
        try (StsClient sts = StsClient.builder().region(getStagingRegion()).credentialsProvider(sourceCredentials).build()) {
            return sts.getCallerIdentity().account();
        }
    }

    private static String requireSet(String value, String property) {
        if (StringUtils.isBlank(value)) {
            throw new IllegalStateException(property + " is not set. Connectors stage dumps in S3 and need it.");
        }
        return value;
    }

    /**
     * The role to act as on {@code target}'s resources, or null for the platform identity. A target
     * with no tenant was registered by the platform itself (e.g. the sandbox); null target means a
     * bare region ref, which only a single-tenant deployment accepts.
     */
    public TenantRole roleFor(Target target) {
        String roleArn = target == null || target.getConnectionConfig() == null
                ? null : target.getConnectionConfig().get("roleArn");
        if (StringUtils.isNotBlank(roleArn)) {
            return new TenantRole(roleArn, target.getTenantId());
        }
        if (target != null && StringUtils.isBlank(target.getTenantId())) {
            return null;
        }
        if (tenantRoleRequired) {
            throw new IllegalStateException(target == null
                    ? "AWS work needs a registered target with connectionConfig.roleArn, not a bare region"
                    : "Target " + target.getTargetId() + " needs connectionConfig.roleArn: tenant AWS resources are"
                            + " reached through a role the tenant grants, never the platform identity");
        }
        return null;
    }

    /** True when DynamoDB traffic goes to a fixed endpoint (sandbox proxy, DynamoDB Local), not AWS. */
    public boolean dynamoDbEndpointOverridden() {
        return dynamoDbEndpoint != null;
    }

    public DynamoDbClient getSourceDynamoDbClient(Region region) {
        return getSourceDynamoDbClient(region, null);
    }

    public DynamoDbClient getSourceDynamoDbClient(Region region, TenantRole role) {
        return sourceDynamoDbClients.computeIfAbsent(new Key(region, role),
                k -> dynamoDb(region, credentials(sourceCredentials, k)).build());
    }

    public DynamoDbStreamsClient getSourceDynamoDbStreamsClient(Region region, TenantRole role) {
        return sourceDynamoDbStreamsClients.computeIfAbsent(new Key(region, role), k -> {
            DynamoDbStreamsClientBuilder builder = DynamoDbStreamsClient.builder().region(region)
                    .credentialsProvider(credentials(sourceCredentials, k));
            return (dynamoDbEndpoint == null ? builder : builder.endpointOverride(dynamoDbEndpoint)).build();
        });
    }

    public DynamoDbClient getDestinationDynamoDbClient(Region region) {
        return getDestinationDynamoDbClient(region, null);
    }

    public DynamoDbClient getDestinationDynamoDbClient(Region region, TenantRole role) {
        return destinationDynamoDbClients.computeIfAbsent(new Key(region, role),
                k -> dynamoDb(region, credentials(destinationCredentials, k)).build());
    }

    /**
     * For adaptive writers: the SDK's own retries would hide throttling from the control loop, and
     * its default 50-connection pool would cap concurrency below what the loop asks for.
     * shortcut: the pool is sized by the first caller per region; fine while max-concurrency is one
     * global setting, revisit if it becomes per-operation.
     */
    public DynamoDbClient getDestinationDynamoDbClientWithoutRetries(Region region, TenantRole role, int maxConnections) {
        return destinationNoRetryDynamoDbClients.computeIfAbsent(new Key(region, role),
                k -> dynamoDb(region, credentials(destinationCredentials, k))
                .overrideConfiguration(c -> c.retryPolicy(RetryPolicy.none()))
                .httpClientBuilder(ApacheHttpClient.builder().maxConnections(Math.max(MIN_CONNECTIONS, maxConnections)))
                .build());
    }

    private DynamoDbClientBuilder dynamoDb(Region region, AwsCredentialsProvider credentials) {
        DynamoDbClientBuilder builder = DynamoDbClient.builder().region(region).credentialsProvider(credentials);
        return dynamoDbEndpoint == null ? builder : builder.endpointOverride(dynamoDbEndpoint);
    }

    public S3Client getSourceS3Client(Region region) {
        return getSourceS3Client(region, null);
    }

    public S3Client getSourceS3Client(Region region, TenantRole role) {
        return sourceS3Clients.computeIfAbsent(new Key(region, role),
                k -> S3Client.builder().region(region).credentialsProvider(credentials(sourceCredentials, k)).build());
    }

    public S3Client getDestinationS3Client(Region region, TenantRole role) {
        return destinationS3Clients.computeIfAbsent(new Key(region, role),
                k -> S3Client.builder().region(region).credentialsProvider(credentials(destinationCredentials, k)).build());
    }

    public Ec2Client getSourceEc2Client(Region region, TenantRole role) {
        return sourceEc2Clients.computeIfAbsent(new Key(region, role),
                k -> Ec2Client.builder().region(region).credentialsProvider(credentials(sourceCredentials, k)).build());
    }

    public Ec2Client getDestinationEc2Client(Region region, TenantRole role) {
        return destinationEc2Clients.computeIfAbsent(new Key(region, role),
                k -> Ec2Client.builder().region(region).credentialsProvider(credentials(destinationCredentials, k)).build());
    }

    private static AwsCredentialsProvider credentials(AwsCredentialsProvider base, Key key) {
        TenantRole role = key.role();
        if (role == null) {
            return base;
        }
        StsClient sts = StsClient.builder().region(key.region()).credentialsProvider(base).build();
        return StsAssumeRoleCredentialsProvider.builder()
                .stsClient(sts)
                .refreshRequest(r -> {
                    r.roleArn(role.roleArn()).roleSessionName("laminar");
                    if (StringUtils.isNotBlank(role.externalId())) {
                        r.externalId(role.externalId());
                    }
                })
                .build();
    }

    @PreDestroy
    public void closeAll() {
        sourceDynamoDbClients.values().forEach(DynamoDbClient::close);
        sourceDynamoDbStreamsClients.values().forEach(DynamoDbStreamsClient::close);
        destinationDynamoDbClients.values().forEach(DynamoDbClient::close);
        destinationNoRetryDynamoDbClients.values().forEach(DynamoDbClient::close);
        sourceS3Clients.values().forEach(S3Client::close);
        destinationS3Clients.values().forEach(S3Client::close);
        sourceEc2Clients.values().forEach(Ec2Client::close);
        destinationEc2Clients.values().forEach(Ec2Client::close);
        log.info("Closed all cached AWS clients");
    }
}
