package io.laminarplatform.connector.aws;

import java.net.URI;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClientBuilder;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * Every connector stages dumps in one S3 bucket, set by laminar.aws.staging-bucket and
 * laminar.aws.staging-region. Both are checked on first use, so a deployment that never stages
 * through S3 doesn't need them.
 */
@Slf4j
@Component
public class AwsClientProvider {

    private final AwsCredentialsProvider sourceCredentials;
    private final AwsCredentialsProvider destinationCredentials;
    private final String stagingBucket;
    private final String stagingRegion;
    private final URI dynamoDbEndpoint;

    private final Map<Region, DynamoDbClient> sourceDynamoDbClients = new ConcurrentHashMap<>();
    private final Map<Region, DynamoDbClient> destinationDynamoDbClients = new ConcurrentHashMap<>();
    private final Map<Region, DynamoDbClient> destinationNoRetryDynamoDbClients = new ConcurrentHashMap<>();
    private final Map<Region, S3Client> sourceS3Clients = new ConcurrentHashMap<>();
    private final Map<Region, S3Client> destinationS3Clients = new ConcurrentHashMap<>();
    private final Map<Region, Ec2Client> sourceEc2Clients = new ConcurrentHashMap<>();
    private final Map<Region, Ec2Client> destinationEc2Clients = new ConcurrentHashMap<>();

    public AwsClientProvider(AwsCredentialsProvider sourceCredentials, AwsCredentialsProvider destinationCredentials,
            String stagingBucket, String stagingRegion) {
        this(sourceCredentials, destinationCredentials, stagingBucket, stagingRegion, "");
    }

    /** laminar.aws.dynamodb-endpoint points every DynamoDB client elsewhere, e.g. DynamoDB Local. */
    @Autowired
    public AwsClientProvider(
            @Qualifier("sourceAwsCredentials") AwsCredentialsProvider sourceCredentials,
            @Qualifier("destinationAwsCredentials") AwsCredentialsProvider destinationCredentials,
            @Value("${laminar.aws.staging-bucket:}") String stagingBucket,
            @Value("${laminar.aws.staging-region:}") String stagingRegion,
            @Value("${laminar.aws.dynamodb-endpoint:}") String dynamoDbEndpoint) {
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

    private static String requireSet(String value, String property) {
        if (StringUtils.isBlank(value)) {
            throw new IllegalStateException(property + " is not set. Connectors stage dumps in S3 and need it.");
        }
        return value;
    }

    public DynamoDbClient getSourceDynamoDbClient(Region region) {
        return sourceDynamoDbClients.computeIfAbsent(region, r -> dynamoDb(r, sourceCredentials).build());
    }

    public DynamoDbClient getDestinationDynamoDbClient(Region region) {
        return destinationDynamoDbClients.computeIfAbsent(region, r -> dynamoDb(r, destinationCredentials).build());
    }

    /**
     * For adaptive writers: the SDK's own retries would hide throttling from the control loop, and
     * its default 50-connection pool would cap concurrency below what the loop asks for.
     * shortcut: the pool is sized by the first caller per region; fine while max-concurrency is one
     * global setting, revisit if it becomes per-operation.
     */
    public DynamoDbClient getDestinationDynamoDbClientWithoutRetries(Region region, int maxConnections) {
        return destinationNoRetryDynamoDbClients.computeIfAbsent(region, r -> dynamoDb(r, destinationCredentials)
                .overrideConfiguration(c -> c.retryPolicy(RetryPolicy.none()))
                .httpClientBuilder(ApacheHttpClient.builder().maxConnections(Math.max(50, maxConnections)))
                .build());
    }

    private DynamoDbClientBuilder dynamoDb(Region region, AwsCredentialsProvider credentials) {
        DynamoDbClientBuilder builder = DynamoDbClient.builder().region(region).credentialsProvider(credentials);
        return dynamoDbEndpoint == null ? builder : builder.endpointOverride(dynamoDbEndpoint);
    }

    public S3Client getSourceS3Client(Region region) {
        return sourceS3Clients.computeIfAbsent(region,
                r -> S3Client.builder().region(r).credentialsProvider(sourceCredentials).build());
    }

    public S3Client getDestinationS3Client(Region region) {
        return destinationS3Clients.computeIfAbsent(region,
                r -> S3Client.builder().region(r).credentialsProvider(destinationCredentials).build());
    }

    public Ec2Client getSourceEc2Client(Region region) {
        return sourceEc2Clients.computeIfAbsent(region,
                r -> Ec2Client.builder().region(r).credentialsProvider(sourceCredentials).build());
    }

    public Ec2Client getDestinationEc2Client(Region region) {
        return destinationEc2Clients.computeIfAbsent(region,
                r -> Ec2Client.builder().region(r).credentialsProvider(destinationCredentials).build());
    }

    @PreDestroy
    public void closeAll() {
        sourceDynamoDbClients.values().forEach(DynamoDbClient::close);
        destinationDynamoDbClients.values().forEach(DynamoDbClient::close);
        destinationNoRetryDynamoDbClients.values().forEach(DynamoDbClient::close);
        sourceS3Clients.values().forEach(S3Client::close);
        destinationS3Clients.values().forEach(S3Client::close);
        sourceEc2Clients.values().forEach(Ec2Client::close);
        destinationEc2Clients.values().forEach(Ec2Client::close);
        log.info("Closed all cached AWS clients");
    }
}
