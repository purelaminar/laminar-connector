package io.laminarplatform.connector;

import java.net.URI;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import io.laminarplatform.connector.aws.AwsClientProvider;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

/** An S3 emulator holding the bucket "staging". */
public final class StagingBucket extends GenericContainer<StagingBucket> {

    public StagingBucket() {
        super("adobe/s3mock:3.12.0");
        withExposedPorts(9090).withEnv("initialBuckets", "staging").waitingFor(Wait.forHttp("/favicon.ico").forPort(9090));
    }

    public S3Client client() {
        return S3Client.builder().region(Region.US_EAST_1).credentialsProvider(AnonymousCredentialsProvider.create())
                .endpointOverride(URI.create("http://" + getHost() + ":" + getFirstMappedPort())).forcePathStyle(true).build();
    }

    public AwsClientProvider provider() {
        S3Client s3 = client();
        return new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(), "staging", "us-east-1") {
            @Override
            public S3Client getStagingS3Client() {
                return s3;
            }
        };
    }
}
