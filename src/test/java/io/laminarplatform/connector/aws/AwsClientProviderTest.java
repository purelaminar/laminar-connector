package io.laminarplatform.connector.aws;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

import io.laminarplatform.connector.spi.Target;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.regions.Region;

class AwsClientProviderTest {

    @Test
    void stagingSettingsComeFromConfiguration() {
        AwsClientProvider provider = provider("laminar-staging", "eu-west-1");

        assertThat(provider.getStagingBucket()).isEqualTo("laminar-staging");
        assertThat(provider.getStagingRegion()).isEqualTo(Region.EU_WEST_1);
    }

    @Test
    void unsetStagingSettingsFailWithThePropertyName() {
        AwsClientProvider provider = provider("", "");

        assertThatThrownBy(provider::getStagingBucket).hasMessageContaining("laminar.aws.staging-bucket");
        assertThatThrownBy(provider::getStagingS3Client).hasMessageContaining("laminar.aws.staging-region");
    }

    private static AwsClientProvider provider(String bucket, String region) {
        return new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                bucket, region);
    }

    private static AwsClientProvider multiTenant() {
        return new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "bucket", "us-east-1", "", true);
    }

    private static Target target(String tenantId, Map<String, String> config) {
        return Target.builder().targetId("t-1").tenantId(tenantId)
                .connectionConfig(config).build();
    }

    @Test
    void aTenantTargetIsReachedThroughItsOwnRoleWithTheTenantAsExternalId() {
        AwsClientProvider.TenantRole role = multiTenant()
                .roleFor(target("tenant-a", Map.of("roleArn", "arn:aws:iam::1:role/r")));

        assertThat(role).isEqualTo(new AwsClientProvider.TenantRole("arn:aws:iam::1:role/r", "tenant-a"));
    }

    @Test
    void aTenantTargetWithoutARoleOrABareRegionIsRefused() {
        assertThatThrownBy(() -> multiTenant().roleFor(target("tenant-a", Map.of("bucket", "b"))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> multiTenant().roleFor(null)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void platformTargetsAndSingleTenantDeploymentsUseThePlatformIdentity() {
        assertThat(multiTenant().roleFor(target("", Map.of()))).isNull();
        assertThat(provider("bucket", "us-east-1").roleFor(null)).isNull();
    }

    @Test
    void onlyAnEndpointOverrideMarksDynamoDbAsNotAws() {
        assertThat(multiTenant().dynamoDbEndpointOverridden()).isFalse();
        assertThat(new AwsClientProvider(AnonymousCredentialsProvider.create(), AnonymousCredentialsProvider.create(),
                "bucket", "us-east-1", "http://capacity-proxy:8001", true).dynamoDbEndpointOverridden()).isTrue();
    }
}
