package io.laminarplatform.connector.s3;

import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.laminarplatform.connector.CapabilityManifest;
import io.laminarplatform.connector.CapabilitySet;
import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.ContentDigest;
import io.laminarplatform.connector.DispatchParams;
import io.laminarplatform.connector.HealthStatus;
import io.laminarplatform.connector.LaminarConnector;
import io.laminarplatform.connector.ProbeShape;
import io.laminarplatform.connector.RemediationAction;
import io.laminarplatform.connector.ReversibilityTier;
import io.laminarplatform.connector.WorkUnitResult;
import io.laminarplatform.connector.aws.AwsClientProvider;
import io.laminarplatform.connector.spi.Target;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;
import io.laminarplatform.connector.spi.WorkUnitOutcome;
import io.laminarplatform.connector.subprocess.ConnectorOp;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortIncompleteMultipartUpload;
import software.amazon.awssdk.services.s3.model.BucketLifecycleConfiguration;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.ExpirationStatus;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.LifecycleRule;
import software.amazon.awssdk.services.s3.model.LifecycleRuleFilter;
import software.amazon.awssdk.services.s3.model.PutBucketLifecycleConfigurationRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

@Slf4j
@Component
@RequiredArgsConstructor
public class S3Connector implements LaminarConnector {

    public static final String CONNECTOR_TYPE = "S3";
    private static final String LIFECYCLE_POLICY_UPDATE_ACTION = "LIFECYCLE_POLICY_UPDATE";

    private final TargetRegistry targetRegistry;
    private final AwsClientProvider awsClientProvider;
    private final ConnectorRegistry connectorRegistry;

    private volatile BucketRef lastBucket;

    @PostConstruct
    void register() {
        connectorRegistry.register(CONNECTOR_TYPE, this);
    }

    @Override
    public CapabilitySet declareCapabilities() {
        return CapabilitySet.builder()
                .supportsChecksum(true)
                .supportedProbeShapes(List.of(ProbeShape.READ_PROBE))
                .maxConcurrentOps(100)
                .supportedRemediationActions(List.of(
                        RemediationAction.builder().actionName(LIFECYCLE_POLICY_UPDATE_ACTION).tier(ReversibilityTier.TIER_1).build()))
                .build();
    }

    static final CapabilityManifest MANIFEST = new CapabilityManifest(CONNECTOR_TYPE,
            Set.of(ConnectorOp.EXECUTE, ConnectorOp.HEALTH_CHECK),
            Set.of(ProbeShape.READ_PROBE), Set.of(LIFECYCLE_POLICY_UPDATE_ACTION), 100);

    @Override
    public CapabilityManifest capabilityManifest() {
        return MANIFEST;
    }

    @Override
    public HealthStatus healthCheck() {
        BucketRef last = lastBucket;
        if (last == null) {
            return HealthStatus.builder().healthy(true).detail("S3Connector: no bucket used yet").build();
        }
        try {
            awsClientProvider.getDestinationS3Client(last.region, last.role).headBucket(b -> b.bucket(last.bucket));
            return HealthStatus.builder().healthy(true).detail("Connected to bucket " + last.bucket).build();
        } catch (S3Exception e) {
            return HealthStatus.builder().healthy(false).detail(e.getMessage()).build();
        }
    }

    @Override
    public WorkUnitResult execute(WorkUnit unit, DispatchParams params) {
        try {
            return switch (unit.getType()) {
                case EXPORT -> doExport(unit);
                case IMPORT -> doImport(unit);
                case VALIDATE -> doValidate(unit);
                case REMEDIATE -> doRemediate(unit);
                default -> WorkUnitResult.unsupported(CONNECTOR_TYPE, unit);
            };
        } catch (RuntimeException e) {
            log.error("{} work unit failed for key {} (operation {}): {}",
                    unit.getType(), unit.getTableName(), unit.getOperationId(), e.getMessage());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private WorkUnitResult doExport(WorkUnit unit) {
        BucketRef source = resolveBucket(unit.getSourceConnectionRef());
        BucketRef dest = resolveBucket(unit.getDestConnectionRef());
        lastBucket = dest;
        String key = unit.getTableName();

        S3Client sourceClient = awsClientProvider.getSourceS3Client(source.region, source.role);
        S3Client destClient = awsClientProvider.getDestinationS3Client(dest.region, dest.role);
        try {
            sourceClient.copyObject(CopyObjectRequest.builder()
                    .sourceBucket(source.bucket).sourceKey(key)
                    .destinationBucket(dest.bucket).destinationKey(key)
                    .build());
            HeadObjectResponse head = destClient.headObject(HeadObjectRequest.builder().bucket(dest.bucket).key(key).build());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS)
                    .exportArn("s3://" + dest.bucket + "/" + key)
                    .bytesTransferred(head.contentLength()).build();
        } catch (S3Exception e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason(e.getMessage()).build();
        }
    }

    private WorkUnitResult doImport(WorkUnit unit) {
        BucketRef dest = resolveBucket(unit.getDestConnectionRef());
        String key = unit.getTableName();
        try {
            awsClientProvider.getDestinationS3Client(dest.region, dest.role)
                    .headObject(HeadObjectRequest.builder().bucket(dest.bucket).key(key).build());
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();
        } catch (S3Exception e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Destination object missing after copy: " + e.getMessage()).build();
        }
    }

    private WorkUnitResult doValidate(WorkUnit unit) {
        BucketRef source = resolveBucket(unit.getSourceConnectionRef());
        BucketRef dest = resolveBucket(unit.getDestConnectionRef());
        String key = unit.getTableName();
        if (unit.isChecksum()) {
            return WorkUnitResult.compared(digest(awsClientProvider.getSourceS3Client(source.region, source.role), source.bucket, key),
                    digest(awsClientProvider.getDestinationS3Client(dest.region, dest.role), dest.bucket, key));
        }

        long sourceSize = headContentLength(awsClientProvider.getSourceS3Client(source.region, source.role), source.bucket, key);
        long destSize = headContentLength(awsClientProvider.getDestinationS3Client(dest.region, dest.role), dest.bucket, key);
        return WorkUnitResult.builder()
                .outcome(WorkUnitOutcome.SUCCESS)
                .validationMismatch(sourceSize != destSize)
                .sourceCount(sourceSize)
                .destCount(destSize)
                .build();
    }

    /** Aborts incomplete multipart uploads after 7 days. Completed objects and the bucket's own rules are untouched. */
    private WorkUnitResult doRemediate(WorkUnit unit) {
        if (!LIFECYCLE_POLICY_UPDATE_ACTION.equals(unit.getAction())) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED)
                    .failureReason("Unsupported remediation action: " + unit.getAction()).build();
        }
        BucketRef dest = resolveBucket(unit.getDestConnectionRef());
        try {
            LifecycleRule rule = LifecycleRule.builder()
                    .id("laminar-remediation-abort-incomplete-uploads")
                    .status(ExpirationStatus.ENABLED)
                    .filter(LifecycleRuleFilter.builder().prefix("").build())
                    .abortIncompleteMultipartUpload(AbortIncompleteMultipartUpload.builder().daysAfterInitiation(7).build())
                    .build();
            S3Client s3 = awsClientProvider.getDestinationS3Client(dest.region, dest.role);
            // The put replaces the bucket's whole configuration, so send its other rules back too.
            List<LifecycleRule> rules = new ArrayList<>(existingLifecycleRules(s3, dest.bucket));
            rules.removeIf(r -> rule.id().equals(r.id()));
            rules.add(rule);
            s3.putBucketLifecycleConfiguration(
                    PutBucketLifecycleConfigurationRequest.builder()
                            .bucket(dest.bucket)
                            .lifecycleConfiguration(BucketLifecycleConfiguration.builder().rules(rules).build())
                            .build());
            log.info("LIFECYCLE_POLICY_UPDATE applied abort-incomplete-multipart-upload rule to {}", dest.bucket);
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.SUCCESS).build();
        } catch (S3Exception e) {
            return WorkUnitResult.builder().outcome(WorkUnitOutcome.FAILED).failureReason(e.getMessage()).build();
        }
    }

    private static List<LifecycleRule> existingLifecycleRules(S3Client s3, String bucket) {
        try {
            return s3.getBucketLifecycleConfiguration(b -> b.bucket(bucket)).rules();
        } catch (S3Exception e) {
            if (e.statusCode() == 404) { // NoSuchLifecycleConfiguration
                return List.of();
            }
            throw e;
        }
    }

    /** Reads the object: an ETag also depends on the part sizes it was uploaded with, so a good copy can have another. */
    private static ContentDigest digest(S3Client client, String bucket, String key) {
        try (InputStream object = client.getObject(b -> b.bucket(bucket).key(key))) {
            ContentDigest digest = new ContentDigest();
            digest.add(sha256(object)).endItem();
            return digest;
        } catch (IOException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("Reading " + key + " from " + bucket + " failed: " + e.getMessage(), e);
        }
    }

    private static byte[] sha256(InputStream object) throws IOException, NoSuchAlgorithmException {
        MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[64 * 1024];
        for (int read = object.read(buffer); read >= 0; read = object.read(buffer)) {
            sha256.update(buffer, 0, read);
        }
        return sha256.digest();
    }

    private long headContentLength(S3Client client, String bucket, String key) {
        try {
            return client.headObject(HeadObjectRequest.builder().bucket(bucket).key(key).build()).contentLength();
        } catch (S3Exception e) {
            return -1L;
        }
    }

    private BucketRef resolveBucket(String connectionRef) {
        Target target = targetRegistry.require(connectionRef);
        Map<String, String> config = ObjectUtils.defaultIfNull(target.getConnectionConfig(), Map.of());
        return new BucketRef(config.get("bucket"), Region.of(config.get("region")), awsClientProvider.roleFor(target));
    }

    private record BucketRef(String bucket, Region region, AwsClientProvider.TenantRole role) {
    }
}
