package io.laminarplatform.connector.cosmosdb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.util.Iterator;
import java.util.List;

import com.azure.cosmos.CosmosContainer;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.PartitionKeyDefinition;
import com.azure.cosmos.util.CosmosPagedIterable;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import io.laminarplatform.connector.ConnectorRegistry;
import io.laminarplatform.connector.RateController;
import io.laminarplatform.connector.StagingBucket;
import io.laminarplatform.connector.spi.TargetRegistry;
import io.laminarplatform.connector.spi.WorkUnit;

/** The containers are mocks; the bucket is real. */
@Tag("testcontainers")
@Testcontainers
class CosmosDBExportImportTest {

    @Container
    static final StagingBucket BUCKET = new StagingBucket();

    private final ObjectMapper json = new ObjectMapper();
    private final CosmosDBConnector connector = new CosmosDBConnector(new TargetRegistry(), ref -> null, BUCKET.provider(),
            new ConnectorRegistry(), json);

    @Test
    void everyItemArrivesUnderItsPartitionKey() throws Exception {
        JsonNode first = json.readTree("{\"id\":\"1\",\"name\":\"line\\nbreak\"}");
        JsonNode second = json.readTree("{\"id\":\"2\",\"name\":\"b\"}");
        WorkUnit unit = WorkUnit.builder().operationId("op").tableName("orders").build();

        assertThat(connector.exportFrom(holding(List.of(first, second).iterator()), unit, RateController.fixed(1)).getExportArn())
                .isEqualTo("s3://staging/cosmosdb/op/orders.gz");
        CosmosContainer dest = mock(CosmosContainer.class);
        assertThat(connector.importInto(dest, new CosmosDBConnectionConfig("endpoint", "db", "ref", false, "/id"), unit,
                RateController.fixed(1)).getOpsCompleted()).isEqualTo(2);

        verify(dest).upsertItem(eq(first), eq(new PartitionKey("1")), any());
        verify(dest).upsertItem(eq(second), eq(new PartitionKey("2")), any());
        verifyNoMoreInteractions(dest);
    }

    @Test
    void aPartitionKeyKeepsItsType() throws Exception {
        PartitionKeyDefinition definition = new PartitionKeyDefinition().setPaths(List.of("/n"));
        assertThat(CosmosItems.partitionKey(json.readTree("{\"id\":\"1\",\"n\":5}"), definition)).isEqualTo(new PartitionKey(5.0));
        assertThat(CosmosItems.partitionKey(json.readTree("{\"id\":\"1\",\"n\":\"5\"}"), definition)).isEqualTo(new PartitionKey("5"));
    }

    @Test
    void anExportThatFailsLeavesNothingBehind() throws Exception {
        Iterator<JsonNode> items = mock();
        when(items.hasNext()).thenReturn(true);
        when(items.next()).thenReturn(json.readTree("{}")).thenThrow(new IllegalStateException("connection lost"));
        WorkUnit unit = WorkUnit.builder().operationId("op").tableName("broken").build();

        assertThatThrownBy(() -> connector.exportFrom(holding(items), unit, RateController.fixed(1)))
                .hasMessage("connection lost");

        assertThat(BUCKET.client().listObjectsV2(b -> b.bucket("staging")).contents()).noneMatch(o -> o.key().contains("broken"));
        assertThat(BUCKET.client().listMultipartUploads(b -> b.bucket("staging")).uploads()).isEmpty();
    }

    @SuppressWarnings("unchecked")
    private static CosmosContainer holding(Iterator<JsonNode> items) {
        CosmosContainer container = mock(CosmosContainer.class);
        CosmosPagedIterable<JsonNode> found = mock(CosmosPagedIterable.class);
        when(found.iterator()).thenReturn(items);
        when(container.queryItems(any(String.class), any(CosmosQueryRequestOptions.class), eq(JsonNode.class))).thenReturn(found);
        return container;
    }
}
