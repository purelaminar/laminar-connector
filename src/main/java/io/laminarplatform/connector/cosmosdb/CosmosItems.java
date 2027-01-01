package io.laminarplatform.connector.cosmosdb;

import java.util.List;
import java.util.Map;

import com.azure.cosmos.CosmosAsyncContainer;
import com.azure.cosmos.CosmosException;
import com.azure.cosmos.models.CosmosItemRequestOptions;
import com.azure.cosmos.models.CosmosQueryRequestOptions;
import com.azure.cosmos.models.PartitionKey;
import com.azure.cosmos.models.PartitionKeyDefinition;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Validate;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** One container, whose items are addressed by id and partition key. */
record CosmosItems(CosmosAsyncContainer container, PartitionKeyDefinition definition) {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP = new TypeReference<>() {
    };
    /** Not on items from a query, only on those from a change feed. */
    private static final String FEED_FIELD = "_lsn";
    private static final int IN_FLIGHT = 50;
    private static final int NOT_FOUND = 404;
    private static final int THROTTLED = 429;

    static CosmosItems in(CosmosAsyncContainer container) {
        return new CosmosItems(container, container.read().block().getProperties().getPartitionKeyDefinition());
    }

    static PartitionKey partitionKey(JsonNode item, PartitionKeyDefinition definition) {
        return PartitionKey.fromItem(JSON.convertValue(item, MAP), definition);
    }

    /** Returns the items that were refused because there were too many requests. */
    List<ObjectNode> upsert(List<ObjectNode> items) {
        return Flux.fromIterable(items).flatMap(item -> {
            item.remove(CosmosDBConnector.SYSTEM_FIELDS);
            item.remove(FEED_FIELD);
            return container.upsertItem(item, partitionKey(item, definition), new CosmosItemRequestOptions())
                    .then(Mono.<ObjectNode>empty())
                    .onErrorResume(CosmosException.class, e -> e.getStatusCode() == THROTTLED ? Mono.just(item) : Mono.error(e));
        }, IN_FLIGHT).collectList().block();
    }

    /** Every item, but with no more than its id and partition key. */
    Iterable<ObjectNode> keys() {
        List<String> paths = definition.getPaths();
        StringBuilder query = new StringBuilder("SELECT c.id");
        for (int i = 0; i < paths.size(); i++) {
            Validate.validState(!StringUtils.containsAny(paths.get(i), '"', '\\'), "Partition key %s is not supported", paths.get(i));
            query.append(", c[\"").append(String.join("\"][\"", fields(paths.get(i)))).append("\"] AS k").append(i);
        }
        return container.queryItems(query.append(" FROM c").toString(), new CosmosQueryRequestOptions(), ObjectNode.class).map(row -> {
            ObjectNode key = JSON.createObjectNode().set("id", row.get("id"));
            for (int i = 0; i < paths.size(); i++) {
                if (row.has("k" + i)) { // absent is not the same as null
                    String[] fields = fields(paths.get(i));
                    ObjectNode in = key;
                    for (int j = 0; j < fields.length - 1; j++) {
                        in = in.has(fields[j]) ? (ObjectNode) in.get(fields[j]) : in.putObject(fields[j]);
                    }
                    in.set(fields[fields.length - 1], row.get("k" + i));
                }
            }
            return key;
        }).toIterable();
    }

    private static String[] fields(String path) {
        return StringUtils.split(path, '/');
    }

    /** Deletes those of the items that the other container does not have. */
    void deleteUnlessIn(CosmosItems other, List<ObjectNode> keys) {
        Flux.fromIterable(keys).flatMap(key -> {
            String id = key.get("id").asText();
            PartitionKey partitionKey = partitionKey(key, definition);
            return other.container.readItem(id, partitionKey, ObjectNode.class).then(Mono.empty())
                    .onErrorResume(CosmosItems::isNotFound, e -> container.deleteItem(id, partitionKey).then(Mono.empty())
                            .onErrorResume(CosmosItems::isNotFound, gone -> Mono.empty()));
        }, IN_FLIGHT).blockLast();
    }

    private static boolean isNotFound(Throwable e) {
        return e instanceof CosmosException cosmos && cosmos.getStatusCode() == NOT_FOUND && cosmos.getSubStatusCode() == 0;
    }
}
