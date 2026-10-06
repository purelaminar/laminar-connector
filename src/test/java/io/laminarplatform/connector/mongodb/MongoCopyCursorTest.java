package io.laminarplatform.connector.mongodb;

import static org.assertj.core.api.Assertions.assertThat;

import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Test;

import com.mongodb.MongoClientSettings;

class MongoCopyCursorTest {

    private static final CodecRegistry CODECS = MongoClientSettings.getDefaultCodecRegistry();

    private static BsonDocument filterFor(Object id) {
        String cursor = MongoDBConnector.cursorOf(new Document("_id", id).append("payload", "x"));
        return MongoDBConnector.resumeFilter(cursor).toBsonDocument(BsonDocument.class, CODECS);
    }

    @Test
    void resumesAfterTheIdKeepingItsTypeAndRereadsIdsOfOtherTypes() {
        assertThat(filterFor("item-0000042")).isEqualTo(BsonDocument.parse(
                "{$or: [{_id: {$gt: 'item-0000042'}}, {_id: {$not: {$type: 2}}}]}"));
        ObjectId oid = new ObjectId();
        assertThat(filterFor(oid)).isEqualTo(BsonDocument.parse(
                "{$or: [{_id: {$gt: {$oid: '" + oid.toHexString() + "'}}}, {_id: {$not: {$type: 7}}}]}"));
        assertThat(filterFor(42L)).isEqualTo(BsonDocument.parse(
                "{$or: [{_id: {$gt: {$numberLong: '42'}}}, {_id: {$not: {$type: 'number'}}}]}"));
    }
}
