package io.laminarplatform.connector.support;

import java.util.LinkedHashMap;
import java.util.Map;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

public final class StructuredLog {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private StructuredLog() {
    }

    public static String of(Object... kv) {
        if (kv.length % 2 != 0) {
            throw new IllegalArgumentException("Expected an even number of key/value arguments, got " + kv.length);
        }
        Map<String, Object> fields = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            fields.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        try {
            return MAPPER.writeValueAsString(fields);
        } catch (JsonProcessingException e) {
            return fields.toString();
        }
    }
}
