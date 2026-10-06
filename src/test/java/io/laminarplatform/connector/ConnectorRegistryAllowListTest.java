package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;

class ConnectorRegistryAllowListTest {

    @Test
    void anAllowListKeepsOtherConnectorTypesFromExisting() {
        ConnectorRegistry registry = new ConnectorRegistry(" dynamodb ", false);
        registry.register("DYNAMODB", mock(LaminarConnector.class));
        registry.register("POSTGRESQL", mock(LaminarConnector.class));

        assertThat(registry.registeredTypes()).containsExactly("DYNAMODB");
        assertThat(registry.find("postgresql")).isEmpty();
    }

    @Test
    void blankAllowsEveryType() {
        ConnectorRegistry registry = new ConnectorRegistry();
        registry.register("DYNAMODB", mock(LaminarConnector.class));
        registry.register("POSTGRESQL", mock(LaminarConnector.class));

        assertThat(registry.registeredTypes()).containsExactlyInAnyOrder("DYNAMODB", "POSTGRESQL");
    }
}
