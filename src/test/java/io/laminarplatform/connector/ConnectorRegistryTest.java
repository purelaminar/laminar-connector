package io.laminarplatform.connector;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import org.junit.jupiter.api.Test;

class ConnectorRegistryTest {

    private final ConnectorRegistry registry = new ConnectorRegistry();

    @Test
    void registersAndResolvesByExactType() {
        LaminarConnector connector = mock(LaminarConnector.class);
        registry.register("DYNAMODB", connector);

        assertThat(registry.get("DYNAMODB")).isSameAs(connector);
    }

    @Test
    void resolutionIsCaseInsensitive() {
        LaminarConnector connector = mock(LaminarConnector.class);
        registry.register("PostgreSQL", connector);

        assertThat(registry.get("postgresql")).isSameAs(connector);
        assertThat(registry.get("POSTGRESQL")).isSameAs(connector);
    }

    @Test
    void unregisteredTypeThrowsConnectorNotFound() {
        assertThatThrownBy(() -> registry.get("NONEXISTENT"))
                .isInstanceOf(ConnectorNotFoundException.class);
    }

    @Test
    void findReturnsEmptyForUnregisteredType() {
        assertThat(registry.find("NONEXISTENT")).isEmpty();
    }
}
