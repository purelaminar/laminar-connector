package io.laminarplatform.connector.spi;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** The registry a Spring application gets by component scan: no tenant scoping. */
@Configuration
public class TargetRegistryConfig {

    @Bean
    public TargetRegistry targetRegistry() {
        return new TargetRegistry();
    }
}
