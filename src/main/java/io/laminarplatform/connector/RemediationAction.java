package io.laminarplatform.connector;

import lombok.Builder;
import lombok.Value;

@Value
@Builder
public class RemediationAction {
    String actionName;
    ReversibilityTier tier;
}
