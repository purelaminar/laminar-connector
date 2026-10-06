package io.laminarplatform.connector.dynamodb.support;

import java.time.Instant;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ExportResponse {
    private String exportArn;
    private ExportStatus exportStatus;
    private Instant startTime;
    private Instant endTime;
}
