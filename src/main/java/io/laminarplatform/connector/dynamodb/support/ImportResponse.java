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
public class ImportResponse {
    private String importArn;
    private ImportStatus importStatus;
    private Instant startTime;
    private Instant endTime;
    private Long errorCount;
    private Long processedItemCount;
    private Long importedItemCount;
}
