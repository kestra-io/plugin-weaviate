package io.kestra.plugin.weaviate;

import io.swagger.v3.oas.annotations.media.Schema;
import io.weaviate.client6.v1.api.collections.query.Diversity;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
@Schema(
    title = "Diversity (MMR)",
    description = "Picks `limit` varied results out of the task's `limit` closest ones, so near-duplicates don't fill the list."
)
public class DiversityOptions {
    @Schema(title = "Number of results to return", description = "Required. At least 1, and no more than the task's `limit`.")
    Integer limit;

    @Schema(title = "Balance between relevance and variety", description = "1 ranks only by relevance, 0 (server default) favors variety the most.")
    Double balance;

    void validate(Integer searchLimit) {
        if (limit == null || limit < 1 || (searchLimit != null && limit > searchLimit)) {
            throw new IllegalArgumentException("`diversity.limit` is required, and must be between 1 and the task's `limit`.");
        }
        if (balance != null && (balance < 0 || balance > 1)) {
            throw new IllegalArgumentException("`diversity.balance` must be between 0 and 1, got " + balance + ".");
        }
    }

    Diversity toDiversity() {
        return Diversity.mmr(b -> balance == null ? b.limit(limit) : b.limit(limit).balance(balance.floatValue()));
    }
}
