package io.kestra.plugin.weaviate;

import io.swagger.v3.oas.annotations.media.Schema;
import io.weaviate.client6.v1.api.collections.query.Rerank;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
@Schema(
    title = "Rerank",
    description = """
        Reorders the results with the collection's reranker module."""
)
public class RerankOptions {
    @Schema(
        title = "Property to compare with the query",
        description = """
            Required."""
    )
    String property;

    @Schema(
        title = "Text to rank by",
        description = """
            Defaults to the task's `query` for NEAR_TEXT. Required for NEAR_VECTOR and NEAR_OBJECT."""
    )
    String query;

    Rerank toRerank(String searchText) {
        return Rerank.by(property, r -> r.query(query != null ? query : searchText));
    }
}
