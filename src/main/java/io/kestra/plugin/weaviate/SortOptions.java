package io.kestra.plugin.weaviate;

import io.swagger.v3.oas.annotations.media.Schema;
import io.weaviate.client6.v1.api.collections.query.SortBy;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
@Schema(title = "Sort order")
public class SortOptions {
    @Schema(
        title = "Property to sort by",
        description = """
            Also `_id`, `_creationTimeUnix` or `_lastUpdateTimeUnix`."""
    )
    String property;

    @Schema(
        title = "Direction",
        description = """
            ASC (default) or DESC."""
    )
    Order order;

    SortBy toSortBy() {
        if (property == null) {
            throw new IllegalArgumentException("`property` is required for each `sort` entry.");
        }
        var sort = switch (property) {
            case "_id" -> SortBy.uuid();
            case "_creationTimeUnix" -> SortBy.creationTime();
            case "_lastUpdateTimeUnix" -> SortBy.lastUpdateTime();
            default -> SortBy.property(property);
        };
        return order == Order.DESC ? sort.desc() : sort.asc();
    }

    public enum Order {
        ASC,
        DESC
    }
}
