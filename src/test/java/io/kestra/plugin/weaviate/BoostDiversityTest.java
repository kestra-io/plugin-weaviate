package io.kestra.plugin.weaviate;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.weaviate.Query.SearchType;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class BoostDiversityTest extends WeaviateTest {
    @Inject
    private RunContextFactory runContextFactory;

    // Closest to [1, 0, 0] first: old, its near-duplicate, popular, then recent.
    private RunContext seed() throws Exception {
        createSelfProvidedCollection(
            io.weaviate.client6.v1.api.collections.Property.text("name"),
            io.weaviate.client6.v1.api.collections.Property.integer("views"),
            io.weaviate.client6.v1.api.collections.Property.date("published")
        );
        var runContext = runContextFactory.of(Map.of("weight", 1));
        batchCreate()
            .vectorKey(Property.ofValue("vector"))
            .objects(
                List.of(
                    Map.of("name", "old", "views", 1, "published", "2020-01-01T00:00:00Z", "vector", List.of(1.0, 0.0, 0.0)),
                    Map.of("name", "duplicate", "views", 2, "published", "2020-01-02T00:00:00Z", "vector", List.of(0.999, 0.01, 0.0)),
                    Map.of("name", "popular", "views", 900, "published", "2020-01-03T00:00:00Z", "vector", List.of(0.9, 0.0, 0.4)),
                    Map.of("name", "recent", "views", 3, "published", "2024-01-01T00:00:00Z", "vector", List.of(0.8, 0.6, 0.0))
                )
            )
            .build()
            .run(runContext);
        return runContext;
    }

    private static Query.QueryBuilder<?, ?> search() {
        return query()
            .searchType(Property.ofValue(SearchType.NEAR_VECTOR))
            .vector(Property.ofValue(List.of(1.0, 0.0, 0.0)))
            .limit(Property.ofValue(4));
    }

    @SuppressWarnings("unchecked")
    private static List<Object> names(Query query, RunContext runContext) throws Exception {
        return query.run(runContext).getRows().stream().map(r -> properties((Map<String, Object>) r).get("name")).toList();
    }

    private static Property<BoostOptions> boost(String condition) {
        return Property.ofExpression("{\"weight\": \"{{ weight }}\", \"conditions\": [%s]}".formatted(condition));
    }

    @Test
    void boostTypes() throws Exception {
        var runContext = seed();
        assertThat(names(search().build(), runContext), contains("old", "duplicate", "popular", "recent"));

        var first = Map.of(
            "recent", "{\"type\": \"TIME_DECAY\", \"property\": \"published\", \"origin\": \"2024-01-01T00:00:00Z\", \"scale\": \"30d\"}",
            "popular", "{\"type\": \"PROPERTY_VALUE\", \"property\": \"views\", \"modifier\": \"LOG1P\"}",
            "duplicate", "{\"type\": \"NUMERIC_DECAY\", \"property\": \"views\", \"origin\": 2, \"scale\": 0.5}"
        );
        for (var entry : first.entrySet()) {
            assertThat(names(search().boost(boost(entry.getValue())).build(), runContext).getFirst(), is(entry.getKey()));
        }

        var filter = "\"type\": \"FILTER\", \"filter\": {\"property\": \"views\", \"operator\": \"EQUAL\", \"value\": 3}";
        assertThat(names(search().boost(boost("{%s}".formatted(filter))).build(), runContext).getFirst(), is("recent"));
        assertThat(names(search().boost(boost("{%s, \"weight\": -1}".formatted(filter))).build(), runContext).getLast(), is("recent"));
    }

    @Test
    void conditionWeights() throws Exception {
        var runContext = seed();
        var recent = "{\"type\": \"TIME_DECAY\", \"property\": \"published\", \"origin\": \"2024-01-01T00:00:00Z\", \"scale\": \"30d\", \"weight\": %s}";
        var popular = "{\"type\": \"PROPERTY_VALUE\", \"property\": \"views\", \"weight\": %s}";

        assertThat(names(search().boost(boost("%s,%s".formatted(recent.formatted(5), popular.formatted(1)))).build(), runContext).getFirst(), is("recent"));
        assertThat(names(search().boost(boost("%s,%s".formatted(recent.formatted(1), popular.formatted(5)))).build(), runContext).getFirst(), is("popular"));
    }

    @Test
    void diversityLeavesOutNearDuplicates() throws Exception {
        var runContext = seed();

        var varied = DiversityOptions.builder().limit(3).balance(0.3).build();
        assertThat(names(search().diversity(Property.ofValue(varied)).build(), runContext), containsInAnyOrder("old", "popular", "recent"));

        var relevant = DiversityOptions.builder().limit(3).balance(1.0).build();
        assertThat(names(search().diversity(Property.ofValue(relevant)).build(), runContext), contains("old", "duplicate", "popular"));
    }

    @Test
    void invalidBoost() throws Exception {
        var invalid = Map.of(
            "{}", "`boost.conditions` must have between 1 and 20 conditions, got 0",
            "{\"depth\": 0, \"conditions\": [{\"type\": \"PROPERTY_VALUE\", \"property\": \"a\"}]}", "`boost.depth` must be at least 1, got 0",
            "{\"conditions\": [%s{\"type\": \"PROPERTY_VALUE\", \"property\": \"a\"}]}".formatted("{\"type\": \"PROPERTY_VALUE\", \"property\": \"a\"},".repeat(20)),
            "`boost.conditions` must have between 1 and 20 conditions, got 21",
            "{\"weight\": 2, \"conditions\": [{\"type\": \"PROPERTY_VALUE\", \"property\": \"a\"}]}", "`boost.weight` must be between",
            "{\"conditions\": [{\"property\": \"a\"}]}", "`type` is required",
            "{\"conditions\": [{\"type\": \"TIME_DECAY\", \"property\": \"a\"}]}", "`scale` is required for boost type TIME_DECAY",
            "{\"conditions\": [{\"type\": \"TIME_DECAY\", \"property\": \"a\", \"scale\": \"P30D\"}]}", "must be a duration such as 30d",
            "{\"conditions\": [{\"type\": \"NUMERIC_DECAY\", \"property\": \"a\", \"origin\": \"x\", \"scale\": 1}]}", "`origin` must be a number"
        );
        for (var entry : invalid.entrySet()) {
            var options = JacksonMapper.ofJson().readValue(entry.getKey(), BoostOptions.class);
            assertThat(assertThrows(IllegalArgumentException.class, options::toBoost).getMessage(), containsString(entry.getValue()));
        }
    }
}
