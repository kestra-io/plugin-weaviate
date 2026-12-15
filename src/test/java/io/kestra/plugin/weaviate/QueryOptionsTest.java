package io.kestra.plugin.weaviate;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.weaviate.Query.SearchType;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;

public class QueryOptionsTest extends WeaviateTest {
    private static final String A = "00000000-0000-0000-0000-00000000000a";

    @Inject
    private RunContextFactory runContextFactory;
    private RunContext runContext;

    @BeforeEach
    void seed() throws Exception {
        runContext = runContextFactory.of();
        schemaCreate()
            .definition(
                Property.ofValue(
                    Map.of(
                        "class", CLASS_NAME,
                        "vectorizer", "none",
                        "moduleConfig", Map.of("reranker-dummy", Map.of()),
                        "properties", List.of(Map.of("name", "name", "dataType", List.of("text")), Map.of("name", "rank", "dataType", List.of("int")))
                    )
                )
            )
            .build()
            .run(runContext);
        insert(
            List.of(
                Map.of("id", A, "name", "a", "rank", 2, "vector", List.of(1.0, 0.0)),
                Map.of("id", "00000000-0000-0000-0000-00000000000b", "name", "b long text", "rank", 1, "vector", List.of(0.99, 0.05)),
                Map.of("id", "00000000-0000-0000-0000-00000000000c", "name", "c", "rank", 2, "vector", List.of(0.98, 0.1)),
                Map.of("id", "00000000-0000-0000-0000-00000000000d", "name", "d", "rank", 3, "vector", List.of(-1.0, 0.2))
            )
        );
    }

    private void insert(List<Map<String, Object>> objects) throws Exception {
        batchCreate().uuidKey(Property.ofValue("id")).vectorKey(Property.ofValue("vector")).objects(objects).build().run(runContext);
    }

    @SuppressWarnings("unchecked")
    private List<Object> names(Query.QueryBuilder<?, ?> query) throws Exception {
        return query.build().run(runContext).getRows().stream().map(r -> properties((Map<String, Object>) r).get("name")).toList();
    }

    private static Query.QueryBuilder<?, ?> similar() {
        return query().searchType(Property.ofValue(SearchType.NEAR_OBJECT)).objectId(Property.ofValue(A));
    }

    private static SortOptions sort(String property, SortOptions.Order order) {
        return SortOptions.builder().property(property).order(order).build();
    }

    @Test
    void sort() throws Exception {
        assertThat(
            names(query().sort(Property.ofValue(List.of(sort("rank", SortOptions.Order.DESC), sort("name", null))))),
            contains("d", "a", "c", "b long text")
        );
        assertThat(names(query().sort(Property.ofValue(List.of(sort("_id", SortOptions.Order.DESC))))).getFirst(), is("d"));
    }

    @Test
    void nearObjectLeavesItselfOut() throws Exception {
        assertThat(names(similar()), contains("b long text", "c", "d"));

        var filter = FilterCondition.builder().property("rank").operator(FilterCondition.Operator.EQUAL).value(2).build();
        assertThat(names(similar().filters(Property.ofValue(List.of(filter)))), contains("c"));
    }

    @Test
    void autolimitStopsAtTheJump() throws Exception {
        insert(
            List.of(
                Map.of("name", "e", "rank", 3, "vector", List.of(-1.0, 0.1)),
                Map.of("name", "f", "rank", 3, "vector", List.of(-1.0, 0.0))
            )
        );
        assertThat(names(similar().autolimit(Property.ofValue(1))), contains("b long text", "c"));
    }

    @Test
    void rerankChangesTheOrder() throws Exception {
        insert(List.of(Map.of("name", "the longest text of all, far away", "rank", 3, "vector", List.of(-1.0, 0.0))));
        assertThat(names(similar()).getLast(), is("the longest text of all, far away"));

        var reranked = names(similar().rerank(Property.ofValue(RerankOptions.builder().property("name").query("x").build())));
        // reranker-dummy scores by text length.
        assertThat(reranked.getFirst(), is("the longest text of all, far away"));
    }

    @Test
    void fusionTypeChangesTheScore() throws Exception {
        var topScores = new EnumMap<Query.FusionType, Object>(Query.FusionType.class);
        for (var type : Query.FusionType.values()) {
            var rows = query().searchType(Property.ofValue(SearchType.HYBRID)).query(Property.ofValue("long")).vector(Property.ofValue(List.of(1.0, 0.0)))
                .returnMetadata(Property.ofValue(List.of(Query.MetadataField.SCORE)))
                .fusionType(Property.ofValue(type))
                .build()
                .run(runContext)
                .getRows();
            topScores.put(type, metadata(rows.getFirst()).get("score"));
        }

        assertThat(topScores.get(Query.FusionType.RANKED), is(not(topScores.get(Query.FusionType.RELATIVE_SCORE))));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> metadata(Object row) {
        return (Map<String, Object>) ((Map<String, Object>) row).get("metadata");
    }

    @Test
    void fetchAllReadsPastTheServerLimit() throws Exception {
        insert(
            IntStream.range(0, 250)
                .mapToObj(i -> Map.<String, Object> of("id", new UUID(1, i).toString(), "name", "n%d".formatted(i), "rank", i, "vector", List.of(0.1, 0.2)))
                .toList()
        );

        var stored = query().fetchAll(Property.ofValue(true)).fetchType(Property.ofValue(FetchType.STORE)).build().run(runContext);
        assertThat(stored.getSize(), is(254L));
        assertThat(readObjectsFromStream(runContext.storage().getFile(stored.getUri())), hasSize(254));
    }

    @Test
    void storesNoRows() throws Exception {
        var none = query().filter(Property.ofValue(Map.of("name", "missing"))).fetchType(Property.ofValue(FetchType.STORE)).build().run(runContext);
        assertThat(none.getSize(), is(0L));
    }
}
