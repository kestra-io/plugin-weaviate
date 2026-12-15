package io.kestra.plugin.weaviate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class UpdateTest extends WeaviateTest {
    private static final String A = "00000000-0000-0000-0000-00000000000a";
    private static final String MISSING = "00000000-0000-0000-0000-0000000000ff";

    @Inject
    private RunContextFactory runContextFactory;
    private RunContext runContext;

    @BeforeEach
    void seed() throws Exception {
        runContext = runContextFactory.of();
        createSelfProvidedCollection(
            io.weaviate.client6.v1.api.collections.Property.text("name"),
            io.weaviate.client6.v1.api.collections.Property.integer("rank")
        );
        batchCreate().uuidKey(Property.ofValue("id")).objects(List.of(Map.of("id", A, "name", "a", "rank", 2))).build().run(runContext);
    }

    private void update(String id, Map<String, Object> properties) throws Exception {
        Update.builder()
            .url(URL)
            .grpcPort(Property.ofValue(GRPC_PORT))
            .className(Property.ofValue(CLASS_NAME))
            .objectId(Property.ofValue(id))
            .properties(Property.ofValue(properties))
            .build()
            .run(runContext);
    }

    @Test
    void updateKeepsOtherProperties() throws Exception {
        update(A, Map.of("rank", 7));

        var matching = fetchAll(runContext).stream().filter(r -> A.equals(r.get("uuid"))).toList();
        assertThat(matching, hasSize(1));
        var row = matching.getFirst();
        assertThat(properties(row).get("name"), is("a"));
        assertThat(((Number) properties(row).get("rank")).intValue(), is(7));
    }

    @Test
    void failsOnUnknownObject() {
        var e = assertThrows(IllegalArgumentException.class, () -> update(MISSING, Map.of("rank", 1)));
        assertThat(e.getMessage(), is("No object `%s` in collection `%s`. Check `objectId`, `className` and `tenant`.".formatted(MISSING, CLASS_NAME)));
    }

    @Test
    void failsOnInvalidObjectId() {
        var e = assertThrows(IllegalArgumentException.class, () -> update("../schema", Map.of("rank", 1)));
        assertThat(e.getMessage(), is("`objectId` must be a UUID, got `../schema`."));
    }

    @Test
    void failsOnEmptyProperties() {
        var onlyNull = new HashMap<String, Object>();
        onlyNull.put("rank", null);

        for (var properties : List.of(Map.<String, Object> of(), onlyNull)) {
            var e = assertThrows(IllegalArgumentException.class, () -> update(A, properties));
            assertThat(e.getMessage(), containsString("`properties` is empty or only has null values"));
        }
    }
}
