package io.kestra.plugin.weaviate;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;

import io.weaviate.client6.v1.api.collections.ReferenceProperty;
import io.weaviate.client6.v1.api.collections.VectorConfig;
import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class ReferenceCreateTest extends WeaviateTest {
    private static final String A = "00000000-0000-0000-0000-00000000000a";
    private static final String B = "00000000-0000-0000-0000-00000000000b";
    private static final String C = "00000000-0000-0000-0000-00000000000c";

    @Inject
    private RunContextFactory runContextFactory;

    private static void link(RunContext runContext, String from, String... to) throws Exception {
        ReferenceCreate.builder()
            .url(URL)
            .grpcPort(Property.ofValue(GRPC_PORT))
            .className(Property.ofValue(CLASS_NAME))
            .objectId(Property.ofValue(from))
            .property(Property.ofValue("links"))
            .targetIds(Property.ofValue(List.of(to)))
            .build()
            .run(runContext);
    }

    @SuppressWarnings("unchecked")
    private static List<String> links(RunContext runContext) throws Exception {
        var row = (Map<String, Object>) query()
            .filter(Property.ofValue(Map.of("_id", C)))
            .returnReferences(Property.ofValue(List.of("links")))
            .build()
            .run(runContext).getRows().getFirst();
        var linked = ((Map<String, List<Map<String, Object>>>) row.get("references")).get("links");
        return linked.stream().map(r -> r.get("uuid") + " " + properties(r).get("name")).toList();
    }

    @Test
    void addsReferencesThatQueryReturns() throws Exception {
        createCollection(
            c -> c
                .properties(io.weaviate.client6.v1.api.collections.Property.text("name"))
                .references(ReferenceProperty.to("links", CLASS_NAME))
                .vectorConfig(VectorConfig.selfProvided())
        );
        RunContext runContext = runContextFactory.of();
        batchCreate()
            .uuidKey(Property.ofValue("id"))
            .objects(List.of(Map.of("id", A, "name", "a"), Map.of("id", B, "name", "b"), Map.of("id", C, "name", "c")))
            .build()
            .run(runContext);

        link(runContext, C, B);
        assertThat(links(runContext), contains(B + " b"));

        link(runContext, C, A, B);
        assertThat(links(runContext), contains(B + " b", A + " a", B + " b"));

        assertThrows(Exception.class, () -> link(runContext, "00000000-0000-0000-0000-0000000000ff", A));
    }
}
