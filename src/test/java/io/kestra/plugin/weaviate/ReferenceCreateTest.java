package io.kestra.plugin.weaviate;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.models.executions.metrics.Counter;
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

    private RunContext seed() throws Exception {
        createCollection(
            c -> c
                .properties(io.weaviate.client6.v1.api.collections.Property.text("name"))
                .references(ReferenceProperty.to("links", CLASS_NAME))
                .vectorConfig(VectorConfig.selfProvided())
        );
        var runContext = runContextFactory.of();
        batchCreate()
            .uuidKey(Property.ofValue("id"))
            .objects(List.of(Map.of("id", A, "name", "a"), Map.of("id", B, "name", "b"), Map.of("id", C, "name", "c")))
            .build()
            .run(runContext);
        return runContext;
    }

    private static ReferenceCreate.ReferenceCreateBuilder<?, ?> referenceCreate(String from, String property, List<String> to) {
        return ReferenceCreate.builder()
            .url(URL)
            .grpcPort(Property.ofValue(GRPC_PORT))
            .className(Property.ofValue(CLASS_NAME))
            .objectId(Property.ofValue(from))
            .property(Property.ofValue(property))
            .targetIds(Property.ofValue(to));
    }

    private static void link(RunContext runContext, String from, String... to) throws Exception {
        referenceCreate(from, "links", List.of(to)).build().run(runContext);
    }

    @SuppressWarnings("unchecked")
    private static List<String> links(RunContext runContext) throws Exception {
        var row = (Map<String, Object>) query()
            .filter(Property.ofValue(Map.of("_id", C)))
            .returnReferences(Property.ofValue(List.of("links")))
            .build()
            .run(runContext).getRows().getFirst();
        var linked = ((Map<String, List<Map<String, Object>>>) row.get("references")).get("links");
        return linked.stream().map(r -> "%s %s".formatted(r.get("uuid"), properties(r).get("name"))).toList();
    }

    private static double referencesMetric(RunContext runContext) {
        return runContext.metrics().stream().filter(m -> "references".equals(m.getName())).mapToDouble(m -> ((Counter) m).getValue()).sum();
    }

    @Test
    void addsReferencesThatQueryReturns() throws Exception {
        var runContext = seed();

        link(runContext, C, B);
        assertThat(links(runContext), contains("%s b".formatted(B)));

        link(runContext, C, A, B);
        assertThat(links(runContext), contains("%s b".formatted(B), "%s a".formatted(A), "%s b".formatted(B)));
        assertThat(referencesMetric(runContext), is(3.0));
    }

    @Test
    void failsOnUnknownSourceObject() throws Exception {
        var runContext = seed();

        var e = assertThrows(IllegalStateException.class, () -> link(runContext, "00000000-0000-0000-0000-0000000000ff", A));
        assertThat(e.getMessage(), startsWith("Linked 0 of 1 targets, then Weaviate rejected `%s`".formatted(A)));
    }

    @Test
    void failsOnInvalidIds() throws Exception {
        var runContext = seed();

        var objectId = assertThrows(IllegalArgumentException.class, () -> link(runContext, "../schema", A));
        assertThat(objectId.getMessage(), is("`objectId` must be a UUID, got `../schema`."));

        var targetId = assertThrows(IllegalArgumentException.class, () -> link(runContext, C, B, "not-a-uuid"));
        assertThat(targetId.getMessage(), is("`targetIds` must be a UUID, got `not-a-uuid`."));
        assertThat(referencesMetric(runContext), is(0.0));
    }

    @Test
    void failsOnEmptyTargetIds() throws Exception {
        var runContext = seed();

        var e = assertThrows(IllegalArgumentException.class, () -> link(runContext, C));
        assertThat(e.getMessage(), containsString("`targetIds` must contain at least one ID"));
    }

    @Test
    void failsOnNonReferenceProperty() throws Exception {
        var runContext = seed();

        var e = assertThrows(IllegalStateException.class, () -> referenceCreate(A, "name", List.of(B)).build().run(runContext));
        assertThat(e.getMessage(), startsWith("Linked 0 of 1 targets, then Weaviate rejected `%s`".formatted(B)));
    }

    @Test
    void keepsLinksAddedBeforeAFailure() throws Exception {
        var runContext = seed();

        var dangling = "00000000-0000-0000-0000-0000000000ee";
        var e = assertThrows(IllegalStateException.class, () -> link(runContext, C, B, dangling, A));
        assertThat(e.getMessage(), startsWith("Linked 1 of 3 targets, then Weaviate rejected `%s`".formatted(dangling)));
        assertThat(links(runContext), contains("%s b".formatted(B)));
        assertThat(referencesMetric(runContext), is(1.0));
    }
}
