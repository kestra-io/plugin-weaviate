package io.kestra.plugin.weaviate;

import java.io.IOException;
import java.util.List;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import io.weaviate.client6.v1.api.WeaviateApiException;
import io.weaviate.client6.v1.api.collections.data.ObjectReference;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Link a Weaviate object to other objects",
    description = """
        Adds references from one object to others, and keeps the ones it already has. With the `ref2vec-centroid` vectorizer,
        Weaviate then updates the object's vector. Read references with `returnReferences` in `Query`.

        Not atomic: if a link fails, the links before it stay. Weaviate keeps duplicate references, so running the task again adds the same links again."""
)
@Plugin(
    metrics = {
        @Metric(name = "references", type = Counter.TYPE, unit = "references", description = "Number of references added.")
    },
    examples = {
        @Example(
            title = "Add a video to the ones a viewer watched.",
            full = true,
            code = """
                id: weaviate_reference_create
                namespace: company.team

                inputs:
                  - id: viewer_id
                    type: STRING
                  - id: video_id
                    type: STRING

                tasks:
                  - id: watch
                    type: io.kestra.plugin.weaviate.ReferenceCreate
                    url: http://localhost:8080
                    className: Viewer
                    objectId: "{{ inputs.viewer_id }}"
                    property: watched
                    targetIds:
                      - "{{ inputs.video_id }}"
                """
        )
    }
)
public class ReferenceCreate extends WeaviateConnection implements RunnableTask<VoidOutput> {
    @Schema(
        title = "Collection (class) of the object to link from",
        description = """
            Name of the collection that holds the object."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> className;

    @Schema(
        title = "ID of the object to link from",
        description = """
            UUID of the object."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> objectId;

    @Schema(
        title = "Reference property",
        description = """
            The collection must define it as a reference."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> property;

    @Schema(
        title = "IDs of the objects to link to",
        description = """
            At least one."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<List<String>> targetIds;

    @Schema(
        title = "Tenant",
        description = """
            Tenant of the objects, for multi-tenant collections."""
    )
    @PluginProperty(group = "advanced")
    private Property<String> tenant;

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        var rClassName = runContext.render(className).as(String.class).orElseThrow(() -> new IllegalArgumentException("`className` is required."));
        var rObjectId = requireUuid(runContext.render(objectId).as(String.class).orElseThrow(() -> new IllegalArgumentException("`objectId` is required.")), "objectId");
        var rProperty = runContext.render(property).as(String.class).orElseThrow(() -> new IllegalArgumentException("`property` is required."));
        var rTargetIds = runContext.render(targetIds).asList(String.class);
        if (rTargetIds.isEmpty()) {
            throw new IllegalArgumentException("`targetIds` must contain at least one ID.");
        }
        rTargetIds.forEach(id -> requireUuid(id, "targetIds"));
        var rTenant = runContext.render(tenant).as(String.class).orElse(null);

        var linked = 0;
        try (var client = connect(runContext)) {
            var collection = collection(client, rClassName, rTenant);
            // One by one: batches don't update ref2vec-centroid vectors (weaviate/weaviate#14184).
            for (var targetId : rTargetIds) {
                try {
                    collection.data.referenceAdd(rObjectId, rProperty, ObjectReference.uuid(targetId));
                } catch (IOException | WeaviateApiException e) {
                    throw new IllegalStateException(
                        "Linked %d of %d targets, then Weaviate rejected `%s`: %s. The links already added stay, and running again adds them again."
                            .formatted(linked, rTargetIds.size(), targetId, e.getMessage()),
                        e
                    );
                }
                linked++;
            }
        } finally {
            runContext.metric(Counter.of("references", linked));
        }
        return null;
    }
}
