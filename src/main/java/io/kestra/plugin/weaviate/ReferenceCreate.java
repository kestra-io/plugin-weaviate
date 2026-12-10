package io.kestra.plugin.weaviate;

import java.util.List;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import io.weaviate.client6.v1.api.WeaviateClient;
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
        Weaviate then updates the object's vector. Read references with `returnReferences` in `Query`."""
)
@Plugin(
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
    @Schema(title = "Collection (class) of the object to link from")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> className;

    @Schema(title = "ID of the object to link from")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> objectId;

    @Schema(title = "Reference property", description = "The collection must define it as a reference.")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> property;

    @Schema(title = "IDs of the objects to link to")
    @NotNull
    @PluginProperty(group = "main")
    private Property<List<String>> targetIds;

    @Schema(title = "Tenant", description = "Tenant of the objects, for multi-tenant collections.")
    @PluginProperty(group = "advanced")
    private Property<String> tenant;

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        var rClassName = runContext.render(className).as(String.class).orElseThrow(() -> new IllegalArgumentException("`className` is required."));
        var rObjectId = runContext.render(objectId).as(String.class).orElseThrow(() -> new IllegalArgumentException("`objectId` is required."));
        var rProperty = runContext.render(property).as(String.class).orElseThrow(() -> new IllegalArgumentException("`property` is required."));
        var rTargetIds = runContext.render(targetIds).asList(String.class);
        var rTenant = runContext.render(tenant).as(String.class).orElse(null);

        try (WeaviateClient client = connect(runContext)) {
            var collection = client.collections.use(rClassName);
            if (rTenant != null) {
                collection = collection.withTenant(rTenant);
            }
            // One by one: Weaviate doesn't update ref2vec-centroid vectors for references added in a batch.
            for (var targetId : rTargetIds) {
                collection.data.referenceAdd(rObjectId, rProperty, ObjectReference.uuid(targetId));
            }
        }

        runContext.metric(Counter.of("references", rTargetIds.size()));
        return null;
    }
}
