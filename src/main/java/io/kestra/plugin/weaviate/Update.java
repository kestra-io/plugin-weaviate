package io.kestra.plugin.weaviate;

import java.util.Map;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import io.weaviate.client6.v1.api.WeaviateClient;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Update properties of a Weaviate object",
    description = "Changes the given properties and keeps the others. To replace whole objects, use `BatchCreate` with `uuidKey`."
)
@Plugin(
    examples = {
        @Example(
            title = "Mark an article as published.",
            full = true,
            code = """
                id: weaviate_update
                namespace: company.team

                inputs:
                  - id: article_id
                    type: STRING

                tasks:
                  - id: publish
                    type: io.kestra.plugin.weaviate.Update
                    url: http://localhost:8080
                    className: Article
                    objectId: "{{ inputs.article_id }}"
                    properties:
                      status: published
                """
        )
    }
)
public class Update extends WeaviateConnection implements RunnableTask<VoidOutput> {
    @Schema(title = "Collection (class) of the object")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> className;

    @Schema(title = "ID of the object to update")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> objectId;

    @Schema(title = "Properties to change", description = "Map of property to new value.")
    @NotNull
    @PluginProperty(group = "main")
    private Property<Map<String, Object>> properties;

    @Schema(title = "Tenant", description = "Tenant of the object, for multi-tenant collections.")
    @PluginProperty(group = "advanced")
    private Property<String> tenant;

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        var rClassName = runContext.render(className).as(String.class).orElseThrow(() -> new IllegalArgumentException("`className` is required."));
        var rObjectId = runContext.render(objectId).as(String.class).orElseThrow(() -> new IllegalArgumentException("`objectId` is required."));
        var rProperties = BatchCreate.convertProperties(runContext.render(properties).asMap(String.class, Object.class));
        var rTenant = runContext.render(tenant).as(String.class).orElse(null);

        try (WeaviateClient client = connect(runContext)) {
            var collection = client.collections.use(rClassName);
            if (rTenant != null) {
                collection = collection.withTenant(rTenant);
            }
            collection.data.update(rObjectId, u -> u.properties(rProperties));
        }
        return null;
    }
}
