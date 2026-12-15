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
import io.weaviate.client6.v1.api.WeaviateApiException;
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
    description = """
        Changes the given properties and keeps the others. To replace whole objects, use `BatchCreate` with `uuidKey`."""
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
    @Schema(
        title = "Collection (class) of the object",
        description = """
            Name of the collection that holds the object."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> className;

    @Schema(
        title = "ID of the object to update",
        description = """
            UUID of the object."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> objectId;

    @Schema(
        title = "Properties to change",
        description = """
            Map of property to new value. Null values are ignored."""
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<Map<String, Object>> properties;

    @Schema(
        title = "Tenant",
        description = """
            Tenant of the object, for multi-tenant collections."""
    )
    @PluginProperty(group = "advanced")
    private Property<String> tenant;

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        var rClassName = runContext.render(className).as(String.class).orElseThrow(() -> new IllegalArgumentException("`className` is required."));
        var rObjectId = requireUuid(runContext.render(objectId).as(String.class).orElseThrow(() -> new IllegalArgumentException("`objectId` is required.")), "objectId");
        var rProperties = BatchCreate.convertProperties(runContext.render(properties).asMap(String.class, Object.class));
        if (rProperties.isEmpty()) {
            throw new IllegalArgumentException("`properties` is empty or only has null values: pass at least one property to change.");
        }
        var rTenant = runContext.render(tenant).as(String.class).orElse(null);

        try (var client = connect(runContext)) {
            collection(client, rClassName, rTenant).data.update(rObjectId, u -> u.properties(rProperties));
        } catch (WeaviateApiException e) {
            if (!Integer.valueOf(404).equals(e.httpStatusCode())) {
                throw e;
            }
            throw new IllegalArgumentException("No object `%s` in collection `%s`. Check `objectId`, `className` and `tenant`.".formatted(rObjectId, rClassName), e);
        }
        return null;
    }
}
