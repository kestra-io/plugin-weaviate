package io.kestra.plugin.weaviate;

import java.io.FileOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.common.FetchOutput;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

import io.swagger.v3.oas.annotations.media.Schema;
import io.weaviate.client6.v1.api.WeaviateClient;
import io.weaviate.client6.v1.api.collections.CollectionHandle;
import io.weaviate.client6.v1.api.collections.WeaviateObject;
import io.weaviate.client6.v1.api.collections.query.BaseQueryOptions;
import io.weaviate.client6.v1.api.collections.query.Boost;
import io.weaviate.client6.v1.api.collections.query.Filter;
import io.weaviate.client6.v1.api.collections.query.Hybrid;
import io.weaviate.client6.v1.api.collections.query.Metadata;
import io.weaviate.client6.v1.api.collections.query.NearVector;
import io.weaviate.client6.v1.api.collections.query.QueryReference;
import io.weaviate.client6.v1.api.collections.query.QueryResponse;
import io.weaviate.client6.v1.api.collections.query.SortBy;
import io.weaviate.client6.v1.api.collections.query.Target;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import reactor.core.publisher.Flux;

@SuperBuilder
@ToString
@Getter
@EqualsAndHashCode
@NoArgsConstructor
@Schema(
    title = "Search objects in a Weaviate collection",
    description = """
        Runs a fetch, BM25, hybrid, near-text, near-vector or near-object search over gRPC and returns matching objects.
        Each row is `{uuid, properties, metadata, vector?, vectors?, references?}`. Defaults to storing all rows to Kestra storage as ION;
        other fetch modes return rows inline. Requires Weaviate 1.32 or later."""
)
@Plugin(
    metrics = {
        @Metric(name = "records", type = Counter.TYPE, unit = "records", description = "Number of objects returned.")
    },
    examples = {
        @Example(
            title = "Fetch objects with a filter and return them inline.",
            full = true,
            code = """
                id: weaviate_fetch
                namespace: company.team

                tasks:
                  - id: fetch
                    type: io.kestra.plugin.weaviate.Query
                    url: https://demo-cluster-id.weaviate.cloud
                    apiKey: "{{ secret('WEAVIATE_API_KEY') }}"
                    className: Question
                    fetchType: FETCH
                    limit: 5
                    returnProperties:
                      - question
                      - answer
                    filters:
                      - property: category
                        operator: EQUAL
                        value: SCIENCE
                """
        ),
        @Example(
            title = "Query through an HTTP proxy that requires authentication. The worker JVM also needs the `-Dhttp.proxyHost`, `-Dhttp.proxyPort`, `-Dhttp.proxyUser` and `-Dhttp.proxyPassword` flags for the REST calls.",
            full = true,
            code = """
                id: weaviate_proxy
                namespace: company.team

                tasks:
                  - id: fetch
                    type: io.kestra.plugin.weaviate.Query
                    url: https://demo-cluster-id.weaviate.cloud
                    apiKey: "{{ secret('WEAVIATE_API_KEY') }}"
                    proxy:
                      type: HTTP
                      address: proxy.example.com
                      port: 3128
                      username: "{{ secret('PROXY_USERNAME') }}"
                      password: "{{ secret('PROXY_PASSWORD') }}"
                    className: Question
                    fetchType: FETCH
                    limit: 5
                """
        ),
        @Example(
            title = "Keyword (BM25) search, boosting matches in the question property.",
            full = true,
            code = """
                id: weaviate_bm25
                namespace: company.team

                tasks:
                  - id: bm25
                    type: io.kestra.plugin.weaviate.Query
                    url: https://demo-cluster-id.weaviate.cloud
                    apiKey: "{{ secret('WEAVIATE_API_KEY') }}"
                    className: Question
                    searchType: BM25
                    query: animal
                    queryProperties:
                      - question^2
                      - answer
                    returnMetadata:
                      - SCORE
                    fetchType: FETCH
                """
        ),
        @Example(
            title = "Semantic search with a server-side vectorizer, passing the vectorizer API key as a header.",
            full = true,
            code = """
                id: weaviate_near_text
                namespace: company.team

                tasks:
                  - id: near_text
                    type: io.kestra.plugin.weaviate.Query
                    url: https://demo-cluster-id.weaviate.cloud
                    apiKey: "{{ secret('WEAVIATE_API_KEY') }}"
                    headers:
                      X-OpenAI-Api-Key: "{{ secret('OPENAI_API_KEY') }}"
                    className: Question
                    searchType: NEAR_TEXT
                    query: biology
                    limit: 5
                    returnMetadata:
                      - DISTANCE
                    fetchType: FETCH
                """
        ),
        @Example(
            title = "Hybrid search that blends keyword and vector scores, then stores all rows as ION.",
            full = true,
            code = """
                id: weaviate_hybrid
                namespace: company.team

                tasks:
                  - id: hybrid
                    type: io.kestra.plugin.weaviate.Query
                    url: http://localhost:8080
                    className: Question
                    searchType: HYBRID
                    query: large animals
                    alpha: 0.75
                    limit: 20
                """
        ),
        @Example(
            title = "Similarity search with a vector computed upstream.",
            full = true,
            code = """
                id: weaviate_near_vector
                namespace: company.team

                inputs:
                  - id: embedding
                    type: ARRAY
                    itemType: FLOAT

                tasks:
                  - id: near_vector
                    type: io.kestra.plugin.weaviate.Query
                    url: http://localhost:8080
                    className: Question
                    searchType: NEAR_VECTOR
                    vector: "{{ inputs.embedding }}"
                    distance: 0.4
                    includeVector: true
                    fetchType: FETCH
                """
        ),
        @Example(
            title = "Favor recent articles, and pick 5 varied results out of the 50 best.",
            full = true,
            code = """
                id: weaviate_boost_diversity
                namespace: company.team

                tasks:
                  - id: search
                    type: io.kestra.plugin.weaviate.Query
                    url: http://localhost:8080
                    className: Article
                    searchType: HYBRID
                    query: vector databases
                    limit: 50
                    boost:
                      weight: 0.3
                      conditions:
                        - type: TIME_DECAY
                          property: publishedAt
                          scale: 30d
                    diversity:
                      limit: 5
                      balance: 0.7
                    fetchType: FETCH
                """
        ),
        @Example(
            title = "Export a whole collection to a file.",
            full = true,
            code = """
                id: weaviate_export
                namespace: company.team

                tasks:
                  - id: export
                    type: io.kestra.plugin.weaviate.Query
                    url: http://localhost:8080
                    className: Article
                    fetchAll: true
                """
        ),
        @Example(
            title = "Find the 5 articles most similar to one.",
            full = true,
            code = """
                id: weaviate_similar
                namespace: company.team

                inputs:
                  - id: article_id
                    type: STRING

                tasks:
                  - id: similar
                    type: io.kestra.plugin.weaviate.Query
                    url: http://localhost:8080
                    className: Article
                    searchType: NEAR_OBJECT
                    objectId: "{{ inputs.article_id }}"
                    limit: 5
                    fetchType: FETCH
                """
        ),
        @Example(
            title = "Latest 10 articles.",
            full = true,
            code = """
                id: weaviate_sort
                namespace: company.team

                tasks:
                  - id: latest
                    type: io.kestra.plugin.weaviate.Query
                    url: http://localhost:8080
                    className: Article
                    sort:
                      - property: publishedAt
                        order: DESC
                    limit: 10
                    fetchType: FETCH
                """
        ),
        @Example(
            title = "Range filters: orders from the last 7 days with a total between 100 and 500.",
            full = true,
            code = """
                id: weaviate_range_filter
                namespace: company.team

                tasks:
                  - id: recent_mid_size_orders
                    type: io.kestra.plugin.weaviate.Query
                    url: http://localhost:8080
                    className: Order
                    filters:
                      - property: createdAt
                        operator: GREATER_THAN_EQUAL
                        value: "{{ now() | dateAdd(-7, 'DAYS') }}"
                        valueType: DATE
                      - property: total
                        operator: GREATER_THAN_EQUAL
                        value: 100
                      - property: total
                        operator: LESS_THAN_EQUAL
                        value: 500
                    returnProperties:
                      - orderId
                      - total
                      - createdAt
                    limit: 100
                    fetchType: FETCH
                """
        )
    }
)
public class Query extends WeaviateConnection implements RunnableTask<FetchOutput> {

    @Schema(title = "Collection (class) to search")
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> className;

    @Schema(
        title = "Search type",
        description = """
            FETCH_OBJECTS lists objects without ranking. BM25 is keyword search on `query`. HYBRID blends BM25 and vector search on `query`
            (and optionally `vector`). NEAR_TEXT vectorizes `query` with the collection's vectorizer. NEAR_VECTOR searches by `vector`.
            NEAR_OBJECT finds objects similar to `objectId`, leaving that one out."""
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "main")
    private Property<SearchType> searchType = Property.ofValue(SearchType.FETCH_OBJECTS);

    @Schema(title = "Search text", description = "Required for BM25, HYBRID and NEAR_TEXT.")
    @PluginProperty(group = "main")
    private Property<String> query;

    @Schema(
        title = "Query vector",
        description = "Required for NEAR_VECTOR. Optional for HYBRID, where it replaces vectorizing `query`."
    )
    @PluginProperty(group = "main")
    private Property<List<Double>> vector;

    @Schema(
        title = "ID of the object to find similar ones to",
        description = """
            Required for NEAR_OBJECT. Not supported on collections with several named vectors until the Weaviate Java client can pick one (weaviate/java-client#650)."""
    )
    @PluginProperty(group = "main")
    private Property<String> objectId;

    @Schema(
        title = "Hybrid balance",
        description = "HYBRID only. 0 is pure keyword search, 1 is pure vector search. Defaults to the server default (0.7)."
    )
    @PluginProperty(group = "processing")
    private Property<Double> alpha;

    @Schema(
        title = "Named vector to search or return",
        description = """
            For collections with named vectors: the vector used by NEAR_TEXT, NEAR_VECTOR and HYBRID.
            With `includeVector`, also the only vector returned. FETCH_OBJECTS, BM25 and NEAR_OBJECT accept it only with `includeVector`."""
    )
    @PluginProperty(group = "processing")
    private Property<String> targetVector;

    @Schema(
        title = "Properties to search for BM25 and HYBRID",
        description = "Restricts keyword search to these properties. Append `^N` to boost a property, e.g. `title^2`."
    )
    @PluginProperty(group = "processing")
    private Property<List<String>> queryProperties;

    @Schema(
        title = "Maximum number of objects to return",
        description = """
            Defaults to the server's `QUERY_DEFAULTS_LIMIT`, so FETCH_OBJECTS without `limit` does not return every object.
            Must be at least 1, and is capped by the server's `QUERY_MAXIMUM_RESULTS`."""
    )
    @PluginProperty(group = "processing")
    private Property<Integer> limit;

    @Schema(title = "Number of objects to skip", description = "Must be 0 or more.")
    @PluginProperty(group = "processing")
    private Property<Integer> offset;

    @Schema(
        title = "Return every object in the collection",
        description = """
            FETCH_OBJECTS only. Reads page by page, past the server's `QUERY_MAXIMUM_RESULTS`. Cannot be combined with filters, `limit`, `offset` or `sort`.
            Requires `fetchType: STORE`. Defaults to false."""
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<Boolean> fetchAll = Property.ofValue(false);

    @Schema(
        title = "Sort results",
        description = """
            FETCH_OBJECTS only. The other searches rank by relevance."""
    )
    @PluginProperty(group = "processing")
    private Property<List<SortOptions>> sort;

    @Schema(
        title = "Leave out weak matches",
        description = """
            Returns results up to this many big jumps in score. Not supported for FETCH_OBJECTS. At least 1. Off by default."""
    )
    @PluginProperty(group = "processing")
    private Property<@Min(1) Integer> autolimit;

    @Schema(
        title = "How HYBRID combines keyword and vector scores",
        description = """
            RELATIVE_SCORE (server default) or RANKED."""
    )
    @PluginProperty(group = "processing")
    private Property<FusionType> fusionType;

    @Schema(
        title = "Rerank results",
        description = """
            NEAR_TEXT, NEAR_VECTOR and NEAR_OBJECT only, until the Weaviate Java client supports it for BM25 and HYBRID (weaviate/java-client#608). The collection needs a reranker module."""
    )
    @PluginProperty(group = "processing")
    private Property<RerankOptions> rerank;

    @Schema(
        title = "Maximum vector distance",
        description = """
            NEAR_TEXT, NEAR_VECTOR and NEAR_OBJECT only. Cannot be combined with `certainty`."""
    )
    @PluginProperty(group = "processing")
    private Property<Double> distance;

    @Schema(
        title = "Minimum certainty",
        description = """
            NEAR_TEXT, NEAR_VECTOR and NEAR_OBJECT only, between 0 and 1. Cannot be combined with `distance`."""
    )
    @PluginProperty(group = "processing")
    private Property<Double> certainty;

    @Schema(
        title = "Simple property filter",
        description = """
            Map of property to value, combined with AND. Text values use LIKE (so `*` wildcards work). Other values, and `_id` and the timestamp properties, use EQUAL.
            Templated values arrive as text, so for a templated number, boolean or date, use `filters` with `valueType`."""
    )
    @PluginProperty(group = "processing")
    private Property<Map<String, Object>> filter;

    @Schema(
        title = "Structured property filters",
        description = "List of conditions combined with `filtersOperator`. When `filter` is also set, both must match."
    )
    @PluginProperty(group = "processing")
    private Property<List<FilterCondition>> filters;

    @Schema(title = "How to combine `filters`")
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<FilterCondition.LogicalOperator> filtersOperator = Property.ofValue(FilterCondition.LogicalOperator.AND);

    @Schema(
        title = "Boost results by recency, a number or a filter",
        description = """
            Not supported for FETCH_OBJECTS. Needs Weaviate 1.38 or later."""
    )
    @PluginProperty(group = "processing")
    private Property<@Valid BoostOptions> boost;

    @Schema(
        title = "Return varied results (MMR)",
        description = """
            HYBRID, NEAR_TEXT, NEAR_VECTOR and NEAR_OBJECT only. Needs Weaviate 1.37 or later (1.38 for HYBRID)."""
    )
    @PluginProperty(group = "processing")
    private Property<@Valid DiversityOptions> diversity;

    @Schema(
        title = "Properties to return",
        description = """
            Defaults to all non-reference properties."""
    )
    @PluginProperty(group = "processing")
    private Property<List<String>> returnProperties;

    @Schema(
        title = "References to return",
        description = """
            Names of reference properties. Adds the referenced objects to each row's `references`. Single-target reference properties only."""
    )
    @PluginProperty(group = "processing")
    private Property<List<String>> returnReferences;

    @Schema(title = "Metadata to return", description = "Returned under each row's `metadata`.")
    @PluginProperty(group = "processing")
    private Property<List<MetadataField>> returnMetadata;

    @Schema(
        title = "Return object vectors",
        description = """
            Adds `vector` (default vector) and `vectors` (named vectors) to each row. With `targetVector`, only that vector."""
    )
    @Builder.Default
    @PluginProperty(group = "processing")
    private Property<Boolean> includeVector = Property.ofValue(false);

    @Schema(title = "Tenant", description = "Tenant to search in, for multi-tenant collections.")
    @PluginProperty(group = "advanced")
    private Property<String> tenant;

    @Schema(
        title = "Select fetch behavior",
        description = "Defaults to STORE (writes all rows to Kestra storage as ION and returns the URI). FETCH returns all rows inline, FETCH_ONE returns the first row, NONE skips result materialization."
    )
    @NotNull
    @Builder.Default
    @PluginProperty(group = "processing")
    protected Property<FetchType> fetchType = Property.ofValue(FetchType.STORE);

    @Override
    public FetchOutput run(RunContext runContext) throws Exception {
        var rFetchType = runContext.render(fetchType).as(FetchType.class).orElse(FetchType.STORE);
        var search = Search.builder()
            .className(runContext.render(className).as(String.class).orElseThrow(() -> new IllegalArgumentException("`className` is required.")))
            .searchType(runContext.render(searchType).as(SearchType.class).orElse(SearchType.FETCH_OBJECTS))
            .query(runContext.render(query).as(String.class).orElse(null))
            .vector(runContext.render(vector).asList(Double.class))
            .alpha(runContext.render(alpha).as(Double.class).orElse(null))
            .targetVector(runContext.render(targetVector).as(String.class).orElse(null))
            .queryProperties(runContext.render(queryProperties).asList(String.class))
            .limit(runContext.render(limit).as(Integer.class).orElse(null))
            .offset(runContext.render(offset).as(Integer.class).orElse(null))
            .distance(runContext.render(distance).as(Double.class).orElse(null))
            .certainty(runContext.render(certainty).as(Double.class).orElse(null))
            .objectId(runContext.render(objectId).as(String.class).orElse(null))
            .fetchAll(runContext.render(fetchAll).as(Boolean.class).orElse(false))
            .fetchType(rFetchType)
            .sort(runContext.render(sort).asList(SortOptions.class).stream().map(SortOptions::toSortBy).toList())
            .autolimit(runContext.render(autolimit).as(Integer.class).orElse(null))
            .fusionType(runContext.render(fusionType).as(FusionType.class).map(f -> f.sdk).orElse(null))
            .rerank(runContext.render(rerank).as(RerankOptions.class).orElse(null))
            .boost(runContext.render(boost).as(BoostOptions.class).map(BoostOptions::toBoost).orElse(null))
            .diversity(runContext.render(diversity).as(DiversityOptions.class).orElse(null))
            .returnProperties(runContext.render(returnProperties).asList(String.class))
            .returnReferences(runContext.render(returnReferences).asList(String.class))
            .returnMetadata(runContext.render(returnMetadata).asList(MetadataField.class))
            .includeVector(runContext.render(includeVector).as(Boolean.class).orElse(false))
            .filter(
                WeaviateFilters.build(
                    runContext.render(filter).asMap(String.class, Object.class),
                    runContext.render(filters).asList(FilterCondition.class),
                    runContext.render(filtersOperator).as(FilterCondition.LogicalOperator.class).orElse(FilterCondition.LogicalOperator.AND)
                )
            )
            .build();
        search.validate();

        var rTenant = runContext.render(tenant).as(String.class).orElse(null);

        try (var client = connect(runContext)) {
            var needsHybridDiversity = search.diversity() != null && search.searchType() == SearchType.HYBRID;
            if (search.boost() != null || needsHybridDiversity) {
                requireServer(client, 38, search.boost() != null ? "boost" : "diversity");
            } else if (search.diversity() != null) {
                requireServer(client, 37, "diversity");
            }
            var collection = collection(client, search.className(), rTenant);
            var rows = search.execute(collection).map(WeaviateRows::toRow);

            var output = FetchOutput.builder();
            long count;
            if (rFetchType == FetchType.STORE) {
                // Written as rows arrive, so `fetchAll` doesn't hold the collection in memory.
                var tempFile = runContext.workingDir().createTempFile(".ion").toFile();
                try (var file = new FileOutputStream(tempFile)) {
                    count = FileSerde.writeAll(file, Flux.fromStream(rows)).block();
                }
                output.size(count).uri(runContext.storage().putFile(tempFile));
            } else {
                var list = rows.toList();
                count = list.size();
                switch (rFetchType) {
                    case FETCH_ONE -> output.size(list.isEmpty() ? 0L : 1L).row(list.isEmpty() ? null : list.getFirst());
                    case FETCH -> output.size(count).rows(new ArrayList<>(list));
                    default -> {
                    }
                }
            }

            runContext.metric(Counter.of("records", count));
            runContext.logger().debug("{} search on '{}' returned {} objects", search.searchType(), search.className(), count);
            return output.build();
        }
    }

    private static void requireServer(WeaviateClient client, int minor, String option) throws IOException {
        var version = client.meta().version();
        if (!atLeast(version, minor)) {
            throw new IllegalArgumentException("`%s` needs Weaviate 1.%d or later, but the server runs %s and would ignore it.".formatted(option, minor, version));
        }
    }

    public enum SearchType {
        FETCH_OBJECTS,
        BM25,
        HYBRID,
        NEAR_TEXT,
        NEAR_VECTOR,
        NEAR_OBJECT
    }

    public enum FusionType {
        RELATIVE_SCORE(Hybrid.FusionType.RELATIVE_SCORE),
        RANKED(Hybrid.FusionType.RANKED);

        private final Hybrid.FusionType sdk;

        FusionType(Hybrid.FusionType sdk) {
            this.sdk = sdk;
        }
    }

    public enum MetadataField {
        DISTANCE(Metadata.DISTANCE),
        CERTAINTY(Metadata.CERTAINTY),
        SCORE(Metadata.SCORE),
        EXPLAIN_SCORE(Metadata.EXPLAIN_SCORE),
        CREATION_TIME(Metadata.CREATION_TIME_UNIX),
        LAST_UPDATE_TIME(Metadata.LAST_UPDATE_TIME_UNIX);

        private final Metadata metadata;

        MetadataField(Metadata metadata) {
            this.metadata = metadata;
        }
    }

    // Kept apart from the task so validation and dispatch can be unit-tested without a server.
    @Builder
    record Search(
        String className,
        SearchType searchType,
        String query,
        List<Double> vector,
        String objectId,
        Double alpha,
        String targetVector,
        List<String> queryProperties,
        Integer limit,
        Integer offset,
        Double distance,
        Double certainty,
        boolean fetchAll,
        FetchType fetchType,
        List<SortBy> sort,
        Integer autolimit,
        Hybrid.FusionType fusionType,
        RerankOptions rerank,
        Boost boost,
        DiversityOptions diversity,
        List<String> returnProperties,
        List<String> returnReferences,
        List<MetadataField> returnMetadata,
        boolean includeVector,
        Filter filter) {

        // Same as the client's Paginator default. Must not exceed QUERY_MAXIMUM_RESULTS.
        private static final int PAGE_SIZE = 100;

        void validate() {
            if (className == null || className.isBlank()) {
                throw new IllegalArgumentException("`className` is required.");
            }
            if (looksLikeGraphQL(query)) {
                throw new IllegalArgumentException(
                    """
                        `query` looks like a GraphQL query. GraphQL is no longer supported: `query` is now the search text. \
                        Use `searchType`, `returnProperties`, `filters` and `limit` instead, see "Upgrading from the GraphQL-based plugin" in the plugin documentation."""
                );
            }
            boolean hasQuery = query != null && !query.isBlank();
            if (vector != null && vector.stream().anyMatch(java.util.Objects::isNull)) {
                throw new IllegalArgumentException("`vector` must not contain null values.");
            }
            boolean hasVector = vector != null && !vector.isEmpty();
            boolean hasQueryProperties = queryProperties != null && !queryProperties.isEmpty();

            switch (searchType) {
                case FETCH_OBJECTS -> {
                    reject(hasQuery, "query");
                    reject(hasVector, "vector");
                    reject(alpha != null, "alpha");
                    reject(distance != null, "distance");
                    reject(certainty != null, "certainty");
                    reject(hasQueryProperties, "queryProperties");
                    reject(boost != null, "boost");
                    reject(autolimit != null, "autolimit");
                    reject(diversity != null, "diversity");
                    requireIncludeVectorForTarget();
                }
                case BM25 -> {
                    require(hasQuery, "query");
                    reject(diversity != null, "diversity");
                    reject(hasVector, "vector");
                    reject(alpha != null, "alpha");
                    reject(distance != null, "distance");
                    reject(certainty != null, "certainty");
                    requireIncludeVectorForTarget();
                }
                case HYBRID -> {
                    require(hasQuery, "query");
                    reject(distance != null, "distance");
                    reject(certainty != null, "certainty");
                    if (alpha != null && (alpha < 0 || alpha > 1)) {
                        throw new IllegalArgumentException("`alpha` must be between 0 and 1, got %s.".formatted(alpha));
                    }
                }
                case NEAR_TEXT -> {
                    require(hasQuery, "query");
                    reject(hasVector, "vector");
                    reject(alpha != null, "alpha");
                    reject(hasQueryProperties, "queryProperties");
                }
                case NEAR_VECTOR -> {
                    require(hasVector, "vector");
                    reject(hasQuery, "query");
                    reject(alpha != null, "alpha");
                    reject(hasQueryProperties, "queryProperties");
                }
                case NEAR_OBJECT -> {
                    reject(hasQuery, "query");
                    reject(hasVector, "vector");
                    reject(alpha != null, "alpha");
                    reject(hasQueryProperties, "queryProperties");
                    requireIncludeVectorForTarget();
                }
            }

            if (searchType == SearchType.NEAR_OBJECT) {
                require(objectId != null && !objectId.isBlank(), "objectId");
            } else {
                reject(objectId != null, "objectId");
            }
            if (searchType != SearchType.FETCH_OBJECTS) {
                reject(fetchAll, "fetchAll");
                reject(sort != null && !sort.isEmpty(), "sort");
            }
            // Weaviate doesn't support any of these while paging.
            if (fetchAll && (filter != null || limit != null || offset != null || (sort != null && !sort.isEmpty()))) {
                throw new IllegalArgumentException("`fetchAll` cannot be used with `filter`, `filters`, `limit`, `offset` or `sort`.");
            }
            reject(fusionType != null && searchType != SearchType.HYBRID, "fusionType");
            if (rerank != null) {
                reject(searchType == SearchType.FETCH_OBJECTS || searchType == SearchType.BM25 || searchType == SearchType.HYBRID, "rerank");
                require(rerank.getProperty() != null, "rerank.property");
                require(rerank.getQuery() != null || searchType == SearchType.NEAR_TEXT, "rerank.query");
            }
            if (fetchAll && fetchType != FetchType.STORE) {
                throw new IllegalArgumentException("`fetchAll` requires `fetchType: STORE`, so the collection is written to a file instead of held in memory.");
            }
            if (distance != null && certainty != null) {
                throw new IllegalArgumentException("`distance` and `certainty` cannot be used together.");
            }
            if (certainty != null && (certainty < 0 || certainty > 1)) {
                throw new IllegalArgumentException("`certainty` must be between 0 and 1, got %s.".formatted(certainty));
            }
            if (limit != null && limit <= 0) {
                throw new IllegalArgumentException("`limit` must be greater than 0, got %s.".formatted(limit));
            }
            if (offset != null && offset < 0) {
                throw new IllegalArgumentException("`offset` must not be negative, got %s.".formatted(offset));
            }
            if (diversity != null) {
                diversity.validate(limit);
            }
        }

        static boolean looksLikeGraphQL(String query) {
            if (query == null) {
                return false;
            }
            var trimmed = query.strip();
            return trimmed.startsWith("{") && (trimmed.contains("Get") || trimmed.contains("Aggregate") || trimmed.contains("Explore"));
        }

        private void require(boolean present, String property) {
            if (!present) {
                throw new IllegalArgumentException("`%s` is required for searchType %s.".formatted(property, searchType));
            }
        }

        private void requireIncludeVectorForTarget() {
            if (targetVector != null && !includeVector) {
                throw new IllegalArgumentException("`targetVector` with searchType %s only selects the returned vector, set `includeVector: true`.".formatted(searchType));
            }
        }

        private void reject(boolean present, String property) {
            if (present) {
                throw new IllegalArgumentException("`%s` is not supported for searchType %s.".formatted(property, searchType));
            }
        }

        Stream<WeaviateObject<Map<String, Object>>> execute(CollectionHandle<Map<String, Object>> collection) {
            if (fetchAll) {
                return Stream.iterate(page(collection, null), page -> !page.isEmpty(), page -> page(collection, page.getLast().uuid())).flatMap(List::stream);
            }
            return search(collection).objects().stream();
        }

        private List<WeaviateObject<Map<String, Object>>> page(CollectionHandle<Map<String, Object>> collection, String after) {
            return collection.query.fetchObjects(b ->
            {
                common(b).limit(PAGE_SIZE);
                return after == null ? b : b.after(after);
            }).objects();
        }

        private QueryResponse<Map<String, Object>> search(CollectionHandle<Map<String, Object>> collection) {
            var q = collection.query;
            return switch (searchType) {
                case FETCH_OBJECTS -> q.fetchObjects(b -> sort == null || sort.isEmpty() ? common(b) : common(b.sort(sort)));
                case BM25 -> q.bm25(query, b ->
                {
                    if (queryProperties != null && !queryProperties.isEmpty()) {
                        b.queryProperties(queryProperties);
                    }
                    return common(b);
                });
                case HYBRID -> q.hybrid(
                    targetVector != null && (vector == null || vector.isEmpty()) ? Target.text(targetVector, query) : Target.text(List.of(query)),
                    b ->
                    {
                        if (alpha != null) {
                            b.alpha(alpha.floatValue());
                        }
                        if (fusionType != null) {
                            b.fusionType(fusionType);
                        }
                        if (queryProperties != null && !queryProperties.isEmpty()) {
                            b.queryProperties(queryProperties);
                        }
                        if (vector != null && !vector.isEmpty()) {
                            b.nearVector(
                                targetVector != null
                                    ? NearVector.of(Target.vector(targetVector, toFloats(vector)))
                                    : NearVector.of(toFloats(vector))
                            );
                        }
                        if (diversity != null) {
                            b.diversity(diversity.toDiversity());
                        }
                        return common(b);
                    }
                );
                case NEAR_TEXT -> q.nearText(
                    targetVector != null ? Target.text(targetVector, query) : Target.text(List.of(query)),
                    b ->
                    {
                        if (distance != null) {
                            b.distance(distance.floatValue());
                        }
                        if (certainty != null) {
                            b.certainty(certainty.floatValue());
                        }
                        if (diversity != null) {
                            b.diversity(diversity.toDiversity());
                        }
                        if (rerank != null) {
                            b.rerank(rerank.toRerank(query));
                        }
                        return common(b);
                    }
                );
                case NEAR_VECTOR -> q.nearVector(
                    targetVector != null ? Target.vector(targetVector, toFloats(vector)) : Target.vector(toFloats(vector)),
                    b ->
                    {
                        if (distance != null) {
                            b.distance(distance.floatValue());
                        }
                        if (certainty != null) {
                            b.certainty(certainty.floatValue());
                        }
                        if (diversity != null) {
                            b.diversity(diversity.toDiversity());
                        }
                        if (rerank != null) {
                            b.rerank(rerank.toRerank(query));
                        }
                        return common(b);
                    }
                );
                case NEAR_OBJECT -> q.nearObject(objectId, b ->
                {
                    b.excludeSelf();
                    if (distance != null) {
                        b.distance(distance.floatValue());
                    }
                    if (certainty != null) {
                        b.certainty(certainty.floatValue());
                    }
                    if (diversity != null) {
                        b.diversity(diversity.toDiversity());
                    }
                    if (rerank != null) {
                        b.rerank(rerank.toRerank(query));
                    }
                    return common(b);
                }
                );
            };
        }

        private <B extends BaseQueryOptions.Builder<B, ?>> B common(B builder) {
            if (limit != null) {
                builder.limit(limit);
            }
            if (offset != null) {
                builder.offset(offset);
            }
            if (filter != null) {
                builder.filters(filter);
            }
            if (autolimit != null) {
                builder.autolimit(autolimit);
            }
            if (boost != null) {
                builder.boost(boost);
            }
            if (returnProperties != null && !returnProperties.isEmpty()) {
                builder.returnProperties(returnProperties);
            }
            if (returnReferences != null && !returnReferences.isEmpty()) {
                builder.returnReferences(returnReferences.stream().map(QueryReference::single).toList());
            }
            if (returnMetadata != null && !returnMetadata.isEmpty()) {
                builder.returnMetadata(returnMetadata.stream().map(m -> m.metadata).toList());
            }
            if (includeVector) {
                if (targetVector != null) {
                    builder.includeVector(targetVector);
                } else {
                    builder.includeVector();
                }
            }
            return builder;
        }

        static float[] toFloats(List<Double> values) {
            float[] result = new float[values.size()];
            for (int i = 0; i < values.size(); i++) {
                result[i] = values.get(i).floatValue();
            }
            return result;
        }
    }
}
