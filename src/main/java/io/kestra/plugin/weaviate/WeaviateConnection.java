package io.kestra.plugin.weaviate;

import java.io.IOException;
import java.io.InputStream;
import java.net.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.TreeMap;
import java.util.UUID;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.HttpClientException;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.http.client.configurations.TimeoutConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;

import io.weaviate.client6.v1.api.Authentication;
import io.weaviate.client6.v1.api.WeaviateClient;
import io.weaviate.client6.v1.api.WeaviateUnsupportedVersionException;
import io.weaviate.client6.v1.api.collections.CollectionHandle;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class WeaviateConnection extends Task implements WeaviateConnectionInterface {
    static final String INTEGRATION_HEADER = "X-Weaviate-Client-Integration";
    static final String INTEGRATION_VALUE = "kestra-plugin-weaviate/" + pluginVersion();
    static final int DEFAULT_GRPC_PORT = 50051;

    private String url;

    @ToString.Exclude
    private Property<String> apiKey;

    private Property<String> grpcHost;

    private Property<Integer> grpcPort;

    private Property<Duration> requestTimeout;

    // Headers often carry vectorizer API keys.
    @ToString.Exclude
    private Property<Map<String, String>> headers;

    @ToString.Exclude
    private ProxyConfiguration proxy;

    static final int MAX_ERROR_BODY_CHARS = 2048;

    // Replace with client.collections.createFromJson once client6 ships it (weaviate/java-client#598).
    protected String restPost(RunContext runContext, String path, String json) throws IllegalVariableEvaluationException, HttpClientException, IOException {
        return restPost(runContext, renderProxy(runContext), path, json);
    }

    // Lets a task that also calls connect() render the proxy once per run.
    protected String restPost(RunContext runContext, Optional<ProxySettings> rProxy, String path, String json) throws IllegalVariableEvaluationException, HttpClientException, IOException {
        var endpoint = Endpoint.parse(
            runContext.render(url),
            runContext.render(grpcHost).as(String.class).orElse(null),
            runContext.render(grpcPort).as(Integer.class).orElse(null)
        );
        var request = HttpRequest.builder()
            .uri(URI.create(endpoint.scheme() + "://" + endpoint.httpHost() + ":" + endpoint.httpPort() + path))
            .method("POST")
            .body(HttpRequest.StringRequestBody.builder().contentType("application/json").content(json).build());
        buildHeaders(runContext.render(headers).asMap(String.class, String.class)).forEach(request::addHeader);
        var rApiKey = runContext.render(apiKey).as(String.class).orElse(null);
        if (rApiKey != null) {
            request.addHeader("Authorization", "Bearer " + rApiKey);
        }

        var configuration = HttpConfiguration.builder().allowFailed(Property.ofValue(true));
        if (rProxy.isPresent()) {
            configuration.proxy(proxy);
        }
        runContext.render(requestTimeout).as(Duration.class).ifPresent(
            timeout -> configuration.timeout(
                TimeoutConfiguration.builder().connectTimeout(Property.ofValue(timeout)).readIdleTimeout(Property.ofValue(timeout)).build()
            )
        );

        try (var http = HttpClient.builder().runContext(runContext).configuration(configuration.build()).build()) {
            var response = http.request(request.build(), String.class);
            var status = response.getStatus().getCode();
            var body = response.getBody() == null ? "" : response.getBody();
            if (status >= 300) {
                throw new IllegalStateException("Weaviate answered HTTP " + status + " to POST " + path + ": " + truncate(body, MAX_ERROR_BODY_CHARS));
            }
            return body;
        }
    }

    static String truncate(String text, int maxChars) {
        return text.length() <= maxChars ? text : text.substring(0, maxChars) + "... (" + (text.length() - maxChars) + " more characters)";
    }

    static CollectionHandle<Map<String, Object>> collection(WeaviateClient client, String className, String tenant) {
        var collection = client.collections.use(className);
        return tenant == null ? collection : collection.withTenant(tenant);
    }

    // The SDK concatenates ids into the REST path, so reject anything that is not a UUID before connecting.
    static String requireUuid(String value, String field) {
        try {
            UUID.fromString(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("`%s` must be a UUID, got `%s`.".formatted(field, value), e);
        }
        return value;
    }

    // Unknown or unparseable versions count as too old, which is the safe answer for a feature gate.
    static boolean atLeast(String version, int minor) {
        if (version == null) {
            return false;
        }
        var parts = version.replaceFirst("^v", "").split("[.-]");
        try {
            var major = Integer.parseInt(parts[0]);
            return major > 1 || (major == 1 && parts.length > 1 && Integer.parseInt(parts[1]) >= minor);
        } catch (NumberFormatException e) {
            return false;
        }
    }

    // The client holds a gRPC channel, so callers must close it.
    protected WeaviateClient connect(RunContext runContext) throws IllegalVariableEvaluationException {
        return connect(runContext, renderProxy(runContext));
    }

    protected WeaviateClient connect(RunContext runContext, Optional<ProxySettings> proxySettings) throws IllegalVariableEvaluationException {
        var endpoint = Endpoint.parse(
            runContext.render(url),
            runContext.render(grpcHost).as(String.class).orElse(null),
            runContext.render(grpcPort).as(Integer.class).orElse(null)
        );
        var rApiKey = runContext.render(apiKey).as(String.class).orElse(null);
        var rHeaders = buildHeaders(runContext.render(headers).asMap(String.class, String.class));
        var timeoutSeconds = runContext.render(requestTimeout).as(Duration.class)
            .map(d -> (int) Math.max(1, d.toSeconds()))
            .orElse(null);
        var rProxy = proxySettings.orElse(null);
        var clientProxy = rProxy == null ? null : toClientProxy(rProxy);

        try {
            if (endpoint.cloud()) {
                if (rApiKey == null) {
                    throw new IllegalArgumentException("An `apiKey` is required to connect to Weaviate Cloud (" + endpoint.httpHost() + ").");
                }
                return WeaviateClient.connectToWeaviateCloud(endpoint.httpHost(), rApiKey, c ->
                {
                    c.setHeaders(rHeaders);
                    if (timeoutSeconds != null) {
                        c.timeout(timeoutSeconds);
                    }
                    if (clientProxy != null) {
                        c.proxy(clientProxy);
                    }
                    return c;
                });
            }

            return WeaviateClient.connectToCustom(c ->
            {
                // scheme() resets both ports, so it must be set before them.
                c.scheme(endpoint.scheme())
                    .httpHost(endpoint.httpHost())
                    .httpPort(endpoint.httpPort())
                    .grpcHost(endpoint.grpcHost())
                    .grpcPort(endpoint.grpcPort())
                    .setHeaders(rHeaders);
                if (rApiKey != null) {
                    c.authentication(Authentication.apiKey(rApiKey));
                }
                if (timeoutSeconds != null) {
                    c.timeout(timeoutSeconds);
                }
                if (clientProxy != null) {
                    c.proxy(clientProxy);
                }
                return c;
            });
        } catch (WeaviateUnsupportedVersionException e) {
            throw new IllegalStateException(
                e.getMessage() + " This plugin version uses the Weaviate v6 client, which requires Weaviate 1.32 or later; " +
                    "use a plugin-weaviate version built on the v5 client for older servers.",
                e
            );
        } catch (RuntimeException e) {
            if (rProxy == null || e instanceof IllegalArgumentException) {
                throw e;
            }
            var hint = rProxy.username() == null ? ""
                : " The proxy most likely answered 407 Proxy Authentication Required: the REST client only reads proxy credentials from the worker JVM flags -Dhttp.proxyHost, -Dhttp.proxyPort, -Dhttp.proxyUser and -Dhttp.proxyPassword, which must match the task `proxy`.";
            throw new IllegalStateException("Could not connect to Weaviate through the proxy %s:%s: %s.%s".formatted(rProxy.host(), rProxy.port(), e.getMessage(), hint), e);
        }
    }

    record ProxySettings(String host, int port, String username, String password) {
        @Override
        public String toString() {
            return "%s:%s".formatted(host, port);
        }
    }

    Optional<ProxySettings> renderProxy(RunContext runContext) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return Optional.empty();
        }
        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        var rAddress = runContext.render(proxy.getAddress()).as(String.class).orElse(null);
        if (rAddress == null || rAddress.isBlank()) {
            return Optional.empty();
        }
        if (rType == Proxy.Type.DIRECT) {
            // Core defaults `type` to DIRECT, so a proxy without `type: HTTP` would silently be ignored.
            runContext.logger().warn("`proxy.address` is ignored because `proxy.type` is DIRECT (the default). Set `proxy.type` to HTTP to use the proxy.");
            return Optional.empty();
        }
        if (rType == Proxy.Type.SOCKS) {
            throw new IllegalArgumentException("Weaviate only supports HTTP proxies: gRPC uses HTTP CONNECT. Set `proxy.type` to HTTP.");
        }
        var rPort = runContext.render(proxy.getPort()).as(Integer.class).orElse(null);
        if (rPort == null || rPort < 1 || rPort > 65535) {
            throw new IllegalArgumentException("`proxy.port` must be between 1 and 65535, got %s.".formatted(rPort));
        }
        var rUsername = runContext.render(proxy.getUsername()).as(String.class).filter(v -> !v.isEmpty()).orElse(null);
        var rPassword = runContext.render(proxy.getPassword()).as(String.class).filter(v -> !v.isEmpty()).orElse(null);
        if ((rUsername == null) != (rPassword == null)) {
            throw new IllegalArgumentException("`proxy.username` and `proxy.password` must be set together.");
        }
        return Optional.of(new ProxySettings(rAddress.trim(), rPort, rUsername, rPassword));
    }

    // The only use of client6's internal Proxy record.
    static io.weaviate.client6.v1.internal.Proxy toClientProxy(ProxySettings settings) {
        return new io.weaviate.client6.v1.internal.Proxy("http", settings.host(), settings.port(), settings.username(), settings.password());
    }

    // User headers override the integration header, matched case-insensitively.
    static Map<String, String> buildHeaders(Map<String, String> userHeaders) {
        Map<String, String> result = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        result.put(INTEGRATION_HEADER, INTEGRATION_VALUE);
        if (userHeaders != null) {
            result.putAll(userHeaders);
        }
        return result;
    }

    private static String pluginVersion() {
        try (InputStream is = WeaviateConnection.class.getResourceAsStream("plugin.properties")) {
            if (is == null) {
                return "unknown";
            }
            var properties = new Properties();
            properties.load(is);
            var version = properties.getProperty("version");
            return version == null || version.startsWith("${") ? "unknown" : version;
        } catch (IOException e) {
            return "unknown";
        }
    }

    // `cloud`: Weaviate Cloud derives its own gRPC endpoint from the HTTP host.
    record Endpoint(String scheme, String httpHost, int httpPort, String grpcHost, int grpcPort, boolean cloud) {
        static Endpoint parse(String url, String grpcHost, Integer grpcPort) {
            if (url == null || url.isBlank()) {
                throw new IllegalArgumentException("`url` is required.");
            }
            var uri = URI.create(url.contains("://") ? url.trim() : "https://" + url.trim());
            var scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            if (!scheme.equals("http") && !scheme.equals("https")) {
                throw new IllegalArgumentException("Unsupported scheme in `url`: " + scheme + ". Use http or https.");
            }
            if (uri.getHost() == null) {
                throw new IllegalArgumentException("Invalid Weaviate `url`: " + url);
            }
            if (uri.getPath() != null && !uri.getPath().isEmpty() && !uri.getPath().equals("/")) {
                throw new IllegalArgumentException("Weaviate `url` must not contain a path, got: " + uri.getPath());
            }

            var host = uri.getHost();
            if (grpcPort != null && (grpcPort < 1 || grpcPort > 65535)) {
                throw new IllegalArgumentException("`grpcPort` must be between 1 and 65535, got " + grpcPort + ".");
            }
            var httpPort = uri.getPort() != -1 ? uri.getPort() : scheme.equals("https") ? 443 : 80;
            var cloud = grpcHost == null && grpcPort == null && isWeaviateCloud(host);

            return new Endpoint(
                scheme,
                host,
                httpPort,
                grpcHost != null ? grpcHost : host,
                grpcPort != null ? grpcPort : DEFAULT_GRPC_PORT,
                cloud
            );
        }

        private static boolean isWeaviateCloud(String host) {
            var lower = host.toLowerCase(Locale.ROOT);
            return lower.endsWith(".weaviate.cloud") || lower.endsWith(".weaviate.network");
        }
    }
}
