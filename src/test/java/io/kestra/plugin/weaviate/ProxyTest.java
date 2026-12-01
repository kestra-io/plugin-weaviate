package io.kestra.plugin.weaviate;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Runs every task through an in-process HTTP proxy that is the only way to reach the docker-compose Weaviate. */
@Isolated
class ProxyTest extends WeaviateTest {
    private static final String USER = "proxy-user";
    private static final String PASSWORD = "proxy-s3cret";
    private static final String[] JVM_FLAGS = {"http.proxyHost", "http.proxyPort", "http.proxyUser", "http.proxyPassword"};

    @Inject
    private RunContextFactory runContextFactory;

    private TestProxy proxy;
    private final Map<String, String> savedFlags = new HashMap<>();

    @BeforeEach
    void saveFlags() {
        for (var flag : JVM_FLAGS) {
            savedFlags.put(flag, System.getProperty(flag));
        }
    }

    @AfterEach
    void restore() {
        savedFlags.forEach((flag, value) ->
        {
            if (value == null) {
                System.clearProperty(flag);
            } else {
                System.setProperty(flag, value);
            }
        });
        if (proxy != null) {
            proxy.close();
        }
    }

    private ProxyConfiguration config(boolean withCredentials) {
        var builder = ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).address(Property.ofValue("127.0.0.1")).port(Property.ofValue(proxy.port()));
        if (withCredentials) {
            builder.username(Property.ofValue(USER)).password(Property.ofValue(PASSWORD));
        }
        return builder.build();
    }

    private void setJvmFlags() {
        System.setProperty("http.proxyHost", "127.0.0.1");
        System.setProperty("http.proxyPort", String.valueOf(proxy.port()));
        System.setProperty("http.proxyUser", USER);
        System.setProperty("http.proxyPassword", PASSWORD);
    }

    private void runAllTasks(ProxyConfiguration config) throws Exception {
        var runContext = runContextFactory.of();

        var schema = schemaCreate().proxy(config).fields(Property.ofValue(Map.of("title", "text"))).build().run(runContext);
        assertThat(schema.getCreated(), is(true));

        var inserted = batchCreate().proxy(config).objects(List.of(Map.of("title", "a"), Map.of("title", "b"))).build().run(runContext);
        assertThat(inserted.getInsertedCount(), is(2L));

        assertThat(query().proxy(config).build().run(runContext).getSize(), is(2L));

        var deleted = delete().proxy(config).filter(Property.ofValue(Map.of("title", "a"))).build().run(runContext);
        assertThat(deleted.getDeletedCount(), is(1L));
    }

    @Test
    void allTasksWorkThroughAnAnonymousProxy() throws Exception {
        proxy = new TestProxy(null);

        runAllTasks(config(false));

        assertThat(proxy.log, hasItem(startsWith("POST http://localhost:51525/v1/schema")));
        assertThat(proxy.log, hasItem("CONNECT localhost:" + GRPC_PORT + " authorized=true"));
        assertThat(proxy.log.stream().filter(l -> l.startsWith("GET http://localhost:51525/")).count(), greaterThan(0L));
    }

    @Test
    void allTasksWorkThroughAnAuthenticatedProxyWithJvmFlags() throws Exception {
        proxy = new TestProxy("Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8)));
        setJvmFlags();

        runAllTasks(config(true));

        // Both client6 REST (JVM flags) and restPost and gRPC (task proxy) were let through.
        assertThat(proxy.log, hasItem(startsWith("GET http://localhost:51525/")));
        assertThat(proxy.log.stream().filter(l -> l.startsWith("GET ") && l.endsWith("authorized=true")).count(), greaterThan(0L));
        assertThat(proxy.log, hasItem("POST http://localhost:51525/v1/schema/ authorized=true"));
        assertThat(proxy.log, hasItem("CONNECT localhost:" + GRPC_PORT + " authorized=true"));
    }

    @Test
    void restClientStillGets407WithoutJvmFlags() throws Exception {
        proxy = new TestProxy("Basic " + Base64.getEncoder().encodeToString((USER + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8)));
        var query = query().proxy(config(true)).build();

        var e = assertThrows(IllegalStateException.class, () -> query.run(runContextFactory.of()));

        assertThat(e.getMessage(), containsString("127.0.0.1:" + proxy.port()));
        assertThat(e.getMessage(), containsString("-Dhttp.proxyUser"));
        assertThat(e.getMessage(), not(containsString(PASSWORD)));
        assertThat(proxy.log, hasItem(endsWith("authorized=false")));
    }

    /** Forwards plain HTTP by absolute URI and tunnels CONNECT; answers 407 until `Proxy-Authorization` equals `expectedAuth`. */
    private static final class TestProxy implements AutoCloseable {
        final Queue<String> log = new ConcurrentLinkedQueue<>();
        private final ServerSocket server;
        private final String expectedAuth;

        TestProxy(String expectedAuth) throws IOException {
            this.expectedAuth = expectedAuth;
            this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            Thread.startVirtualThread(this::acceptLoop);
        }

        int port() {
            return server.getLocalPort();
        }

        private void acceptLoop() {
            while (!server.isClosed()) {
                try {
                    var client = server.accept();
                    Thread.startVirtualThread(() -> handle(client));
                } catch (IOException e) {
                    return;
                }
            }
        }

        private void handle(Socket client) {
            try (client) {
                var in = client.getInputStream();
                var out = client.getOutputStream();
                var requestLine = readLine(in);
                if (requestLine == null || requestLine.isEmpty()) {
                    return;
                }
                var headers = new HashMap<String, String>();
                var rawHeaders = new StringBuilder();
                String line;
                while ((line = readLine(in)) != null && !line.isEmpty()) {
                    var idx = line.indexOf(':');
                    headers.put(line.substring(0, idx).trim().toLowerCase(), line.substring(idx + 1).trim());
                    if (!line.toLowerCase().startsWith("proxy-") && !line.toLowerCase().startsWith("connection:")) {
                        rawHeaders.append(line).append("\r\n");
                    }
                }
                var parts = requestLine.split(" ");
                var authorized = expectedAuth == null || expectedAuth.equals(headers.get("proxy-authorization"));
                log.add(parts[0] + " " + parts[1] + " authorized=" + authorized);
                if (!authorized) {
                    out.write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"test\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                    return;
                }

                Socket upstream;
                if (parts[0].equals("CONNECT")) {
                    var target = parts[1].split(":");
                    upstream = new Socket(target[0], Integer.parseInt(target[1]));
                    out.write("HTTP/1.1 200 Connection Established\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                } else {
                    var uri = URI.create(parts[1]);
                    upstream = new Socket(uri.getHost(), uri.getPort());
                    var path = uri.getRawPath() + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
                    upstream.getOutputStream().write((parts[0] + " " + path + " HTTP/1.1\r\n" + rawHeaders + "Connection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
                }
                try (upstream) {
                    var toClient = Thread.startVirtualThread(() -> pipe(upstream, client));
                    pipe(client, upstream);
                    toClient.join();
                }
            } catch (IOException | InterruptedException e) {
                // connection dropped by the client
            }
        }

        private static void pipe(Socket from, Socket to) {
            try {
                from.getInputStream().transferTo(to.getOutputStream());
                to.shutdownOutput();
            } catch (IOException e) {
                // peer closed
            }
        }

        private static String readLine(InputStream in) throws IOException {
            var sb = new StringBuilder();
            int b;
            while ((b = in.read()) != -1) {
                if (b == '\n') {
                    return sb.toString().stripTrailing();
                }
                sb.append((char) b);
            }
            return sb.isEmpty() ? null : sb.toString();
        }

        @Override
        public void close() {
            try {
                server.close();
            } catch (IOException e) {
                // already closed
            }
        }
    }
}
