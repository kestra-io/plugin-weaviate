package io.kestra.plugin.weaviate;

import java.net.Proxy;

import org.junit.jupiter.api.Test;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class WeaviateProxyConfigTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static ProxyConfiguration.ProxyConfigurationBuilder proxy() {
        return ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).address(Property.ofValue("proxy.local")).port(Property.ofValue(3128));
    }

    private WeaviateConnection task(ProxyConfiguration proxy) {
        return Query.builder().url("http://localhost:8080").proxy(proxy).build();
    }

    @Test
    void mapsHttpProxyWithCredentials() throws Exception {
        var settings = task(proxy().username(Property.ofValue("user")).password(Property.ofValue("s3cret")).build())
            .renderProxy(runContextFactory.of()).orElseThrow();

        var clientProxy = WeaviateConnection.toClientProxy(settings);

        assertThat(clientProxy.scheme(), is("http"));
        assertThat(clientProxy.host(), is("proxy.local"));
        assertThat(clientProxy.port(), is(3128));
        assertThat(clientProxy.username(), is("user"));
        assertThat(clientProxy.password(), is("s3cret"));
    }

    @Test
    void mapsAnonymousProxy() throws Exception {
        var settings = task(proxy().build()).renderProxy(runContextFactory.of()).orElseThrow();

        assertThat(settings.username(), nullValue());
        assertThat(settings.password(), nullValue());
    }

    @Test
    void unsetBlankAndDirectMeanNoProxy() throws Exception {
        var runContext = runContextFactory.of();

        assertThat(task(null).renderProxy(runContext).isPresent(), is(false));
        assertThat(task(proxy().address(Property.ofValue(" ")).build()).renderProxy(runContext).isPresent(), is(false));
        assertThat(task(proxy().type(Property.ofValue(Proxy.Type.DIRECT)).build()).renderProxy(runContext).isPresent(), is(false));
        assertThat(task(ProxyConfiguration.builder().address(Property.ofValue("proxy.local")).port(Property.ofValue(3128)).build()).renderProxy(runContext).isPresent(), is(false));
    }

    @Test
    void rejectsSocks() {
        var task = task(proxy().type(Property.ofValue(Proxy.Type.SOCKS)).build());

        var e = assertThrows(IllegalArgumentException.class, () -> task.renderProxy(runContextFactory.of()));
        assertThat(e.getMessage(), containsString("only supports HTTP proxies"));
    }

    @Test
    void rejectsInvalidPort() {
        var missing = task(proxy().port(null).build());
        var tooBig = task(proxy().port(Property.ofValue(70000)).build());

        assertThrows(IllegalArgumentException.class, () -> missing.renderProxy(runContextFactory.of()));
        assertThrows(IllegalArgumentException.class, () -> tooBig.renderProxy(runContextFactory.of()));
    }

    @Test
    void requiresUsernameAndPasswordTogether() {
        var onlyUser = task(proxy().username(Property.ofValue("user")).build());
        var onlyPassword = task(proxy().password(Property.ofValue("s3cret")).build());

        assertThrows(IllegalArgumentException.class, () -> onlyUser.renderProxy(runContextFactory.of()));
        assertThrows(IllegalArgumentException.class, () -> onlyPassword.renderProxy(runContextFactory.of()));
    }

    @Test
    void secretsStayOutOfToString() throws Exception {
        var task = task(proxy().username(Property.ofValue("user")).password(Property.ofValue("s3cret")).build());

        assertThat(task.toString(), not(containsString("s3cret")));
        assertThat(task.renderProxy(runContextFactory.of()).orElseThrow().toString(), allOf(is("proxy.local:3128"), not(containsString("s3cret"))));
    }
}
