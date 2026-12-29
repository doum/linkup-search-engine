package newssearch.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

class ApiServerTest {

    @Test
    void hidesErrorDetailsAndOperationalEndpoints() throws Exception {
        try (var server = new ApiServer(ApiServer.LOCALHOST, 0, routes -> routes.get("/broken", ctx -> {
                    throw new IllegalStateException("secret detail");
                }));
                var client = HttpClient.newHttpClient()) {
            var broken = get(client, server, "/broken");
            assertThat(broken.statusCode()).isEqualTo(500);
            assertThat(broken.body()).contains("Internal error").doesNotContain("secret");
            assertThat(get(client, server, "/metrics").statusCode()).isEqualTo(404);
            assertThat(get(client, server, "/health").statusCode()).isEqualTo(404);
        }
    }

    private static HttpResponse<String> get(HttpClient client, ApiServer server, String path) throws Exception {
        var uri = URI.create("http://127.0.0.1:" + server.port() + path);
        return client.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString());
    }
}
