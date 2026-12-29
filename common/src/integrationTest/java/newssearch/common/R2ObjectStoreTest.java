package newssearch.common;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Talks to a minimal local imitation of the S3 API. */
class R2ObjectStoreTest implements ObjectStoreContract {

    private final InMemoryObjectStore objects = new InMemoryObjectStore();
    private HttpServer server;
    private R2ObjectStore store;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/bucket", this::answer);
        server.start();
        store = new R2ObjectStore(URI.create("http://127.0.0.1:" + server.getAddress().getPort()), "bucket", "key", "secret");
    }

    @AfterEach
    void stop() {
        store.close();
        server.stop(0);
    }

    @Override
    public ObjectStore store() {
        return store;
    }

    @Test
    void reportsRefusedAccess() {
        assertThatThrownBy(() -> store.get("denied")).isInstanceOf(IOException.class);
    }

    private void answer(HttpExchange exchange) throws IOException {
        String key = exchange.getRequestURI().getPath().replaceFirst("^/bucket/?", "");
        byte[] body = exchange.getRequestBody().readAllBytes();
        if (exchange.getRequestMethod().equals("PUT")) {
            objects.put(key, body);
            send(exchange, 200, new byte[0]);
        } else if (key.equals("denied")) {
            send(exchange, 403, "<Error><Code>AccessDenied</Code></Error>".getBytes(StandardCharsets.UTF_8));
        } else if (key.isEmpty()) {
            Map<String, String> query = Arrays.stream(exchange.getRequestURI().getRawQuery().split("&"))
                    .map(part -> part.split("=", 2)).collect(Collectors.toMap(part -> part[0],
                            part -> URLDecoder.decode(part[1], StandardCharsets.UTF_8)));
            String contents = objects.list(query.getOrDefault("prefix", ""), query.getOrDefault("start-after", ""),
                            Integer.parseInt(query.get("max-keys"))).stream()
                    .map(found -> "<Contents><Key>" + found + "</Key></Contents>").collect(Collectors.joining());
            send(exchange, 200, ("<ListBucketResult>" + contents + "</ListBucketResult>").getBytes(StandardCharsets.UTF_8));
        } else {
            Optional<byte[]> found = objects.get(key);
            send(exchange, found.isPresent() ? 200 : 404,
                    found.orElse("<Error><Code>NoSuchKey</Code></Error>".getBytes(StandardCharsets.UTF_8)));
        }
    }

    private static void send(HttpExchange exchange, int status, byte[] body) throws IOException {
        exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
        if (body.length > 0) {
            exchange.getResponseBody().write(body);
        }
        exchange.close();
    }
}
