package newssearch.crawler;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import newssearch.common.Sleeper;

/** A small pretend web: each address gives a fixed result after an optional delay. Others give 404. */
public final class FakePageFetcher implements PageFetcher {

    private record Response(Result result, Duration delay) {}

    private final Map<URI, Response> responses = new HashMap<>();
    private final List<Request> requests = new ArrayList<>();
    private final Sleeper sleeper;

    public FakePageFetcher(Sleeper sleeper) {
        this.sleeper = sleeper;
    }

    public FakePageFetcher page(String uri, String html) {
        var address = URI.create(uri);
        return respond(uri, Duration.ZERO,
                new Page(address, "text/html; charset=utf-8", html.getBytes(StandardCharsets.UTF_8), null, null));
    }

    public synchronized FakePageFetcher respond(String uri, Duration delay, Result result) {
        responses.put(URI.create(uri), new Response(result, delay));
        return this;
    }

    @Override
    public Result fetch(Request request) throws InterruptedException {
        Response response;
        synchronized (this) {
            requests.add(request);
            response = responses.getOrDefault(request.uri(),
                    new Response(new Failure(404, "Not found", false, null), Duration.ZERO));
        }
        sleeper.sleep(response.delay());
        return response.result();
    }

    public synchronized List<Request> requests() {
        return List.copyOf(requests);
    }
}
