package newssearch.crawler;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Optional;
import newssearch.common.Urls;
import okhttp3.Dns;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Response;
import okio.BufferedSource;

/** Downloads over HTTP with strict limits, so one bad site or link can't hang or misuse the crawler. */
public final class OkHttpPageFetcher implements PageFetcher {

    private static final int MAX_BYTES = 5 * 1024 * 1024;
    private static final int MAX_REDIRECTS = 5;

    private final OkHttpClient client;
    private final String userAgent;
    private final Clock clock;

    public OkHttpPageFetcher(String userAgent, Clock clock) {
        this(userAgent, clock, OkHttpPageFetcher::publicAddresses,
                Duration.ofSeconds(5), Duration.ofSeconds(15), Duration.ofSeconds(60));
    }

    OkHttpPageFetcher(String userAgent, Clock clock, Dns dns, Duration connect, Duration read, Duration total) {
        this.userAgent = userAgent;
        this.clock = clock;
        this.client = new OkHttpClient.Builder()
                .dns(dns)
                .connectTimeout(connect).readTimeout(read).callTimeout(total)
                .followRedirects(false) // followed below, so that each step is checked
                .build();
    }

    /** Refuses names that lead into the local network. */
    private static List<InetAddress> publicAddresses(String host) throws UnknownHostException {
        List<InetAddress> addresses = Dns.SYSTEM.lookup(host);
        for (InetAddress address : addresses) {
            byte[] bytes = address.getAddress();
            boolean uniqueLocal = bytes.length == 16 && (bytes[0] & 0xfe) == 0xfc;
            boolean carrierInternal = bytes.length == 4 && bytes[0] == 100 && (bytes[1] & 0xc0) == 64;
            if (address.isLoopbackAddress() || address.isSiteLocalAddress() || address.isLinkLocalAddress()
                    || address.isAnyLocalAddress() || address.isMulticastAddress() || uniqueLocal || carrierInternal) {
                throw new UnknownHostException(host + " is not a public address");
            }
        }
        return addresses;
    }

    @Override
    public Result fetch(Request request) throws InterruptedException {
        try {
            URI uri = request.uri();
            for (int i = 0; i <= MAX_REDIRECTS; i++) {
                if (!Urls.isOn(uri, request.allowedDomains())) {
                    return new Failure(0, "Outside the allowed domains: " + uri.getHost(), false, null);
                }
                try (Response response = send(uri, request)) {
                    String location = response.header("Location");
                    if (!response.isRedirect() || location == null) {
                        return read(uri, response);
                    }
                    HttpUrl next = response.request().url().resolve(location);
                    if (next == null) {
                        return new Failure(response.code(), "Invalid redirect", false, null);
                    }
                    uri = next.uri();
                }
            }
            return new Failure(0, "Too many redirects", false, null);
        } catch (IOException e) {
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            return new Failure(0, e.toString(), true, null);
        } catch (IllegalArgumentException e) {
            return new Failure(0, "Invalid address", false, null);
        }
    }

    private Response send(URI uri, Request request) throws IOException {
        okhttp3.Request.Builder builder = new okhttp3.Request.Builder().url(uri.toString()).header("User-Agent", userAgent);
        if (request.etag() != null) {
            builder.header("If-None-Match", request.etag());
        }
        if (request.lastModified() != null) {
            builder.header("If-Modified-Since", request.lastModified());
        }
        return client.newCall(builder.build()).execute();
    }

    private Result read(URI uri, Response response) throws IOException {
        int status = response.code();
        if (status == 304) {
            return new NotModified();
        }
        if (status != 200) {
            boolean retryable = status >= 500 || status == 429 || status == 408;
            return new Failure(status, "HTTP " + status, retryable, retryAfter(response).orElse(null));
        }
        BufferedSource source = response.body().source();
        if (source.request(MAX_BYTES + 1L)) {
            return new Failure(status, "Larger than " + MAX_BYTES + " bytes", false, null);
        }
        return new Page(uri, response.header("Content-Type", ""), source.readByteArray(),
                response.header("ETag"), response.header("Last-Modified"));
    }

    /** Either a number of seconds or a date. */
    private Optional<Duration> retryAfter(Response response) {
        String value = response.header("Retry-After");
        if (value == null) {
            return Optional.empty();
        }
        try {
            Duration delay = value.matches("\\d{1,9}") ? Duration.ofSeconds(Long.parseLong(value))
                    : Duration.between(clock.instant(), ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME));
            return delay.isNegative() ? Optional.empty() : Optional.of(delay);
        } catch (DateTimeException e) {
            return Optional.empty();
        }
    }
}
