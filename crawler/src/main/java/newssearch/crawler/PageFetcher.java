package newssearch.crawler;

import java.net.URI;
import java.time.Duration;
import java.util.List;

/** Downloads pages, feeds and robots.txt. Failures are results, not exceptions. */
public interface PageFetcher {

    Result fetch(Request request) throws InterruptedException;

    /** @param etag and lastModified from the previous download, or null
     *  @param allowedDomains the only domains it may contact, including after redirects */
    record Request(URI uri, String etag, String lastModified, List<String> allowedDomains) {
        public static Request of(String uri, List<String> allowedDomains) {
            return new Request(URI.create(uri), null, null, allowedDomains);
        }
    }

    sealed interface Result {}

    /** @param finalUri the address after redirects */
    record Page(URI finalUri, String contentType, byte[] body, String etag, String lastModified) implements Result {}

    record NotModified() implements Result {}

    /** @param httpStatus 0 when no response was received
     *  @param retryAfter null unless the server asked for a delay */
    record Failure(int httpStatus, String error, boolean retryable, Duration retryAfter) implements Result {}
}
