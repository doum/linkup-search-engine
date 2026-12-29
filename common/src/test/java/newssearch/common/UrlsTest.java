package newssearch.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class UrlsTest {

    @ParameterizedTest
    @CsvSource({
        "HTTPS://News.Example/A#top, https://news.example/A",
        "https://news.example:443, https://news.example/",
        "https://news.example:8443/a, https://news.example:8443/a",
        "https://news.example/a?utm_source=rss&id=3&fbclid=x, https://news.example/a?id=3",
        "https://news.example/a?utm_source=rss, https://news.example/a",
        "https://news.example/caf%C3%A9?q=a%26b, https://news.example/caf%C3%A9?q=a%26b",
    })
    void givesEachPageOneAddress(String input, String expected) {
        assertThat(Urls.normalize(input)).hasValue(URI.create(expected));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "/relative", "ftp://a.example/x", "file:///etc/passwd", "javascript:alert(1)", "https://a b/"})
    void rejectsOthers(String input) {
        assertThat(Urls.normalize(input)).isEmpty();
    }

    @Test
    void matchesDomainsAndSubdomainsOnly() {
        List<String> domains = List.of("news.example");
        assertThat(Urls.isOn(URI.create("https://news.example/"), domains)).isTrue();
        assertThat(Urls.isOn(URI.create("https://www.news.example/"), domains)).isTrue();
        assertThat(Urls.isOn(URI.create("https://fakenews.example/"), domains)).isFalse();
        assertThat(Urls.isOn(URI.create("https://news.example.evil.example/"), domains)).isFalse();
    }
}
