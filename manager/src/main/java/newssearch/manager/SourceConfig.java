package newssearch.manager;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import newssearch.manager.CrawlAdmin.Mode;

/** One entry of config/sources.yaml. */
public record SourceConfig(String id, String name, List<String> allowedDomains, int priority, int intervalMinutes,
        int minDelaySeconds, List<FeedConfig> feeds) {

    public enum FeedKind { RSS, SITEMAP }

    public record FeedConfig(String url, FeedKind kind, Mode mode) {}

    private record Document(List<SourceConfig> sources) {}

    public SourceConfig {
        if (id == null || !id.matches("[a-z0-9-]+")) {
            throw new IllegalArgumentException("Source id must use a-z, 0-9 and -: " + id);
        }
        if (name == null || allowedDomains == null || allowedDomains.isEmpty() || feeds == null || feeds.isEmpty()) {
            throw new IllegalArgumentException("Source " + id + " needs a name, allowed_domains and feeds");
        }
        if (intervalMinutes < 1 || minDelaySeconds < 1) {
            throw new IllegalArgumentException("Source " + id + " needs interval_minutes and min_delay_seconds of at least 1");
        }
        if (priority < 1) {
            throw new IllegalArgumentException("Source " + id + " needs a priority of at least 1, which is the highest");
        }
        if (feeds.stream().anyMatch(feed -> feed.url() == null || feed.kind() == null || feed.mode() == null)) {
            throw new IllegalArgumentException("Every feed of source " + id + " needs a url, kind and mode");
        }
    }

    public static List<SourceConfig> read(Path file) throws IOException {
        ObjectMapper mapper = new ObjectMapper(new YAMLFactory())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        return mapper.readValue(file.toFile(), Document.class).sources();
    }
}
