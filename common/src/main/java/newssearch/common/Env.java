package newssearch.common;

import java.net.URI;
import java.nio.file.Path;
import java.util.List;

/** Settings from environment variables. */
public final class Env {

    private Env() {}

    public static String get(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    public static int getInt(String name, int fallback) {
        return Integer.parseInt(get(name, Integer.toString(fallback)));
    }

    public static String kafka() {
        return get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    }

    /** Where local state is kept. */
    public static Path dataFolder() {
        return Path.of(get("DATA_DIR", "runtime/data"));
    }

    /** R2 if it is configured, otherwise a local folder. */
    public static ObjectStore objectStore() {
        List<String> names = List.of("R2_ENDPOINT", "R2_BUCKET", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY");
        List<String> missing = names.stream().filter(name -> get(name, "").isEmpty()).toList();
        if (missing.size() == names.size()) {
            return new LocalObjectStore(dataFolder().resolve("objects"));
        }
        if (!missing.isEmpty()) {
            // Falling back silently would split the data between two places.
            throw new IllegalStateException("R2 is only partly configured. Missing: " + String.join(", ", missing));
        }
        return new R2ObjectStore(URI.create(get("R2_ENDPOINT", "")), get("R2_BUCKET", ""),
                get("R2_ACCESS_KEY_ID", ""), get("R2_SECRET_ACCESS_KEY", ""));
    }
}
