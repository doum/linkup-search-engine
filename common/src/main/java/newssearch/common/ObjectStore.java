package newssearch.common;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/** Stores files under keys such as {@code parsed/abc.pb}. Failures throw {@link IOException}. */
public interface ObjectStore {

    /** Creates or replaces an object. Readers never see a partial write. */
    void put(String key, byte[] content) throws IOException;

    Optional<byte[]> get(String key) throws IOException;

    /** Up to {@code limit} keys starting with {@code prefix} and sorting after {@code after}. */
    List<String> list(String prefix, String after, int limit) throws IOException;
}
