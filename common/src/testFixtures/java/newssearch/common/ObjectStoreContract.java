package newssearch.common;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import org.junit.jupiter.api.Test;

/** What every {@link ObjectStore} must do. Run against the fake and each real implementation. */
public interface ObjectStoreContract {

    ObjectStore store();

    @Test
    default void returnsWhatWasStored() throws IOException {
        store().put("parsed/a.pb", new byte[] {1, 2});
        assertThat(store().get("parsed/a.pb")).hasValue(new byte[] {1, 2});
    }

    @Test
    default void replacesExistingObject() throws IOException {
        store().put("parsed/a.pb", new byte[] {1});
        store().put("parsed/a.pb", new byte[] {2});
        assertThat(store().get("parsed/a.pb")).hasValue(new byte[] {2});
    }

    @Test
    default void missingObjectIsEmpty() throws IOException {
        assertThat(store().get("parsed/none.pb")).isEmpty();
    }

    @Test
    default void listsInOrderAndInPages() throws IOException {
        for (String key : new String[] {"parsed/c.pb", "raw/x/1.gz", "parsed/a.pb", "parsed/b.pb"}) {
            store().put(key, new byte[] {0});
        }
        assertThat(store().list("parsed/", "", 2)).containsExactly("parsed/a.pb", "parsed/b.pb");
        assertThat(store().list("parsed/", "parsed/b.pb", 2)).containsExactly("parsed/c.pb");
        assertThat(store().list("raw/", "", 10)).containsExactly("raw/x/1.gz");
        assertThat(store().list("other/", "", 10)).isEmpty();
    }
}
