package newssearch.common;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LocalObjectStoreTest implements ObjectStoreContract {

    @TempDir Path folder;
    private ObjectStore store;

    @BeforeEach
    void create() {
        store = new LocalObjectStore(folder);
    }

    @Override
    public ObjectStore store() {
        return store;
    }

    @Test
    void refusesKeysOutsideItsFolder() {
        assertThatThrownBy(() -> store.put("../outside", new byte[0])).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.get("")).isInstanceOf(IllegalArgumentException.class);
    }
}
