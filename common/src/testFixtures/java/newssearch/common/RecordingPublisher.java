package newssearch.common;

import com.google.protobuf.MessageLite;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Remembers published messages in order. Can be told to fail. */
public final class RecordingPublisher implements EventPublisher {

    public record Sent(Topic<?> topic, String key, MessageLite message) {}

    private final List<Sent> sent = new ArrayList<>();
    private RuntimeException failure;

    @Override
    public synchronized <T extends MessageLite> CompletableFuture<Void> publish(Topic<T> topic, String key, T message) {
        if (failure != null) {
            return CompletableFuture.failedFuture(failure);
        }
        sent.add(new Sent(topic, key, message));
        return CompletableFuture.completedFuture(null);
    }

    /** Fails every publish from now on; null to recover. */
    public synchronized void failWith(RuntimeException failure) {
        this.failure = failure;
    }

    public synchronized List<Sent> sent() {
        return List.copyOf(sent);
    }
}
