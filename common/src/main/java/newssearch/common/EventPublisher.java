package newssearch.common;

import com.google.protobuf.MessageLite;
import java.util.concurrent.CompletableFuture;

public interface EventPublisher {

    /** Completes once the broker has acknowledged the message, or fails if it could not be sent. */
    <T extends MessageLite> CompletableFuture<Void> publish(Topic<T> topic, String key, T message);
}
