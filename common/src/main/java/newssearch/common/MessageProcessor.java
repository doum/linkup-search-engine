package newssearch.common;

import java.util.Map;
import java.util.Optional;

/** A {@link MessageHandler} that also decides when messages count as done. Called by one thread. */
public interface MessageProcessor<T> extends MessageHandler<T> {

    /** False while no more messages can be taken. */
    default boolean ready() {
        return true;
    }

    /**
     * Where to start reading, by partition, for processors that save offsets themselves. Partitions
     * that are missing start at the beginning. Empty means that Kafka's own offsets are used.
     */
    default Optional<Map<Integer, Long>> startOffsets() throws Exception {
        return Optional.empty();
    }

    /**
     * Called regularly with the next offset to read for each partition.
     *
     * @return the offsets that are safe to commit to Kafka. Those already committed are not sent again.
     */
    default Map<Integer, Long> checkpoint(Map<Integer, Long> nextOffsets) throws Exception {
        return nextOffsets;
    }
}
