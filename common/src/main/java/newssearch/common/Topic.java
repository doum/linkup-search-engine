package newssearch.common;

import com.google.protobuf.MessageLite;
import com.google.protobuf.Parser;
import java.util.List;
import java.util.Locale;
import java.util.function.Function;
import newssearch.proto.v1.CrawlEvent;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.IndexingOrder;

/**
 * A Kafka topic and the messages it carries.
 *
 * @param group the consumer group that reads it
 * @param typeOf names the kind of a message, for metrics
 */
public record Topic<T extends MessageLite>(
        String name, String group, int partitions, Parser<T> parser, Function<T, String> typeOf) {

    /** Keyed by source_id. */
    public static final Topic<CrawlOrder> CRAWL_ORDERS =
            new Topic<>("crawl_orders", "crawler", 6, CrawlOrder.parser(), order -> lower(order.getWorkCase()));
    /** Keyed by job_id. */
    public static final Topic<CrawlEvent> CRAWL_EVENTS =
            new Topic<>("crawl_events", "manager", 6, CrawlEvent.parser(), event -> lower(event.getEventCase()));
    /** Keyed by doc_id. */
    public static final Topic<IndexingOrder> INDEXING_ORDERS =
            new Topic<>("indexing_orders", "indexer", 6, IndexingOrder.parser(), _ -> "index");

    public static final List<Topic<?>> ALL = List.of(CRAWL_ORDERS, CRAWL_EVENTS, INDEXING_ORDERS);

    private static String lower(Enum<?> type) {
        return type.name().toLowerCase(Locale.ROOT);
    }

    /** Where messages that can't be processed are sent. */
    public String deadLetterName() {
        return name + ".dlq";
    }
}
