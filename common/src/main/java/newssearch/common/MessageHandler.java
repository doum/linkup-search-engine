package newssearch.common;

/** Business logic for one incoming message. Messages can be delivered more than once. */
@FunctionalInterface
public interface MessageHandler<T> {

    record Position(int partition, long offset) {}

    void handle(T message, Position position) throws Exception;
}
