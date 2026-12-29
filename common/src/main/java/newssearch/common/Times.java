package newssearch.common;

import com.google.protobuf.Timestamp;
import java.time.Instant;

/** Conversions between Java and protobuf times. */
public final class Times {

    private Times() {}

    public static Timestamp toProto(Instant instant) {
        return Timestamp.newBuilder().setSeconds(instant.getEpochSecond()).setNanos(instant.getNano()).build();
    }

    public static Instant fromProto(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }
}
