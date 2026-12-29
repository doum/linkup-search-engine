package newssearch.common;

import java.time.Duration;

/** Waiting, separated from the system clock so tests don't really wait. */
@FunctionalInterface
public interface Sleeper {

    Sleeper SYSTEM = Thread::sleep;

    void sleep(Duration duration) throws InterruptedException;
}
