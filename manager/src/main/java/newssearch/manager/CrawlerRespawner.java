package newssearch.manager;

import java.io.IOException;

/** Replaces a crawler process that no longer answers. */
@FunctionalInterface
public interface CrawlerRespawner {

    enum Outcome {
        RESPAWNED,
        /** An operator stopped it, so it should stay stopped. */
        STOPPED_ON_PURPOSE
    }

    /** Ends the crawler if it still runs, and starts it again. Doesn't wait until it is ready. */
    Outcome respawn(String crawler) throws IOException, InterruptedException;
}
