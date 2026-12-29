package newssearch.manager;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** What an operator can see and do. */
public interface CrawlAdmin {

    List<Source> sources();

    /** Does not stop a job that is already running. */
    void setEnabled(String sourceId, boolean enabled) throws UnknownSourceException;

    /** Starts a job now instead of waiting for the schedule. */
    Job startJob(String sourceId, Mode mode)
            throws UnknownSourceException, NoFeedsException, AlreadyRunningException;

    /** Newest first. @param sourceId null for all sources */
    List<Job> jobs(String sourceId, int limit);

    Optional<Job> job(String jobId);

    enum Mode { INITIAL, INCREMENTAL }

    enum JobState { RUNNING, SUCCEEDED, PARTIAL, FAILED }

    record Source(String id, String name, boolean enabled, Instant nextRunAt) {}

    /** @param finishedAt null while running
     *  @param error null unless the job failed */
    record Job(String id, String sourceId, Mode mode, JobState state, Instant createdAt, Instant finishedAt,
            int urlsFetched, int urlsFailed, int urlsSkipped, String error) {}

    final class UnknownSourceException extends Exception {}

    /** The source already has a running job of this mode. */
    final class AlreadyRunningException extends Exception {}

    /** The source has no feeds for this mode. */
    final class NoFeedsException extends Exception {}
}
