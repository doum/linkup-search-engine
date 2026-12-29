package newssearch.manager;

import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

public final class StoredCrawlAdmin implements CrawlAdmin {

    private final CrawlStateStore store;
    private final Clock clock;
    private final Supplier<String> ids;

    public StoredCrawlAdmin(CrawlStateStore store, Clock clock, Supplier<String> ids) {
        this.store = store;
        this.clock = clock;
        this.ids = ids;
    }

    @Override
    public List<Source> sources() {
        return store.sources();
    }

    @Override
    public void setEnabled(String sourceId, boolean enabled) throws UnknownSourceException {
        if (!store.setEnabled(sourceId, enabled)) {
            throw new UnknownSourceException();
        }
    }

    @Override
    public Job startJob(String sourceId, Mode mode)
            throws UnknownSourceException, NoFeedsException, AlreadyRunningException {
        if (store.sources().stream().noneMatch(source -> source.id().equals(sourceId))) {
            throw new UnknownSourceException();
        }
        if (store.feeds(sourceId, mode).isEmpty()) {
            throw new NoFeedsException();
        }
        String jobId = ids.get();
        if (!store.createJob(jobId, sourceId, mode, clock.instant())) {
            throw new AlreadyRunningException();
        }
        return store.job(jobId).orElseThrow();
    }

    @Override
    public List<Job> jobs(String sourceId, int limit) {
        return store.jobs(sourceId, limit);
    }

    @Override
    public Optional<Job> job(String jobId) {
        return store.job(jobId);
    }
}
