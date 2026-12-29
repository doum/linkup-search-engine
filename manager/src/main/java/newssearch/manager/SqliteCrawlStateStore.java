package newssearch.manager;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.InvalidProtocolBufferException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import newssearch.common.Times;
import newssearch.common.Topic;
import newssearch.manager.CrawlAdmin.Job;
import newssearch.manager.CrawlAdmin.JobState;
import newssearch.manager.CrawlAdmin.Mode;
import newssearch.manager.CrawlAdmin.Source;
import newssearch.proto.v1.CrawlOrder;
import newssearch.proto.v1.Feed;
import newssearch.proto.v1.UrlRef;

/** Uses a single connection, one caller at a time: SQLite allows only one writer anyway. */
public final class SqliteCrawlStateStore implements CrawlStateStore, AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String SELECT_JOBS = """
            SELECT j.*,
              coalesce(urls_fetched, (SELECT count(*) FROM crawl_url u WHERE u.job_id = j.job_id AND u.state = 'FETCHED')) AS fetched,
              coalesce(urls_failed, (SELECT count(*) FROM crawl_url u WHERE u.job_id = j.job_id AND u.state IN ('DEAD', 'RETRY_WAIT'))) AS failed,
              coalesce(urls_skipped, (SELECT count(*) FROM crawl_url u WHERE u.job_id = j.job_id AND u.state = 'SKIPPED')) AS skipped
            FROM crawl_job j
            """;

    private final Connection connection;

    public SqliteCrawlStateStore(Path file) throws IOException {
        Files.createDirectories(file.toAbsolutePath().getParent());
        try {
            connection = DriverManager.getConnection("jdbc:sqlite:" + file);
            try (Statement statement = connection.createStatement()) {
                statement.execute("PRAGMA journal_mode = WAL");
                statement.execute("PRAGMA synchronous = FULL");
                statement.execute("PRAGMA foreign_keys = ON");
                statement.execute("PRAGMA busy_timeout = 5000");
                for (String sql : schema().split(";\\s*\\n")) {
                    statement.execute(sql);
                }
            }
        } catch (SQLException e) {
            throw new IOException("Could not open " + file, e);
        }
    }

    private static String schema() throws IOException {
        try (InputStream in = SqliteCrawlStateStore.class.getResourceAsStream("/schema.sql")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8).strip();
        }
    }

    @Override
    public synchronized void close() {
        try {
            connection.close();
        } catch (SQLException e) {
            throw new StoreException(e);
        }
    }

    // ---------- sources ----------

    @Override
    public void saveSources(List<SourceConfig> sources, Instant now) {
        transaction(() -> {
            List<String> ids = sources.stream().map(SourceConfig::id).toList();
            for (Source known : sources()) {
                if (!ids.contains(known.id())) {
                    setEnabled(known.id(), false);
                }
            }
            for (SourceConfig source : sources) {
                update("""
                        INSERT INTO source (source_id, name, allowed_domains, priority, interval_s, min_delay_ms, next_run_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (source_id) DO UPDATE SET name = excluded.name, allowed_domains = excluded.allowed_domains,
                          priority = excluded.priority, interval_s = excluded.interval_s, min_delay_ms = excluded.min_delay_ms
                        """, source.id(), source.name(), toJson(source.allowedDomains()), source.priority(),
                        source.intervalMinutes() * 60, source.minDelaySeconds() * 1000, now);
                for (SourceConfig.FeedConfig feed : source.feeds()) {
                    update("INSERT INTO feed (source_id, url, kind, mode) VALUES (?, ?, ?, ?)"
                            + " ON CONFLICT DO UPDATE SET kind = excluded.kind",
                            source.id(), feed.url(), feed.kind().name(), feed.mode().name());
                }
                String urls = toJson(source.feeds().stream().map(feed -> feed.mode() + " " + feed.url()).toList());
                update("DELETE FROM feed WHERE source_id = ? AND mode || ' ' || url NOT IN (SELECT value FROM json_each(?))",
                        source.id(), urls);
            }
            return null;
        });
    }

    @Override
    public List<Source> sources() {
        return query(row -> new Source(row.getString("source_id"), row.getString("name"), row.getBoolean("enabled"),
                instant(row, "next_run_at")), "SELECT * FROM source ORDER BY source_id");
    }

    @Override
    public boolean setEnabled(String sourceId, boolean enabled) {
        return update("UPDATE source SET enabled = ? WHERE source_id = ?", enabled ? 1 : 0, sourceId) > 0;
    }

    @Override
    public List<DueSource> dueSources(Instant now) {
        return query(row -> new DueSource(row.getString("source_id"), row.getInt("interval_s")),
                "SELECT * FROM source WHERE enabled = 1 AND next_run_at <= ? ORDER BY priority, next_run_at", now);
    }

    @Override
    public void setNextRun(String sourceId, Instant at) {
        update("UPDATE source SET next_run_at = ? WHERE source_id = ?", at, sourceId);
    }

    @Override
    public List<Feed> feeds(String sourceId, Mode mode) {
        return query(row -> {
            Feed.Builder feed = Feed.newBuilder().setUrl(row.getString("url"))
                    .setKind(row.getString("kind").equals("RSS") ? Feed.Kind.KIND_RSS : Feed.Kind.KIND_SITEMAP);
            if (row.getString("etag") != null) {
                feed.setEtag(row.getString("etag"));
            }
            if (row.getString("last_modified") != null) {
                feed.setLastModified(row.getString("last_modified"));
            }
            return feed.build();
        }, "SELECT * FROM feed WHERE source_id = ? AND mode = ? ORDER BY url", sourceId, mode.name());
    }

    @Override
    public void saveFeedState(String sourceId, Feed feed, Instant now) {
        update("UPDATE feed SET etag = ?, last_modified = ?, last_polled_at = ? WHERE source_id = ? AND url = ?",
                emptyToNull(feed.getEtag()), emptyToNull(feed.getLastModified()), now, sourceId, feed.getUrl());
    }

    // ---------- jobs ----------

    @Override
    public boolean createJob(String jobId, String sourceId, Mode mode, Instant now) {
        return transaction(() -> {
            // The unique index allows one running job per source and mode.
            int created = update("INSERT INTO crawl_job (job_id, source_id, mode, state, created_at)"
                    + " VALUES (?, ?, ?, 'RUNNING', ?) ON CONFLICT (source_id, mode) WHERE state = 'RUNNING' DO NOTHING",
                    jobId, sourceId, mode.name(), now);
            if (created == 0) {
                return false;
            }
            // Retries that are due, and pages found by a discovery that failed later: their feed won't list them again.
            update("""
                    UPDATE crawl_url SET state = 'PENDING', job_id = ?, order_id = NULL, next_attempt_at = NULL
                    WHERE source_id = ? AND (state = 'RETRY_WAIT' AND next_attempt_at <= ?
                      OR state = 'PENDING' AND job_id IN (SELECT job_id FROM crawl_job WHERE state = 'FAILED'))
                    """, jobId, sourceId, now);
            return true;
        });
    }

    @Override
    public List<WaitingJob> jobsWaitingForOrder() {
        return query(row -> new WaitingJob(row.getString("job_id"), row.getString("source_id"),
                Mode.valueOf(row.getString("mode")), row.getBoolean("discovery_done"), row.getInt("min_delay_ms"),
                fromJson(row.getString("allowed_domains"))), """
                SELECT * FROM (
                  SELECT j.*, s.min_delay_ms, s.allowed_domains, s.priority,
                    row_number() OVER (PARTITION BY j.source_id ORDER BY j.mode = 'INITIAL') AS position
                  FROM crawl_job j JOIN source s USING (source_id)
                  WHERE j.state = 'RUNNING'
                    AND (j.discovery_done = 0
                      OR EXISTS (SELECT 1 FROM crawl_url u WHERE u.job_id = j.job_id AND u.state = 'PENDING'))
                    AND NOT EXISTS (SELECT 1 FROM crawl_order o
                      WHERE o.source_id = j.source_id AND o.state IN ('ORDERED', 'RUNNING', 'STALLED')))
                WHERE position = 1 ORDER BY priority, created_at
                """);
    }

    @Override
    public void failJob(String jobId, String error, Instant now) {
        update("UPDATE crawl_job SET state = 'FAILED', error = ?, finished_at = ? WHERE job_id = ? AND state = 'RUNNING'",
                error, now, jobId);
    }

    @Override
    public void closeFinishedJobs(Instant now) {
        transaction(() -> {
            List<Job> finished = query(SqliteCrawlStateStore::job, SELECT_JOBS + """
                    WHERE j.state = 'RUNNING' AND j.discovery_done = 1
                      AND NOT EXISTS (SELECT 1 FROM crawl_url u WHERE u.job_id = j.job_id AND u.state IN ('PENDING', 'ORDERED'))
                      AND NOT EXISTS (SELECT 1 FROM crawl_order o WHERE o.job_id = j.job_id AND o.state IN ('ORDERED', 'RUNNING', 'STALLED'))
                    """);
            for (Job job : finished) {
                update("UPDATE crawl_job SET state = ?, finished_at = ?, urls_fetched = ?, urls_failed = ?, urls_skipped = ?"
                        + " WHERE job_id = ?", job.urlsFailed() > 0 ? "PARTIAL" : "SUCCEEDED", now,
                        job.urlsFetched(), job.urlsFailed(), job.urlsSkipped(), job.id());
            }
            return null;
        });
    }

    @Override
    public List<Job> jobs(String sourceId, int limit) {
        return query(SqliteCrawlStateStore::job,
                SELECT_JOBS + "WHERE ?1 IS NULL OR j.source_id = ?1 ORDER BY j.created_at DESC LIMIT ?2", sourceId, limit);
    }

    @Override
    public Optional<Job> job(String jobId) {
        return query(SqliteCrawlStateStore::job, SELECT_JOBS + "WHERE j.job_id = ?", jobId).stream().findFirst();
    }

    private static Job job(ResultSet row) throws SQLException {
        return new Job(row.getString("job_id"), row.getString("source_id"), Mode.valueOf(row.getString("mode")),
                JobState.valueOf(row.getString("state")), instant(row, "created_at"), instant(row, "finished_at"),
                row.getInt("fetched"), row.getInt("failed"), row.getInt("skipped"), row.getString("error"));
    }

    // ---------- orders ----------

    @Override
    public void createOrder(CrawlOrder order, Instant now) {
        transaction(() -> {
            update("INSERT INTO crawl_order (order_id, job_id, source_id, type, state, attempt, ordered_at, expires_at)"
                    + " VALUES (?, ?, ?, ?, 'ORDERED', ?, ?, ?)", order.getOrderId(), order.getJobId(), order.getSourceId(),
                    order.hasDiscover() ? "DISCOVER" : "FETCH", order.getAttempt(), now,
                    Times.fromProto(order.getExpiresAt()));
            for (UrlRef url : order.getFetch().getUrlsList()) {
                update("UPDATE crawl_url SET state = 'ORDERED', order_id = ? WHERE url_id = ? AND state = 'PENDING'",
                        order.getOrderId(), url.getUrlId());
            }
            send(order, now);
            return null;
        });
    }

    private void send(CrawlOrder order, Instant now) {
        update("INSERT INTO outbox (topic, message_key, payload, created_at) VALUES (?, ?, ?, ?)",
                Topic.CRAWL_ORDERS.name(), order.getSourceId(), order.toByteArray(), now);
    }

    @Override
    public List<WatchedOrder> watchedOrders() {
        return query(row -> {
            int interval = row.getInt("interval_s");
            return new WatchedOrder(row.getString("order_id"), row.getString("job_id"), row.getString("source_id"),
                    Mode.valueOf(row.getString("mode")), row.getString("type").equals("DISCOVER"),
                    OrderState.valueOf(row.getString("state")), row.getInt("attempt"), row.getString("crawler_id"),
                    instant(row, "expires_at"), instant(row, "last_heartbeat_at"), instant(row, "last_progress_at"),
                    interval == 0 ? null : Duration.ofSeconds(interval), row.getInt("min_delay_ms"),
                    fromJson(row.getString("allowed_domains")));
        }, """
                SELECT o.*, j.mode, s.min_delay_ms, s.allowed_domains, c.interval_s
                FROM crawl_order o JOIN crawl_job j USING (job_id) JOIN source s ON s.source_id = o.source_id
                  LEFT JOIN crawler c ON c.instance_id = o.crawler_id
                WHERE o.state IN ('ORDERED', 'RUNNING', 'STALLED') ORDER BY o.ordered_at
                """);
    }

    @Override
    public void markStalled(String orderId) {
        update("UPDATE crawl_order SET state = 'STALLED' WHERE order_id = ? AND state = 'RUNNING'", orderId);
    }

    @Override
    public void recordProgress(String orderId, Instant now) {
        update("UPDATE crawl_order SET last_progress_at = ?, state = 'RUNNING' WHERE order_id = ?"
                + " AND state IN ('RUNNING', 'STALLED')", now, orderId);
    }

    @Override
    public List<UrlRef> remainingUrls(String orderId) {
        return query(SqliteCrawlStateStore::urlRef,
                "SELECT * FROM crawl_url WHERE order_id = ? AND state = 'ORDERED' ORDER BY modified_at DESC, url_id", orderId);
    }

    @Override
    public boolean reissueOrder(CrawlOrder order, Instant now) {
        return transaction(() -> {
            int changed = update("""
                    UPDATE crawl_order SET state = 'ORDERED', attempt = ?1, crawler_id = NULL, ordered_at = ?2,
                      expires_at = ?3, last_heartbeat_at = NULL, last_progress_at = NULL
                    WHERE order_id = ?4 AND attempt = ?1 - 1 AND state IN ('ORDERED', 'RUNNING', 'STALLED')
                    """, order.getAttempt(), now, Times.fromProto(order.getExpiresAt()), order.getOrderId());
            if (changed > 0) {
                send(order, now);
            }
            return changed > 0;
        });
    }

    @Override
    public Optional<ActiveOrder> activeOrder(String orderId) {
        return query(row -> new ActiveOrder(orderId, row.getString("job_id"), row.getString("source_id"),
                row.getInt("attempt"), row.getString("type").equals("DISCOVER")),
                "SELECT * FROM crawl_order WHERE order_id = ? AND state IN ('ORDERED', 'RUNNING', 'STALLED')", orderId)
                .stream().findFirst();
    }

    @Override
    public void startOrder(String orderId, String crawlerId, Instant now) {
        update("UPDATE crawl_order SET state = 'RUNNING', crawler_id = ?, last_heartbeat_at = ?, last_progress_at = ?"
                + " WHERE order_id = ?", crawlerId, now, now, orderId);
    }

    @Override
    public void finishOrder(String orderId, String error, Instant now) {
        transaction(() -> {
            int changed = update("UPDATE crawl_order SET state = ?, error = ?, finished_at = ? WHERE order_id = ?"
                    + " AND state IN ('ORDERED', 'RUNNING', 'STALLED')",
                    error == null ? "COMPLETED" : "FAILED", error, now, orderId);
            if (changed > 0 && error == null) {
                update("UPDATE crawl_job SET discovery_done = 1 WHERE job_id ="
                        + " (SELECT job_id FROM crawl_order WHERE order_id = ? AND type = 'DISCOVER')", orderId);
            }
            return null;
        });
    }

    // ---------- URLs ----------

    @Override
    public int addUrls(String jobId, String sourceId, List<UrlRef> urls, Instant now) {
        return transaction(() -> {
            int added = 0;
            for (UrlRef url : urls) {
                added += update("""
                        INSERT INTO crawl_url (url_id, source_id, job_id, url, state, modified_at, discovered_at)
                        VALUES (?, ?, ?, ?, 'PENDING', ?, ?)
                        ON CONFLICT (url_id) DO UPDATE SET state = 'PENDING', job_id = excluded.job_id, order_id = NULL,
                          modified_at = excluded.modified_at, attempts = 0, last_error = NULL
                        WHERE crawl_url.state IN ('FETCHED', 'SKIPPED', 'DEAD') AND excluded.modified_at > crawl_url.modified_at
                        """, url.getUrlId(), sourceId, jobId, url.getUrl(),
                        url.hasModifiedAt() ? Times.fromProto(url.getModifiedAt()) : null, now);
            }
            return added;
        });
    }

    @Override
    public List<UrlRef> pendingUrls(String jobId, int limit) {
        return query(SqliteCrawlStateStore::urlRef, "SELECT * FROM crawl_url WHERE job_id = ? AND state = 'PENDING'"
                + " ORDER BY modified_at DESC, url_id LIMIT ?", jobId, limit);
    }

    private static UrlRef urlRef(ResultSet row) throws SQLException {
        UrlRef.Builder url = UrlRef.newBuilder().setUrlId(row.getString("url_id")).setUrl(row.getString("url"));
        if (instant(row, "modified_at") != null) {
            url.setModifiedAt(Times.toProto(instant(row, "modified_at")));
        }
        return url.build();
    }

    @Override
    public List<OrderedUrl> unfinishedUrls(String orderId) {
        return query(row -> new OrderedUrl(row.getString("url_id"), row.getInt("attempts")),
                "SELECT * FROM crawl_url WHERE order_id = ? AND state = 'ORDERED'", orderId);
    }

    @Override
    public boolean finishUrl(String orderId, String urlId, UrlResult result, Instant now) {
        return transaction(() -> {
            int changed = update("""
                    UPDATE crawl_url SET state = ?, attempts = attempts + 1, next_attempt_at = ?, doc_id = coalesce(?, doc_id),
                      content_hash = coalesce(?, content_hash), http_status = ?, last_error = ?, fetched_at = coalesce(?, fetched_at)
                    WHERE url_id = ? AND order_id = ? AND state = 'ORDERED'
                    """, result.state().name(), result.nextAttemptAt(), result.docId(), result.contentHash(),
                    result.httpStatus() == 0 ? null : result.httpStatus(), result.error(),
                    result.state() == UrlState.FETCHED ? now : null, urlId, orderId);
            if (changed > 0) {
                update("UPDATE crawl_order SET urls_done = urls_done + 1 WHERE order_id = ?", orderId);
                recordProgress(orderId, now);
            }
            return changed > 0;
        });
    }

    // ---------- crawlers ----------

    @Override
    public void recordHeartbeat(CrawlerHeartbeat heartbeat, Instant now) {
        transaction(() -> {
            List<String> previous = query(row -> row.getString("instance_id"),
                    "SELECT instance_id FROM crawler WHERE name = ?", heartbeat.name());
            int changed = update("""
                    INSERT INTO crawler (name, instance_id, state, interval_s, last_heartbeat_at, last_sent_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT (name) DO UPDATE SET instance_id = excluded.instance_id, state = excluded.state,
                      interval_s = excluded.interval_s, last_heartbeat_at = excluded.last_heartbeat_at,
                      last_sent_at = excluded.last_sent_at
                    WHERE excluded.last_sent_at >= crawler.last_sent_at
                    """, heartbeat.name(), heartbeat.instanceId(), heartbeat.stopping() ? "STOPPED" : "ALIVE",
                    heartbeat.interval().toSeconds(), now, heartbeat.sentAt());
            if (changed == 0) {
                return null;
            }
            if (!previous.isEmpty() && !previous.getFirst().equals(heartbeat.instanceId())) {
                update("UPDATE crawl_order SET crawler_id = NULL WHERE crawler_id = ? AND state IN ('RUNNING', 'STALLED')",
                        previous.getFirst());
            }
            for (OrderAttempt order : heartbeat.orders()) {
                update("UPDATE crawl_order SET last_heartbeat_at = ? WHERE order_id = ? AND attempt = ?"
                        + " AND state IN ('RUNNING', 'STALLED')", now, order.orderId(), order.attempt());
            }
            return null;
        });
    }

    @Override
    public List<Crawler> crawlers() {
        return query(row -> new Crawler(row.getString("name"), CrawlerState.valueOf(row.getString("state")),
                Duration.ofSeconds(row.getInt("interval_s")), instant(row, "last_heartbeat_at"), instant(row, "last_respawn_at")),
                "SELECT * FROM crawler ORDER BY name");
    }

    @Override
    public void markLost(String crawler, Instant respawnAt) {
        update("UPDATE crawler SET state = 'LOST', last_respawn_at = ? WHERE name = ?", respawnAt, crawler);
    }

    @Override
    public void markStopped(String crawler) {
        update("UPDATE crawler SET state = 'STOPPED' WHERE name = ?", crawler);
    }

    // ---------- monitoring ----------

    @Override
    public Summary summary() {
        return transaction(() -> {
            Map<String, Instant> lastSuccess = new LinkedHashMap<>();
            query(row -> lastSuccess.put(row.getString("source_id"), instant(row, "finished_at")), """
                    SELECT source_id, max(finished_at) AS finished_at FROM crawl_job
                    WHERE state IN ('SUCCEEDED', 'PARTIAL') GROUP BY source_id
                    """);
            return new Summary(
                    counts("SELECT state, count(*) AS n FROM crawl_order WHERE state IN ('ORDERED', 'RUNNING', 'STALLED') GROUP BY state"),
                    counts("SELECT state, count(*) AS n FROM crawl_job GROUP BY state"),
                    counts("SELECT u.state, count(*) AS n FROM crawl_job j JOIN crawl_url u USING (job_id)"
                            + " WHERE j.state = 'RUNNING' GROUP BY u.state"),
                    lastSuccess,
                    query(row -> row.getInt("n"), "SELECT count(*) AS n FROM outbox WHERE sent_at IS NULL").getFirst());
        });
    }

    private Map<String, Integer> counts(String sql) {
        Map<String, Integer> counts = new LinkedHashMap<>();
        query(row -> counts.put(row.getString("state"), row.getInt("n")), sql);
        return counts;
    }

    // ---------- outgoing messages ----------

    @Override
    public List<Outgoing> unsent(int limit) {
        return query(row -> {
            try {
                return new Outgoing(row.getLong("id"), row.getString("message_key"), CrawlOrder.parseFrom(row.getBytes("payload")));
            } catch (InvalidProtocolBufferException e) {
                throw new SQLException("Unreadable outbox message " + row.getLong("id"), e);
            }
        }, "SELECT * FROM outbox WHERE sent_at IS NULL ORDER BY id LIMIT ?", limit);
    }

    @Override
    public void markSent(long id, Instant now) {
        transaction(() -> {
            update("UPDATE outbox SET sent_at = ? WHERE id = ?", now, id);
            update("DELETE FROM outbox WHERE sent_at < ?", now.minusSeconds(86_400));
            return null;
        });
    }

    // ---------- JDBC ----------

    /** A database failure, which callers can't do anything about except try again later. */
    static final class StoreException extends RuntimeException {
        StoreException(Exception cause) {
            super(cause);
        }
    }

    private interface Work<R> {
        R run() throws SQLException;
    }

    private interface RowMapper<R> {
        R map(ResultSet row) throws SQLException;
    }

    private synchronized <R> R transaction(Work<R> work) {
        try {
            connection.setAutoCommit(false);
            try {
                R result = work.run();
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new StoreException(e);
        }
    }

    private synchronized int update(String sql, Object... values) {
        try (PreparedStatement statement = prepare(sql, values)) {
            return statement.executeUpdate();
        } catch (SQLException e) {
            throw new StoreException(e);
        }
    }

    private synchronized <R> List<R> query(RowMapper<R> mapper, String sql, Object... values) {
        try (PreparedStatement statement = prepare(sql, values); ResultSet rows = statement.executeQuery()) {
            List<R> result = new ArrayList<>();
            while (rows.next()) {
                result.add(mapper.map(rows));
            }
            return Collections.unmodifiableList(result);
        } catch (SQLException e) {
            throw new StoreException(e);
        }
    }

    private PreparedStatement prepare(String sql, Object... values) throws SQLException {
        PreparedStatement statement = connection.prepareStatement(sql);
        for (int i = 0; i < values.length; i++) {
            statement.setObject(i + 1, values[i] instanceof Instant time ? time.toEpochMilli() : values[i]);
        }
        return statement;
    }

    private static Instant instant(ResultSet row, String column) throws SQLException {
        long millis = row.getLong(column);
        return row.wasNull() ? null : Instant.ofEpochMilli(millis);
    }

    private static String emptyToNull(String text) {
        return text.isEmpty() ? null : text;
    }

    private static String toJson(List<String> values) {
        try {
            return JSON.writeValueAsString(values);
        } catch (JsonProcessingException e) {
            throw new StoreException(e);
        }
    }

    private static List<String> fromJson(String json) {
        try {
            return List.of(JSON.readValue(json, String[].class));
        } catch (JsonProcessingException e) {
            throw new StoreException(e);
        }
    }
}
