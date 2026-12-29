# News search engine: design

Status (2026-12-29): crawling, indexing, search, crawler recovery, metrics and dashboards are built. Parts marked **planned** are not; section 12 lists them. Setup and configuration are in the [README](../README.md).

1. [Scope](#1-scope)
2. [Architecture](#2-architecture)
3. [Crawl lifecycle](#3-crawl-lifecycle)
4. [Kafka](#4-kafka): topics, offsets, message definitions
5. [SQLite](#5-sqlite): crawl state schema
6. [Object storage](#6-object-storage)
7. [Index and search](#7-index-and-search): Lucene document, ranking, APIs
8. [Monitoring](#8-monitoring)
9. [Project layout](#9-project-layout)
10. [Testability](#10-testability)
11. [Risks](#11-risks)
12. [Build plan](#12-build-plan)

## 1. Scope

Users search by keyword and get a ranked list of news articles. The focus is a backend that is reliable, scalable and monitorable. The frontend will be one minimal page (planned).

**Assumptions (not yet confirmed)**

| Topic | Assumption |
|---|---|
| Scale | 20-50 sources, up to 1M articles, one machine |
| Language | English only. Other languages are skipped |
| Storage | Cloudflare R2 when configured, otherwise a local folder |
| Heartbeat | Every 5 minutes; a crawler is replaced after 3 missed |

**Not in v1:** near-duplicate detection, result highlighting, JavaScript-rendered pages, paywalled content, user accounts, more than one index shard.

## 2. Architecture

```mermaid
flowchart LR
    Sites[News sites]
    Manager -->|crawl_orders| Crawler[Crawler 1..N]
    Crawler -->|crawl_events| Manager
    Crawler -->|indexing_orders| Indexer
    Manager <--> SQLite[(SQLite: crawl state)]
    Sites -->|feeds, pages| Crawler
    Crawler -->|raw HTML, articles| Objects[(R2 or local folder)]
    Objects -->|articles| Indexer
    Indexer --> Lucene[(Lucene index)]
    Lucene --> Search[Search API]
    User --> Search
    Manager -.->|respawns| Crawler
    Prometheus -.->|reads /metrics of every service| Manager
    Grafana -.-> Prometheus
```

The arrows named `crawl_orders`, `crawl_events` and `indexing_orders` are Kafka topics.

| Service | Responsibility | Instances |
|---|---|---|
| Manager | Schedules crawls, owns all crawl state, detects lost crawlers. Only process that opens SQLite | 1 |
| Crawler | Reads feeds, fetches and parses articles, stores them, reports progress. Keeps no durable state | 1..N |
| Indexer | Writes articles to Lucene. Only process that writes the index | 1 per shard (v1: 1) |
| Search | Read-only HTTP API over the index. Will also serve the web page (planned) | 1..N on the index host |

The manager is a single instance. If it stops, running crawls continue, their events wait in Kafka, and it catches up on restart. Search is unaffected.

### Processes

Each service runs in its own JVM, with its own heap, garbage collector and lifecycle, so one can crash while the others keep working. HTTP is served by Javalin on embedded Jetty.

| Process | API | Operational port | Heap limit | Collector |
|---|---|---|---|---|
| Search | **Public**, port 8080, all network interfaces | 8092 | 512 MB | G1, for short pauses |
| Manager | **Private**, port 8081, localhost only | 8091 | 256 MB | Serial |
| Indexer | None | 8093 | 512 MB | Serial |
| Crawler | None | 8101, 8102, ... | 384 MB | Serial |

- **Operational ports** serve only `/health` and `/metrics`, always on localhost. They are separate from the APIs, so the public port never exposes internals.
- **The manager API has no sign-in**, so its address is fixed to localhost in code. It also refuses requests from web pages (an `Origin` header or a foreign `Host`), which could otherwise reach localhost through a browser. Opening it to other machines requires authentication first.
- `API_HOST=127.0.0.1` makes search local too.
- A JVM that runs out of memory exits instead of limping on.
- `gradlew status` reports a crashed process. The manager respawns lost crawlers (section 3); for the others, `gradlew up` does it. Production needs a supervisor such as systemd or Kubernetes.
- Search and indexer are separate processes that share the index directory, so they must run on the same host.

### Components inside each service

Each service has a `Main` class that connects the parts below. Everything that touches the outside world sits behind an interface (section 10).

| Service | Class | Role |
|---|---|---|
| Manager | `CrawlScheduler` | Every second: creates jobs for due sources, creates orders, closes finished jobs, sends the outbox |
| | `CrawlEventHandler` | Applies crawler events to the crawl state; decides about URL retries |
| | `CrawlMonitor` | Every second: finds silent crawlers and stuck orders, respawns and reissues |
| | `SqliteCrawlStateStore` | The only code that opens the database |
| | `LauncherRespawner` | Runs the launcher to replace a crawler process |
| | `ManagerApi`, `StoredCrawlAdmin` | The private HTTP API and its logic |
| | `CrawlMetrics`, `KafkaOffsets` | Publish the crawl state, and the offsets of all consumer groups |
| Crawler | `CrawlOrderProcessor` | Runs up to 8 orders at once, each on a virtual thread; stops stuck ones |
| | `OrderRunner` | Carries out one order: reads feeds, or fetches, stores and announces articles |
| | `SiteAccess` | robots.txt and the delay between requests |
| | `OkHttpPageFetcher` | Downloads, with limits on time, size, redirects and addresses |
| | `FeedParser`, `JsoupArticleParser` | Extract links and articles |
| | `HeartbeatSender` | Reports that the crawler is alive |
| Indexer | `IndexingOrderProcessor` | Reads stored articles, skips duplicates, decides when to commit |
| | `LuceneArticleIndex` | Writes the index and the offsets, in one commit |
| Search | `SearchApi` | Checks parameters, formats answers |
| | `LuceneArticleSearcher`, `RecencyBoost` | Run the query and rank the results |
| | `SearchMetrics` | Records queries, latency and scores |
| All | `KafkaSubscriber` | Consumer loop: retries failures, commits only what the service says is safe |
| | `KafkaEventPublisher` | Producer |
| | `OpsServer`, `KafkaHealth`, `Metrics` | `/health` and `/metrics` |
| Launcher | `Stack`, `Processes`, `Hosted` | Start, check and stop every process |

## 3. Crawl lifecycle

Three levels of work:

- **Job:** one scheduled run for one source, either `INITIAL` or `INCREMENTAL`.
- **Order:** one message to a crawler. `DISCOVER` reads a source's feeds; `FETCH` downloads up to 50 articles.
- **URL:** one article.

Heartbeats and retries apply to **orders**, not whole jobs, so losing a crawler costs at most 50 articles of work.

1. A source is due. The manager creates a job and a `DISCOVER` order.
2. A crawler reads the feeds and reports the URLs it found, up to 500 per event. A feed's new ETag comes with its last event, so an interrupted discovery reads the feed again.
3. The manager keeps only new or updated URLs and issues `FETCH` orders, newest articles first.
4. For each URL, the crawler:
   1. checks robots.txt, waits for the rate limit, and downloads the page;
   2. extracts the article, then stores raw HTML and the parsed article;
   3. publishes to `indexing_orders`, waits for the acknowledgement, then publishes `UrlFetched`.
5. The job closes when discovery is finished and no URL is `PENDING` or `ORDERED`.

If discovery fails, the job fails. URLs that it had already reported join the source's next job.

A crash between the two publishes in step 4.3 only causes a repeat fetch, because indexing is idempotent.

### Modes

| Mode | Discovers from | Runs |
|---|---|---|
| `INCREMENTAL` | RSS and Atom feeds, using ETag / Last-Modified | Every `interval_s`, or on request |
| `INITIAL` | Feeds listed with this mode. **Planned:** sitemaps, back to `backfill_from` | On request |

A source may have one job of each mode at once. Incremental orders go first, so a long backfill never delays fresh news.

### Politeness

The manager allows **one active order per source**, enforced by a unique index in SQLite. Together with the crawler's per-source delay, this limits request rate regardless of how many crawlers run. The exception is a crawler wrongly presumed lost, which can briefly overlap with its replacement.

### States

```mermaid
stateDiagram-v2
    state "Job" as job {
        [*] --> JobRunning
        JobRunning --> SUCCEEDED
        JobRunning --> PARTIAL: some URLs failed
        JobRunning --> JobFailed: discovery failed
        JobRunning: RUNNING
        JobFailed: FAILED
    }
```

```mermaid
stateDiagram-v2
    state "Order" as order {
        [*] --> ORDERED
        ORDERED --> RUNNING: started
        RUNNING --> COMPLETED
        RUNNING --> FAILED
        RUNNING --> STALLED: no progress for 10 min
        STALLED --> RUNNING: progress
        RUNNING --> ORDERED: sent again, attempt + 1
        STALLED --> ORDERED: sent again, attempt + 1
        STALLED --> FAILED
        ORDERED --> FAILED: 3 attempts used
    }
```

```mermaid
stateDiagram-v2
    state "URL" as url {
        [*] --> PENDING: discovered
        PENDING --> UrlOrdered: in a FETCH order
        UrlOrdered: ORDERED
        UrlOrdered --> FETCHED
        UrlOrdered --> SKIPPED
        UrlOrdered --> RETRY_WAIT: temporary failure
        UrlOrdered --> DEAD: permanent, or 4th failure
        RETRY_WAIT --> PENDING: due
        FETCHED --> PENDING: feed reports a newer version
        SKIPPED --> PENDING: feed reports a newer version
        DEAD --> PENDING: feed reports a newer version
    }
```

`SKIPPED` covers robots.txt exclusions, non-articles and other languages.

### Heartbeats and recovery

Every crawler sends a heartbeat when it starts and then every 5 minutes (`HEARTBEAT_SECONDS`), busy or not. It carries the crawler's name, its interval and the orders it is working on. The manager judges the crawler and its orders separately, so a slow site is not mistaken for a dead crawler. A URL that fails still counts as progress.

| Condition | Manager action |
|---|---|
| Heartbeats arrive, progress advances | None, however slow the site is |
| 3 heartbeats in a row are missing (15 minutes) | Replace the crawler process, and send its orders again with `attempt + 1` |
| The crawler comes back as a new process | Send the orders of its previous run again at once |
| No progress for 10 minutes | Mark the order `STALLED`. The crawler also ends such an order itself |
| No progress for 15 minutes | Send the order again |
| Not started within 30 minutes | Send it again. Crawlers drop orders past `expires_at`, so the old copy never runs. A second copy of an order that is already running is ignored |
| 3 attempts used | Mark the order `FAILED`; unfinished URLs go to `RETRY_WAIT` |

- An order that is sent again contains only the unfinished URLs. The manager ignores events of earlier attempts.
- **Respawning:** the manager runs the launcher's `respawn` command, which ends the old process if it hangs and starts a new one from the same program files. A crawler stopped with `gradlew stopCrawler` says goodbye and is not respawned. Without the launcher (production), systemd or Kubernetes has to restart it; orders are recovered either way.
- **No false alarms:** silence only counts while the manager could listen. The count restarts when the manager starts, when Kafka was unreachable, and after the computer slept.
- If a respawned crawler stays silent too, it is replaced again after 3 more missed heartbeats.
- A crawler that can no longer read orders stops sending heartbeats, so it gets replaced.
- Nothing respawns the manager, indexer or search; `gradlew up` starts the ones that crashed.

### URL retries

| Failure | Handling |
|---|---|
| Timeout, connection error, 5xx, 429, 408 | Retry after 5 min, 30 min, 2 h, then `DEAD`. `Retry-After` is respected |
| 404, 410, other 4xx | `DEAD` immediately |
| Not recognized as an article | `SKIPPED`; raw HTML is kept so it can be reparsed |

`RETRY_WAIT` does not hold a job open. Once due, the URL joins the source's next job.

HTTP limits: 5 s connect, 15 s read, 60 s total, 5 MB body, 5 redirects.

### Sources

Sources are listed in `config/sources.yaml`, which the manager reads when it starts. Check a site's robots.txt and terms before adding it.

| Source | Licence | Limits |
|---|---|---|
| Global Voices | CC BY 3.0: credit and link the original | 10 seconds between requests |

BBC and The Guardian were rejected: their robots.txt forbids text and data mining.

## 4. Kafka

| Topic | Key | Producer -> consumer | Partitions | Retention |
|---|---|---|---|---|
| `crawl_orders` | `source_id` | Manager -> crawlers | 6 | 1 day |
| `crawl_events` | `job_id` | Crawlers -> manager | 6 | 7 days |
| `indexing_orders` | `doc_id` | Crawlers -> indexer | 6 | 7 days |
| `<topic>.dlq` (**planned**: created, not used) | Original key | Consumer that failed | 1 | 30 days |

- Keys keep related messages in order: a job's events, and updates to the same article.
- Six partitions allow up to six useful crawler processes. Each runs several orders in parallel.
- Producers use `acks=all` and idempotence. Replication is 1 locally, which is **not fault tolerant**; production needs 3 brokers, replication 3 and `min.insync.replicas=2`.
- Messages that cannot be parsed are logged, counted and skipped; sending them to the dead-letter topic is **planned**. Any other failure, such as R2 being down, is retried every 2 seconds until it succeeds, so nothing is lost.
- The consumer groups are `crawler`, `manager` and `indexer`. Topics, keys and groups are defined in `Topic.java`.

**Windows exception.** Tested with Kafka 4.4.0 on this project's machine: retention, compaction and topic deletion each shut the broker down, because Windows won't rename files that are still open. The local broker therefore never deletes anything, and the retention column applies to production (Linux) only. If local data grows too large, stop the stack and delete `runtime/data/kafka`. The cluster then gets a new ID. The indexer saves the cluster ID with its offsets and ignores offsets from another cluster.

**When offsets are committed**

| Consumer | Commit point |
|---|---|
| Crawler | After `OrderStarted` is acknowledged. From then on the manager owns retries |
| Manager | After the SQLite transaction commits. Replayed events are harmless |
| Indexer | What the last Lucene commit contains. The offsets are saved **inside** that commit, and used on startup |

The index is the authority, and Kafka's committed offset is a copy of it. The Lucene commit holds articles and offsets together (`setLiveCommitData`), under keys such as `indexing_orders:0 = 1501` plus the Kafka cluster's ID. On every loop, about twice a second, the indexer commits to Kafka the offsets that it read back from the last index commit. So Kafka never runs ahead of what is indexed, and catches up by itself after a crash between the two commits.

The crawler keeps polling while busy and pauses its partitions when all slots are full, so long orders don't trigger a rebalance.

### Messages

From `proto/src/main/proto/newssearch/v1/messages.proto`:

```protobuf
syntax = "proto3";
package newssearch.v1;

import "google/protobuf/timestamp.proto";

option java_package = "newssearch.proto.v1";
option java_multiple_files = true;

// ---------- crawl_orders ----------
message CrawlOrder {
  string order_id = 1;
  int32 attempt = 2;               // starts at 1, +1 on every reissue
  string job_id = 3;
  string source_id = 4;
  google.protobuf.Timestamp expires_at = 5;
  int32 min_delay_ms = 6;
  repeated string allowed_domains = 7;
  oneof work {
    DiscoverWork discover = 8;
    FetchWork fetch = 9;
  }
}

message DiscoverWork {
  repeated Feed feeds = 1;
  google.protobuf.Timestamp not_before = 2;  // unset for incremental
}

message Feed {
  enum Kind {
    KIND_UNSPECIFIED = 0;
    KIND_RSS = 1;
    KIND_SITEMAP = 2;
  }
  string url = 1;
  Kind kind = 2;
  string etag = 3;
  string last_modified = 4;
}

message FetchWork {
  repeated UrlRef urls = 1;        // at most 50
}

message UrlRef {
  string url_id = 1;
  string url = 2;
  google.protobuf.Timestamp modified_at = 3;
}

// ---------- crawl_events ----------
message CrawlEvent {
  string event_id = 1;
  string order_id = 2;
  int32 attempt = 3;
  string job_id = 4;
  string crawler_id = 5;           // unique for each start of a crawler
  google.protobuf.Timestamp occurred_at = 6;
  oneof event {
    OrderStarted started = 7;
    Heartbeat heartbeat = 8;
    UrlsDiscovered discovered = 9;
    UrlFetched url_fetched = 10;
    UrlFailed url_failed = 11;
    UrlSkipped url_skipped = 12;
    OrderCompleted completed = 13;
    OrderFailed failed = 14;
  }
}

message OrderStarted {}

// Sent by every crawler, busy or not, so it belongs to no order: order_id, attempt and job_id are unset.
message Heartbeat {
  string crawler_name = 1;         // stays the same when the crawler is restarted
  int32 interval_s = 2;            // when to expect the next one
  repeated ActiveOrder orders = 3;
  bool stopping = 4;               // the last one: it was stopped on purpose
}

message ActiveOrder {
  string order_id = 1;
  int32 attempt = 2;
}

message UrlsDiscovered {
  repeated UrlRef urls = 1;        // at most 500 per event
  Feed feed = 2;                   // carries the new etag / last_modified
}

message UrlFetched {
  string url_id = 1;
  string doc_id = 2;
  string content_hash = 3;
  int32 http_status = 4;
}

message UrlFailed {
  string url_id = 1;
  int32 http_status = 2;           // 0 when no response was received
  string error = 3;
  bool retryable = 4;
  int32 retry_after_s = 5;
}

message UrlSkipped {
  string url_id = 1;
  string reason = 2;
}

message OrderCompleted {}

message OrderFailed {
  string error = 1;
}

// ---------- indexing_orders ----------
message IndexingOrder {
  string doc_id = 1;
  string article_key = 2;          // object key of the stored Article
  google.protobuf.Timestamp crawled_at = 3;
}

// ---------- stored object, never sent through Kafka ----------
message Article {
  string doc_id = 1;
  string url = 2;
  string source_id = 3;
  string title = 4;
  string body = 5;
  string author = 6;
  string language = 7;
  google.protobuf.Timestamp published_at = 8;
  bool published_at_estimated = 9;
  google.protobuf.Timestamp crawled_at = 10;
  string content_hash = 11;
  string raw_key = 12;
}
```

## 5. SQLite

The manager's crawl state, in `runtime/data/manager/crawl.db`. WAL mode, `synchronous=FULL`, foreign keys on, one connection. Times are epoch milliseconds.

```mermaid
erDiagram
    source ||--o{ feed : "is read through"
    source ||--o{ crawl_job : "is crawled by"
    source ||--o{ crawl_order : "limits to one active"
    source ||--o{ crawl_url : owns
    crawl_job ||--o{ crawl_order : "is split into"
    crawl_job ||--o{ crawl_url : "last handled"
    crawl_order |o--o{ crawl_url : "last fetched"
    crawler |o--o{ crawl_order : runs
```

| Table | One row per |
|---|---|
| `source` | Site in `config/sources.yaml`; removed ones are disabled |
| `feed` | Feed of a source, with its last ETag |
| `crawl_job` | Scheduled or requested run |
| `crawl_order` | Order sent to a crawler, whatever the number of attempts |
| `crawl_url` | Page ever discovered |
| `outbox` | Kafka message to send |
| `crawler` | Crawler name, with its last heartbeat. `crawl_order.crawler_id` refers to `instance_id`, without a foreign key |

From `manager/src/main/resources/schema.sql`:

```sql
CREATE TABLE source (
  source_id       TEXT PRIMARY KEY,
  name            TEXT NOT NULL,
  allowed_domains TEXT NOT NULL,              -- JSON array
  priority        INTEGER NOT NULL DEFAULT 5, -- 1 is highest
  interval_s      INTEGER NOT NULL DEFAULT 900,
  min_delay_ms    INTEGER NOT NULL DEFAULT 1000,
  backfill_from   INTEGER,
  enabled         INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
  next_run_at     INTEGER NOT NULL
) STRICT;

CREATE TABLE feed (
  source_id      TEXT NOT NULL REFERENCES source(source_id),
  url            TEXT NOT NULL,
  kind           TEXT NOT NULL CHECK (kind IN ('RSS', 'SITEMAP')),
  mode           TEXT NOT NULL CHECK (mode IN ('INITIAL', 'INCREMENTAL')),
  etag           TEXT,
  last_modified  TEXT,
  last_polled_at INTEGER,
  PRIMARY KEY (source_id, url, mode)
) STRICT;

CREATE TABLE crawl_job (
  job_id         TEXT PRIMARY KEY,
  source_id      TEXT NOT NULL REFERENCES source(source_id),
  mode           TEXT NOT NULL CHECK (mode IN ('INITIAL', 'INCREMENTAL')),
  state          TEXT NOT NULL
                 CHECK (state IN ('RUNNING', 'SUCCEEDED', 'PARTIAL', 'FAILED')),
  discovery_done INTEGER NOT NULL DEFAULT 0 CHECK (discovery_done IN (0, 1)),
  created_at     INTEGER NOT NULL,
  finished_at    INTEGER,
  urls_fetched   INTEGER,                     -- counts are written at close
  urls_failed    INTEGER,
  urls_skipped   INTEGER,
  error          TEXT
) STRICT;

CREATE UNIQUE INDEX one_running_job_per_mode
  ON crawl_job(source_id, mode) WHERE state = 'RUNNING';

CREATE TABLE crawl_order (
  order_id          TEXT PRIMARY KEY,
  job_id            TEXT NOT NULL REFERENCES crawl_job(job_id),
  source_id         TEXT NOT NULL REFERENCES source(source_id),
  type              TEXT NOT NULL CHECK (type IN ('DISCOVER', 'FETCH')),
  state             TEXT NOT NULL CHECK (state IN
                    ('ORDERED', 'RUNNING', 'STALLED', 'COMPLETED', 'FAILED')),
  attempt           INTEGER NOT NULL DEFAULT 1,
  crawler_id        TEXT,
  ordered_at        INTEGER NOT NULL,
  expires_at        INTEGER NOT NULL,
  last_heartbeat_at INTEGER,
  last_progress_at  INTEGER,
  urls_done         INTEGER NOT NULL DEFAULT 0,
  finished_at       INTEGER,
  error             TEXT
) STRICT;

CREATE UNIQUE INDEX one_active_order_per_source
  ON crawl_order(source_id) WHERE state IN ('ORDERED', 'RUNNING', 'STALLED');
CREATE INDEX crawl_order_by_job ON crawl_order(job_id);

CREATE TABLE crawl_url (
  url_id          TEXT PRIMARY KEY,           -- SHA-256 of the normalized URL
  source_id       TEXT NOT NULL REFERENCES source(source_id),
  job_id          TEXT NOT NULL REFERENCES crawl_job(job_id),
  order_id        TEXT REFERENCES crawl_order(order_id),
  url             TEXT NOT NULL,
  state           TEXT NOT NULL CHECK (state IN
                  ('PENDING', 'ORDERED', 'FETCHED', 'SKIPPED', 'RETRY_WAIT', 'DEAD')),
  attempts        INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER,
  modified_at     INTEGER,
  doc_id          TEXT,
  content_hash    TEXT,
  http_status     INTEGER,
  last_error      TEXT,
  discovered_at   INTEGER NOT NULL,
  fetched_at      INTEGER
) STRICT;

CREATE INDEX crawl_url_by_job   ON crawl_url(job_id, state);
CREATE INDEX crawl_url_by_order ON crawl_url(order_id);
CREATE INDEX crawl_url_retry
  ON crawl_url(source_id, next_attempt_at) WHERE state = 'RETRY_WAIT';

CREATE TABLE outbox (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  topic       TEXT NOT NULL,
  message_key TEXT NOT NULL,
  payload     BLOB NOT NULL,
  created_at  INTEGER NOT NULL,
  sent_at     INTEGER
) STRICT;

CREATE INDEX outbox_unsent ON outbox(id) WHERE sent_at IS NULL;

CREATE TABLE crawler (
  name              TEXT PRIMARY KEY,         -- stays the same when it is restarted
  instance_id       TEXT NOT NULL,            -- new for each start; crawl_order.crawler_id
  state             TEXT NOT NULL CHECK (state IN ('ALIVE', 'LOST', 'STOPPED')),
  interval_s        INTEGER NOT NULL,         -- between heartbeats
  last_heartbeat_at INTEGER NOT NULL,         -- when the manager received it
  last_sent_at      INTEGER NOT NULL,         -- when the crawler sent it
  last_respawn_at   INTEGER
) STRICT;
```

**Outbox:** the manager writes an order and its Kafka message in the same transaction, and sends unsent rows every second. A crash can't leave an order recorded but never sent; at worst it is sent twice. Sent rows are deleted after a day.

`backfill_from` and the `SITEMAP` kind are for the planned backfill. There are no schema migrations yet: tables are created if they are missing, but never changed.

## 6. Object storage

| Object | Key | Written |
|---|---|---|
| Raw HTML, gzip | `raw/{source_id}/{yyyy}/{mm}/{dd}/{url_id}-{epoch_ms}.html.gz` | Once per fetch |
| Parsed `Article` | `parsed/{doc_id}.pb` | Overwritten with the latest version |

One `ObjectStore` interface has two implementations: S3 API (R2) and local folder. R2 is used when all four of these environment variables are set, and the local folder otherwise. Credentials are never read from files in the project.

| Variable | Value |
|---|---|
| `R2_ENDPOINT` | `https://<account id>.r2.cloudflarestorage.com` |
| `R2_BUCKET` | `linkup-crawl` (private, Western Europe, Standard storage) |
| `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | A key limited to reading and writing objects in this bucket |

If only some are set, the service refuses to start, so data is never split between two places by accident.

**Document ID:** SHA-256 of the page's canonical URL if it is on an allowed domain, otherwise of the fetched URL. Normalization lowercases the host and removes fragments and tracking parameters such as `utm_*`.

**Full reindex (planned):** a command lists `parsed/` and republishes one `IndexingOrder` per article. No recrawl is needed.

## 7. Index and search

### Lucene document

| Field | Lucene type | Stored | Purpose |
|---|---|---|---|
| `id` | `StringField` | Yes | Replace on update |
| `title` | `TextField`, English analyzer | Yes | Search |
| `body` | `TextField`, English analyzer | No | Search |
| `snippet` | `StoredField`, first 300 characters | Yes | Display |
| `url` | `StoredField` | Yes | Display |
| `source` | `KeywordField` | Yes | Filter |
| `published_at` | `LongField` | Yes | Filter, sort, recency |
| `content_hash` | `StringField` | No | Skip exact duplicates |

If the publication date is missing or in the future, the crawl time is used and marked as estimated.

**Indexing:** `updateDocument` by `id`, committing every 5 seconds or 1,000 documents. An article whose `content_hash` already exists under another `id` is skipped, which handles identical syndicated copies.

**Search visibility:** search checks for a new commit every 5 seconds, so an article is searchable about 10 seconds after its indexing order is processed.

**Sharding later:** each shard gets a group of partitions, its own indexer and its own directory. Search queries all shards and merges the results. Changing the shard count means a full reindex. Scores from separate shards use separate term statistics, and duplicate checks become per shard; both need attention at that point.

### Ranking

```
score = BM25(3 x title + body) x (1 + w x 2^(-age / half_life))
w = 1.0, half_life = 3 days
```

A brand-new article scores up to twice its text relevance, and the boost fades towards nothing. Because it is capped, a fresh but barely relevant article can't bury a strong match. The values are in `LuceneArticleSearcher.Ranking`. They are first guesses and have not been tuned.

All query terms are required. If nothing matches, the query is retried with any term. The parser is Lucene's `SimpleQueryParser`, which accepts any user input without syntax errors. Prefix and fuzzy searches are switched off, because they are expensive and the API is public.

### Ranking evaluation

`gradlew evaluateRanking` compares the current ranking with plain BM25 (title weight 1, no recency) by nDCG@10. It uses the real indexer and searcher on 48 fixed articles and 24 judged queries, at a fixed time, so every run gives the same numbers. Nothing needs to be running.

Mean nDCG@10 on 2026-12-29:

| Ranking | All | Latest news | Background | Specific story |
|---|---|---|---|---|
| Plain BM25 | 0.890 | 0.845 | 0.867 | 0.959 |
| Title boost only | 0.878 | 0.849 | 0.826 | 0.959 |
| Recency boost only | 0.885 | 0.919 | 0.776 | 0.959 |
| Current (both) | 0.888 | 0.910 | 0.796 | 0.959 |

- **Overall, the boosts do not beat plain BM25 on this set.** Recency helps when the user wants the latest news and hurts when they want background, so the average mostly reflects the mix of queries, here a third of each kind.
- Queries such as "why does the Kessim flood" suffer most. Words like "why" and "how" are required to match; when no article has them all, search accepts any word, and a fresh article about something else can win.
- **This checks the ranking's behavior, not its quality on real news.** The articles are invented, one author wrote the articles, queries and grades, and some articles are deliberate traps. The set is also too small to prove small differences. Before tuning, collect real queries, have users grade the results, and keep part of them aside for the final comparison.

The data is in `search/src/integrationTest/resources/ranking`. Grades: 3 what the user wants, 2 useful, 1 only touches the subject, 0 not relevant. nDCG uses a gain of 2^grade - 1 and counts relevant articles that were not found. If any ranking returns an article without a grade in its first ten, `evaluateRanking` fails and names the query and the articles, because they would silently count as irrelevant. `RankingEvaluationTest` runs the same check. Neither fails when a ranking gets worse.

### API

`GET /api/v1/search`

| Parameter | Default | Notes |
|---|---|---|
| `q` | required | At most 256 characters |
| `page`, `size` | 1, 10 | `size` up to 50; at most 1,000 results deep |
| `source` | none | Filter |
| `from`, `to` | none | ISO dates |
| `sort` | `relevance` | or `date` |

```json
{
  "query": "climate summit",
  "total": 1284,
  "total_is_exact": false,
  "took_ms": 12,
  "results": [
    {
      "id": "9f2c...",
      "title": "...",
      "url": "https://...",
      "source": "example-news",
      "published_at": "2026-12-27T18:04:00Z",
      "snippet": "...",
      "score": 14.2
    }
  ]
}
```

Invalid parameters return 400. A missing index returns 503.

**Manager API** (private, under `/api/v1`)

| Request | Effect |
|---|---|
| `GET /sources` | List sources |
| `POST /sources/{id}/enable`, `/disable` | Turn scheduling on or off |
| `POST /sources/{id}/jobs?mode=incremental\|initial` | Start a job now. 409 if one of that mode is running or the source has no feeds for it |
| `GET /jobs?source=&limit=` | Recent jobs, newest first |
| `GET /jobs/{id}` | One job |

## 8. Monitoring

Every service exposes `/metrics` and `/health` on its operational port. Logs are JSON, one object per line, in `runtime/logs`. Prometheus reads the metrics every 5 seconds.

Each Grafana dashboard shows one component. Those of the services have their JVM at the bottom. They are files in `config/grafana/dashboards`; Grafana reloads them when they change.

| Dashboard | Metric | Answers |
|---|---|---|
| Kafka | `kafka_group_committed_offset`, `kafka_group_lag` by group, topic, partition | Is a consumer falling behind? |
| | `kafka_partition_start_offset`, `kafka_partition_end_offset` | Which messages exist? |
| | `kafka_messages_seconds` by group, topic, type, result | What is processed, how fast, and does it fail? |
| | `kafka_assigned_partitions` by group | Is every partition being read? |
| Manager | `crawler_up`, `crawler_heartbeat_age_seconds`, `crawler_missed_heartbeats` | Are the crawlers alive? |
| | `crawler_respawns_total`, `crawl_orders_reissued_total`, `crawl_orders_abandoned_total` | What was recovered, and why? |
| | `crawl_active_orders`, `crawl_jobs`, `crawl_open_urls` by state; `crawl_urls_total` by source, result | Is work stuck? Which sites fail? |
| | `crawl_source_last_success_age_seconds`, `crawl_outbox_unsent` | Is a source silently dead? Can the manager reach Kafka? |
| Crawler | `crawler_pages_total`, `crawler_request_seconds`, `crawler_download_bytes` by source | Which sites are slow or failing? |
| | `crawler_running_orders`, `crawler_order_slots`, `crawler_orders_total` | Is there room for more work? |
| Indexer | `index_documents`, `index_size_bytes`, `index_segments`, `index_deleted_documents` | How big is the index? |
| | `index_saved_offset`, `index_uncommitted_messages` | Do the index and Kafka agree? |
| | `index_articles_total` by result, `index_commit_seconds` | Is indexing healthy? |
| Search API | `search_duration_seconds` by outcome | How many queries, how fast, how many without results? |
| | `search_top_score`, `search_result_score` | How well do results match? |
| | `search_documents` | Does search see the latest index? |

The manager reads the offsets through Kafka's admin client, so lag is still reported when a consumer is down. While the manager itself is down, there are no offset metrics. Per-source labels are safe at 50 sources; URLs and job IDs are never used as labels. Counters start at 0 before their first event, because Prometheus would otherwise miss it.

**Alerts are not built yet.** Planned: failure rate above 30% for 15 minutes, any lost crawler or stalled order, lag growing for 15 minutes, a source without success for 4 intervals, unsent orders above 100 for 5 minutes, and search p95 above 200 ms.

## 9. Project layout

```
  build.gradle.kts, settings.gradle.kts, gradlew, gradlew.bat
  buildSrc/        Gradle task that downloads, verifies and unpacks archives
  gradle/          library versions (libs.versions.toml) and the Gradle wrapper
  config/          sources.yaml; kafka, prometheus and grafana configuration
  docs/design.md
  proto/           .proto file and generated classes
  common/          interfaces shared by services, Kafka helpers, ObjectStore, metrics,
                   HTTP servers, shared test fakes
  index-schema/    Lucene field names and text analysis, shared by indexer and search
  manager/  crawler/  indexer/  search/     one module per service
  launcher/        starts, checks and stops every process
  components/      downloaded archives (not in git)
  runtime/         installed programs, data and logs (not in git)
```

```mermaid
flowchart BT
    common --> proto
    manager --> common
    crawler --> common
    indexer --> common
    indexer --> index-schema
    search --> common
    search --> index-schema
    launcher --> common
```

In each module, `src/main` holds the code, `src/test` unit tests, `src/integrationTest` contract tests, and `src/testFixtures` fakes for other modules' tests.

Main libraries: Lucene 10.6.1, Kafka clients 4.4.0, protobuf-java, sqlite-jdbc, OkHttp (separate connect, read and total timeouts), jsoup (parsing), AWS SDK v2 S3 (R2), Javalin (HTTP), Micrometer (metrics).

**Commands**

| Command | Effect |
|---|---|
| `gradlew setup` | Verify archive checksums, download any missing, unpack to `runtime/` |
| `gradlew up` | Start everything that is not running, wait until it is healthy, and return |
| `gradlew up -Pcrawlers=3` | Same, with 3 crawlers |
| `gradlew startX`, `stopX` | One component: `Kafka`, `Prometheus`, `Grafana`, `Manager`, `Crawler`, `Indexer` or `Search` |
| `gradlew status` | Show what is running, unhealthy or crashed |
| `gradlew reindex` | **Planned:** rebuild the index from storage |
| `gradlew down` | Stop everything |
| `gradlew test` | Unit tests only; nothing needs to be running |
| `gradlew integrationTest` | Contract tests against real files, indexes and local servers |
| `gradlew evaluateRanking` | Compare the ranking with plain BM25 by nDCG@10 (section 7) |
| `gradlew e2eTest` | **Planned:** end-to-end and failure tests on the full stack |

Components run in the background, independently of Gradle and of each other. The launcher finds them again through `runtime/run/<name>.pid`. Services run from a copy in `runtime/apps`, so the project can be rebuilt while they run; a restart picks up the new code.

## 10. Testability

Rule: **business logic never touches Kafka, SQLite, R2, Lucene, the network or the system clock directly.** It depends on small Java interfaces passed in through constructors. Each service has one `Main` class that connects the real implementations; tests connect mocks or fakes.

| Interface | Used by | Real implementation | In unit tests |
|---|---|---|---|
| `EventPublisher` | Manager, crawler | Kafka producer | In-memory list of sent messages |
| `MessageHandler<T>` | Manager, crawler, indexer | Called by the Kafka consumer loop | Called directly with a message |
| `CrawlStateStore` | Manager | SQLite | Mock |
| `ObjectStore` | Crawler, indexer | R2 or local folder | In-memory map |
| `PageFetcher` | Crawler | OkHttp | Canned pages, errors and delays |
| `ArticleParser` | Crawler | jsoup | Mock |
| `ArticleIndex` | Indexer | Lucene writer | In-memory map |
| `ArticleSearcher` | Search API | Lucene searcher | Canned results |
| `CrawlerRespawner` | Manager | Runs the launcher | Mock |
| `CrawlAdmin` | Manager API | Manager logic | Mock |
| `java.time.Clock`, `Sleeper` | All | System time | Manual time |

Signatures use our own types, never library types such as `ProducerRecord` or Lucene's `Document`. HTTP handlers only validate input, call an interface and format the response, so both HTTP APIs can be tested without an index or a database.

With manual time, a 15-minute heartbeat timeout is tested in milliseconds.

**Test levels**

| Level | What it covers | Needs | Command |
|---|---|---|---|
| Unit | Behavior of one service in isolation | Nothing running, and no files; HTTP APIs use a temporary local port | `gradlew test`, or `gradlew :crawler:test` for one service |
| Contract | The real implementation behaves as its interface promises | Temporary SQLite file and Lucene folder, local mock HTTP and S3 servers | `gradlew integrationTest` |
| End to end (**planned**) | Services working together, including the failure tests in section 12 | Full stack | `gradlew e2eTest` |

Where a fake exists, the same contract tests run against the fake and the real implementation. This stops them drifting apart and giving false confidence. The R2 implementation is tested against a mock S3 endpoint. The Kafka consumer loop is tested with the fake consumer that Kafka provides. Automated tests against a real broker and real R2 don't exist yet.

**Tools:** JUnit 6 (same API as JUnit 5); Mockito for simple mocks and forced failures; hand-written fakes where state matters. Fakes live in `src/testFixtures` of the module that owns the interface.

**Behaviors covered first**

- **Manager:** lost, stalled and slow orders are told apart; old attempts are ignored; retry delays are correct; replayed events change nothing.
- **Crawler:** robots.txt and rate limits are respected; the indexing order is published before `UrlFetched`; expired orders are dropped; heartbeats name the running orders.
- **Indexer:** the same message twice gives one document; duplicates are skipped; offsets are committed only after the index commit.
- **Search API:** invalid parameters return 400; a missing index returns 503; paging and filters reach the searcher unchanged.

## 11. Risks

| Risk | Mitigation |
|---|---|
| **Kafka on Windows.** Confirmed: any log deletion stops the broker | Deletion is disabled locally (section 4). Never set `retention.*` or `cleanup.policy` on a local topic. Production must run on Linux |
| Kafka's Windows scripts can exceed the command length limit | The launcher starts Java directly |
| Windows can only kill processes, which makes Kafka slower to restart | Each process watches for its own stop file and then shuts down cleanly |
| Article extraction varies by site | Prefer JSON-LD, then OpenGraph, then text heuristics. Keep raw HTML for reparsing |
| Sites block crawlers or forbid reuse | Honest user agent, robots.txt, per-source terms check, show only a snippet and link |
| Malicious feed links reaching internal addresses | Allowed domains only, rechecked after each redirect; private IP addresses refused |

## 12. Build plan

| Phase | Result | Done when |
|---|---|---|
| 0. Foundations | Gradle modules, launcher, bundled binaries, interfaces and shared fakes | `gradlew up` starts everything; `gradlew test` passes with nothing running; Kafka survives clean and forced restarts on Windows. **Done** |
| 1. One feed end to end | Discover, fetch, store, index, search | An article from a real feed appears in the API; each service has unit tests using only mocks and fakes. **Done** with Global Voices |
| 2. Reliability | Heartbeats, respawning, lost and stalled orders, order expiry: **done**. Dead-letter topics, sitemaps and backfill, `reindex`, `e2eTest`: open | The failure tests below pass |
| 3. Monitoring | Metrics and dashboards: **done**. Alerts: open | Each failure test is visible in Grafana |
| 4. Ranking | Recency, title boost and evaluation: **done**. Real judged queries and tuning: open | nDCG@10 beats plain BM25. Not yet: 0.888 against 0.890 on the invented set |
| 5. Web page | Search box and results | Usable in a browser |

Every phase ships with its unit tests; none is done until `gradlew test` passes.

**Failure tests**

1. Kill a crawler mid-order: the order is reissued and no article is lost or duplicated.
2. Kill the manager during crawls: it catches up and falsely declares nothing lost.
3. Kill the indexer before a commit: messages replay and the document count is correct.
4. Delete the index: `reindex` restores it.
5. A very slow site: its order stays healthy and other sources are unaffected.
6. Stop Kafka for 5 minutes: work resumes without manual action.

Tests 1 and 3 were done by hand on 2026-12-29 with a 10-second heartbeat: crawler and indexer were killed during the same crawl, and all 15 articles were indexed once. The others are still to do by hand or in `e2eTest`.

Failure tests use shortened heartbeat settings.
