CREATE TABLE IF NOT EXISTS source (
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

CREATE TABLE IF NOT EXISTS feed (
  source_id      TEXT NOT NULL REFERENCES source(source_id),
  url            TEXT NOT NULL,
  kind           TEXT NOT NULL CHECK (kind IN ('RSS', 'SITEMAP')),
  mode           TEXT NOT NULL CHECK (mode IN ('INITIAL', 'INCREMENTAL')),
  etag           TEXT,
  last_modified  TEXT,
  last_polled_at INTEGER,
  PRIMARY KEY (source_id, url, mode)
) STRICT;

CREATE TABLE IF NOT EXISTS crawl_job (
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

CREATE UNIQUE INDEX IF NOT EXISTS one_running_job_per_mode
  ON crawl_job(source_id, mode) WHERE state = 'RUNNING';

CREATE TABLE IF NOT EXISTS crawl_order (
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

CREATE UNIQUE INDEX IF NOT EXISTS one_active_order_per_source
  ON crawl_order(source_id) WHERE state IN ('ORDERED', 'RUNNING', 'STALLED');
CREATE INDEX IF NOT EXISTS crawl_order_by_job ON crawl_order(job_id);

CREATE TABLE IF NOT EXISTS crawl_url (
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

CREATE INDEX IF NOT EXISTS crawl_url_by_job   ON crawl_url(job_id, state);
CREATE INDEX IF NOT EXISTS crawl_url_by_order ON crawl_url(order_id);
CREATE INDEX IF NOT EXISTS crawl_url_retry
  ON crawl_url(source_id, next_attempt_at) WHERE state = 'RETRY_WAIT';

CREATE TABLE IF NOT EXISTS outbox (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  topic       TEXT NOT NULL,
  message_key TEXT NOT NULL,
  payload     BLOB NOT NULL,
  created_at  INTEGER NOT NULL,
  sent_at     INTEGER
) STRICT;

CREATE INDEX IF NOT EXISTS outbox_unsent ON outbox(id) WHERE sent_at IS NULL;

CREATE TABLE IF NOT EXISTS crawler (
  name              TEXT PRIMARY KEY,         -- stays the same when it is restarted
  instance_id       TEXT NOT NULL,            -- new for each start; crawl_order.crawler_id
  state             TEXT NOT NULL CHECK (state IN ('ALIVE', 'LOST', 'STOPPED')),
  interval_s        INTEGER NOT NULL,         -- between heartbeats
  last_heartbeat_at INTEGER NOT NULL,         -- when the manager received it
  last_sent_at      INTEGER NOT NULL,         -- when the crawler sent it
  last_respawn_at   INTEGER
) STRICT;
