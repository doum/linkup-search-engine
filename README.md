# Linkup: a news search engine

Crawls news sites, indexes their articles and makes them searchable through an HTTP API.

```
 Manager --crawl_orders--> Crawlers --indexing_orders--> Indexer --> Lucene index --> Search API
    ^  |                    |    |
    |  SQLite               |    R2 or local folder
    +-----crawl_events------+
```

Four Java services talk through Kafka. Prometheus collects their metrics, and Grafana shows them.
One Gradle build compiles the code, installs Kafka, Prometheus and Grafana, and starts everything.
The architecture, messages and database schemas are described in [docs/design.md](docs/design.md).

- [Setup](#setup)
- [Use it](#use-it)
- [Commands](#commands)
- [Configuration](#configuration): [sources](#sites-to-crawl), [environment variables](#environment-variables), [Kafka](#kafka), [Prometheus](#prometheus), [Grafana](#grafana)
- [Tests](#tests)
- [Troubleshooting](#troubleshooting)
- [Known limits](#known-limits)

## Setup

You need:

- **Windows 10 or 11.** The launcher and the installed programs are Windows only.
- **JDK 25**, with `JAVA_HOME` pointing to it. Gradle itself comes with the project.
- **About 4 GB of disk** and 1.5 GB of free memory.
- These ports free: 3000, 8080, 8081, 8091-8093, 8101 (one more per extra crawler), 9090, 9092, 9093.

In PowerShell:

```powershell
git clone https://github.com/doum/linkup-search-engine.git
cd linkup-search-engine
.\gradlew up
```

The first start downloads about 760 MB (Kafka 4.4.0, Prometheus 3.17.0 and Grafana 13.4.1), checks each
file against its SHA-256 checksum, and unpacks it to `runtime/bin`. If you already have the archives, put
them in `components/` first, under their original names, and they are not downloaded again.

`up` returns once every component is ready. They keep running in the background, also after the terminal
closes, until you run `.\gradlew down`.

## Use it

The first crawl starts by itself and takes about 3 minutes. Then open:

| What | Address |
|---|---|
| Search | http://localhost:8080/api/v1/search?q=election |
| Crawl jobs | http://localhost:8081/api/v1/jobs |
| Dashboards | http://localhost:3000/dashboards |
| Prometheus | http://localhost:9090 |

**Search parameters:** `q` (required), `source`, `from` and `to` (dates such as `2026-12-31`),
`sort` (`relevance` or `date`), `page`, `size` (up to 50).

**Manager API:** control the crawls. It has no sign-in, so it only answers on this machine.

```powershell
curl.exe http://localhost:8081/api/v1/sources
curl.exe -X POST http://localhost:8081/api/v1/sources/global-voices/jobs      # crawl now
curl.exe -X POST http://localhost:8081/api/v1/sources/global-voices/disable   # or enable
```

## Commands

| Command | Effect |
|---|---|
| `.\gradlew up` | Start everything that isn't running, and return once it is ready |
| `.\gradlew up "-Pcrawlers=3"` | Same, with 3 crawlers (up to 9; more than 6 don't help) |
| `.\gradlew status` | Show what is running, unhealthy or crashed |
| `.\gradlew down` | Stop everything |
| `.\gradlew setup` | Only install Kafka, Prometheus and Grafana |

Each component can also be started and stopped alone:

| Component | Start | Stop | API | Health and metrics |
|---|---|---|---|---|
| Kafka | `startKafka` | `stopKafka` | 9092 | |
| Prometheus | `startPrometheus` | `stopPrometheus` | 9090 | |
| Grafana | `startGrafana` | `stopGrafana` | 3000 | |
| Manager | `startManager` | `stopManager` | 8081, this machine only | 8091 |
| Crawler | `startCrawler` | `stopCrawler` (all of them) | none | 8101 and up |
| Indexer | `startIndexer` | `stopIndexer` | none | 8093 |
| Search | `startSearch` | `stopSearch` | 8080, **all networks** | 8092 |

`.\gradlew stopSearch startSearch` restarts one with the latest code. The manager, crawler and indexer need
Kafka. Health is at `/health` and metrics at `/metrics`, both on this machine only.

## Configuration

| File | Configures | Takes effect after |
|---|---|---|
| `config/sources.yaml` | Sites to crawl | `.\gradlew stopManager startManager` |
| `config/kafka/server.properties` | Kafka broker | `.\gradlew stopKafka startKafka` |
| `config/prometheus/prometheus.yml` | What Prometheus collects | `.\gradlew stopPrometheus startPrometheus` |
| `config/grafana/grafana.ini` | Grafana server | `.\gradlew stopGrafana startGrafana` |
| `config/grafana/provisioning/` | Grafana's data source and dashboard folder | `.\gradlew stopGrafana startGrafana` |
| `config/grafana/dashboards/*.json` | The dashboards | About 10 seconds |

### Sites to crawl

```yaml
sources:
  - id: global-voices                  # a-z, 0-9 and -; don't change it later
    name: Global Voices
    allowed_domains: [globalvoices.org] # subdomains included; nothing else is ever contacted
    priority: 5                        # 1 is the highest
    interval_minutes: 15               # between crawls
    min_delay_seconds: 10              # between requests; a longer delay in robots.txt wins
    feeds:
      - url: https://globalvoices.org/feed/
        kind: RSS                      # RSS or Atom; SITEMAP is not supported yet
        mode: INCREMENTAL
```

All fields are required. Before adding a site, read its robots.txt and terms: many publishers forbid
automated use. Only articles in English are kept. A site removed from the file is disabled, not deleted.
If you add it back, enable it again through the manager API.

### Environment variables

Set them in the terminal before starting a component, for example `$env:HEARTBEAT_SECONDS = '10'`.
All are optional.

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `R2_ENDPOINT` | Crawler, indexer | | `https://<account id>.r2.cloudflarestorage.com` |
| `R2_BUCKET` | Crawler, indexer | | Bucket for pages and articles |
| `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` | Crawler, indexer | | A key that can read and write objects in that bucket |
| `HEARTBEAT_SECONDS` | Crawler | `300` | Time between heartbeats |
| `API_HOST` | Search | `0.0.0.0` | `127.0.0.1` makes search answer on this machine only |
| `SOURCES_FILE` | Manager | `config/sources.yaml` | Another list of sites |
| `DATA_DIR` | All services | `runtime/data` | Where the database, index and local pages are kept |

**Storage:** set all four `R2_` variables to use Cloudflare R2, or none to use `runtime/data/objects`. With
only some of them, the services refuse to start. Never write the keys into a file in this project.

A crawler started again by the manager gets the manager's environment. So start all services from a
terminal with the same variables, or a replaced crawler might store pages elsewhere.

The launcher sets `OPS_PORT`, `API_PORT`, `KAFKA_BOOTSTRAP_SERVERS`, `CRAWLER_NAME` and
`RESPAWN_ARGUMENTS` itself. They only matter if you run a service without it.

### Kafka

One broker without ZooKeeper (KRaft), on `localhost:9092`. The launcher prepares its storage in
`runtime/data/kafka` and creates the topics:

| Topic | Partitions | From | To (consumer group) |
|---|---|---|---|
| `crawl_orders` | 6 | Manager | `crawler` |
| `crawl_events` | 6 | Crawlers | `manager` |
| `indexing_orders` | 6 | Crawlers | `indexer` |
| `<topic>.dlq` | 1 | Reserved for messages that can't be processed; not used yet | |

> **Never set `retention.*` or `cleanup.policy` on this broker.** On Windows, Kafka shuts down when it
> tries to delete a log file. The bundled configuration therefore never deletes anything. If the data
> grows too large, run `.\gradlew down` and delete `runtime/data/kafka`. The index is kept.

To look inside, use Kafka's tools:

```powershell
$libs = (Resolve-Path runtime\bin\kafka_*\libs).Path + '\*'
java -cp $libs org.apache.kafka.tools.consumer.group.ConsumerGroupCommand --bootstrap-server localhost:9092 --describe --all-groups
```

### Prometheus

It collects every service's `/metrics` every 5 seconds and keeps the data in `runtime/data/prometheus`
for 15 days, its default. There is no fixed list of targets: the launcher writes one file per started
service to `runtime/run/targets`, and removes it when the service is stopped on purpose. A crashed service
keeps its file, so it shows up as down at http://localhost:9090/targets.

### Grafana

Open http://localhost:3000/dashboards. Reading needs no sign-in, and Grafana only answers on this machine.

| Dashboard | Shows |
|---|---|
| Kafka | Committed offset against start and end per partition, lag, messages by group and type |
| Manager | Crawler heartbeats, respawns, orders sent again, jobs and pages by state |
| Crawler | Pages, response times and failures by site, running orders |
| Indexer | Documents, index size, segments, commit time, offsets in the index against Kafka |
| Search API | Queries, latency, queries without results, scores |

Each one, except Kafka, also shows its service's memory, CPU and garbage collection. The metrics are listed in
[docs/design.md](docs/design.md#8-monitoring).

The JSON files are the source of the dashboards, so Grafana can't save changes to them. To change one, sign
in (`admin` / `admin` at first), edit it, export it as JSON, and replace the file in
`config/grafana/dashboards`.

## Tests

| Command | Runs |
|---|---|
| `.\gradlew test` | Unit tests; nothing needs to be running |
| `.\gradlew :search:test` | Unit tests of one module |
| `.\gradlew integrationTest` | Real implementations against temporary files, indexes and local servers |
| `.\gradlew evaluateRanking` | Not a test: compares the search ranking with plain BM25 on fixed, judged queries. [How to read it](docs/design.md#ranking-evaluation) |

**See a crawler being replaced:** the manager starts a crawler again after 3 missed heartbeats and sends
its unfinished pages again. That takes 15 minutes by default, so shorten the interval:

```powershell
$env:HEARTBEAT_SECONDS = '10'
.\gradlew stopCrawler startCrawler
Stop-Process -Force -Id ((Get-Content runtime\run\crawler-1.pid) -split ' ')[0]
```

Watch the Manager dashboard: the crawler is back after about 30 seconds.

## Troubleshooting

| Problem | Try |
|---|---|
| Something doesn't start | `.\gradlew status`, then `runtime/logs/<component>.log`. The log of the run before is `<component>.previous.log` |
| "needs port ..., which another program is using" | Stop that program; the ports are fixed |
| A component crashed | `.\gradlew up` starts what is missing. Only crawlers are restarted automatically |
| Search answers 503 | Nothing has been indexed yet; wait for the first crawl |
| Start from scratch | `.\gradlew down`, then delete `runtime/data`. This erases the index, the crawl history, stored pages and metrics |

## Known limits

- Dead-letter topics, sitemaps and backfill, a `reindex` command, alerts, end-to-end tests and the web page
  are not built yet. See the [build plan](docs/design.md#12-build-plan).
- Everything runs on one machine, with one Kafka broker and one index. This is not a production setup.
- R2 storage is tested against a mock server, not yet against Cloudflare.
