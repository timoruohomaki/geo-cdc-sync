# geo-cdc-sync

Nightly CDC sync from a pygeoapi OGC API Features endpoint to MongoDB Atlas.
Built as the Phase 4 link in the
[spatial-data-lake demonstration pipeline](https://github.com/timoruohomaki/spatial-data-lake)
that supports the concept paper *"The Geospatial Feature as Urban Integration
Key"*: pygeoapi → **geo-cdc-sync** → MongoDB Atlas → R analytical / Shiny.

## What it does

For each demonstration collection on `api.ruohomaki.fi/geo`, the service:

1. Reads the last-success watermark from MongoDB's `_sync_state` collection.
2. Calls `/collections/{id}/items?datetime={watermark}/..&limit=1000&offset=…`
   in pages until the collection is exhausted.
3. Upserts each GeoJSON feature into MongoDB by stable `_id`
   (`<featureType>:<source-id>`).
4. Advances the watermark on success (run-start timestamp, so any concurrent
   edit is picked up next pass — idempotent upserts give at-least-once).

The four anchor collections (`administrative_units`, `statistical_units`,
`transport_networks`, `streetlights`) land in MongoDB `features`, discriminated
by `featureType`. The Open311 layer lands in `service_requests` so time-series
queries don't trip over the much larger anchor docs.

## Configuration

Copy `.env.example` to `.env` and fill in:

| Variable | Purpose |
|---|---|
| `PYGEOAPI_URL` | OGC API Features base URL (`https://api.ruohomaki.fi/geo`) |
| `PYGEOAPI_PAGE_SIZE` | Items per page; matches pygeoapi's `max_items` (1000) |
| `MONGODB_URI` | Atlas SRV URI with `tlsCertificateKeyFile=…` for X.509 auth |
| `MONGODB_DB` | Target database (`geodb01`) |
| `HTTP_TIMEOUT_SECONDS` | Per-request pygeoapi timeout |
| `RUN_TIMEOUT_SECONDS` | Whole-run deadline |

The X.509 client cert is a **combined PEM** (cert + private key in one file).
The mongo-driver v2 reads it natively via the URI's `tlsCertificateKeyFile`
parameter — no manual splitting (unlike R's mongolite, which needs the PEM
split into separate cert and key blocks).

## Local run

```
cp .env.example .env       # fill in MONGODB_URI tlsCertificateKeyFile path
export $(grep -v '^#' .env | xargs)
go run ./cmd/sync
```

Exit codes:

| Code | Meaning |
|---|---|
| 0 | All collections synced successfully |
| 1 | One or more collections failed (watermark not advanced for those) |
| 2 | Configuration invalid |
| 3 | Mongo connection / ping failed |
| 4 | Index creation failed |

## Container

```
docker build -t geo-cdc-sync .
docker run --rm \
  --env-file .env \
  -v /path/to/mongo-client.pem:/secrets/mongo.pem:ro \
  geo-cdc-sync
```

The container is `~20 MB`, runs as a non-root user, and exits when the sync
finishes — designed for cron / systemd-timer invocation, not a long-lived
service.

## Deployment

Scheduled on `backend01` (the user's server) via cron `0 2 * * *` (02:00 UTC
nightly). The deploy is a `docker run` from a clone of this repo with the
client PEM mounted from the host. The watermark design makes it idempotent
and safe to re-run.

## Repo layout

```
cmd/sync/main.go                  # entry point: load config → run sync → exit
internal/config/                  # env-driven configuration
internal/pygeoapi/                # OGC API Features client (paged streaming)
internal/mongostore/              # mongo-driver v2 wrapper + index ensure
internal/state/                   # _sync_state watermark read/write
internal/sync/                    # per-collection orchestration
Dockerfile                        # multi-stage Alpine
```
