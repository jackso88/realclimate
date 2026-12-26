# RealClimate catalogue updater

<p align="center">
  <img src="docs/assets/realclimate-admin.png" alt="RealClimate Admin" width="420">
</p>

Python services that download catalogue data from Google Sheets and the CMS,
merge it in memory, and send the result back to the CMS. They also keep a
catalogue history in PostgreSQL and show it on an analytics dashboard.

## Local setup

Install Poetry, install the project dependencies, and configure the
repository-local commit hook:

```bash
pipx install poetry==2.5.1
poetry install
git config core.hooksPath .githooks
```

Before each commit the hook formats staged Python files with Black, stages the
formatted files, and runs the full pytest suite. To run the checks manually:

```bash
poetry run python -m black app
poetry run python -m pytest -q
```

On every push and pull request GitHub Actions runs the linters (`black --check
app tests`) in the `checks` job, and all tests in Docker in the `tests` job.

## Logging

Each service configures the same console log format from its own `config.py`.
The default level is INFO; pass `logging.DEBUG` to that service's
`configure_logging` function to enable debug output.

## Change-driven workflow

The scheduler publishes a `sync_reference` event once an hour during working
hours. The reference downloader reads the spreadsheet and compares its SHA-256
digest with the one stored in PostgreSQL by the database service. If the
bytes changed, it publishes a separate `reference_downloaded` event to
`downloader.reference.completed`; otherwise, the chain stops. The current
downloader subscribes to that event, downloads the CMS export, and publishes
only its own CSV in a `current_downloaded` event to
`downloader.current.completed`. Core subscribes to both downloader topics and
uses Redis to pair the two payloads by the scheduler's `correlation_id`. It
processes the pair and publishes `catalogue_processed` to
`core.process.results`. All results share one Kafka key, so they stay in one
partition and are handled in the order of publication, retries included. The
uploader subscribes to core results and imports
only messages with detailed changes. The same `correlation_id` is preserved
through the pipeline and included in failure notifications. Each service can
have multiple instances in its own consumer group; Kafka delivers each event
to one instance per service.
The reference fingerprint is checkpointed only after core reports no changes
or uploader confirms a successful import. If a downstream step fails, the next
scheduled sync retries the pipeline even when the spreadsheet bytes are still
the same.

### Service architecture

<p align="center">
  <img src="docs/assets/service-architecture.svg" alt="RealClimate service architecture: Kafka event flow, database service, analytics, dashboard, backups and external APIs" width="100%">
</p>

## Database, analytics and dashboard

Only `db_service` connects to PostgreSQL for application data (`db_backup` only
dumps it). Other services send commands to `db.requests` and get answers on
`db.responses`; the message models come from
[realclimate-contracts](https://github.com/jackso88/realclimate-contracts).
On every start `db_service` restores the newest backup if the database has no
tables, applies Alembic migrations from `db/`, and then starts consuming.

The `analytics` service reads `core.process.results` and stores the processed
catalogue of each run that changed something.

The `dashboard` service listens on port 8090 and shows sales and price charts,
price against sales, seasonality, service monitoring and PDF reports, and lets
you download `for_zalivka_excluded.csv`. Sales are estimated from drops in stock
between snapshots. The dashboard has no authentication: do not expose it to an
untrusted network. Kafka UI is published on port 8080; restrict it the same way.

### Backups

`db_backup` dumps the database every Monday at 14:00 (`Europe/Minsk`) into
`BACKUP_HOST_DIR` (default `/mnt/disk2/backups`) and removes dumps older than
`BACKUP_RETENTION_DAYS` (default 31). If there is no dump yet, it takes one a
few minutes after start.

## Kafka deployment

Copy `.env.example` to `.env`, fill in the CMS, Telegram, and Kafka security
settings, set `POSTGRES_PASSWORD` (letters and digits only) and the `EMAIL_*`
variables, and place Google credentials in
`app/downloader/reference/credentials/`. Generate strong random values for
`KAFKA_SASL_PASSWORD` and `KAFKA_TLS_STORE_PASSWORD`; both values must contain
only letters, digits, dots, underscores, and dashes. Then, from the project
root, start the services and Kafka broker with:

```bash
docker compose --env-file .env -f deploy/docker/compose.yaml up --build
```

Docker configuration is kept in `deploy/docker`. The Compose file uses the
project root as its build context, so application files, `.env`, and mounted
directories keep their existing locations. Compose passes only the variables
each service needs; Google credentials go only to `downloader_reference`, the
Telegram token goes to `notifications_bot` and `health_monitor`, and CMS login
credentials are passed only to `admin_auth`.
The admin authentication service caches its serialized session snapshot for
`ADMIN_AUTH_SESSION_CACHE_TTL_SECONDS` (default: 4 hours).

All outbound CMS, Google Sheets, and Telegram HTTP calls obtain a permit from
the `rate_limiter` service before sending. Redis stores a shared next-permit
time per account/API bucket, so replicas do not exceed the same limit. If Kafka
or Redis cannot grant a permit, the HTTP call is held and the message is retried
later. Defaults leave roughly 10% headroom: CMS requests are spaced by 5.5 s,
Google Sheets calls by 1.112 s, and messages to the administrator chat by
3.334 s. These can be adjusted with `RATE_LIMIT_CMS_MIN_INTERVAL_MS`,
`RATE_LIMIT_GOOGLE_SHEETS_MIN_INTERVAL_MS`, and
`RATE_LIMIT_TELEGRAM_CHAT_MIN_INTERVAL_MS`.

The Google interval follows the documented 60 requests/minute/user/project
Sheets API quota; the Telegram interval follows the 20 messages/minute group
limit. CMS has no published quota for this account, so it uses the requested
5-second minimum with 10% additional spacing. See the official provider docs:
[Google Sheets API usage limits](https://developers.google.com/workspace/sheets/api/limits)
and [Telegram bot FAQ](https://core.telegram.org/bots/faq).

Long-running application containers and the Kafka broker use the
`unless-stopped` restart policy. To start them automatically after a system
reboot, enable the Docker daemon in the operating system (on systemd-based Linux:
`sudo systemctl enable --now docker`). A container stopped explicitly remains
stopped until started again.

Kafka client traffic uses TLS with SASL/SCRAM-SHA-512 authentication. Compose
generates a self-signed broker certificate on first startup and provisions the
SCRAM user through a bootstrap listener bound only to the broker container's
loopback interface. The broker listener, controller listener, and bootstrap
listener are not published to the host. The private broker key and public
client trust bundle are stored in separate Docker volumes. Kafka log data is
not encrypted at rest by this setup; protect the host or Docker storage if that
is also required. Keep the real `.env` file secret and outside version control.

The broker certificate and trust bundle persist in Docker volumes. If you
change `KAFKA_TLS_STORE_PASSWORD` or need to regenerate the certificate, stop
the stack and remove the `kafka_server_certs` and `kafka_client_certs` volumes
before starting it again. Removing `kafka_data` also erases persisted Kafka
state and is not needed for normal certificate rotation.

### Service health monitoring

The `health_monitor` container watches Kafka heartbeats from `admin_auth`, both
downloaders, `core`, `uploader`, `scheduler`, `notifications_bot`,
`notifications_email`, `rate_limiter`, `db_service`, and `analytics`. Workers
send a heartbeat every 30 seconds. A service is reported unavailable after 120
seconds without a heartbeat; startup and Kafka reconnection have a 180-second
grace period. These thresholds can be changed with
`HEALTH_HEARTBEAT_TIMEOUT_SECONDS`, `HEALTH_STARTUP_GRACE_SECONDS`, and
`HEALTH_CHECK_INTERVAL_SECONDS`.

A heartbeat comes from a background thread, so it proves the process is alive
but not that it is working: a worker blocked on one message would keep sending
it. Each heartbeat therefore also reports how long the worker has been busy
with its current message, and the monitor sends a "stuck" alert (and a follow-up
when the worker recovers) once that time passes `HEALTH_MAX_BUSY_SECONDS`
(default 5400). Set it above the longest expected operation. Services that
should answer faster can get their own limit, for example
`HEALTH_MAX_BUSY_OVERRIDES=core=600,uploader=1200`; an unknown service name
is rejected at startup.

The monitor checks Kafka itself and sends outage and recovery messages directly
through the Telegram Bot API. These messages also pass through the shared
rate-limiter, so Kafka or Redis outages can delay the alert until a permit path
is available again. If the health monitor process or the host loses internet
access, it cannot send an alert about that failure; use external monitoring for
host-level availability.

Telegram rejects messages longer than 4096 characters, so a long change report
(the first run, for example, lists every new article) is sent as consecutive
messages labelled `[1/3]`, `[2/3]`, ... and split between lines or after
commas. Delivery errors are logged without the bot token, which `requests` would
otherwise print as part of the API URL.

### Email notifications

The `notifications_email` service consumes the same Kafka topic as the Telegram
service (`notifications`), in its own consumer group (`email-notifications`), so both
receive every message. It emails only non-empty `detailed_changes` reports to
all configured recipients in one message; failure reports and other commands are
ignored. The Kafka `correlation_id` is kept in the `X-Correlation-ID` header and
in log lines; it is not written into the email body.

Configure it with `EMAIL_SMTP_HOST`, `EMAIL_SMTP_PORT`, `EMAIL_SMTP_SECURITY`
(`starttls`, `ssl`, or `none`), optional `EMAIL_SMTP_USERNAME` and
`EMAIL_SMTP_PASSWORD` (set both or neither), `EMAIL_SMTP_TIMEOUT_SECONDS`,
`EMAIL_SENDER`, and `EMAIL_RECIPIENTS` (one or more distinct comma-separated
addresses). Temporary SMTP failures (network errors, 4xx answers, rejected
credentials) leave the Kafka record uncommitted so it is retried; permanent
refusals (all recipients or the sender refused, a 5xx data error) are logged
and skipped.

The scheduler runs at the start of each hour from 09:00 through 17:00 Monday to
Friday in `Europe/Minsk`. The event chain skips current download, core
processing, and upload when the reference bytes have not changed. Core persists
only `storage/outputs/for_zalivka_excluded.csv`. Kafka retains event messages
for one hour; reference fingerprints and the articles removed from the supplier
catalogue are stored in PostgreSQL through the database service. Supplier rows
whose article occurs more than once (compared ignoring case and extra spaces)
are all excluded with the reason `Дубль артикула`; a manually included article
keeps its first row. Redis stores incomplete core
input pairs under their `correlation_id` for up to 24 hours by default, and
removes a pair after successful processing. A completion marker with the same
TTL makes Kafka redelivery of already completed input a no-op. Its AOF
persistence and Docker volume preserve pending pairs across Redis container
restarts. The default `CORE_PENDING_INPUT_TTL_SECONDS` and
`CORE_PROCESSING_CLAIM_TTL_SECONDS` values
are 86400 and 300 seconds. The claim is a lease on a complete pair: a record
that finds the pair leased by another run is retried rather than committed, so
input of a killed worker is processed once the lease expires. `noeviction` is configured so Redis does not evict
pending inputs under memory pressure. Core seeks and retries Kafka records when
Redis is unavailable, and commits after the Redis operation succeeds. Other
processing failures are reported and committed so malformed or unprocessable
records do not block that consumer partition indefinitely.
Set `GOOGLE_AUTH_MODE=user` to keep using the existing OAuth flow. Its client
secret and persisted refresh token are stored under
`app/downloader/reference/credentials/`; run
`python -m app.downloader.reference.auth_cli` on the host once to authorize.
Set `GOOGLE_AUTH_MODE=service_account` to use
`service_account_secret.json` from that same ignored directory instead. Share
the spreadsheet with the service account's email address as a reader before
switching modes. Service-account access tokens are refreshed automatically and
do not require the interactive authorization step. If Google denies the
service account access, the downloader retries with cached user OAuth
credentials when both `GOOGLE_CREDENTIALS_FILE` and `GOOGLE_TOKEN_FILE` are
available. Initialize the user token once with `GOOGLE_AUTH_MODE=user` and
`python -m app.downloader.reference.auth_cli` before relying on that fallback.


### Tests in Docker

The unit and integration tests run together in one container, with a joint
branch coverage of at least 98 %, next to a
throw-away Kafka (SASL_SSL), PostgreSQL 17 and Redis. No `.env` is needed:

```bash
docker compose -f deploy/docker/compose.test.yaml run --build --rm tests
docker compose -f deploy/docker/compose.test.yaml down --volumes
```

The suite includes one end-to-end scenario: a scheduled sync goes through both
downloaders, the core and the uploader into a fake CMS, the notifications and
the analytics shown by the dashboard.

### Smoke check of the main compose

`sh deploy/docker/smoke.sh` builds and starts `compose.yaml` with dummy
settings, checks that everything is up and the health endpoints answer, and
removes its volumes. It does not read `.env`. Container names and ports are
fixed, so do not expect it to start next to a running installation. CI runs it
after the tests.

Rules and the plan are in
[tests/integration/README.md](tests/integration/README.md).
