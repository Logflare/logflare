# Self Hosting

Logflare can be self-hosted. As of now, only a single machine setup is supported.

Choose one backend for single-tenant deployments:

- BigQuery
- PostgreSQL (experimental)
- [ClickHouse](#clickhouse-backend-configuration) (ingestion only; queries not yet supported)

Docker-compose is the recommended way to manage single node deployments.

### Limitations

Inviting team users and other team-related functionality is currently not supported, as Logflare self-hosted is currently intended for single-user experience only.

All browser authentication will be disabled when in single-tenant mode.

## Configuration

### Common Configuration

| Env Var                                        | Type                                                                    | Description                                                                                                                                                                                                                                                          |
| ---------------------------------------------- | ----------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `LOGFLARE_DB_ENCRYPTION_KEY`                   | Base64 encryption key, **required**                                     | Encryption key used for encrypting sensitive data.                                                                                                                                                                                                                   |
| `LOGFLARE_DB_ENCRYPTION_KEY_RETIRED`           | Base64 encryption key, defaults to `nil`                                | The deprecated encryption key to migrate existing database secrets from. Data will be migrated to the key set under `LOGFLARE_DB_ENCRYPTION_KEY`. Used for encryption key rolling only.                                                                              |
| `LOGFLARE_SINGLE_TENANT`                       | Boolean, defaults to `false`                                            | If enabled, a singular user will be seeded. All browser usage will default to the user.                                                                                                                                                                              |
| `LOGFLARE_API_KEY`                             | string, defaults to `nil`                                               | **Deprecated**. Use `LOGFLARE_PUBLIC_ACCESS_TOKEN` instead. Alias for `LOGFLARE_PUBLIC_ACCESS_TOKEN`.                                                                                                                                                                |
| `LOGFLARE_PUBLIC_ACCESS_TOKEN`                 | string, defaults to `nil`                                               | If set, creates a public access token for the provisioned user, for ingestion or querying usage. Single-tenant mode only.                                                                                                                                            |
| `LOGFLARE_PRIVATE_ACCESS_TOKEN`                | string, defaults to `nil`                                               | If set, creates a private access token for the provisioned user, for management API usage. Single-tenant mode only.                                                                                                                                                  |
| `LOGFLARE_SUPABASE_MODE`                       | Boolean, defaults to `false`                                            | A special mode for Logflare, where Supabase-specific resources will be seeded. Intended for Supabase self-hosted usage.                                                                                                                                              |
| `LOGFLARE_SHOW_COMMIT_SHA` | Boolean, defaults to `false` | Show the build commit hash next to the version in the UI. Requires the image to be built with `COMMIT_SHA`. Intended for development deployments. |
| `PHX_HTTP_IP`                                  | String, defaults to `nil`                                               | Allows configuration of the HTTP server IP to bind to. Specifying an IPv6 like `::` will enable IPv6.                                                                                                                                                                |
| `PHX_HTTP_PORT`                                | Integer, defaults to `4000`                                             | Allows configuration of the HTTP server port.                                                                                                                                                                                                                        |
| `DB_DATABASE`                                  | String, defaults to `nil`                                               | Database name for Logflare's internal PostgreSQL database connection.                                                                                                                                                                                                |
| `DB_URL`                                       | PostgreSQL connection URI, defaults to `nil`                            | Primary database connection URI. Values in the URI override the corresponding individual `DB_*` settings. See [Primary Database URL](#primary-database-url).                                                                                                        |
| `DB_HOSTNAME`                                  | String, defaults to `nil`                                               | Hostname for Logflare's internal PostgreSQL database connection. IPv4 and IPv6 hosts are detected automatically for socket configuration.                                                                                                                            |
| `DB_PORT`                                      | Integer, defaults to `5432`                                             | Port for Logflare's internal PostgreSQL database connection.                                                                                                                                                                                                         |
| `DB_USERNAME`                                  | String, defaults to `nil`                                               | Username for Logflare's internal PostgreSQL database connection.                                                                                                                                                                                                     |
| `DB_PASSWORD`                                  | String, defaults to `nil`                                               | Password for Logflare's internal PostgreSQL database connection. Not required when `DB_AUTH=aws_iam`.                                                                                                                                                                |
| `DB_AUTH`                                      | `password` or `aws_iam`, defaults to `password`                         | Authentication mode for Logflare's primary PostgreSQL connection.                                                                                                                                                                                                    |
| `DB_AWS_REGION`                                | AWS region, defaults to `nil`                                           | Required when `DB_AUTH=aws_iam`; for example, `eu-west-1`.                                                                                                                                                                                                            |
| `DB_POOL_SIZE`                                 | Integer, defaults to `10`                                               | Overrides the Ecto connection pool size for Logflare's internal PostgreSQL database connection.                                                                                                                                                                      |
| `DB_SCHEMA`                                    | String, defaults to `nil`                                               | Allows configuration of the database schema to scope Logflare operations, including Oban jobs. Defaults to the `public` schema when unset.                                                                                                                                                                                            |
| `DB_SSL`                                       | Boolean, defaults to `false`                                            | Enables SSL/TLS connection to the internal Logflare database. Requires certificate files when enabled. See [Database SSL Configuration](#database-ssl-configuration).                                                                                                |
| `LOGFLARE_READ_REPLICAS`                       | String, defaults to `nil`                                               | Comma-separated list of PostgreSQL read replicas. If unset, all queries go to the primary. See [Read Replicas](#read-replicas).                                                                                                                                     |
| `LOGFLARE_CACHE_BUSTER_DB_URL`                 | String, defaults to `nil`                                               | PostgreSQL connection for the cache buster's logical replication stream. If unset, the cache buster uses the primary. Required when the primary is behind RDS Proxy. See [Cache Buster Replication Connection](#cache-buster-replication-connection). |
| `LOGFLARE_PGLOGICAL_REPLICATE_DDL_COMMANDS_SETS` | String, defaults to `nil`                                             | Comma-separated list of pglogical replication set names. If set, `mix ecto.migrate`/`mix ecto.rollback` route DDL through `pglogical.replicate_ddl_command/2` so it propagates to replicas subscribed to these sets. See [pglogical DDL Replication](#pglogical-ddl-replication).                                                                                                                                     |
| `RDS_CA_CERT_PATH`                             | String, defaults to the container bundle path                           | Additional AWS RDS CA bundle for primary or replica IAM connections, and for `LOGFLARE_CACHE_BUSTER_DB_URL` connections. Set it outside container images and for non-commercial AWS partitions.                                                                                                                          |
| `LOGFLARE_LOG_LEVEL`                           | String, defaults to `info`. <br/>Options: `error`,`warning`, `info`     | Allows runtime configuration of log level.                                                                                                                                                                                                                           |
| `LOGFLARE_NODE_HOST`                           | string, defaults to `127.0.0.1`                                         | Sets node host on startup, which affects the node name `logflare@<host>`                                                                                                                                                                                             |
| `LOGFLARE_METADATA_CLUSTER`                    | string, defaults to `nil`                                               | Sets global logging/tracing metadata for the cluster name and affects the release node name (e.g., `logflare-production@<host>`). Useful for filtering logs by cluster name and distinguishing nodes in multi-cluster setups. See the [metadata](#metadata) section. |
| `LOGFLARE_PUBSUB_POOL_SIZE`                    | Integer, defaults to `10`                                               | Sets the number of `Phoenix.PubSub.PG2` partitions to be created. Should be configured to the number of cores of your server for optimal multi-node performance.                                                                                                     |
| `LOGFLARE_ALERTS_ENABLED`                      | Boolean, defaults to `true`                                             | Flag for enabling and disabling query alerts.                                                                                                                                                                                                                        |
| `LOGFLARE_MIN_CLUSTER_SIZE`                    | Integer, defaults to `1`                                                | Sets the target cluster size, and emits a warning log periodically if the cluster is below the set number of nodes..                                                                                                                                                 |
| `LOGFLARE_GRPC_MAX_BODY_SIZE`                  | Integer in bytes, defaults to `12000000`                                | Maximum request body size accepted by the OTLP gRPC server. Larger requests are rejected. Matches the 12 MB limit of the HTTP ingestion endpoints.                                                                                                                   |
| `LOGFLARE_OTEL_ENDPOINT`                       | String, defaults to `nil`                                               | Sets the OpenTelemetry Endpoint to send traces to via gRPC. Port number can be included, such as `https://logflare.app:443`                                                                                                                                          |
| `LOGFLARE_OTEL_SOURCE_UUID`                    | String, defaults to `nil`, optionally required for OpenTelemetry.       | Sets the appropriate header for ingesting OpenTelemetry events into a Logflare source.                                                                                                                                                                               |
| `LOGFLARE_OTEL_ACCESS_TOKEN`                   | String, defaults to `nil`, optionally required for OpenTelemetry.       | Sets the appropriate authentication header for ingesting OpenTelemetry events into a Logflare source.                                                                                                                                                                |
| `LOGFLARE_OTEL_SAMPLE_RATIO`                   | Float, defaults to `1.0`.                                               | Sets the sample ratio for server traces.                                                                                                                                                                                                                             |
| `LOGFLARE_BROADWAY_MESSAGE_SAMPLE_DENOMINATOR` | Integer from `1` to `4294967296`, or `disabled`; defaults to `100`.      | Samples the Broadway per-message duration metric at approximately one event per denominator. `disabled` omits the metric and its handler. Histogram counts represent sampled observations. Use the same value on every node contributing to an aggregate histogram. |
| `LOGFLARE_OTEL_INGEST_SAMPLE_RATIO`            | Float, defaults to the value of `LOGFLARE_OTEL_SAMPLE_RATIO`, optional. | Sets the sample ratio for ingestion-related server traces.                                                                                                                                                                                                           |
| `LOGFLARE_OTEL_ENDPOINT_SAMPLE_RATIO`          | Float, defaults to the value of `LOGFLARE_OTEL_SAMPLE_RATIO`, optional. | Sets the sample ratio for endpoint-related server traces.                                                                                                                                                                                                            |
| `LOGFLARE_HEALTH_MAX_MEMORY_UTILIZATION_RATIO` | Float, defaults to `0.80`                                               | Sets the maximum allowable memory utilization ratio for health checks. If exceeded, the health check will fail.                                                                                                                                                      |
| `LOGFLARE_HTTP_CONNECTION_POOLS`               | String, defaults to `nil`, optionally used for performance tuning.      | Controls which HTTP connection pools are created for backend adaptors. Accepts comma-separated list of providers: `all`, `datadog`. Use `all` for all pools, `datadog` for DataDog only, or omit to use default behavior.                                            |
| `LOGFLARE_UNSAFE_DISABLE_SSRF_S3_ENDPOINT_CHECK` | Boolean, defaults to `false`                                        | **Unsafe.** When `true`, disables the SSRF hostname allowlist for S3 backend custom endpoints, allowing arbitrary endpoints including internal addresses. Intended only for trusted self-hosted deployments using non-public S3-compatible storage (e.g. an internal MinIO instance). **Do not enable in multi-tenant or public-facing deployments — doing so exposes the server to SSRF attacks.** |
| `SPOOL_DELETE_ON_ACK`                           | Boolean, defaults to `true`                                             | Spool consumers only. When `true`, each spool object is deleted from storage once its queue message has been processed and acked. Set to `false` to leave cleanup to the bucket's lifecycle rule. Objects whose messages are nacked or redelivered are never deleted. Deletion assumes each spool object is read by a single consumer group; set this to `false` on every consumer when several groups read the same objects, or the first one to ack removes the object for the rest. |
| `SPOOL_DELETE_BUFFER_MAX`                       | Integer, defaults to `50000`                                           | Spool consumers only. Maximum number of acked spool objects waiting to be deleted. Once full, further objects are not queued for deletion and are left to the bucket's lifecycle rule. Raise it to trade memory (about 225 bytes per entry, so roughly 11 MB at the default) for fewer leftover objects. |
| `SPOOL_DELETE_CONCURRENCY`                      | Integer, defaults to `32`                                               | Spool consumers only. Maximum number of spool object delete requests in flight at once.                                                                                                                                                                              |
| `SPOOL_DELETE_TIMEOUT_MS`                       | Integer, defaults to `2000`                                             | Spool consumers only. A delete request still running after this many milliseconds is cancelled and not retried; the object is left to the bucket's lifecycle rule.                                                                                                  |
| `SPOOL_ACK_CONCURRENCY`                         | Integer, defaults to `32`                                               | Spool consumers only. Maximum number of queue ack requests in flight at once. Acks beyond this wait their turn, so raise it if acks fall behind a slow queue.                                                                                                        |
| `SPOOL_ACK_TIMEOUT_MS`                          | Integer, defaults to `5000`                                             | Spool consumers only. A queue ack still running after this many milliseconds is cancelled. The message is not acked and redelivers once its visibility timeout expires.                                                                                              |
| `ANTHROPIC_API_KEY`                             | String, defaults to `nil`                                               | Anthropic API key used by AI-assisted LQL search. AI Assist is unavailable when this is unset or blank.                                                                                                                                                              |
| `ANTHROPIC_BASE_URL`                            | String, defaults to `https://api.anthropic.com`                         | Base URL for the Anthropic Messages API.                                                                                                                                                                                                                              |
| `ANTHROPIC_MODEL`                               | String, defaults to `claude-sonnet-5`                                   | Anthropic model used to generate LQL queries.                                                                                                                                                                                                                          |

Additional environment variable configurations for the OpenTelemetry libraries used can be found [here](https://hexdocs.pm/opentelemetry_exporter/readme.html).perf/bq-pipeline-sharding

### Idle webhook and HTTP delivery pipelines

Set `LOGFLARE_SCALE_TO_ZERO_ADAPTORS=webhook,http_based` to enable scale-to-zero for both adaptor groups, or specify just one. Unset or leave it blank to keep the pipelines running. Each node stops its own idle pipelines and starts them again when events queue up locally. The number of concurrent requests per pipeline does not increase.

`LOGFLARE_SCALE_TO_ZERO_IDLE_MS` sets the idle window in milliseconds and must be a positive integer (default: `600000`, or 10 minutes). Restart the workload to change either setting. The first delivery after an idle period can take several extra seconds while the pipeline starts.

### Upgrading

#### v1.51.0

When upgrading an existing installation, Oban structures are created in the configured schema. Existing jobs and Oban objects in `public` are not copied or removed automatically. Stop all Logflare nodes before manually migrating jobs that must be preserved.

#### Upcoming release

Before upgrading a single-tenant deployment, check `GOOGLE_SERVICE_ACCOUNT`, `POSTGRES_BACKEND_URL`, and `CLICKHOUSE_BACKEND_URL`. Logflare now refuses to start if more than one has a non-blank value. For example, if you use PostgreSQL for logs, unset `GOOGLE_SERVICE_ACCOUNT` and `CLICKHOUSE_BACKEND_URL`.

Oban is upgraded to 2.24, which requires PostgreSQL 14 or newer. Upgrade PostgreSQL before upgrading Logflare. The new migration brings the Oban tables in the configured schema to Oban schema version 14, which adds a `suspended` job state. Rolling the migration back restores the previous indexes, but the `suspended` value stays in the `oban_job_state` type, because PostgreSQL cannot remove an enum value.

#### Health Checks

Logflare has a health check endpoint `/health`, which is used to ensure that the system is functioning correctly with sufficient resources for normal functions.

Until an instance has passed every check once, `/health` includes the database check. After that it checks only the instance itself (ingest tables, caches, memory and spool health), so a slow or unavailable database does not make a running instance fail liveness probes or get restarted. The response's `checks` field is `full` or `liveness` accordingly.

Before the first queue receive and after a failed segment, the spool consumer checks the metadata database primary and all configured read replicas. If a check fails, the consumer backs off and retries the check without receiving another message. Already received work can still finish.

After a node starts, the spool consumer also waits for the node's first consolidated pipeline check and for its key-value cache. The cache is ready once the index of existing keys is built and the first warm has succeeded. A failed index build or warm is retried with backoff. If the cache is not ready 5 minutes after the node started, the consumer continues without it and logs an error. Without the index, keys that are not cached are treated as absent, so events can be written without enrichment. With the index but without the warm, uncached keys are read from the database.

Once the system backend accepts a batch, direct ingestion treats attached backends and routed copies as best effort. A failed attached queue does not stop delivery to later backends. Spool ingestion also attempts the remaining destinations, but a failed queue handoff or a temporary routing failure leaves the entire message unacknowledged for redelivery after the visibility timeout. Previously delivered records may be duplicated.

A deleted destination or a BigQuery rule destination missing its project or dataset ID, once confirmed on the primary, does not trigger redelivery. Only the affected copies are skipped. Incomplete rule destinations emit `logflare.sources.source_router.dropped.count` with reason `invalid_backend_config`. Other rule startup failures remain retryable. The stale acknowledgement setting (`SPOOL_ACK_STALE`) does not override a known failure.

Use `/ready` for readiness probes. It always performs every check, database included, and returns `503` as soon as graceful shutdown begins so load balancers can stop routing new traffic to the instance. With `SPOOL_MODE=consumer`, `/ready` also returns `503` until the spool consumer's startup waits have passed.

Environment variables that influence the logic are prefixed with `LOGFLARE_HEALTH_*`. Refer to above table for customizing the values.

#### Graceful shutdown

On SIGTERM or SIGQUIT, Logflare immediately fails readiness and asks OTP to stop. A supervised drainer shuts down before the endpoints and ingestion workers. It asks spool producers to stop fetching without waiting for outstanding queue nacks, then continues serving during the withdrawal window so load balancers can remove the instance. It then closes application admission (including requests on existing HTTP/2 connections, RPCs, and websocket ingestion batches), attempts to suspend TCP listeners within a bounded phase, waits for admitted work, seals ingestion writes, and, if configured, waits for ingestion queues and flushes the spool. A stalled listener cannot use the time set aside for the write barrier and spool flush. Requests that haven't acquired a write lease when writes are sealed receive a retryable error; a multi-source batch uses one lease for all its source groups. If an in-progress handoff does not finish in time, Logflare records a timeout and skips the queue drain. When configured, Logflare still attempts a bounded best-effort spool sync for already enqueued work and uses the cleanup budget to release outstanding spool receipts for redelivery. The sync does not cover handoffs that arrive after it completes. Liveness remains independent of readiness while the endpoints are still running.

| Variable | Default | Purpose |
| --- | --- | --- |
| `LOGFLARE_SHUTDOWN_WITHDRAWAL_TIMEOUT_MS` | `15000` | Requested traffic withdrawal window. Logflare shortens it if needed to leave time for listener suspension, admitted work, and any configured final drain. |
| `LOGFLARE_SHUTDOWN_REQUEST_TIMEOUT_MS` | `30000` | Maximum wait for admitted requests/RPC callbacks after closing admission. When the final drain is enabled, up to half of the overall budget is reserved for spool sync and cleanup; this can shorten the withdrawal and request waits. |
| `LOGFLARE_SHUTDOWN_DRAIN_TIMEOUT_MS` | Unset | Enables final queue/spool draining and caps its queue-wait phase. |
| `LOGFLARE_SHUTDOWN_TIMEOUT_MS` | Larger of withdrawal and configured drain timeout, plus `20000` | Maximum shutdown time for the drainer, shared by withdrawal, request draining, spool synchronization, and cleanup. Zero closes admission immediately and skips drain waits. |

After admission closes, new application requests receive HTTP 503 or gRPC UNAVAILABLE; websocket ingestion batches receive a retryable source-unavailable error. Already admitted HTTP requests remain tracked until Bandit completes their responses, avoiding interruption of active HTTP/2 streams at VM shutdown. RPC callbacks are tracked during the request wait. After the ingestion drainer, Cowboy starts graceful shutdown on all gRPC connections concurrently. HTTP/2 connections have up to 5 seconds to finish, within one shared 6-second wire-drain budget independent of the request wait. Ranch drops remaining connections during server teardown. Repeated termination signals do not restart the sequence or extend its deadline.

Set Kubernetes `terminationGracePeriodSeconds` above the drainer timeout **plus** headroom for the rest of OTP shutdown and any pre-stop hook. For example, a 60-second drain setting defaults to an 80-second drainer budget; a 120-second Kubernetes grace period leaves 40 seconds for server teardown and any pre-stop hook. The 60-second queue wait is a cap, not a reservation: with a spool buffer, a 15-second withdrawal and 30-second request wait can leave only about 15 seconds to wait for queues. If the drainer exceeds its budget, OTP kills it and continues shutting down. A timeout can interrupt unfinished work: this is not a durability guarantee under forced termination.

An empty ingestion queue is not proof of direct backend delivery. A backend may already have claimed a batch that is still being inserted or retried. The drainer does not verify completion of those direct deliveries; backend pipelines continue their own OTP shutdown.

Shutdown reports failed spool partition commits separately from sync timeouts. In WAL mode, a successful shutdown sync confirms only the local WAL commit, not upload or queue publication. Undelivered WAL files are recoverable only if the WAL volume survives termination; a Kubernetes `emptyDir` does not survive pod deletion.

These controls improve termination safety; they do not make Argo blue/green ALB target replacement atomic.

#### Metadata

Metadata allows passing in configuration values that will be merged into the logs and traces.

Environment variables that influence the logic are prefixed with `LOGFLARE_METADATA_*`. Refer to above table for customizing the values.

Setting `LOGFLARE_METADATA_CLUSTER=production` will result the following payloads:

```json
// for logs
{
  "metadata": {
    "cluster": "production",
    ...
  }
}

// for OpenTelemetry Traces
{
  "attributes": {
    "system.cluster": "production",
    ...
  }
}
```

:::warning
`LOGFLARE_LOGGER_METADATA_CLUSTER` has been renamed to `LOGFLARE_METADATA_CLUSTER` as of `v1.13.x`.
:::

The `LOGFLARE_METADATA_CLUSTER` environment variable is also set in the Erlang node name when set (e.g., `logflare-production@hostname` instead of `logflare@hostname`).

### BigQuery Backend Configuration

| Env Var                             | Type                        | Description                                                                                                                                                                                                     |
| ----------------------------------- | --------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GOOGLE_PROJECT_ID`                 | string, required            | Specifies the GCP project to use.                                                                                                                                                                               |
| `GOOGLE_PROJECT_NUMBER`             | string, required            | Specifies the GCP project to use.                                                                                                                                                                               |
| `GOOGLE_DATASET_ID_APPEND`          | string, defaults to `_prod` | This allows customization of the dataset created in BigQuery.                                                                                                                                                   |
| `GOOGLE_DATASET_LOCATION`           | string, defaults to `US`    | Allows customization of region, where dataset is created in BigQuery. Defaults to the "US" multi-region. See [BigQuery docs](https://docs.cloud.google.com/bigquery/docs/locations) for a full list of options. |
| `GOOGLE_PROJECT_VIEWER`             | string, optional            | Email of a Google user account to grant Viewer role on the GCP project.                                                                                                                                         |
| `LOGFLARE_BIGQUERY_MANAGED_SA_POOL` | Integer, defaults to `0`    | Sets the number of managed service accounts to create for BigQuery API operations. When set to 0, managed service accounts are disabled, and all queries will run through the main service account.             |

#### Managed Service Accounts

When `LOGFLARE_BIGQUERY_MANAGED_SA_POOL` is a non-zero value, managed service accounts will use impersonation when making requests against the BigQuery REST API. Increase this value when experiencing rate limiting.

This is due to BigQuery having a fixed 100 requests per second per user limit on their core REST API. However, service account impersonation allows us to spread out requests across multiple service accounts, thereby avoiding this limitation.

Managed service accounts will be provisioned automatically by the server, hence it will require additional permissions:

- `roles/resourcemanager.projectIamAdmin`
- `roles/iam.serviceAccountCreator`
- `roles/iam.serviceAccountTokenCreator`

Without these two additional permissions, the managed service accounts feature will not work.

#### Schema Sampling Metrics

BigQuery schema discovery admits at most eight pending event samples per source/backend by default, plus one sample being processed. Samples selected while the queue is full are dropped without blocking ingestion; this does not drop the ingested events themselves.

Server-level telemetry exposes these node-wide counters without source or backend dimensions:

| Metric | Meaning |
| --- | --- |
| `logflare.bigquery.schema.samples.admitted` | Samples admitted to a Schema worker. |
| `logflare.bigquery.schema.samples.rejected` | Samples rejected because the pending-sample limit was reached. |
| `logflare.bigquery.schema.samples.unavailable` | Samples not admitted because no usable Schema registration was found, such as during a restart. |
| `logflare.bigquery.schema.samples.handled` | Samples dequeued by a Schema worker, including samples skipped during the update cooldown. |

Use `samples.rejected`, rather than `samples.unavailable`, to evaluate admission capacity pressure. A worker restart can still lose samples cast to its old PID after a successful lookup.

Queue gauges under `logflare.bigquery.schema.queues` report `observed_process_count`, `queue_length_max`, and `queue_length_sum` for Schema workers in the node's top-ten message-queue sample. They do not cover every Schema worker; a zero maximum can mean no Schema worker was observed. Sampling counters reset when the metrics worker restarts, and reporting resumes on subsequent polls.

### PostgreSQL Backend Configuration

| Env Var                   | Type                                   | Description                                                                                                              |
| ------------------------- | -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `POSTGRES_BACKEND_URL`    | string, required                       | PostgreSQL connection string, for connecting to the database. User must have sufficient permissions to manage the schema. |
| `POSTGRES_BACKEND_SCHEMA` | string, optional, defaults to `public` | Specifies the database schema to scope all operations.                                                                   |

### ClickHouse Backend Configuration

Set `LOGFLARE_SINGLE_TENANT=true` and `CLICKHOUSE_BACKEND_URL` to ingest logs, metrics, and traces into ClickHouse. Unset `GOOGLE_SERVICE_ACCOUNT` and `POSTGRES_BACKEND_URL`. Logflare still requires PostgreSQL for application data. Search and alerts in the UI are not yet supported for this backend.

Create the ClickHouse database before starting Logflare. Logflare creates the tables in that database and checks that the ClickHouse user has `CREATE TABLE`, `ALTER TABLE`, `INSERT`, `SELECT`, `DROP TABLE`, `CREATE VIEW`, and `DROP VIEW` privileges.

| Variable | Default | Description |
| --- | --- | --- |
| `CLICKHOUSE_BACKEND_URL` | Required for ClickHouse | HTTP or HTTPS URL including the database, for example `http://clickhouse:8123/logflare` without credentials or `https://username:password@clickhouse:8443/logflare` with credentials. If you omit the port, reads and writes use `8123` for HTTP or `8443` for HTTPS. |
| `CLICKHOUSE_BACKEND_POOL_SIZE` | `50` | Size of the default read pool. This does not change ingestion pools. |
| `LOGFLARE_CLICKHOUSE_TABLE_SUFFIX` | `default` | Suffix shared by `otel_logs_default`, `otel_metrics_default`, and `otel_traces_default`. Use 1 to 186 ASCII letters, digits, or underscores. Invalid suffixes prevent startup. |

## Primary Database URL

`DB_URL` configures the primary database with a PostgreSQL connection URI. URI values override corresponding individual settings such as `DB_HOSTNAME`, `DB_PORT`, `DB_USERNAME`, `DB_PASSWORD`, `DB_DATABASE`, and `DB_POOL_SIZE`. Individual settings that are absent from the URI remain in effect.

```text
DB_URL=postgres://logflare:password@database.example.com:5432/logflare?ssl=true&pool_size=10
```

Primary and replica URIs use the same Logflare-specific query parameters: `auth` (`password` or `aws_iam`) and `aws_region`. These parameters are removed before the connection options reach Postgrex. A password in the URI implies password authentication, while an explicit `auth` value can override `DB_AUTH`. `DB_AUTH` and `DB_AWS_REGION` remain defaults when the URI omits those parameters.

An IAM-authenticated primary URL carries a username but no password:

```text
DB_URL=postgres://logflare@my-database.cluster-abc.eu-west-1.rds.amazonaws.com:5432/logflare?auth=aws_iam&aws_region=eu-west-1
```

`auth=aws_iam` cannot be combined with a password in the same URI. `auth=password` can use a password in the URI or inherit `DB_PASSWORD`.

## Database SSL Configuration

Logflare supports secure SSL/TLS connections to its internal database (not the PostgreSQL backend). This is configured using the `DB_SSL` environment variable and certificate files.

### Requirements

To enable SSL for the internal Logflare database:

1. Set `DB_SSL=true` environment variable
2. Provide three certificate files in the working directory on server startup:
   - `db-server-ca.pem` - Server CA certificate
   - `db-client-cert.pem` - Client certificate
   - `db-client-key.pem` - Client private key

All three files must be present for SSL to be enabled.

The default filenames above are resolved relative to the working directory. To
load them from another location (for example a mounted secret volume), override
the paths with environment variables:

- `DB_SSL_CA_CERT_PATH` - defaults to `db-server-ca.pem`
- `DB_SSL_CLIENT_CERT_PATH` - defaults to `db-client-cert.pem`
- `DB_SSL_CLIENT_KEY_PATH` - defaults to `db-client-key.pem`

### Configuration Details

The SSL connection is configured with:

- **Peer verification**: Enabled (`verify: :verify_peer`)
- **TLS version**: TLS 1.2
- **Wildcard support**: Enabled via `public_key.pkix_verify_hostname_match_fun(:https)`

The configuration follows the [Erlang Security Working Group recommendations](https://erlef.github.io/security-wg/secure_coding_and_deployment_hardening/ssl).

## Read Replicas

`LOGFLARE_READ_REPLICAS` is a comma-separated list of PostgreSQL read replicas for selected context-cache and key-value-cache reads. If unset or empty, those reads use the primary database.

Each entry is either a **bare host name or IP literal** or a **connection URI** (`postgres://user:pass@host:port/database?ssl=true&pool_size=5`). In both cases, only the parts given override the primary's `DB_*` settings - anything omitted (port, database, credentials, SSL, authentication, ...) is inherited from the primary. Query params: `ssl` (`true`/`false`), `pool_size` (positive integer), `auth` (`password` or `aws_iam`), and `aws_region`.

The `auth` and `aws_region` query parameters are Logflare configuration and are removed before the connection options reach Postgrex. A replica URI containing a password uses password authentication even when the primary uses IAM.

Example: `LOGFLARE_READ_REPLICAS=replica1.example.com,postgres://user:pass@replica2.example.com:5432/logflare`

### AWS IAM database authentication

AWS IAM authentication is supported for both the primary database and read replicas. Logflare generates a fresh token before each connection attempt. The runtime role needs `rds-db:connect` permission for the database user.

Configure the primary with an explicit AWS region:

```
DB_AUTH=aws_iam
DB_AWS_REGION=eu-west-1
```

A replica can inherit IAM authentication from the primary or configure it in its URI. An explicit replica IAM configuration carries a username but no password:

```
LOGFLARE_READ_REPLICAS=postgres://logflare@my-proxy.proxy-abc.eu-west-1.rds.amazonaws.com:5432/logflare?auth=aws_iam&aws_region=eu-west-1
```

Use the AWS-issued database, cluster, reader, or proxy endpoint because the hostname is included in the signed token. Supported credential sources include static `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` values with an optional `AWS_SESSION_TOKEN`, EKS Pod Identity, ECS task roles, and EC2 instance roles.

IAM connections always use peer and hostname verification. `ssl=false` is rejected. RDS Proxy certificates use the system trust store; direct RDS and Aurora connections may require an [RDS CA bundle](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html). Container images install the commercial-region bundle at `/etc/ssl/certs/aws-rds-global-bundle.pem`. Other deployments and AWS partitions can set `RDS_CA_CERT_PATH`; when the bundle is unavailable, Logflare logs a warning and uses the system trust store.

Logflare marks each replica session read-only with `SET default_transaction_read_only = on`. This makes accidental writes fail immediately on logical replicas; physical standbys already enforce read-only operation.

PostgreSQL RDS Proxy [pins sessions that issue `SET`](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/rds-proxy-pinning.html), so each Logflare replica connection keeps one database connection for its lifetime. Size the proxy and database connection limits for that behavior.

## Cache Buster Replication Connection

The cache buster reads changes from a logical replication stream on the publication `logflare_pub`. By default, it opens this stream on the primary database.

RDS Proxy does not support replication connections. When `DB_URL` or `DB_HOSTNAME` points at RDS Proxy, set `LOGFLARE_CACHE_BUSTER_DB_URL` to the cluster writer endpoint. Logflare rejects an RDS Proxy host in this variable.

```
LOGFLARE_CACHE_BUSTER_DB_URL=postgres://logflare@logflare.cluster-abc.eu-west-1.rds.amazonaws.com:5432/logflare?auth=aws_iam&aws_region=eu-west-1&ssl=true
```

The value uses the same format as a `LOGFLARE_READ_REPLICAS` entry. Logflare checks the value at startup. These rules apply:

- The host and port never come from the primary.
- When the URL sets an `auth` parameter or a password, the primary's password and SSL settings do not apply. Primary `DB_SSL` client certificates are not sent to the replication host. Add `ssl=true` for TLS with password authentication. AWS IAM authentication always uses TLS.
- When the URL sets no `auth` parameter and no password, the connection uses the primary's credentials, authentication, and SSL settings.
- An omitted `aws_region` comes from `DB_AWS_REGION`.
- `ssl=true` verifies the server with the system CA certificates and the RDS CA bundle (see `RDS_CA_CERT_PATH`).

Use the cluster writer endpoint, not an instance endpoint, so the connection follows the writer after a failover. The cache buster uses a temporary replication slot, so no slot setup is necessary.

Before you set the variable, make sure that these prerequisites are in place:

1. Set `rds.logical_replication = 1` in the DB cluster parameter group.
2. Run `GRANT rds_replication TO <user>;` on the writer.
3. Make sure that the application can reach the writer endpoint on the network. Access to the proxy alone is not sufficient.

For AWS IAM authentication (`auth=aws_iam`), also do these steps:

1. Turn on IAM database authentication for the cluster.
2. Set `rds.iam_auth_for_replication = 1` in the DB cluster parameter group. This parameter is dynamic, so no reboot is necessary. See [IAM authentication for logical replication connections](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/AuroraPostgreSQL.Replication.Logical.IAM-auth.html).
3. Give the application identity `rds-db:connect` permission on the cluster resource (`arn:aws:rds-db:<region>:<account>:dbuser:cluster-<resource-id>/<user>`). A permission on the proxy resource (`prx-<id>`) does not apply to a direct connection.

## pglogical DDL Replication

`LOGFLARE_PGLOGICAL_REPLICATE_DDL_COMMANDS_SETS` is a comma-separated list of [pglogical](https://github.com/2ndQuadrant/pglogical) replication set names, for example `my_set` or `my_set,other_set`. Each name must be a valid Postgres identifier (letters, digits, underscores; not starting with a digit).

When set to a non-empty value, `mix ecto.migrate` and `mix ecto.rollback` route DDL through `pglogical.replicate_ddl_command/2` instead of running it directly, so schema changes propagate to any replicas subscribed to the given replication sets. If unset or empty, migrations run directly against the primary database, unchanged.

This only affects how Logflare runs its own Ecto migrations at deploy time - it does not change ingestion, query, or read-replica behavior described above. It is intended for self-hosted deployments that use pglogical for logical replication and need DDL changes (not just data) to replicate to subscriber nodes.

As pglogical resets `search_path` while applying replicated DDL, Logflare re-applies the schema configured via `DB_SCHEMA` for the duration of the migration when this setting is enabled.

Example:

```
LOGFLARE_PGLOGICAL_REPLICATE_DDL_COMMANDS_SETS=my_set,my_other_set
```

## Database Encryption

Certain database columns that store sensitive data are encrypted with the `LOGFLARE_DB_ENCRYPTION_KEY` key.
Encryption keys must be Base64 encoded.

Cipher used is AES with a 256-bit key in GCM mode.

If `LOGFLARE_DB_ENCRYPTION_KEY` environment variable is not provided, a default hardcoded encryption key will be used.

### Rolling Encryption Keys

In order to roll encryption keys and migrate existing encrypted data, use the `LOGFLARE_DB_ENCRYPTION_KEY_RETIRED` environment variable.

Steps to perform the migration are:

1. Move the retired encryption key from `LOGFLARE_DB_ENCRYPTION_KEY` to `LOGFLARE_DB_ENCRYPTION_KEY_RETIRED`.
2. Generate a new encryption key and set it to `LOGFLARE_DB_ENCRYPTION_KEY`.
3. Restart or deploy the server with the new environment variables.
4. Upon successful server startup, an `info` log will be emitted that says that an retired encryption key is detected, and the migration will be initiated to transition all data encrypted with the retired key to be encrypted with the new key.
5. Once the migration is complete, the retired encryption key can be safely removed. There will be an `info` log that will be emitted once the migration is complete.

## BigQuery Setup

### Pre-requisites

You will need a Google Cloud project **with billing enabled** in order to proceed.

The requirements for server startup are as follows after creating the project:

- Project ID
- Project number
- A service account key

#### Setting up BigQuery Service Account

To ensure that you have sufficient permissions to insert into your Google Cloud BigQuery, ensure that you have created a service account with either:

- `roles/bigquery.admin`
- for [managed service accounts](#managed-service-accounts)
  - `roles/resourcemanager.projectIamAdmin`
  - `role/iam.serviceAccountCreator`
  - `role/iam.serviceAccountTokenCreator`

We recommend setting the BigQuery Admin role, as it simplifies permissions setup.

#### Obtaining the BigQuery Service Account Key

In order for Logflare to connect sources to their relevant BigQuery tables, we would need to have a service account key that can sign the JWTs needed to authenticate with the Google Cloud APIs.

To obtain the BigQuery service account key after creating it, navigate to IAM > Service Accounts in the web console and click on the "Manage Keys" action option.

![Service Account List Manage Keys Action](./service-account-mange-keys.png)

Thereafter, click on "Add Key" to create a new key. The key will be in a JSON format. Store this key securely on your host machine.

![Add Key Button](add-key.png)

You can also obtain the key via the `gcloud` CLI by following the [official documentation](https://cloud.google.com/iam/docs/keys-create-delete).

#### Providing the Service Account Key

By default Logflare reads the service account key from a `gcloud.json` file in
the working directory on server startup. You can supply the key in two other
ways instead:

- `GOOGLE_APPLICATION_CREDENTIALS` - path to the service account key file.
  Defaults to `gcloud.json`. Use this to load the key from a different location,
  such as a mounted secret volume.
- `GOOGLE_APPLICATION_CREDENTIALS_JSON` - the service account key JSON provided
  inline as an environment variable. When set (and non-empty), it takes
  precedence over the file, so no file needs to be mounted. Useful for
  environments where secrets are injected as environment variables.

## Deployment with Docker Compose

Using docker compose is the **recommended method** for self-hosting.

1. Create the `docker-compose.yml`

```yaml
services:
  db:
    image: postgres:15-alpine
    environment:
      POSTGRES_PASSWORD: postgres
      POSTGRES_USER: postgres
      POSTGRES_DATABASE: logflare_docker
    ports:
      - "5432:5432"
    volumes:
      - ./priv/wal.sql:/docker-entrypoint-initdb.d/wal.sql
      - pg-data:/var/lib/postgresql/data
  logflare:
    image: supabase/logflare:1.0.1
    ports:
      - "4000:4000"
    hostname: 127.0.0.1
    environment:
      - DB_DATABASE=logflare_docker
      - DB_HOSTNAME=db
      - DB_PORT=5432
      - DB_PASSWORD=postgres
      - DB_USERNAME=postgres
      - DB_SSL=true # Optional: enable SSL for internal database
      - LOGFLARE_SINGLE_TENANT=true
      - LOGFLARE_API_KEY=my-cool-api-key

      # Required for BigQuery backend
      - GOOGLE_DATASET_ID_APPEND=_your_env
      - GOOGLE_PROJECT_ID=logflare-docker-example
      - GOOGLE_PROJECT_NUMBER=123123123213

      # Required for Postgres backend
      - POSTGRES_BACKEND_URL=postgresql://user:pass@host:port/db
      - POSTGRES_BACKEND_SCHEMA=my_schema
    volumes:
      - type: bind
        source: ${PWD}/.env
        target: /tmp/.secrets.env
        read_only: true
      - type: bind
        source: ${PWD}/gcloud.json
        target: /opt/app/rel/logflare/bin/gcloud.json
        read_only: true
      # Optional: SSL certificate files for internal database
      - type: bind
        source: ${PWD}/db-server-ca.pem
        target: /opt/app/rel/logflare/bin/db-server-ca.pem
        read_only: true
      - type: bind
        source: ${PWD}/db-client-cert.pem
        target: /opt/app/rel/logflare/bin/db-client-cert.pem
        read_only: true
      - type: bind
        source: ${PWD}/db-client-key.pem
        target: /opt/app/rel/logflare/bin/db-client-key.pem
        read_only: true
    depends_on:
      - db
```

2. Using the Service Account key that you had obtained under [the pre-requisites section](#pre-requisites), move and rename the JSON file to `gcloud.json` in your working directory.

The directory structure should be as follows:

```
\
|- gcloud.json
|- docker-compose.yml
```

4. Run `docker-compose up -d` and visit http://localhost:4000

### Using an `.env` file

You can optionally use a `.env` file to manage your environments. You can base the file contents on this [reference file](https://github.com/Logflare/logflare/blob/master/.docker.env)

:::note
You cannot have comments in the env file as we load it at startup via `xargs`.
:::

```yaml
# ... the rest is the same
volumes:
  # add in this bind bound. If you have a different name or location, update the source
  - type: bind
    source: ${PWD}/.env
    target: /tmp/.secrets.env
    read_only: true
```

The directory structure will now be as follows:

```
\
|- gcloud.json
|- .env
|- docker-compose.yml
```

## Protecting the User Interface

When self-hosting, it is advised to protect the user interface with minimally basic HTTP authentication. How this is achieved is left to the self-hoster.

When applying such authentication rules, we recommend requiring all routes to be authenticated except for the following paths, as illustrated using glob patterns:

```text
/api/**/*
/logs/**/*
```

the `/logs` path is for legacy reasons and is mostly for compatibility with older Logflare libraries.

## OpenTelemetry

To deploy OpenTelemetry to Cloudflare + GCP successfully, the following need to be accomplished:

1. Expose instance group named port 50051 (or whatever it is set on the server.)
2. Set load balancer to send `otel.logflare.app:443` to the above named port on the designated backend. Backend must be set to HTTP/2 protocol.
3. Between instances and load balancer, connections need to be TLS encrypted. Can be self-signed, e.g. `openssl req -x509 -newkey rsa:2048 -keyout cert.key -out cert.pem -days 3650 -nodes -subj "/CN=<your-domain>"`. No CA cert needs to be used when self-signing, can use public certs.
4. Between CF and GCP, connections should have Full SSL (optionally strict). Generate an origin cert on CF and use it on the load balancer. SSL is terminated at the load balancer.
5. Connecting client should not need an SSL cert to connect (unless you want to encrypt the traffic between client and instance)

### OTel Troubleshooting

1. I'm getting GRPC status 14 with `upstream connect error` with an TLS wrong version number error.

   ```
   upstream connect error or disconnect/reset before headers. reset reason: remote connection failure, transport failure reason: TLS_error:|268435703:SSL routines:OPENSSL_internal:WRONG_VERSION_NUMBER:TLS_error_end
   ```

   It is due to a faulty or non-existent self-signed certificate on the instance. Regenerate the self-signed certificate.

2. I'm getting gRPC status 14 with a timeout error. Initial request works but streaming errors out.

   Backend protocol must be set to HTTP/2 and self-signed certs must be put on the instance.
