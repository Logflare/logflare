---
sidebar_position: 4
---

# Querying

To run adhoc queries for exploratory analysis, use the Querying or Search functionality. The use case for this differs from other features that Logflare offers:

- For periodic query-based checks and data push integrations, use the Alerting functionality.
- For building GET APIs for downstream programmatic consumption and data pull integrations, use the Endpoints functionality

:::info

Ad hoc SQL through the Management API (`/api/query`) requires a `private` access token. The `query` scope is for querying saved Logflare Endpoints and does not grant access to `/api/query`. An `ingest` token cannot be used for querying.
:::


## Via Management API

Sources can be queried through SQL using our management API.

The following query parameters are available:

- `?sql=` (string): the SQL query string. 
- `?backend_id=` (integer): optional backend to execute against. When provided, the backend type determines the SQL language.
- `?bq_sql=`, `?ch_sql=`, `?pg_sql=` (string): deprecated language-specific SQL parameters. They remain supported for backwards compatibility, but new integrations should use `?sql=`. Takes precedence over SQL language determined from `backend_id`.

If `backend_id` is omitted, `?sql=` and `?bq_sql=` run against the default backend using BigQuery SQL. On self-hosted deployments that store logs in PostgreSQL without Supabase mode, `?sql=` runs as PostgreSQL SQL instead. Deprecated `?ch_sql=` and `?pg_sql=` requests without `backend_id` run on the account's first ClickHouse or PostgreSQL backend. For new PostgreSQL or ClickHouse queries, pass the SQL string using `sql` and include the `backend_id`.

Each backend runs only its own SQL language: BigQuery SQL on BigQuery, ClickHouse SQL on ClickHouse, and PostgreSQL SQL on PostgreSQL. An ad hoc query through this API in any other language returns a `400` error, for example `?bq_sql=` with a ClickHouse `backend_id`, or `?ch_sql=` on an account without a ClickHouse backend. Self-hosted Supabase deployments that store logs in PostgreSQL also accept BigQuery SQL on that backend and translate it to PostgreSQL before it runs. Saved endpoints follow the same rule, but respond with HTTP `200` and put the error message in the `error` field of the response body.

```
# Endpoint
GET https://api.logflare.app/api/query?sql=...

# With a query
GET https://api.logflare.app/api/query?sql=select id, event_message, datetime(timestamp) as timestamp from `my_source` where timestamp > '2024-01-01'
```

## Caveats and Limitations

The following caveats apply when querying this management API route:

- Due to the partitioning that Logflare performs, queries must have a `WHERE` filter over the `timestamp` field at all times.
- A hard maximum of 1000 rows will be returned for the BigQuery backend.
