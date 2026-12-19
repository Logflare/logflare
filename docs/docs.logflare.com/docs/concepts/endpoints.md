---
sidebar_position: 5
---

# Endpoints

Logflare Endpoints creates GET HTTP API endpoints that executes a SQL query and returns the results as a JSON response.

:::note
This feature is in Alpha stage and is only available for private preview.
:::

## API Endpoints

There are two ways to query a Logflare Endpoint, via the Endpoint UUID or via the endpoint's name:

```
GET  https://api.logflare.app/api/endpoints/query/9dd9a6f6-8e9b-4fa4-b682-4f2f5cd99da3
POST  https://api.logflare.app/api/endpoints/query/9dd9a6f6-8e9b-4fa4-b682-4f2f5cd99da3

# requires authentication
GET  https://api.logflare.app/api/endpoints/query/my.custom.endpoint
POST  https://api.logflare.app/api/endpoints/query/my.custom.endpoint
```

Querying by name requires authentication to be enabled and for a valid access token to be provided.

OpenAPI documentation for querying Logflare Endpoints can be found [here](https://logflare.app/swaggerui#/Public).

## Crafting a Query

Queries will be passed to the underlying backend to perform the querying.

An endpoint's query language must be one its backend can run: BigQuery SQL on BigQuery, ClickHouse SQL on ClickHouse, and PostgreSQL SQL on PostgreSQL. Self-hosted Supabase deployments that store logs in PostgreSQL also accept BigQuery SQL there. Creating or updating an endpoint with a `language` its `backend_id` cannot run returns a validation error. When `language` is omitted, it is set from the selected backend.

### SQL parsing limits

SQL parsed by Logflare, including sandbox queries and internally converted ClickHouse SQL,
uses the following limits before the query reaches the database:

| Budget | Limit |
| --- | --- |
| SQL text | 1 MiB (1,048,576 bytes) |
| Significant SQL tokens | 20,000; whitespace and comments do not count |
| Serialized internal AST JSON | 16 MiB (16,777,216 bytes), bounded while writing |
| Internal AST JSON nesting | serde_json's 128-level recursion budget: at most 127 nested objects/arrays, including the outer statement array |

A token, AST size, or nesting violation returns a `Query is too complex to parse`
error identifying the exceeded budget. An oversized SQL string returns `Query is too
large to parse`. AST nesting is not the same as SQL parenthesis nesting or the number
of UNIONs. Reduce the query's expression nesting or split an oversized query into
smaller queries when a limit is exceeded. These are parser resource limits, not
limits on the rows returned by a query.

### Parameters

Queries can contain parameters, which are declared with the `@` prefix. Matching query parameters are then interpolated into the query. Query parameters are decoded and interpolated as the decoded data type.

For example, given the following query:

```sql
select id, event_message, timestamp, metadata from logs
where logs.name = @name and logs.age > @min_age
```

```text
?name=John+Doe&min_age=13&country=US
```

The resulting executed query for the HTTP request will be as follows:

```sql
select id, event_message, timestamp, metadata from logs
where logs.name = "John Doe" and logs.age > 13
```

Parameters that do not match any that are declared in the SQL template will be ignored.

### Query Sandboxing

You can create sandboxed queries by using a CTE within the query. It allows the Endpoint consumer to provide a custom SQL query through the `sql=` query parameter.

:::note
Sandboxed queries are supported for BigQuery and ClickHouse backends. PostgreSQL backends do not currently support this feature.

ClickHouse consumer overrides must use ClickHouse SQL (or LQL) and can only read unqualified CTEs in scope, including in joins and subqueries. `IN` predicates and their function forms, such as `in()` and `notIn()`, accept literal values, declared value parameters, a single unqualified CTE in scope, or a subquery over exposed CTEs. `ARRAY JOIN` accepts column references and allowlisted expression functions such as `mapKeys()`, not table functions.

Consumer SQL cannot call table functions and can call only allowlisted expression functions, such as `count`, `groupArrayIf`, `lagInFrame`, `startsWith`, `JSONExtractRaw`, and `toUInt16OrZero`. Both `INTERVAL 1 DAY` and interval constructors such as `toIntervalDay(1)` and `toInterval(1, 'day')` are supported. Consumer queries can also use `CURRENT_TIMESTAMP` with or without parentheses, or `timestamp(value)` with a date or date-time value. Put any other required operations in the saved endpoint SQL and expose their results through a CTE.

For `arrayReduce`, pass a supported aggregate name as a string literal, such as `arrayReduce('sum', values)`. For `quantile` and `quantileExact`, you can pass one decimal percentile from 0 to 1, such as `arrayReduce('quantile(0.9)', values)`. Computed names and other embedded aggregate parameters or expressions are not supported in consumer SQL.

For `JSONExtract` and `JSONExtractKeysAndValues`, pass the return type as the last argument, as a string literal, such as `JSONExtract(event_message, 'duration', 'Nullable(Int64)')` or `JSONExtractKeysAndValues(event_message, 'String')`. Supported types include scalars such as `String`, `Int64`, and `Float64`, and bounded `Array`, scalar `Nullable`, unnamed `Tuple`, and `Map(String, …)` types. Computed types and parameter placeholders in the return-type position are not supported.

When upgrading from 1.56.0, check both the endpoint's CTEs and consumer overrides. Logflare applies these quoting rules to the merged ClickHouse query:

- Quote identifiers (including aliases) with backticks or double quotes, not single quotes. An identifier cannot contain a backslash, a NUL byte, or its quote delimiter.
- Use ordinary single-quoted string literals without backslashes, NUL bytes, or consecutive apostrophes in the value. This also applies to enum and set labels and to strings generated from LQL filters. For example, use `[0-9]+` instead of `\d+` in a regular expression.
- Use ordinary timezone names such as `UTC` or `America/New_York` in `DateTime64`. Custom type modifiers are not supported.
:::

For example, this sandboxed query creates a temporary result called `errors`, which limits the results to containing the `"ERROR"` string as well as being before the year `2020` .

```sql
with errors (
    select event_message as err, count(id) as count as msg
    from my_source_name
    where regexp_contains(event_message, "ERROR") and timestamp >= "2020-01-01"
    group by event_message
    order by count desc
) select err from errors

```

If no `sql=` query parameter is provided, the default SQL query `select err from errors` is executed.

The Endpoint consumer can pass in the following query parameter to query across the sandboxed result.

```text
?sql=select err from errors where regexp_contains(err, "my_error")
```

Should large SQL queries need to be executed, the SQL query string can be placed in the GET JSON body. Logflare will read the body and use the `sql` field in the body payload. This will only occur if **no `?sql=` query parameter is present in the request's query parameters**. This behaviour does not extend to other declared parameters (such as `@my_param`), and only applies to the special `sql` query parameter for sandboxed endpoints.

### ClickHouse filesystem cache policy

Anyone who can edit a ClickHouse endpoint can configure its **Filesystem cache policy**
in the endpoint editor. This policy uses the endpoint's existing time parameters;
callers do not send an additional cache-control flag.

1. Enable **Avoid populating cache for large time windows**.
2. Select distinct start and end parameters declared in the endpoint SQL.
3. Choose ISO 8601 (including a timezone), Unix seconds, or Unix milliseconds.
4. Set a positive threshold in seconds, minutes, hours, or days.

When the requested window is **strictly greater** than the threshold, Logflare adds
`read_from_filesystem_cache_if_exists_otherwise_bypass_cache = 1` to the final query.
ClickHouse can read existing filesystem-cache entries but will not populate that
cache on misses. Shorter or equal windows leave existing cache settings unchanged.
Fixed backend/endpoint settings take precedence over this derived hint.

The endpoint author must ensure the selected parameters actually bound the SQL's
time range, including any sandboxed query. This is a performance hint, not a
security limit. If either boundary is absent, null, or an empty string, no cache
hint is derived.
This does not supply missing SQL parameters or change the backend's parameter
requirements. Supplied invalid timestamps and reversed ranges return an HTTP 400
query error describing the invalid window. Unix timestamps must be integers;
ISO 8601 timestamps must include a timezone. The editor's test panel labels the
resolved window and derived behavior; fixed query policy can override the hint.
The transformed-query preview includes the effective backend class and
endpoint-enforced settings, using the same precedence as execution.

The configuration is versioned with the endpoint SQL. Historical versions retain
their own policy, and versions created before this feature have it disabled.
Editing the policy invalidates the current endpoint's result caches. Historical
versions continue using their own policy during cache refresh. Changing an endpoint
to a non-ClickHouse backend clears its existing filesystem-cache policy. Supplying
a new or changed policy for a non-ClickHouse endpoint returns a validation error.

The management API also accepts a nullable `filesystem_cache_policy` object:

```json
{
  "filesystem_cache_policy": {
    "start_param": "from",
    "end_param": "to",
    "timestamp_format": "iso8601",
    "bypass_fill_above_seconds": 86400
  }
}
```

Use `null` to disable the policy. Supported formats are `iso8601`, `unix_seconds`,
and `unix_milliseconds`. This controls ClickHouse's filesystem cache, **not**
Logflare's endpoint result cache: a result-cache hit does not execute ClickHouse.

## Testing an Endpoint

Use **Test your endpoint** to run the current SQL and parameter values before saving
changes. For sandboxable endpoints, you can also supply a sandbox SQL or LQL query.
Test runs bypass Logflare's endpoint result cache.

After a successful PostgreSQL or ClickHouse test, select **Query plan** to load an
EXPLAIN plan on demand. The plan uses the test query and parameters. ClickHouse
plans retain the effective read-cluster route and enforce the selected query class,
endpoint resource limits, and filesystem-cache settings. Loading a plan runs a
separate EXPLAIN statement; it does not replace the displayed query results.

For BigQuery, select **Execution details** to inspect the completed test job's
statistics, execution stages, and timeline when available. Details are loaded only
when you select the tab. If a plan or job-details request fails, the test results
remain available in **Results**.

## HTTP Response

The result of the query will be returned on the `result` key of the response payload.

```
{
    "result": [{err: "my erorr message"}]
}
```

## Cache

Endpoint execution also caches user settings and backend lookups independently of
query results. Disabling result caching does not disable these metadata caches.
Metadata cache misses read the primary database, and application changes invalidate
local metadata after their transaction commits. Other nodes and external database
changes converge through WAL invalidation; this is not a guarantee of immediate
cluster-wide visibility. Transactions bypass shared metadata snapshots. Backend
query-class policy saves also multicast metadata evictions to peer nodes; this
remains best effort and does not provide an immediate cluster-wide barrier.

All endpoint queries by default are set to cache results for 3,600 seconds. The first API request that hits Logflare will create and set the results of the cache for the configured cache duration. Caching is recommended to keep querying costs down while ensuring the fastest possible return of results to the end user.

To disable the cache, set the cache duration to `0`. The management API also accepts an explicit `null` for `cache_duration_seconds` to disable caching. To prevent stale data while keeping the cache warm, use proactive requerying.

If an existing endpoint has a `null` cache duration or refresh interval, leaving that field blank in the dashboard preserves the setting. Blank fields on a new endpoint still use the defaults.

Caching is performed on a query parameter basis. As such, if there are three API requests sent to an endpoint, `?path=123`, `?path=223`, and `?other=value`, this will result in 3 different caches being created.

When querying a specific endpoint version with `LF-ENDPOINT-VERSION`, the version number also partitions the cache. A request for the current endpoint and a request for version `1` use separate caches even when the query parameters match.

ClickHouse scheduling classes do not partition successful result caches. Operators can apply [query-class policy](../self-hosting/clickhouse-query-policy.md) on cache misses and refreshes without changing query results. Current operator-enforced endpoint limits also apply to historical versions.

Queries that do not reference another endpoint or alert skip loading those full query catalogs. Queries with table references use a compact name index cached for up to two minutes; its initial fill can still require a database read. Matching named queries retain the existing expansion behavior, including precedence over same-named sources.

If Logflare cannot recover from a result cache being replaced during a query,
the endpoint query API returns HTTP `503 Service Unavailable` with
`"code": "CACHE_REPLACED"` and `Retry-After: 5`. Wait five seconds before retrying.
This applies to all cached endpoint queries, not just ClickHouse quarantine
requests, and replaces the previous generic HTTP 200 error for this condition.

### Proactive Requerying

Logflare endpoints can be proactively requeried to ensure that the cache does not become stale throughout the cache lifetime.

When configured with a positive interval in seconds, the cache will be automatically updated at that interval, performing only one query to update the cached data. Set Proactive Re-querying to `0` to disable cache warming. The management API also accepts an explicit `null` for `proactive_requerying_seconds`. With a non-positive or `null` interval, no background queries are scheduled; cached results are reused until the cache expires, and the next request runs the query again.

## Query Tagging with Labels

Endpoints support query labeling for tracking and monitoring in the backend. Labels are configured as a comma-separated allowlist and can reference parameters (`@my_param`), values provided in the `LF-ENDPOINT-LABELS` request header, or static values.

Logflare also adds a reserved `endpoint_version` label automatically for endpoint executions that use `LF-ENDPOINT-VERSION`. For example, `LF-ENDPOINT-VERSION: 1` produces `endpoint_version=1`. This label is used for query execution logging and overrides any caller-provided label with the same key. Requests without `LF-ENDPOINT-VERSION` do not include an `endpoint_version` label.

### Configuration Format

```text
static_key=static_value,param_key=@param_name,header_only_key
```

### Label Sources (by precedence)

1. **Query parameters** - `@param_name` references take values from URL parameters
2. **Request headers** - `LF-ENDPOINT-LABELS: key=value,key2=value2`
3. **Static values** - Fixed values in the configuration

For each `key=value` pair, the first `=` separates the key from the value. Additional `=` characters are part of the value. Commas still separate pairs.

### Example

**Configuration:** `user_id=@user_id,environment=production,session_id`

**Request:**

```bash
GET /api/endpoints/query/my-endpoint?user_id=123
LF-ENDPOINT-LABELS: session_id=abc123,ignored=xyz
```

**Resulting labels:**

```json
{
  "user_id": "123",
  "environment": "production",
  "session_id": "abc123"
}
```

Only allowlisted labels are processed. Query parameters override header values for the same key.

## Querying a Specific Endpoint Version

Endpoints can be queried at a previous version by passing the `LF-ENDPOINT-VERSION` request header with the version number.

```bash
curl "https://api.logflare.app/api/endpoints/query/my-endpoint" \
  -H 'X-API-KEY: YOUR-ACCESS-TOKEN' \
  -H 'LF-ENDPOINT-VERSION: 1' \
  -H 'Content-Type: application/json; charset=utf-8'
```

If the header is omitted the current endpoint definition is used. If the requested version does not exist for the resolved endpoint the response contains `version not found`.

Saved source mappings identify sources by token, including in historical endpoint versions. If a referenced source no longer exists, the request returns HTTP 400 with `can't find source <name>` instead of resolving a different source with the same name.

If a required query catalog cannot be loaded because the database is unavailable, the request returns HTTP 503 with a `Retry-After: 5` header. Failed catalog loads are not cached, so a subsequent request retries the load.

The current endpoint's sandboxing setting applies to every version. When sandboxing is disabled, requests containing non-empty `sql` or `lql` overrides return HTTP 400.

Versioned endpoint requests are tagged in query execution logs. For example, `LF-ENDPOINT-VERSION: 1` produces `endpoint_version=1`. See [Query tagging with labels](#query-tagging-with-labels) for more details on labels.

## Subquery Expansion with Other Endpoints

Logflare endpoints support subquery expansion, allowing you to reference and query data from other endpoints within your SQL queries. This enables powerful data composition and cross-endpoint analysis.

To reference another endpoint in your query, use the endpoint or alert's name as the table reference:

```sql
-- my-base-endpoint
select my_field, count(id) as counts from `my-source`
where my_data > @value
group by my_field

```

```sql
-- final endpoint
select my_field, counts from `my-endpoint`
```

The underlying base endpoint reference will get expanded at runtime to a subquery. Any endpoint parameters referenced using `@` will be extended to the parent endpoint as well.

In this case, the `@value` parameter will be required by the final endpoint as well.

## Managed by Infrastructure as Code

An infrastructure as code (IaC) tool can manage an endpoint. The web UI then locks the endpoint. See [Managed Resources](./managed-resources.md).

## Security

Endpoints are unsecure by default. However, you can generate [access tokens](/concepts/access-tokens) to secure the API endpoints.

## PII Redaction

Logflare endpoints support automatic redaction of personally identifiable information (PII) from query results to help protect sensitive data. When enabled, the PII redaction feature will automatically replace IP addresses in query result values with "REDACTED".

PII redaction can be enabled when checking the "Redact PII from query results" checkbox when configuring the endpoint. Override per request with `LF-ENDPOINT-REDACT-PII: true|false`; if omitted, the endpoint setting is used.

Currently, PII redaction targets:

- IPv4 addresses
- IPv6 addresses

Redaction occurs post-query without affecting performance, only targets string values, and recursively processes nested structures for comprehensive PII protection.

### Example

**With PII redaction enabled:**

```json
{
  "result": [
    {
      "user_id": 123,
      "client_ip": "REDACTED",
      "message": "User connected from REDACTED",
      "metadata": {
        "session_data": {
          "origin_ip": "REDACTED"
        }
      }
    }
  ]
}
```

## Dynamic BigQuery Reservation

Logflare endpoints support dynamically specifying a BigQuery reservation per API request. This allows API callers to direct query execution to a specific BigQuery reservation, enabling cost isolation and workload management.

:::note
This feature only applies to BigQuery-backed endpoints.
:::

### Enabling

Check the **"Enable dynamic BigQuery reservation"** checkbox when configuring the endpoint. When disabled (the default), the `LF-ENDPOINT-BIGQUERY-RESERVATION` header is ignored.

### Usage

Pass the `LF-ENDPOINT-BIGQUERY-RESERVATION` header with the reservation resource path:

```bash
curl "https://api.logflare.app/api/endpoints/query/my-endpoint" \
  -H 'X-API-KEY: YOUR-ACCESS-TOKEN' \
  -H 'LF-ENDPOINT-BIGQUERY-RESERVATION: projects/PROJECT/locations/LOCATION/reservations/RESERVATION' \
  -H 'Content-Type: application/json; charset=utf-8'
```

### Additional BigQuery Projects

If the reservation is in a different GCP project than your primary BigQuery project, you must configure it as an additional BigQuery project under **Account > BigQuery Backend > Additional BigQuery Projects**.

The main Logflare service account must be granted the following IAM roles on the additional project:

- **Project IAM Admin** (`roles/resourcemanager.projectIamAdmin`) — required to set IAM policies for managed service accounts on the additional project
- **BigQuery Admin** (`roles/bigquery.admin`) — required for managed service accounts to execute queries against reservations in the additional project
