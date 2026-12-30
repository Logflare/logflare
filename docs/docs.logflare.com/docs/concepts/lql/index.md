---
sidebar_position: 3
---

# Logflare Query Language (LQL)

The Logflare Query Language (LQL) is used within Logflare to power filtering capabilities for historical search and realtime streams.

The quick reference for LQL can be accessed within the dashboard through the **LQL** button at the source navigation bar.

![LQL Quick Reference](./lql-reference.png)

#### Event Message Filtering

Any string not matching a supported operator will search against the log event message. Some strings may need to be wrapped in double quotes. By default, all LQL statements are case sensitive.

| Field   | Filter                         | Syntax                          | Example                                           |
| ------- | ------------------------------ | ------------------------------- | ------------------------------------------------- |
| Message | match exact string             | word                            | `error`                                           |
| Message | match exact string with spaces | double quoted string            | `"staging error"`                                 |
| Message | match, regex                   | regex string                    | `~server\_\d`                                     |
| Message | match regex with spaces        | double quoted regex string      | `~"log message \d\d"`                             |
| Message | match regex, case insensitive  | regex string with `(?i)` prefix | `~(?i)server\_\d` <br/> `~"(?i)log message \d\d"` |
| Message | match regex with double quotes | regex string with symbol        | `~some\"value` <br/> `~"msg with \" spaces"`      |
| Message | match regex, with OR           | regex string with symbol        | <code>~"jpg$&#124;jpeg$&#124;png$"</code>         |

#### Metadata Filtering

You can use data in metadata fields to limit your search. Reference your schema for supported fields.

| Field    | Filter                                  | Syntax                                                                      | Example                                                                                                           |
| -------- | --------------------------------------- | --------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| Metadata | exact match                             | `path:value`                                                                | `m.response.status_code:500`                                                                                      |
| Metadata | match float, integer or datetime values | `path:>=value` <br/> `path:>value` <br/> `path:<=value` <br/> `path:<value` | `m.response.status_code:>300` <br/> `m.response.status_code:<=400` <br/> `m.user.created_at:>2019-07-01T00:15:00` <br/> `m.user.created_at:>=2026-03-17T14:47:02.000Z` <br/> `m.user.created_at:>=2026-03-17T14:47:02+02:00` <br/> `m.user.created_at:>=1710683222000` |
| Metadata | match regex                             | `path:~regex`                                                               | `m.browser:~"Firefox 5\d"`                                                                                        |
| Metadata | match regex or                          | <code>path:~"value1&#124;value2&#124;value3"</code>                         | <code>m.url:~"jpg$&#124;jpeg$&#124;png$"</code>                                                                   |
| Metadata | match array includes                    | `path:@>value`                                                              | `m.user.roles:@>"new" subscriber"`                                                                                |
| Metadata | match array includes regex              | `path:@>~value`                                                             | `m.user.roles:@>~new`<br />`m.user.roles:@>~"new subscriber"`                                                     |
| Metadata | match does NOT include                  | `-path:value`                                                               | `-m.user.company:"My Company"`                                                                                    |
| Metadata | match boolean                           | `path:true` <br/> `path:false`                                              | `m.door_open:true`                                                                                                |
| Metadata | match NULL                              | `path:NULL`                                                                 | `m.user.plan:NULL`                                                                                                |

#### Timestamp Filtering

Timestamps are not available when live search is active.

Timestamps will be automatically converted to UTC if Logflare is set to display local time.

| Field     | Filter                         | Example                                                         |
| --------- | ------------------------------ | --------------------------------------------------------------- |
| Timestamp | today, yesterday               | `t:today` <br/> `t:yesterday`                                   |
| Timestamp | last X time periods            | `t:last@100hours` <br/> `t:last@7days` <br/> `t:last@30minutes` |
| Timestamp | this calendar time period      | `t:this@week` <br/> `t:this@day` <br/> `t:this@month`           |
| Timestamp | date range                     | `t:2022-04-{07..09}`                                            |
| Timestamp | datetime range                 | `t:2022-04-{07..09}T00:{00..40}:00`                             |
| Timestamp | datetime range with subseconds | `t:2022-04-{07..09}T00:{00..40}:00.{001..314}`                  |
| Timestamp | UTC ISO 8601 datetime          | `t:>2026-03-17T14:47:02.000Z`                                   |
| Timestamp | offset ISO 8601 datetime       | `t:>2026-03-17T14:47:02+02:00` <br/> `t:<2026-03-17T14:47:02-02:00` |
| Timestamp | Unix timestamp                 | `t:1710683222..1710684222` <br/> `t:1710683222000..1710684222000` <br/> `t:1710683222000000` _(microseconds are truncated to milliseconds; only 10, 13, and 16 digit Unix timestamps are accepted)_ |

For `last@` filters, days match the equivalent number of hours: `t:last@1day`
matches `t:last@24hours`.
Both round the start down to the hour and end at the current time. For example,
at 14:37 UTC, `t:last@1day` starts at 14:00 UTC yesterday.
Use `t:yesterday` for the previous calendar day or `t:this@day` for today so far.

#### Chart Aggregations

Chart aggregations rules will display the aggregated trends in the chart. Chart rules use the special prefix `c`

| Field | Aggregation                 | Example            |
| ----- | --------------------------- | ------------------ |
| c     | `count`                     | `c:count(*)`       |
| c     | `countd` _(count distinct)_ | `c:countd(*)`      |
| c     | `avg`                       | `c:avg(m.latency)` |
| c     | `sum`                       | `c:sum(m.latency)` |
| c     | `max`                       | `c:max(m.latency)` |
| c     | `p50`                       | `c:p50(m.latency)` |
| c     | `p95`                       | `c:p95(m.latency)` |
| c     | `p99`                       | `c:p99(m.latency)` |

Combine multiple aggregates in the LQL query to compare them as separate lines in one chart:

```text
c:p50(m.latency) c:p95(m.latency) c:p99(m.latency) c:group_by(t::minute)
```

For multiple functions on the same field a shorterhand syntax is available:

```text
c:{max,p95,p99}(m.response_bytes)
```

This is equivalent to `c:max(m.response_bytes) c:p95(m.response_bytes) c:p99(m.response_bytes)`.

You can also combine different functions or numeric fields, for example:

```text
c:avg(m.latency) c:sum(m.response_bytes) c:group_by(t::minute)
```

All aggregates share the same chart period and filters.

#### AI-assisted search

AI assist can turn a natural-language request into an LQL query and run the search.
Enter a request in the query field and click the AI Assist button (or press **Ctrl+Enter**/**⌘+Enter**).
The generated LQL replaces the request in the editor so you can review or refine it.

![An LQL query generated with AI Assist](./ai-assisted-search.png)

AI assist is available on paid plans.

To generate the query, Logflare sends your request and the source schema field names and types
to the AI model provider. Logflare does not send event messages or query results to the provider.

## Beyond LQL

Should you need to more powerful operators and aggregation capabilities, you can drop down to your backend querying engine.

- [Querying in BigQuery](/backends/bigquery#querying-in-bigquery)
