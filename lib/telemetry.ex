defmodule Logflare.Telemetry do
  use Supervisor

  import Telemetry.Metrics
  import Logflare.Utils, only: [ets_info: 1]

  import Logflare.Utils.Guards,
    only: [
      is_atom_value: 1,
      is_non_empty_binary: 1,
      is_non_negative_integer: 1,
      is_pos_integer: 1
    ]

  require Logger

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryConnectionSup
  alias Logflare.Cache.CachexOps

  def start_link(arg), do: Supervisor.start_link(__MODULE__, arg, name: __MODULE__)

  context_caches_with_metrics = Logflare.ContextCache.Supervisor.list_caches_with_metrics()

  @caches [
            {Logflare.Logs.LogEvents.Cache, :log_events},
            {Logflare.Logs.RejectedLogEvents, :rejected_log_events},
            {Logflare.PubSubRates.Cache, :pub_sub_rates},
            {Logflare.RecordUsages.Cache, :record_usages}
          ] ++ context_caches_with_metrics

  @process_metrics %{
    memory: %{
      process_attribute: :memory,
      measurement: :size
    },
    message_queue: %{
      process_attribute: :message_queue_len,
      measurement: :length
    }
  }

  @metrics_interval 30_000
  @ch_read_pool_poll_timeout :timer.seconds(5)
  @ch_read_pool_status_event [:logflare, :clickhouse, :read_pool, :pool_status]
  @ch_read_pool_poll_failure_event [:logflare, :clickhouse, :read_pool, :poll_failure]
  @repo_pool_status_event [:logflare, :repo, :pool, :pool_status]
  @max_phash2_range 4_294_967_296

  # Read query duration, with edges at the 28 s and 65 s query-class time caps.
  @ch_query_duration_buckets_ms [
    100,
    250,
    500,
    1_000,
    2_500,
    5_000,
    10_000,
    20_000,
    28_000,
    30_000,
    65_000
  ]

  # Bytes read per query, with edges at the byte caps a query-class policy may set
  # (1 GiB is the built-in quarantine cap).
  @ch_query_read_bytes_buckets [
    1_048_576,
    4_194_304,
    16_777_216,
    67_108_864,
    268_435_456,
    1_073_741_824,
    4_294_967_296,
    10_737_418_240,
    21_474_836_480,
    53_687_091_200,
    107_374_182_400,
    536_870_912_000
  ]

  @ch_read_pool_time_buckets_ms [
    5,
    10,
    25,
    50,
    100,
    250,
    500,
    1_000,
    2_500,
    5_000,
    10_000,
    30_000,
    60_000
  ]

  @ch_read_pool_wait_buckets_us [
    50,
    100,
    250,
    500,
    1_000,
    5_000,
    25_000,
    100_000,
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    30_000_000,
    60_000_000
  ]

  @ch_read_pool_idle_buckets_ms [
    100,
    500,
    1_000,
    2_500,
    5_000,
    7_500,
    9_000,
    10_000,
    11_000,
    12_500,
    15_000,
    30_000,
    60_000,
    300_000
  ]

  @impl true
  def init(_arg) do
    base = System.schedulers_online()

    otel_exporter =
      if Application.get_env(:logflare, :opentelemetry_enabled?) do
        otel_exporter_opts =
          Application.get_all_env(:opentelemetry_exporter)
          |> Keyword.put(:metrics, metrics())
          |> Keyword.put(:resource, resource())
          |> Keyword.update!(:otlp_headers, &Map.new/1)
          # set finch pool to 100 size
          |> Keyword.put(:otlp_concurrent_requests, max(base * 4, 50))
          |> Keyword.put(:spawn_opt, fullsweep_after: 10_000)
          |> Keyword.put(:hibernate_after, 5_000)

        [{OtelMetricExporter, otel_exporter_opts}]
      else
        []
      end

    children =
      [
        {:telemetry_poller, measurements: periodic_measurements(), period: @metrics_interval}
      ] ++ otel_exporter

    Supervisor.init(children, strategy: :one_for_one)
  end

  @spec resource() :: map()
  def resource do
    %{
      name: "Logflare",
      service: service_attributes(System.get_env("LOGFLARE_COMMIT_SHA")),
      node: inspect(Node.self()),
      cluster: Application.get_env(:logflare, :metadata)[:cluster]
    }
  end

  @spec service_attributes(String.t() | nil) :: map()
  def service_attributes(commit_sha) do
    %{
      name: "Logflare",
      version: Application.spec(:logflare, :vsn) |> to_string()
    }
    |> maybe_put_commit(commit_sha)
  end

  @spec maybe_put_commit(map(), String.t() | nil) :: map()
  defp maybe_put_commit(service, commit_sha) when is_non_empty_binary(commit_sha) do
    case String.trim(commit_sha) do
      "" -> service
      commit -> Map.put(service, :commit, commit)
    end
  end

  defp maybe_put_commit(service, _commit_sha), do: service

  defp sample_broadway_processor_message_duration?(
         %{telemetry_span_context: context},
         denominator
       ) do
    :erlang.phash2(context, denominator) == 0
  end

  defp sample_broadway_processor_message_duration?(_metadata, _denominator), do: false

  defp broadway_processor_message_sample_denominator! do
    case Application.fetch_env!(:logflare, :broadway_message_sample_denominator) do
      :disabled ->
        :disabled

      denominator when is_pos_integer(denominator) and denominator <= @max_phash2_range ->
        denominator

      value ->
        raise ArgumentError,
              "LOGFLARE_BROADWAY_MESSAGE_SAMPLE_DENOMINATOR must be 'disabled' or an integer between 1 and #{@max_phash2_range}, got: #{inspect(value)}"
    end
  end

  # Public (not private) so the metric definitions can be validated directly
  # in tests — init/1 only calls this when OpenTelemetry is enabled, which
  # isn't the case in dev/test, so there'd otherwise be no way to exercise it.
  @doc false
  def metrics do
    cache_stats? = CachexOps.stats_enabled?()

    cache_metrics =
      if cache_stats? do
        Enum.flat_map(@caches, fn {_cache, metric} ->
          [
            last_value("cachex.#{metric}.evictions"),
            last_value("cachex.#{metric}.expirations"),
            last_value("cachex.#{metric}.operations"),
            last_value("cachex.#{metric}.hits"),
            last_value("cachex.#{metric}.misses"),
            last_value("cachex.#{metric}.hit_rate"),
            last_value("cachex.#{metric}.miss_rate"),
            last_value("cachex.#{metric}.total_heap_size", unit: {:byte, :megabyte})
          ]
        end)
      else
        []
      end

    phoenix_metrics = [
      distribution("phoenix.endpoint.stop.duration", unit: {:native, :millisecond}),
      distribution("phoenix.router_dispatch.stop.duration", unit: {:native, :millisecond})
    ]

    database_metrics = [
      distribution("logflare.repo.query.total_time",
        unit: {:native, :millisecond},
        tags: [:role],
        tag_values: &repo_query_tags/1
      ),
      # decode_time and queue_time/idle_time can be nil for certain query types
      # (e.g. Oban internal queries that bypass the pool). OtelMetricExporter crashes on
      # round(nil) when converting native time units, detaching the whole event handler.
      # Default nil to 0: semantically correct (nil queue_time = no pool wait).
      distribution("logflare.repo.query.query_time",
        unit: {:native, :millisecond},
        tags: [:role],
        tag_values: &repo_query_tags/1
      ),
      distribution("logflare.repo.query.queue_time",
        measurement: fn m -> m[:queue_time] || 0 end,
        unit: {:native, :millisecond},
        tags: [:role],
        tag_values: &repo_query_tags/1
      ),
      distribution("logflare.repo.query.idle_time",
        measurement: fn m -> m[:idle_time] || 0 end,
        unit: {:native, :millisecond},
        tags: [:role],
        tag_values: &repo_query_tags/1
      ),
      counter("logflare.repo.query.count",
        event_name: [:logflare, :repo, :query],
        tags: [:role, :result],
        tag_values: &repo_query_count_tags/1,
        description: "Ecto queries per role and result (`ok`/`error`)"
      ),
      sum("logflare.repo.checkout_error",
        event_name: [:db_connection, :connection_error],
        measurement: :count,
        tags: [:reason],
        tag_values: &repo_checkout_error_tags/1,
        keep: &repo_checkout_error?/1,
        description:
          "`Logflare.Repo` checkouts that failed before a connection was obtained, tagged with `DBConnection.ConnectionError.reason`. `queue_timeout` means the request was dropped from a saturated pool's queue"
      ),
      last_value("logflare.repo.pool.ready_conn_count",
        event_name: @repo_pool_status_event,
        measurement: :ready_conn_count,
        description:
          "Idle, checked-in connections in the primary `Logflare.Repo` pool on this node, sampled from `DBConnection.get_connection_metrics/1` every #{div(@metrics_interval, 1000)}s. Pools are per node; view per instance"
      ),
      last_value("logflare.repo.pool.checkout_queue_length",
        event_name: @repo_pool_status_event,
        measurement: :checkout_queue_length,
        description:
          "Callers waiting to check out a primary `Logflare.Repo` connection on this node, sampled alongside `ready_conn_count`. A sustained depth means the pool is exhausted"
      ),
      last_value("logflare.repo.pool.pool_size",
        event_name: @repo_pool_status_event,
        measurement: :pool_size,
        description:
          "Configured size of the primary `Logflare.Repo` pool on this node, emitted alongside `ready_conn_count`. `(pool_size - ready_conn_count) / pool_size` is the share of connections not immediately available"
      )
    ]

    vm_metrics = [
      last_value("vm.memory.total", unit: {:byte, :kilobyte}),
      last_value("vm.total_run_queue_lengths.total"),
      last_value("vm.total_run_queue_lengths.cpu"),
      last_value("vm.total_run_queue_lengths.io"),
      last_value("logflare.system.observer.metrics.uptime", unit: :millisecond),
      last_value("logflare.system.observer.metrics.run_queue"),
      last_value("logflare.system.observer.metrics.io_input", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.metrics.io_output", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.metrics.logical_processors"),
      last_value("logflare.system.observer.metrics.logical_processors_online"),
      last_value("logflare.system.observer.metrics.schedulers_online"),
      last_value("logflare.system.observer.metrics.otp_release"),
      last_value("logflare.system.observer.metrics.atom_limit"),
      last_value("logflare.system.observer.metrics.atom_count"),
      last_value("logflare.system.observer.metrics.process_limit"),
      last_value("logflare.system.observer.metrics.process_count"),
      last_value("logflare.system.observer.metrics.port_limit"),
      last_value("logflare.system.observer.metrics.port_count"),
      last_value("logflare.system.observer.metrics.ets_limit"),
      last_value("logflare.system.observer.metrics.ets_count"),
      last_value("logflare.system.observer.metrics.total_active_tasks"),
      last_value("logflare.system.observer.memory.total", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.processes", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.processes_used", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.system", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.atom", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.atom_used", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.binary", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.code", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.ets", unit: {:byte, :kilobyte}),
      last_value("logflare.system.observer.memory.persistent_term", unit: {:byte, :kilobyte}),
      last_value("logflare.system.scheduler.utilization", tags: [:name, :type])
    ]

    broadway_processor_message_metrics =
      case broadway_processor_message_sample_denominator!() do
        :disabled ->
          []

        1 ->
          [
            distribution("broadway.processor.message.stop.duration",
              tags: [:backend_type, :pipeline],
              tag_values: &broadway_tags/1,
              unit: {:native, :millisecond}
            )
          ]

        denominator ->
          [
            distribution("broadway.processor.message.stop.duration",
              tags: [:backend_type, :pipeline],
              tag_values: &broadway_tags/1,
              unit: {:native, :millisecond},
              keep: &sample_broadway_processor_message_duration?(&1, denominator)
            )
          ]
      end

    broadway_metrics =
      [
        distribution("broadway.batcher.stop.duration",
          tags: [:backend_type, :pipeline],
          tag_values: &broadway_tags/1,
          unit: {:native, :millisecond}
        ),
        distribution("broadway.batch_processor.stop.duration",
          tags: [:backend_type, :pipeline],
          tag_values: &broadway_tags/1,
          unit: {:native, :millisecond}
        )
      ] ++
        broadway_processor_message_metrics ++
        [
          distribution("broadway.processor.stop.duration",
            tags: [:backend_type, :pipeline],
            tag_values: &broadway_tags/1,
            unit: {:native, :millisecond}
          )
        ]

    application_metrics = [
      distribution("logflare.goth.fetch.stop.duration",
        unit: {:native, :millisecond}
      ),
      distribution("logflare.logs.processor.ingest.stop.duration",
        tags: [:processor],
        unit: {:native, :millisecond}
      ),
      counter("logflare.total_http_requests",
        measurement: :duration,
        event_name: "bandit.request.stop"
      ),
      sum("logflare.logs.processor.ingest.logs.count",
        tags: [:processor],
        description: "Total raw events ingested by processor"
      ),
      distribution("logflare.logs.processor.ingest.logs.count",
        tags: [:processor],
        description: "Distribution of log request batch sizes ingested by processor"
      ),
      distribution("logflare.backends.pipeline.handle_batch.batch_size",
        tags: [:backend_type, :pipeline],
        reporter_options: batch_size_reporter_opts(),
        description: "Distribution of batch sizes by backend type or internal pipeline"
      ),
      sum("logflare.backends.pipeline.handle_batch.batch_size",
        tags: [:backend_type, :pipeline],
        description: "Sum of batch sizes by backend type or internal pipeline"
      ),
      distribution("logflare.backends.clickhouse.pipeline.handle_batch.batch_size",
        event_name: [:logflare, :backends, :pipeline, :handle_batch],
        measurement: :batch_size,
        tags: [:backend_id, :event_type, :batch_trigger],
        keep: &clickhouse_batch?/1,
        reporter_options: batch_size_reporter_opts(),
        description: "Distribution of ClickHouse batch sizes by backend, event type, and trigger"
      ),
      sum("logflare.backends.clickhouse.pipeline.handle_batch.batch_size",
        event_name: [:logflare, :backends, :pipeline, :handle_batch],
        measurement: :batch_size,
        tags: [:backend_id, :event_type, :batch_trigger],
        keep: &clickhouse_batch?/1,
        description: "Sum of ClickHouse batch sizes by backend, event type, and trigger"
      ),
      distribution("logflare.backends.spool.pipeline.handle_batch.batch_size",
        event_name: [:logflare, :backends, :pipeline, :handle_batch],
        measurement: :batch_size,
        tags: [:pipeline, :batch_trigger],
        keep: &spool_batch?/1,
        reporter_options: batch_size_reporter_opts(),
        description: "Distribution of spool producer/consumer batch sizes by pipeline and trigger"
      ),
      sum("logflare.backends.spool.pipeline.handle_batch.batch_size",
        event_name: [:logflare, :backends, :pipeline, :handle_batch],
        measurement: :batch_size,
        tags: [:pipeline, :batch_trigger],
        keep: &spool_batch?/1,
        description: "Sum of spool producer/consumer batch sizes by pipeline and trigger"
      ),
      distribution("logflare.backends.spool.queue.poll_backoff.backoff_ms",
        reporter_options: [buckets: [100, 200, 400, 800, 1_000]],
        description:
          "Distribution of the spool consumer queue producer's empty-queue poll backoff (ms)"
      ),
      sum("logflare.backends.spool_consumer.dispatch.count",
        event_name: [:logflare, :backends, :spool_consumer, :dispatch],
        measurement: :count,
        description:
          "Total events dispatched from the spool consumer to their destination backends"
      ),
      counter("logflare.cache_buster.to_bust.count", tags: []),
      sum("logflare.logs.ingest_logs.drop_lql",
        event_name: [:logflare, :logs, :ingest_logs, :drop_lql],
        measurement: :count,
        description: "Sum of events dropped (LQL rule match)"
      ),
      sum("logflare.logs.ingest_logs.drop_stale",
        event_name: [:logflare, :logs, :ingest_logs, :drop_stale],
        measurement: :count,
        tags: [:backend_id, :backend_type],
        keep: &backend_scoped_drop?/1,
        description:
          "Sum of events dropped by a backend (timestamp older than its configured max event age)"
      ),
      distribution("logflare.clickhouse.read_pool.checkout.pool_time",
        event_name: [:logflare, :clickhouse, :read_pool, :checkout],
        measurement: :pool_time,
        unit: {:native, :microsecond},
        tags: [:backend_id, :read_cluster],
        reporter_options: [buckets: @ch_read_pool_wait_buckets_us],
        description: "Time spent waiting to check out a ClickHouse read pool connection (µs)"
      ),
      distribution("logflare.clickhouse.read_pool.checkout.idle_time",
        event_name: [:logflare, :clickhouse, :read_pool, :checkout],
        measurement: :idle_time,
        unit: {:native, :millisecond},
        tags: [:backend_id, :read_cluster],
        reporter_options: [buckets: @ch_read_pool_idle_buckets_ms],
        description: "Time a ClickHouse read pool connection sat idle before being checked out"
      ),
      distribution("logflare.clickhouse.read_pool.connection_time",
        event_name: [:logflare, :clickhouse, :read_pool, :checkout],
        measurement: :connection_time,
        unit: {:native, :millisecond},
        tags: [:backend_id, :read_cluster],
        reporter_options: [buckets: @ch_read_pool_time_buckets_ms],
        description:
          "Time spent using a ClickHouse read pool connection for a query (query execution latency, not pool wait)"
      ),
      sum("logflare.clickhouse.read_pool.query_error",
        event_name: [:logflare, :clickhouse, :read_pool, :query_error],
        measurement: :count,
        tags: [:backend_id, :read_cluster, :error_kind],
        description:
          "ClickHouse read queries that resolved to an error, excluding invalid-query (user SQL) errors, counted once per query after any failover retry and tagged with the read cluster that produced the final error. Checkout failures are additionally counted per attempt in `checkout_error`; `connection_error` here covers both failed checkouts and connections lost mid-query"
      ),
      sum("logflare.clickhouse.read_pool.failover",
        event_name: [:logflare, :clickhouse, :read_pool, :failover],
        measurement: :count,
        tags: [:backend_id, :read_cluster, :class],
        description:
          "Read queries that failed over to the default read cluster, tagged with the unhealthy cluster failed over from and the query class"
      ),
      distribution("logflare.clickhouse.query.duration",
        event_name: [:logflare, :clickhouse, :query, :stop],
        measurement: :duration,
        unit: {:native, :millisecond},
        tags: [:backend_id, :class, :read_cluster],
        reporter_options: [buckets: @ch_query_duration_buckets_ms],
        description:
          "ClickHouse read-pool call duration by query class and read cluster; Logflare failover is a separate call, while retries inside the driver are included in the same call"
      ),
      counter("logflare.clickhouse.query.count",
        event_name: [:logflare, :clickhouse, :query, :stop],
        measurement: :count,
        tags: [:backend_id, :class, :read_cluster, :outcome],
        description:
          "ClickHouse read-pool calls by query class, read cluster and client-observed outcome; a socket closure can be a connection_error even when ClickHouse logged a timeout"
      ),
      distribution("logflare.clickhouse.query.read_bytes",
        event_name: [:logflare, :clickhouse, :query, :read],
        measurement: :read_bytes,
        tags: [:backend_id, :class, :read_cluster],
        reporter_options: [buckets: @ch_query_read_bytes_buckets],
        description:
          "Bytes reported by X-ClickHouse-Summary per successful read-pool call, by query class and read cluster; streaming responses can report partial counts"
      ),
      sum("logflare.clickhouse.query.read_bytes.total",
        event_name: [:logflare, :clickhouse, :query, :read],
        measurement: :read_bytes,
        tags: [:backend_id, :class, :read_cluster],
        description:
          "Sum of bytes reported by X-ClickHouse-Summary for successful reads, by query class and read cluster; streaming responses can undercount"
      ),
      sum("logflare.clickhouse.query.read_rows.total",
        event_name: [:logflare, :clickhouse, :query, :read],
        measurement: :read_rows,
        tags: [:backend_id, :class, :read_cluster],
        description:
          "Sum of rows reported by X-ClickHouse-Summary for successful reads, by query class and read cluster; streaming responses can undercount"
      ),
      counter("logflare.clickhouse.read_cluster_override.count",
        event_name: [:logflare, :clickhouse, :read_cluster_override],
        measurement: :count,
        tags: [:backend_id, :final_label, :rule_index],
        description:
          "Endpoint query executions that matched a read routing rule, by the rule's one-based position and the label it selected"
      ),
      sum("logflare.clickhouse.read_pool.connected.count",
        event_name: [:db_connection, :connected],
        measurement: :count,
        tags: [:backend_id, :read_cluster],
        tag_values: &ch_read_pool_connection_tags/1,
        keep: &ch_read_pool_connection_event?/1,
        description:
          "ClickHouse read pool connections established, per backend and read cluster. Only pools started after deploy are counted"
      ),
      sum("logflare.clickhouse.read_pool.disconnected.count",
        event_name: [:db_connection, :disconnected],
        measurement: :count,
        tags: [:backend_id, :read_cluster],
        tag_values: &ch_read_pool_connection_tags/1,
        keep: &ch_read_pool_connection_event?/1,
        description:
          "ClickHouse read pool connections lost or recycled, per backend and read cluster. Paired with `connected`, this is the pool's connection churn rate"
      ),
      sum("logflare.clickhouse.read_pool.checkout_error",
        event_name: [:logflare, :clickhouse, :read_pool, :checkout_error],
        measurement: :count,
        tags: [:backend_id, :read_cluster, :reason],
        description:
          "ClickHouse read pool checkouts that failed before a connection was obtained, counted once per checkout attempt (including attempts masked by a successful failover) and tagged with the read cluster that shed it. `reason` mirrors `DBConnection.ConnectionError.reason`: `:queue_timeout` when the request was dropped from a saturated pool's queue, `:error` for other checkout failures such as the deadline expiring while queued. A `queue_timeout` here also surfaces in `query_error` as `pool_exhausted`; do not sum the two series"
      ),
      last_value("logflare.clickhouse.read_pool.ready_conn_count",
        event_name: @ch_read_pool_status_event,
        measurement: :ready_conn_count,
        tags: [:backend_id, :read_cluster],
        description:
          "Idle, checked-in connections in a ClickHouse read pool on this node, sampled from `DBConnection.get_connection_metrics/1` every #{div(@metrics_interval, 1000)}s. Reads 0 whenever no connection is immediately available: every connection is checked out, or none is established because the pool is still starting or every connection is reconnecting. 0 here with 0 `checkout_queue_length` means no connection is immediately available and no caller is queued, not necessarily full utilization; `connected`/`disconnected` moving at the same time points to connectivity loss rather than saturation. A missing sample means the pool was idle-stopped or the poll failed; `poll_failure` tells the two apart. Only the pool serving new queries is sampled, not one draining after a config change. Pools are per node; view per instance"
      ),
      last_value("logflare.clickhouse.read_pool.checkout_queue_length",
        event_name: @ch_read_pool_status_event,
        measurement: :checkout_queue_length,
        tags: [:backend_id, :read_cluster],
        description:
          "Callers waiting to check out a ClickHouse read pool connection on this node, sampled alongside `ready_conn_count`. Non-zero only while the pool is busy; a sustained depth is a pool stall, and whether `connected`/`disconnected` move at the same time tells reconnect recovery apart from drain"
      ),
      last_value("logflare.clickhouse.read_pool.pool_size",
        event_name: @ch_read_pool_status_event,
        measurement: :pool_size,
        tags: [:backend_id, :read_cluster],
        description:
          "Connection count a ClickHouse read pool on this node was started with, from the backend's `read_pool_size`/`labeled_read_pool_size` for the pool's read cluster at pool start, emitted alongside `ready_conn_count` so the two share a timestamp. This is the running pool's size, not the current config: a config change takes effect here when the pool restarts. `(pool_size - ready_conn_count) / pool_size` is the share of connections not immediately available, an upper bound on utilization because it also counts connections still establishing or reconnecting; read it with `connected`/`disconnected`. It tells a 0 `ready_conn_count` on a 32-connection labeled pool apart from one on a 50-connection default pool"
      ),
      sum("logflare.clickhouse.read_pool.poll_failure",
        event_name: @ch_read_pool_poll_failure_event,
        measurement: :count,
        tags: [:backend_id, :read_cluster, :reason],
        description:
          "ClickHouse read pool status polls that produced no sample, per backend and read cluster. `reason` is `:timeout` when the pool process did not answer within #{div(@ch_read_pool_poll_timeout, 1000)}s and `:unexpected_result` when it answered with a shape this poller does not understand. Each count is a sample missing from `ready_conn_count`/`checkout_queue_length`/`pool_size` because the poll failed, not because the pool was idle-stopped"
      ),
      sum("logflare.clickhouse.insert.result.count",
        event_name: [:logflare, :clickhouse, :insert, :result],
        measurement: :count,
        tags: [:backend_id, :event_type, :async, :result, :error_class],
        description:
          "ClickHouse inserts by outcome, counted once per batch after any HTTP retry. `result` provides the insert error rate numerator and denominator, and `error_class` is `:none` on success"
      ),
      counter("logflare.clickhouse.circuit_breaker.open.count",
        event_name: [:logflare, :clickhouse, :circuit_breaker, :open],
        measurement: :failures,
        tags: [:backend_id, :reason],
        description:
          "Times a backend's ClickHouse insert circuit breaker opened, tagged `:threshold` when the failure count in the window was reached or `:forced` when opened immediately by a TOO_MANY_PARTS response"
      ),
      sum("logflare.logs.ingest_logs.drop_future",
        event_name: [:logflare, :logs, :ingest_logs, :drop_future],
        measurement: :count,
        description: "Sum of events dropped (timestamp more than 1h in the future)"
      ),
      sum("logflare.enrichment_rules.unavailable.count",
        event_name: [:logflare, :enrichment_rules, :unavailable],
        measurement: :count,
        description:
          "Count of events dispatched without enrichment rules because the source's rules could not be loaded from the database"
      ),
      sum("logflare.sources.source_router.dropped.count",
        event_name: [:logflare, :sources, :source_router, :dropped],
        measurement: :count,
        tags: [:reason],
        description:
          "Count of routed copies that could not be handed off, by reason. `:invalid_backend_config` means the primary confirmed an incomplete rule destination. Unavailable destinations may be retried on spool redelivery."
      ),
      sum("logflare.user_monitoring.system_logs.dropped.count",
        event_name: [:logflare, :user_monitoring, :system_logs, :dropped],
        measurement: :count,
        tags: [:reason],
        description:
          "Count of async system log events that the log interceptor dropped. A system log event is an internal Logflare log line copied to a user's system.logs source; logs that users ingest never count here. Tagged `:source_not_started` when the system logs source was down, `:source_unavailable` when its start did not finish in time, or `:source_not_found` when it was deleted"
      ),
      sum("logflare.logs.ingest_logs.rejected",
        event_name: [:logflare, :logs, :ingest_logs, :rejected],
        measurement: :count,
        description: "Sum of events rejected (validation/pipeline error)"
      ),
      counter("logflare.rate_limiter.rejected",
        description: "Rate limited API hits"
      ),
      counter("logflare.ingest.requests.buffer_full",
        event_name: [:logflare, :ingest, :requests, :buffer_full],
        measurement: :count,
        description:
          "Ingest requests rejected (429) — pending buffer full (per request, not per event)"
      ),
      last_value("logflare.system.finch.in_flight_requests", tags: [:pool, :url]),
      distribution("logflare.backends.dynamic_pipeline.pipeline_count",
        tags: [:backend_type]
      ),
      distribution("logflare.ingest.pipeline.stream_batch.stop.duration",
        unit: {:native, :millisecond}
      ),
      distribution("logflare.endpoints.run_query.exec_query_on_backend.stop.duration",
        unit: {:native, :millisecond},
        description: "Endpoint query execution duration"
      ),
      last_value("logflare.system.top_processes.message_queue.length",
        tags: [:name],
        description: "Top processes by message queue length"
      ),
      last_value("logflare.system.top_processes.memory.size",
        tags: [:name],
        description: "Top processes by memory usage",
        unit: {:byte, :megabyte}
      ),
      sum("logflare.bigquery.schema.samples.selected",
        event_name: [:logflare, :bigquery, :schema, :report],
        measurement: :samples_selected
      ),
      sum("logflare.bigquery.schema.samples.selected_zero_rate",
        event_name: [:logflare, :bigquery, :schema, :report],
        measurement: :samples_selected_zero_rate
      ),
      sum("logflare.bigquery.schema.samples.selected_floor",
        event_name: [:logflare, :bigquery, :schema, :report],
        measurement: :samples_selected_floor
      ),
      sum("logflare.bigquery.schema.samples.selected_bootstrap",
        event_name: [:logflare, :bigquery, :schema, :report],
        measurement: :samples_selected_bootstrap
      ),
      sum("logflare.bigquery.schema.samples.admitted",
        event_name: [:logflare, :bigquery, :schema, :report],
        measurement: :samples_admitted
      ),
      sum("logflare.bigquery.schema.samples.rejected",
        event_name: [:logflare, :bigquery, :schema, :report],
        measurement: :samples_rejected
      ),
      sum("logflare.bigquery.schema.samples.unavailable",
        event_name: [:logflare, :bigquery, :schema, :report],
        measurement: :samples_unavailable
      ),
      sum("logflare.bigquery.schema.samples.handled",
        event_name: [:logflare, :bigquery, :schema, :report],
        measurement: :samples_handled
      ),
      last_value("logflare.bigquery.schema.queues.observed_process_count",
        event_name: [:logflare, :bigquery, :schema, :queues],
        measurement: :observed_process_count
      ),
      last_value("logflare.bigquery.schema.queues.queue_length_max",
        event_name: [:logflare, :bigquery, :schema, :queues],
        measurement: :queue_length_max
      ),
      last_value("logflare.bigquery.schema.queues.queue_length_sum",
        event_name: [:logflare, :bigquery, :schema, :queues],
        measurement: :queue_length_sum
      ),
      distribution("logflare.bigquery.schema.operation.stop.duration",
        tags: [:phase, :result],
        unit: {:native, :millisecond}
      ),
      counter("logflare.bigquery.schema.operation.exception.count",
        tags: [:phase]
      ),
      last_value("logflare.system.top_ets_tables.individual.memory",
        tags: [:name],
        description: "Top ETS individual tables by memory usage"
      ),
      sum("logflare.system.top_ets_tables.grouped.memory",
        tags: [:name],
        description: "Top ETS tables by memory usage, grouped by name"
      ),
      sum("logflare.backends.ingest.dispatch.count",
        tags: [:backend_type],
        description:
          "Backend dispatch attempts by backend type. Counts each fan-out copy, including attempts that fail to enqueue."
      ),
      distribution("logflare.backends.ingest.dispatch.stop.duration",
        tags: [:backend_type],
        unit: {:native, :millisecond},
        description: "Ingest dispatch latency by backend type"
      ),
      last_value("logflare.backends.spool.throttled.throttled",
        description: "Spool memory-pressure throttle state (1=throttled, 0=not)"
      ),
      last_value("logflare.backends.spool.throttled.total_percent",
        description: "Spool: total memory usage ratio"
      ),
      last_value("logflare.backends.spool.throttled.ets_percent",
        description: "Spool: ETS memory usage ratio"
      ),
      last_value("logflare.backends.spool.throttled.consumer_throttled",
        description:
          "Spool consumer backpressure state: 1 if any recently-seen source's destination ingest buffer is backed up, 0 otherwise"
      ),
      last_value("logflare.backends.spool.consumer.poll.probe_required",
        description: "1 when the next spool receive requires a successful metadata check"
      ),
      last_value("logflare.backends.spool.write_health.healthy",
        tags: [:scope],
        description:
          "Spool health by scope (:disk local WAL fsync, :upload Cloud backend commit) — 1=healthy, 0=unhealthy (spool routing disabled on this node if it's the active buffer mode's gating scope)"
      ),
      last_value("logflare.backends.spool.write_health.failure_count",
        tags: [:scope],
        description: "Spool consecutive write/roll/commit failure count, by scope"
      ),
      sum("logflare.backends.spool.queue.receive.count",
        tags: [:result],
        description: "Spool queue receive (SQS/PubSub) message count"
      ),
      distribution("logflare.backends.spool.queue.receive.duration",
        tags: [:result],
        unit: {:microsecond, :millisecond},
        description: "Time spent in the actual queue_mod.receive network call, by result"
      ),
      counter("logflare.backends.spool.storage.get.count",
        tags: [:result],
        description: "Spool storage downloads (S3/GCS get) count by result"
      ),
      sum("logflare.backends.spool.storage.get.bytes",
        tags: [:result],
        description: "Spool storage downloads: bytes by result"
      ),
      sum("logflare.backends.spool.storage.get.segment_count",
        tags: [:result],
        description: "Spool segments split per downloaded file"
      ),
      distribution("logflare.backends.spool.storage.get.duration",
        tags: [:result],
        unit: {:microsecond, :millisecond},
        description: "Time spent in the actual storage_mod.get network call, by result"
      ),
      distribution("logflare.backends.spool.consumer.decompress.duration",
        unit: {:microsecond, :millisecond},
        description: "Time spent decompressing one downloaded spool file"
      ),
      distribution("logflare.backends.spool.consumer.parse.duration",
        unit: {:microsecond, :millisecond},
        description: "Time spent parsing one downloaded spool file's segments into events"
      ),
      sum("logflare.backends.spool.consumer.parse.segment_count",
        description: "Segments parsed per downloaded spool file"
      ),
      sum("logflare.backends.spool.consumer.parse.event_count",
        description: "Events parsed per downloaded spool file"
      ),
      distribution("logflare.backends.spool.consumer.prefetch.duration",
        tags: [:result, :started_while_buffered],
        unit: {:microsecond, :millisecond},
        description: "Time spent in the background prefetch Task, by result"
      ),
      counter("logflare.backends.spool.consumer.prefetch.count",
        tags: [:result, :started_while_buffered],
        description: "Prefetch Task invocations, by result"
      ),
      distribution("logflare.backends.spool.consumer.poll.duration",
        tags: [:idle],
        unit: {:microsecond, :millisecond},
        description: "Time spent in the producer's own :poll handling"
      ),
      counter("logflare.backends.spool.consumer.poll.count",
        tags: [:idle],
        description: "Spool consumer :poll invocations, by whether it was idle"
      ),
      counter("logflare.backends.spool.queue.ack.count",
        tags: [:reason, :result],
        description:
          "Spool queue ack (delete) count by reason, and whether the underlying SQS/PubSub call itself succeeded"
      ),
      counter("logflare.backends.spool.storage.delete.count",
        tags: [:result],
        description: "Spool object deletes after ack, by result (ok, error, timeout)"
      ),
      counter("logflare.backends.spool.delete_buffer.dropped.count",
        tags: [:reason],
        description:
          "Spool object deletes dropped, by reason (buffer_full, or not_running when the deleter is down)"
      ),
      counter("logflare.backends.spool.queue.nack.count",
        tags: [:reason, :result],
        description:
          "Spool queue nack (requeue) count by reason, and whether the underlying SQS/PubSub call itself succeeded"
      ),
      counter("logflare.backends.spool.ack.missing_handle.count",
        event_name: [:logflare, :backends, :spool, :ack, :missing_handle],
        tags: [:op],
        description:
          "Count of SpoolAck bump/2 or ack/2 calls against a handle with no row (already resolved, orphaned by redelivery, or swept as stale)"
      ),
      sum("logflare.backends.spool.ack.swept_stale.count",
        event_name: [:logflare, :backends, :spool, :ack, :swept_stale],
        measurement: :count,
        description:
          "Count of SpoolAck rows deleted by the periodic stale sweep (orphaned by redelivery under a new handle, not acked)"
      ),
      sum("logflare.backends.spool.consumer.skipped.count",
        tags: [:reason],
        description: "Spool consumer: events skipped (missing/unknown source_id) by reason"
      ),
      sum("logflare.backends.spool.consumer.messages_failed.count",
        description: "Spool consumer: Broadway messages marked failed during processing"
      ),
      counter("thousand_island.acceptor.spawn_error",
        description: "Count of client connection spawn errors"
      ),
      counter("logflare.context_cache_gossip.multicast.count",
        event_name: "logflare.context_cache_gossip.multicast.stop",
        tags: [:cache, :action],
        description: "Total cache gossip multicast attempts"
      ),
      distribution("logflare.context_cache_gossip.multicast.stop.duration",
        tags: [:cache, :action],
        unit: {:native, :millisecond},
        description: "Latency of dispatching the cache gossip multicast"
      ),
      counter("logflare.context_cache_gossip.receive.count",
        event_name: "logflare.context_cache_gossip.receive.stop",
        tags: [:cache, :action],
        description: "Total cache gossip casts received and their outcome (cached or dropped)"
      ),
      distribution("logflare.context_cache_gossip.receive.stop.duration",
        tags: [:cache, :action],
        unit: {:native, :millisecond},
        description: "Latency of processing an incoming cache gossip cast"
      ),
      sum("logflare.key_values.cache.db_lookup.count",
        event_name: [:logflare, :key_values, :cache, :db_lookup],
        measurement: :count,
        description: "Count of key value cache misses that query the database"
      ),
      sum("logflare.key_values.cache.db_lookup.queries",
        event_name: [:logflare, :key_values, :cache, :db_lookup],
        measurement: :queries,
        description: "Count of database queries made for key value cache misses"
      ),
      sum("logflare.key_values.dispatch.deferred.count",
        event_name: [:logflare, :key_values, :dispatch, :deferred],
        measurement: :count,
        description:
          "Count of events whose key values were fetched after a cache miss at dispatch"
      ),
      sum("logflare.key_values.upsert.inserted",
        event_name: [:logflare, :key_values, :upsert],
        measurement: :inserted,
        description: "Count of key values inserted through the bulk upsert"
      ),
      sum("logflare.key_values.upsert.updated",
        event_name: [:logflare, :key_values, :upsert],
        measurement: :updated,
        description: "Count of key values whose value changed through the bulk upsert"
      ),
      sum("logflare.key_values.upsert.unchanged",
        event_name: [:logflare, :key_values, :upsert],
        measurement: :unchanged,
        description: "Count of key values sent to the bulk upsert with an unchanged value"
      ),
      sum("logflare.key_values.delete.count",
        event_name: [:logflare, :key_values, :delete],
        measurement: :count,
        description: "Count of key values deleted through the bulk deletes"
      ),
      counter("logflare.ingest_event_queue.stale_table.count",
        event_name: [:logflare, :ingest_event_queue, :stale_table],
        description: "Count of ack operations on a stale (already deleted) ETS table"
      ),
      sum("logflare.ingest_event_queue.missing_ids.count",
        event_name: [:logflare, :ingest_event_queue, :missing_ids],
        tags: [:backend_type],
        description: "Count of event IDs not found during pipeline generation-store resolution"
      ),
      sum("logflare.ingest_event_queue.not_initialized.dropped.count",
        event_name: [:logflare, :ingest_event_queue, :not_initialized, :dropped],
        tags: [:backend_type],
        description:
          "Count of events dropped because a backend had no live producer queue with capacity and its startup queue was never initialized"
      ),
      sum("logflare.ingest_event_queue.generation_janitor.drop.generations",
        event_name: [:logflare, :ingest_event_queue, :generation_janitor, :drop],
        measurement: :generations,
        description: "Count of generations dropped by GenerationJanitor for exceeding max_age_ms"
      ),
      sum("logflare.ingest_event_queue.generation_janitor.drop.events",
        event_name: [:logflare, :ingest_event_queue, :generation_janitor, :drop],
        measurement: :events,
        description: "Count of events lost when GenerationJanitor dropped an aged-out generation"
      ),
      sum("logflare.ingest_event_queue.generation_janitor.prune.generations",
        event_name: [:logflare, :ingest_event_queue, :generation_janitor, :prune],
        measurement: :generations,
        description:
          "Count of generations pruned by GenerationJanitor for a queues_key with no live queue left"
      ),
      sum("logflare.ingest_event_queue.requeue_lookup_miss.count",
        event_name: [:logflare, :ingest_event_queue, :requeue_lookup_miss],
        measurement: :count,
        tags: [:backend_type],
        description:
          "Count of retriable events whose generation-store row was already gone by requeue lookup time"
      ),
      sum("logflare.ingest_event_queue.retry_dropped.count",
        event_name: [:logflare, :ingest_event_queue, :retry_dropped],
        measurement: :count,
        tags: [:backend_id, :reason],
        description:
          "Count of ClickHouse events dropped outright after an insert failure, tagged `:retries_exhausted` when the payload ran out of retries or `:circuit_breaker_open` when the breaker shed the retry. This is realized ingest data loss"
      ),
      sum("logflare.ingest_event_queue.requeue_queue_unavailable.count",
        event_name: [:logflare, :ingest_event_queue, :requeue_queue_unavailable],
        measurement: :count,
        tags: [:backend_id],
        description:
          "Count of retriable ClickHouse events dropped because no retry queue remained available to requeue them into"
      ),
      sum("logflare.ingest_event_queue.requeue_deduplicated.count",
        event_name: [:logflare, :ingest_event_queue, :requeue_deduplicated],
        measurement: :count,
        tags: [:backend_type],
        description:
          "Count of claimed retry payloads discarded because an existing same-ID pointer had a resolvable payload"
      )
    ]

    finch_metrics = [
      distribution("finch.request.stop.duration",
        tags: [:name],
        unit: {:native, :millisecond},
        description: "Finch end-to-end request duration"
      ),
      distribution("finch.connect.stop.duration",
        tags: [:name],
        unit: {:native, :millisecond},
        description: "Finch TCP connection establishment duration"
      ),
      distribution("finch.queue.stop.duration",
        tags: [:name],
        unit: {:native, :millisecond},
        description: "Finch pool checkout queue duration"
      ),
      counter("finch.conn_max_idle_time_exceeded.idle_time",
        tags: [:host, :port],
        # S3 drain endpoints are customer-supplied, so they are left out rather than tagged.
        keep: &(not s3_drain_pool?(&1)),
        description: "Count of connections discarded due to exceeding max idle time"
      )
    ]

    Enum.concat([
      phoenix_metrics,
      database_metrics,
      vm_metrics,
      cache_metrics,
      broadway_metrics,
      application_metrics,
      finch_metrics
    ])
  end

  @spec repo_query_tags(map()) :: %{role: :primary | :replica}
  defp repo_query_tags(%{repo: repo} = metadata) do
    fallback_role = if(repo.get_dynamic_repo() == repo, do: :primary, else: :replica)
    %{role: Keyword.get(Map.get(metadata, :options, []), :role, fallback_role)}
  end

  @spec repo_query_count_tags(map()) :: %{role: :primary | :replica, result: :ok | :error}
  defp repo_query_count_tags(%{result: {:ok, _}} = metadata),
    do: Map.put(repo_query_tags(metadata), :result, :ok)

  defp repo_query_count_tags(metadata),
    do: Map.put(repo_query_tags(metadata), :result, :error)

  @spec repo_checkout_error?(map()) :: boolean()
  defp repo_checkout_error?(%{opts: opts}), do: Keyword.get(opts, :repo) == Logflare.Repo
  defp repo_checkout_error?(_metadata), do: false

  @spec repo_checkout_error_tags(map()) :: %{reason: atom()}
  defp repo_checkout_error_tags(%{error: %DBConnection.ConnectionError{reason: reason}}),
    do: %{reason: reason}

  defp periodic_measurements do
    cache_stats? = CachexOps.stats_enabled?()

    cachex_metrics =
      if cache_stats? do
        [{__MODULE__, :cachex_metrics, []}]
      else
        []
      end

    process_metrics =
      [
        {__MODULE__, :process_message_queue_metrics, []},
        {__MODULE__, :process_memory_metrics, []},
        {__MODULE__, :ets_table_metrics, []},
        {__MODULE__, :clickhouse_read_pool_metrics, []},
        {__MODULE__, :repo_pool_metrics, []},
        {Logflare.Sources.Source.BigQuery.SchemaMetrics, :report, []}
      ]

    cachex_metrics ++ process_metrics
  end

  @doc """
  Polls every active ClickHouse read pool on this node for `DBConnection` pool metrics
  and emits them as a `#{inspect(@ch_read_pool_status_event)}` event per pool.

  Each pool is polled in its own task bounded by `timeout`, so the sweep delays the
  poller by at most `timeout` per batch of pools rather than hanging on one
  unresponsive pool. The pool's size comes from the registry value it was started with,
  so the sweep touches neither the backend cache nor the database, and the size is
  emitted in the same event as the `DBConnection` counts. A pool that exited between
  enumeration and poll is skipped silently; one that does not answer in time, or answers
  with an unexpected shape, is skipped with a warning and a
  `#{inspect(@ch_read_pool_poll_failure_event)}` count tagged with the reason so the
  missing sample is attributable on a dashboard.
  """
  @spec clickhouse_read_pool_metrics(
          [{pos_integer(), String.t() | nil, pid(), pos_integer()}],
          non_neg_integer()
        ) :: :ok
  def clickhouse_read_pool_metrics(
        pools \\ QueryConnectionSup.list_read_pools(),
        timeout \\ @ch_read_pool_poll_timeout
      ) do
    pools
    |> Task.async_stream(&poll_read_pool/1,
      timeout: timeout,
      on_timeout: :kill_task,
      ordered: false,
      zip_input_on_exit: true
    )
    |> Enum.each(&emit_read_pool_status/1)
  end

  @doc """
  Polls the `repo` connection pool on this node for `DBConnection` pool metrics and emits
  them as a `#{inspect(@repo_pool_status_event)}` event. Emits nothing when the repo is
  not running or its pool exits mid-poll.
  """
  @spec repo_pool_metrics(module()) :: :ok
  def repo_pool_metrics(repo \\ Logflare.Repo) do
    with pid when is_pid(pid) <- GenServer.whereis(repo),
         %{pid: pool, opts: opts} <- Ecto.Adapter.lookup_meta(repo),
         [_ | _] = metrics <- DBConnection.get_connection_metrics(pool, opts) do
      Enum.each(metrics, &emit_repo_pool_status(&1, opts[:pool_size]))
    else
      _ -> :ok
    end
  catch
    :exit, _reason -> :ok
  end

  @spec emit_repo_pool_status(DBConnection.Pool.connection_metrics(), pos_integer()) :: :ok
  defp emit_repo_pool_status(
         %{source: {:pool, _pid}, ready_conn_count: ready, checkout_queue_length: queued},
         pool_size
       ) do
    :telemetry.execute(
      @repo_pool_status_event,
      %{ready_conn_count: ready, checkout_queue_length: queued, pool_size: pool_size},
      %{}
    )
  end

  defp emit_repo_pool_status(_proxy_metrics, _pool_size), do: :ok

  @spec poll_read_pool({pos_integer(), String.t() | nil, pid(), pos_integer()}) ::
          {tuple(), [DBConnection.Pool.connection_metrics()] | :gone}
  defp poll_read_pool({_backend_id, _label, pool_pid, _pool_size} = pool) do
    {pool, DBConnection.get_connection_metrics(pool_pid)}
  catch
    :exit, _reason -> {pool, :gone}
  end

  @spec emit_read_pool_status(term()) :: :ok
  defp emit_read_pool_status({:ok, {_pool, :gone}}), do: :ok

  defp emit_read_pool_status(
         {:ok,
          {{backend_id, label, _pool_pid, pool_size},
           [%{ready_conn_count: ready, checkout_queue_length: queued}]}}
       ) do
    :telemetry.execute(
      @ch_read_pool_status_event,
      %{ready_conn_count: ready, checkout_queue_length: queued, pool_size: pool_size},
      %{backend_id: backend_id, read_cluster: ClickHouseAdaptor.read_cluster_tag(label)}
    )
  end

  defp emit_read_pool_status({:exit, {{backend_id, label, _pool_pid, _pool_size}, reason}}) do
    metadata = poll_failure_metadata(backend_id, label, :timeout)

    :telemetry.execute(@ch_read_pool_poll_failure_event, %{count: 1}, metadata)

    Logger.warning("ClickHouse read pool did not answer the metrics poll",
      backend_id: backend_id,
      read_cluster: metadata.read_cluster,
      reason: inspect(reason)
    )
  end

  defp emit_read_pool_status({:ok, {{backend_id, label, _pool_pid, _pool_size}, result}}) do
    metadata = poll_failure_metadata(backend_id, label, :unexpected_result)

    :telemetry.execute(@ch_read_pool_poll_failure_event, %{count: 1}, metadata)

    Logger.warning("ClickHouse read pool metrics poll returned an unexpected result",
      backend_id: backend_id,
      read_cluster: metadata.read_cluster,
      result: inspect(result)
    )
  end

  @spec poll_failure_metadata(pos_integer(), String.t() | nil, :timeout | :unexpected_result) ::
          map()
  defp poll_failure_metadata(backend_id, label, reason) do
    %{
      backend_id: backend_id,
      read_cluster: ClickHouseAdaptor.read_cluster_tag(label),
      reason: reason
    }
  end

  def cachex_metrics do
    Enum.each(@caches, fn {cache, metric} ->
      :telemetry.execute([:cachex, metric], cache.stats())
    end)
  end

  def process_message_queue_metrics do
    :message_queue
    |> process_attribute_metrics()
    |> emit_schema_queue_metrics()
  end

  def process_memory_metrics,
    do: process_attribute_metrics(:memory)

  defp process_attribute_metrics(type) do
    metric_params = @process_metrics[type]
    processes = :recon.proc_count(metric_params.process_attribute, 10)

    Enum.each(processes, fn {pid, val, call_info} ->
      [current_function, initial_call] = get_current_and_initial_call(call_info)
      name = get_display_flag(call_info, initial_call, pid)

      metrics = %{metric_params.measurement => val}

      metadata = %{
        pid: inspect(pid),
        name: name,
        current_function: mfa_to_string(current_function),
        initial_call: mfa_to_string(initial_call)
      }

      :telemetry.execute([:logflare, :system, :top_processes, type], metrics, metadata)
    end)

    processes
  end

  defp emit_schema_queue_metrics(processes) do
    counts = %{
      observed_process_count: 0,
      queue_length_max: 0,
      queue_length_sum: 0
    }

    counts =
      Enum.reduce(processes, counts, fn {pid, queue_length, call_info}, counts ->
        [_, initial_call] = get_current_and_initial_call(call_info)

        if schema_process?(pid, initial_call) do
          %{
            observed_process_count: counts.observed_process_count + 1,
            queue_length_max: max(counts.queue_length_max, queue_length),
            queue_length_sum: counts.queue_length_sum + queue_length
          }
        else
          counts
        end
      end)

    :telemetry.execute([:logflare, :bigquery, :schema, :queues], counts, %{})
  end

  defp schema_process?(pid, {:proc_lib, :init_p, 5}) do
    :proc_lib.translate_initial_call(pid) ==
      {Logflare.Sources.Source.BigQuery.Schema, :init, 1}
  catch
    :exit, _reason -> false
  end

  defp schema_process?(_pid, initial_call),
    do: initial_call == {Logflare.Sources.Source.BigQuery.Schema, :init, 1}

  defp get_current_and_initial_call(call_info) do
    [:current_function, :initial_call]
    |> Enum.map(fn key ->
      call_info
      |> List.keyfind(key, 0)
      |> elem(1)
    end)
  end

  defp get_display_flag([possible_name | _], initial_call, pid),
    do: choose_name(possible_name) || choose_label(pid) || choose_initial_call(initial_call, pid)

  defp choose_name(name) when is_atom(name), do: name
  defp choose_name(_), do: false

  defp choose_label(pid) do
    with true <- function_exported?(:proc_lib, :get_label, 1),
         label when label != :undefined <- :proc_lib.get_label(pid) do
      :io_lib.format("~p", [label])
      |> to_string()
    else
      _ -> false
    end
  end

  defp choose_initial_call({:proc_lib, :init_p, 5}, pid) do
    pid
    |> :proc_lib.translate_initial_call()
    |> mfa_to_string()
  end

  defp choose_initial_call(call, _pid), do: mfa_to_string(call)

  defp mfa_to_string({m, f, a}), do: "#{inspect(m)}.#{f}/#{a}"

  def ets_table_metrics do
    top_100_tables = get_top_100_ets_tables_info()

    # send top 10
    top_100_tables
    |> Enum.take(10)
    |> Enum.each(fn table ->
      metrics = %{memory: table[:memory]}
      metadata = %{name: table[:name]}

      :telemetry.execute([:logflare, :system, :top_ets_tables, :individual], metrics, metadata)
    end)

    # send grouped top 100
    top_100_tables
    |> Enum.each(fn table ->
      metrics = %{memory: table[:memory]}
      metadata = %{name: ets_table_base_name(table[:name])}

      :telemetry.execute([:logflare, :system, :top_ets_tables, :grouped], metrics, metadata)
    end)
  end

  defp get_top_100_ets_tables_info do
    :ets.all()
    |> Stream.map(fn table ->
      case ets_info(table) do
        :undefined -> nil
        info -> {0, info[:memory], info}
      end
    end)
    |> Enum.filter(& &1)
    |> sort_and_take_top_100()
  end

  defp sort_and_take_top_100(items) do
    items
    |> :recon_lib.sublist_top_n_attrs(100)
    |> Enum.map(&elem(&1, 2))
  end

  @number_suffix_regex ~r/(?=.*)(\d+)$/
  defp ets_table_base_name(name) do
    name
    |> inspect()
    |> String.replace(@number_suffix_regex, "")
  end

  @spec broadway_tags(map()) :: %{
          optional(:backend_type) => atom(),
          optional(:pipeline) => atom()
        }
  defp broadway_tags(%{context: %{telemetry_tags: %{backend_type: backend_type}}})
       when is_atom_value(backend_type),
       do: %{backend_type: backend_type}

  defp broadway_tags(%{context: %{telemetry_tags: %{pipeline: pipeline}}})
       when is_atom_value(pipeline),
       do: %{pipeline: pipeline}

  defp broadway_tags(_metadata), do: %{pipeline: :unknown}

  defp clickhouse_batch?(%{backend_type: :clickhouse}), do: true
  defp clickhouse_batch?(_metadata), do: false

  defp spool_batch?(%{pipeline: type}) when type in [:spool_producer, :spool_consumer],
    do: true

  defp spool_batch?(_metadata), do: false

  # Finch's idle-expiry metadata carries no pool name, but Finch emits it from the pool process,
  # which registers itself in its Finch instance's Registry.
  defp s3_drain_pool?(_metadata) do
    Registry.keys(Logflare.FinchS3, self()) != []
  rescue
    ArgumentError -> false
  end

  defp backend_scoped_drop?(%{backend_id: _, backend_type: _}), do: true
  defp backend_scoped_drop?(_metadata), do: false

  defp ch_read_pool_connection_event?(%{tag: {backend_id, label}})
       when is_non_negative_integer(backend_id) and (is_binary(label) or is_nil(label)),
       do: true

  defp ch_read_pool_connection_event?(_metadata), do: false

  defp ch_read_pool_connection_tags(%{tag: {backend_id, label}}) do
    %{backend_id: backend_id, read_cluster: ClickHouseAdaptor.read_cluster_tag(label)}
  end

  defp batch_size_reporter_opts do
    [buckets: [0, 1, 50, 100, 250, 500, 1_000, 5_000, 10_000, 20_000, 50_000]]
  end
end
