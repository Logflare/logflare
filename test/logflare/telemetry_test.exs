defmodule Logflare.TelemetryTest do
  use Logflare.DataCase, async: false

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryConnectionSup
  alias Logflare.SystemMetrics.Observer
  alias Logflare.SystemMetrics.Schedulers
  alias Logflare.Telemetry
  alias Logflare.TestUtils
  alias OtelMetricExporter.MetricStore

  @clickhouse_batch_exporter :logflare_clickhouse_batch_metrics_test
  @clickhouse_batch_metric_name [
    :logflare,
    :backends,
    :clickhouse,
    :pipeline,
    :handle_batch,
    :batch_size
  ]
  @clickhouse_batch_metric_string "logflare.backends.clickhouse.pipeline.handle_batch.batch_size"
  @broadway_processor_message_event [:broadway, :processor, :message, :stop]
  @broadway_processor_message_exporter :logflare_broadway_processor_message_metrics_test
  @broadway_processor_message_metric_name [:broadway, :processor, :message, :stop, :duration]
  @broadway_processor_message_metric_string "broadway.processor.message.stop.duration"

  @drop_stale_exporter :logflare_drop_stale_metrics_test
  @drop_stale_metric_name [:logflare, :logs, :ingest_logs, :drop_stale]
  @drop_stale_metric_string "logflare.logs.ingest_logs.drop_stale"

  @broadway_exporter :logflare_broadway_metrics_test
  @broadway_batch_processor_metric_name [:broadway, :batch_processor, :stop, :duration]
  @broadway_batch_processor_metric_string "broadway.batch_processor.stop.duration"
  @broadway_duration_metric_names [
    [:broadway, :batcher, :stop, :duration],
    [:broadway, :batch_processor, :stop, :duration],
    [:broadway, :processor, :message, :stop, :duration],
    [:broadway, :processor, :stop, :duration]
  ]

  @requeue_deduplicated_metric_name [
    :logflare,
    :ingest_event_queue,
    :requeue_deduplicated,
    :count
  ]

  @ch_read_pool_checkout_event [:logflare, :clickhouse, :read_pool, :checkout]
  @ch_read_pool_status_event [:logflare, :clickhouse, :read_pool, :pool_status]
  @ch_read_pool_poll_failure_event [:logflare, :clickhouse, :read_pool, :poll_failure]
  @repo_pool_status_event [:logflare, :repo, :pool, :pool_status]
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

  describe "metrics/0" do
    test "returns only well-formed Telemetry.Metrics definitions" do
      metrics = Telemetry.metrics()

      assert is_list(metrics)
      assert metrics != []

      # Checked structurally (every Telemetry.Metrics.* struct has :name and
      # :event_name) rather than against a hardcoded list of struct modules —
      # this file's `alias Logflare.Telemetry` above shadows the bare
      # `Telemetry` name, so a literal `Telemetry.Metrics.Counter` here would
      # silently resolve to the nonexistent `Logflare.Telemetry.Metrics.Counter`
      # instead of the real dependency's struct.
      assert Enum.all?(metrics, fn metric ->
               is_struct(metric) and
                 to_string(metric.__struct__) =~ "Telemetry.Metrics." and
                 is_list(metric.name) and
                 is_list(metric.event_name)
             end)
    end

    test "tags Finch idle expiry by endpoint, except for S3 drain pools" do
      event = [:finch, :conn_max_idle_time_exceeded]
      name = "finch.conn_max_idle_time_exceeded.idle_time"
      metric = Enum.find(Telemetry.metrics(), &(&1.event_name == event))
      exporter = :logflare_finch_idle_expiry_metrics_test

      assert %Elixir.Telemetry.Metrics.Counter{tags: [:host, :port]} = metric

      start_supervised!(
        {OtelMetricExporter,
         name: exporter,
         metrics: [metric],
         export_period: :timer.minutes(5),
         otlp_protocol: :http_protobuf,
         otlp_endpoint: "http://127.0.0.1:4318",
         otlp_headers: %{},
         otlp_compression: nil}
      )

      :telemetry.execute(event, %{idle_time: 123_456}, %{
        scheme: :https,
        host: "clickhouse.internal",
        port: 8443
      })

      # Stands in for a drain pool: Finch emits the event from a pool process registered in
      # Logflare.FinchS3's Registry.
      drain_shp = {:https, "private-bucket.s3.amazonaws.com", 443}

      Task.async(fn ->
        {:ok, _} = Registry.register(Logflare.FinchS3, drain_shp, Finch.HTTP1.Pool)

        :telemetry.execute(event, %{idle_time: 123_456}, %{
          scheme: :https,
          host: elem(drain_shp, 1),
          port: 443
        })
      end)
      |> Task.await()

      assert %{%{host: "clickhouse.internal", port: 8443} => 1} ==
               MetricStore.get_metrics(exporter)[{:counter, name}]
    end

    test "includes the spool telemetry metrics added for throttling/storage/queue observability" do
      names = Telemetry.metrics() |> Enum.map(& &1.name)

      for expected <- [
            [:logflare, :backends, :spool, :throttled, :throttled],
            [:logflare, :backends, :spool, :consumer, :poll, :probe_required],
            [:logflare, :backends, :spool, :write_health, :healthy],
            [:logflare, :backends, :spool, :write_health, :failure_count],
            [:logflare, :backends, :spool, :storage, :get, :count],
            [:logflare, :backends, :spool, :queue, :receive, :count],
            [:logflare, :backends, :spool, :queue, :ack, :count],
            [:logflare, :backends, :spool, :queue, :nack, :count]
          ] do
        assert expected in names, "expected #{inspect(expected)} to be a defined metric"
      end
    end

    test "tags Broadway duration metrics by explicit backend or pipeline metadata" do
      metrics = broadway_duration_metrics()

      expected_names =
        case Application.fetch_env!(:logflare, :broadway_message_sample_denominator) do
          :disabled ->
            List.delete(@broadway_duration_metric_names, @broadway_processor_message_metric_name)

          _denominator ->
            @broadway_duration_metric_names
        end

      assert Enum.sort(Enum.map(metrics, & &1.name)) == Enum.sort(expected_names)

      for metric <- metrics do
        assert metric.tags == [:backend_type, :pipeline]

        assert metric.tag_values.(%{
                 context: %{
                   telemetry_tags: %{backend_type: :clickhouse, source_token: "not-a-tag"}
                 }
               }) == %{backend_type: :clickhouse}

        assert metric.tag_values.(%{
                 context: %{telemetry_tags: %{pipeline: :spool_consumer}}
               }) == %{pipeline: :spool_consumer}

        for invalid_value <- [nil, true, false] do
          assert metric.tag_values.(%{
                   context: %{telemetry_tags: %{backend_type: invalid_value}}
                 }) == %{pipeline: :unknown}
        end

        assert metric.tag_values.(%{context: %{backend: %{type: :postgres}}}) == %{
                 pipeline: :unknown
               }

        assert metric.tag_values.(%{context: nil}) == %{pipeline: :unknown}
      end
    end

    test "aggregates Broadway batch processor durations by backend type" do
      metric = metric_by_name(@broadway_batch_processor_metric_name)

      start_supervised!(
        {OtelMetricExporter,
         name: @broadway_exporter,
         metrics: [metric],
         export_period: :timer.minutes(5),
         otlp_protocol: :http_protobuf,
         otlp_endpoint: "http://localhost:4318",
         otlp_headers: %{},
         otlp_compression: nil}
      )

      event = [:broadway, :batch_processor, :stop]
      duration = System.convert_time_unit(10, :millisecond, :native)

      :telemetry.execute(event, %{duration: duration}, %{
        context: %{telemetry_tags: %{backend_type: :clickhouse}}
      })

      :telemetry.execute(event, %{duration: duration}, %{
        context: %{telemetry_tags: %{backend_type: :bigquery}}
      })

      :telemetry.execute(event, %{duration: duration}, %{
        context: %{
          telemetry_tags: %{pipeline: :user_monitoring}
        }
      })

      :telemetry.execute(event, %{duration: duration}, %{context: nil})

      assert %{{:distribution, @broadway_batch_processor_metric_string} => distributions} =
               MetricStore.get_metrics(@broadway_exporter)

      actual_tags = distributions |> Map.keys() |> MapSet.new()

      expected_tags =
        MapSet.new([
          %{backend_type: :clickhouse},
          %{backend_type: :bigquery},
          %{pipeline: :user_monitoring},
          %{pipeline: :unknown}
        ])

      assert MapSet.subset?(expected_tags, actual_tags)
    end

    test "tags generic pipeline batch metrics by backend or internal pipeline" do
      metrics =
        Enum.filter(
          Telemetry.metrics(),
          &(&1.name == [:logflare, :backends, :pipeline, :handle_batch, :batch_size])
        )

      assert length(metrics) == 2
      assert Enum.all?(metrics, &(&1.tags == [:backend_type, :pipeline]))
    end

    test "tags dynamic pipeline and retry lookup-miss metrics by backend type" do
      for name <- [
            [:logflare, :backends, :dynamic_pipeline, :pipeline_count],
            [:logflare, :ingest_event_queue, :requeue_lookup_miss, :count]
          ] do
        assert metric_by_name(name).tags == [:backend_type]
      end
    end

    test "defines retry deduplication as a low-cardinality event count" do
      [metric] = requeue_deduplicated_metrics()

      assert metric.event_name == [:logflare, :ingest_event_queue, :requeue_deduplicated]
      assert metric.measurement == :count
      assert metric.tags == [:backend_type]
    end

    test "defines the ClickHouse insert outcome and circuit breaker metrics" do
      insert_result = ch_metric([:logflare, :clickhouse, :insert, :result, :count])

      assert to_string(insert_result.__struct__) == "Elixir.Telemetry.Metrics.Sum"
      assert insert_result.event_name == [:logflare, :clickhouse, :insert, :result]
      assert insert_result.measurement == :count
      assert insert_result.tags == [:backend_id, :event_type, :async, :result, :error_class]

      circuit_breaker = ch_metric([:logflare, :clickhouse, :circuit_breaker, :open, :count])

      assert to_string(circuit_breaker.__struct__) == "Elixir.Telemetry.Metrics.Counter"
      assert circuit_breaker.event_name == [:logflare, :clickhouse, :circuit_breaker, :open]
      assert circuit_breaker.measurement == :failures
      assert circuit_breaker.tags == [:backend_id, :reason]
    end

    test "defines queue-unavailable retry drops separately from not-initialized drops" do
      queue_unavailable =
        ch_metric([:logflare, :ingest_event_queue, :requeue_queue_unavailable, :count])

      assert queue_unavailable.event_name ==
               [:logflare, :ingest_event_queue, :requeue_queue_unavailable]

      assert queue_unavailable.measurement == :count
      assert queue_unavailable.tags == [:backend_id]

      not_initialized =
        ch_metric([:logflare, :ingest_event_queue, :not_initialized, :dropped, :count])

      assert not_initialized.event_name == [
               :logflare,
               :ingest_event_queue,
               :not_initialized,
               :dropped
             ]

      assert not_initialized.tags == [:backend_type]
    end

    test "defines realized retry drops as a reason-tagged loss counter" do
      metric = ch_metric([:logflare, :ingest_event_queue, :retry_dropped, :count])

      assert metric.event_name == [:logflare, :ingest_event_queue, :retry_dropped]
      assert metric.measurement == :count
      assert metric.tags == [:backend_id, :reason]
    end

    test "defines routed copy drops as a reason-tagged counter" do
      metric = ch_metric([:logflare, :sources, :source_router, :dropped, :count])

      assert metric.event_name == [:logflare, :sources, :source_router, :dropped]
      assert metric.measurement == :count
      assert metric.tags == [:reason]
    end

    test "defines system log drops as a reason-tagged counter" do
      metric = ch_metric([:logflare, :user_monitoring, :system_logs, :dropped, :count])

      assert metric.event_name == [:logflare, :user_monitoring, :system_logs, :dropped]
      assert metric.measurement == :count
      assert metric.tags == [:reason]
    end

    test "defines ClickHouse batch distribution and throughput metrics" do
      metrics = clickhouse_batch_metrics()

      assert length(metrics) == 2

      assert Enum.sort(Enum.map(metrics, &to_string(&1.__struct__))) == [
               "Elixir.Telemetry.Metrics.Distribution",
               "Elixir.Telemetry.Metrics.Sum"
             ]

      for metric <- metrics do
        assert metric.event_name == [:logflare, :backends, :pipeline, :handle_batch]
        assert metric.measurement == :batch_size
        assert metric.tags == [:backend_id, :event_type, :batch_trigger]
        assert metric.keep.(%{backend_type: :clickhouse})
        refute metric.keep.(%{backend_type: :bigquery})
      end
    end

    test "defines ClickHouse read pool checkout distributions with per-measurement units" do
      pool_time = read_pool_metric([:logflare, :clickhouse, :read_pool, :checkout, :pool_time])
      idle_time = read_pool_metric([:logflare, :clickhouse, :read_pool, :checkout, :idle_time])
      connection_time = read_pool_metric([:logflare, :clickhouse, :read_pool, :connection_time])

      for metric <- [pool_time, idle_time, connection_time] do
        assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.Distribution"
        assert metric.event_name == @ch_read_pool_checkout_event
        assert metric.tags == [:backend_id, :read_cluster]
      end

      one_second_native = System.convert_time_unit(1, :second, :native)

      measurements = %{
        pool_time: one_second_native,
        idle_time: one_second_native,
        connection_time: one_second_native
      }

      assert pool_time.unit == :microsecond
      assert_in_delta pool_time.measurement.(measurements), 1_000_000, 1
      assert pool_time.reporter_options[:buckets] == @ch_read_pool_wait_buckets_us

      assert idle_time.unit == :millisecond
      assert_in_delta idle_time.measurement.(measurements), 1_000, 1
      assert idle_time.reporter_options[:buckets] == @ch_read_pool_idle_buckets_ms

      assert connection_time.unit == :millisecond
      assert_in_delta connection_time.measurement.(measurements), 1_000, 1
      assert connection_time.reporter_options[:buckets] == @ch_read_pool_time_buckets_ms

      assert pool_time.measurement.(%{idle_time: one_second_native}) == nil
      assert idle_time.measurement.(%{pool_time: one_second_native}) == nil
      assert connection_time.measurement.(%{pool_time: one_second_native}) == nil
    end

    test "defines ClickHouse read pool query error and failover counts" do
      query_error = read_pool_metric([:logflare, :clickhouse, :read_pool, :query_error])
      failover = read_pool_metric([:logflare, :clickhouse, :read_pool, :failover])

      for metric <- [query_error, failover] do
        assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.Sum"
        assert metric.measurement == :count
      end

      assert query_error.event_name == [:logflare, :clickhouse, :read_pool, :query_error]
      assert query_error.tags == [:backend_id, :read_cluster, :error_kind]

      assert failover.event_name == [:logflare, :clickhouse, :read_pool, :failover]
      assert failover.tags == [:backend_id, :read_cluster, :class]
    end

    test "defines ClickHouse read query metrics tagged by query class" do
      duration = read_pool_metric([:logflare, :clickhouse, :query, :duration])
      count = read_pool_metric([:logflare, :clickhouse, :query, :count])
      read_bytes = read_pool_metric([:logflare, :clickhouse, :query, :read_bytes])
      read_bytes_total = read_pool_metric([:logflare, :clickhouse, :query, :read_bytes, :total])
      read_rows_total = read_pool_metric([:logflare, :clickhouse, :query, :read_rows, :total])
      override = read_pool_metric([:logflare, :clickhouse, :read_cluster_override, :count])

      assert duration.event_name == [:logflare, :clickhouse, :query, :stop]
      assert duration.tags == [:backend_id, :class, :read_cluster]
      assert 28_000 in duration.reporter_options[:buckets]

      assert %Elixir.Telemetry.Metrics.Counter{} = count
      assert count.event_name == [:logflare, :clickhouse, :query, :stop]
      assert count.tags == [:backend_id, :class, :read_cluster, :outcome]

      assert %Elixir.Telemetry.Metrics.Sum{} = read_bytes_total
      assert %Elixir.Telemetry.Metrics.Sum{} = read_rows_total

      for metric <- [read_bytes, read_bytes_total, read_rows_total] do
        assert metric.event_name == [:logflare, :clickhouse, :query, :read]
        assert metric.tags == [:backend_id, :class, :read_cluster]
      end

      assert 1_073_741_824 in read_bytes.reporter_options[:buckets]

      assert %Elixir.Telemetry.Metrics.Counter{} = override
      assert override.event_name == [:logflare, :clickhouse, :read_cluster_override]
      assert override.tags == [:backend_id, :final_label, :rule_index]
    end

    test "defines ClickHouse read pool connection lifecycle counts" do
      connected = read_pool_metric([:logflare, :clickhouse, :read_pool, :connected, :count])
      disconnected = read_pool_metric([:logflare, :clickhouse, :read_pool, :disconnected, :count])

      assert connected.event_name == [:db_connection, :connected]
      assert disconnected.event_name == [:db_connection, :disconnected]

      for metric <- [connected, disconnected] do
        assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.Sum"
        assert metric.measurement == :count
        assert metric.tags == [:backend_id, :read_cluster]

        assert metric.keep.(%{tag: {123, "api_free"}})
        assert metric.keep.(%{tag: {123, nil}})
        assert metric.keep.(%{tag: {0, "api_free"}})
        assert metric.keep.(%{tag: {0, nil}})
        refute metric.keep.(%{tag: {-1, nil}})
        refute metric.keep.(%{tag: {"0", nil}})
        refute metric.keep.(%{tag: Logflare.Repo})
        refute metric.keep.(%{})

        assert metric.tag_values.(%{tag: {123, "api_free"}}) == %{
                 backend_id: 123,
                 read_cluster: "api_free"
               }

        assert metric.tag_values.(%{tag: {123, nil}}) == %{
                 backend_id: 123,
                 read_cluster: "(unlabeled)"
               }

        refute metric.tag_values.(%{tag: {123, "default"}}) ==
                 metric.tag_values.(%{tag: {123, nil}})
      end
    end

    test "defines ClickHouse read pool checkout failures tagged by reason" do
      metric = read_pool_metric([:logflare, :clickhouse, :read_pool, :checkout_error])

      assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.Sum"
      assert metric.event_name == [:logflare, :clickhouse, :read_pool, :checkout_error]
      assert metric.measurement == :count
      assert metric.tags == [:backend_id, :read_cluster, :reason]
    end

    test "defines ClickHouse read pool status gauges polled from DBConnection" do
      ready = read_pool_metric([:logflare, :clickhouse, :read_pool, :ready_conn_count])
      queued = read_pool_metric([:logflare, :clickhouse, :read_pool, :checkout_queue_length])
      pool_size = read_pool_metric([:logflare, :clickhouse, :read_pool, :pool_size])

      for metric <- [ready, queued, pool_size] do
        assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.LastValue"
        assert metric.event_name == @ch_read_pool_status_event
        assert metric.tags == [:backend_id, :read_cluster]
      end

      assert ready.measurement == :ready_conn_count
      assert queued.measurement == :checkout_queue_length
      assert pool_size.measurement == :pool_size
    end

    test "counts Repo queries tagged by role and result" do
      metric = read_pool_metric([:logflare, :repo, :query, :count])

      assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.Counter"
      assert metric.event_name == [:logflare, :repo, :query]
      assert metric.tags == [:role, :result]

      assert %{role: :primary, result: :ok} =
               metric.tag_values.(%{repo: Logflare.Repo, result: {:ok, %{}}, options: []})

      assert %{role: :replica, result: :error} =
               metric.tag_values.(%{
                 repo: Logflare.Repo,
                 result: {:error, %RuntimeError{}},
                 options: [role: :replica]
               })
    end

    test "counts Logflare.Repo checkout failures tagged by reason, ignoring other pools" do
      metric = read_pool_metric([:logflare, :repo, :checkout_error])
      error = %DBConnection.ConnectionError{message: "dropped", reason: :queue_timeout}

      assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.Sum"
      assert metric.event_name == [:db_connection, :connection_error]
      assert metric.measurement == :count
      assert metric.tags == [:reason]

      repo_metadata = %{error: error, opts: [repo: Logflare.Repo]}

      assert metric.keep.(repo_metadata)
      assert %{reason: :queue_timeout} = metric.tag_values.(repo_metadata)
      refute metric.keep.(%{error: error, opts: [backend_id: 1]})
    end

    test "defines Repo pool status gauges polled from DBConnection" do
      ready = read_pool_metric([:logflare, :repo, :pool, :ready_conn_count])
      queued = read_pool_metric([:logflare, :repo, :pool, :checkout_queue_length])
      pool_size = read_pool_metric([:logflare, :repo, :pool, :pool_size])

      for metric <- [ready, queued, pool_size] do
        assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.LastValue"
        assert metric.event_name == @repo_pool_status_event
        assert metric.tags == []
      end

      assert ready.measurement == :ready_conn_count
      assert queued.measurement == :checkout_queue_length
      assert pool_size.measurement == :pool_size
    end

    test "defines a ClickHouse read pool poll failure counter tagged by reason" do
      metric = read_pool_metric(@ch_read_pool_poll_failure_event)

      assert to_string(metric.__struct__) == "Elixir.Telemetry.Metrics.Sum"
      assert metric.event_name == @ch_read_pool_poll_failure_event
      assert metric.measurement == :count
      assert metric.tags == [:backend_id, :read_cluster, :reason]
    end

    test "honors configured Broadway processor message duration sampling" do
      denominator = Application.fetch_env!(:logflare, :broadway_message_sample_denominator)

      metric =
        Enum.find(Telemetry.metrics(), fn metric ->
          metric.name == @broadway_processor_message_metric_name and
            metric.event_name == @broadway_processor_message_event
        end)

      if denominator == :disabled do
        assert metric == nil
      else
        assert is_function(metric.measurement, 1)
        assert metric.unit == :millisecond

        contexts = Enum.map(1..10_000, fn _ -> make_ref() end)

        accepted_contexts =
          case denominator do
            1 ->
              assert metric.keep == nil
              contexts

            denominator ->
              assert is_function(metric.keep, 1)
              refute metric.keep.(%{})

              Enum.filter(contexts, fn context ->
                metadata = %{telemetry_span_context: context}
                expected = :erlang.phash2(context, denominator) == 0

                assert metric.keep.(metadata) == expected
                assert metric.keep.(metadata) == expected

                expected
              end)
          end

        start_supervised!(
          {OtelMetricExporter,
           name: @broadway_processor_message_exporter,
           metrics: [metric],
           export_period: :timer.minutes(5),
           otlp_protocol: :http_protobuf,
           otlp_endpoint: "http://localhost:4318",
           otlp_headers: %{},
           otlp_compression: nil}
        )

        :telemetry.execute(
          @broadway_processor_message_event,
          %{duration: System.convert_time_unit(1, :millisecond, :native)},
          %{}
        )

        Enum.each(contexts, fn context ->
          :telemetry.execute(
            @broadway_processor_message_event,
            %{duration: System.convert_time_unit(1, :millisecond, :native)},
            %{telemetry_span_context: context}
          )
        end)

        observed_count =
          case MetricStore.get_metrics(@broadway_processor_message_exporter)[
                 {:distribution, @broadway_processor_message_metric_string}
               ] do
            nil ->
              0

            distributions ->
              distributions
              |> Map.fetch!(%{pipeline: :unknown})
              |> Map.values()
              |> Enum.sum_by(fn {count, _sum} -> count end)
          end

        malformed_metadata_count = if denominator == 1, do: 1, else: 0
        assert observed_count == length(accepted_contexts) + malformed_metadata_count
      end
    end

    test "aggregates ClickHouse batches by backend, event type, and trigger" do
      start_supervised!(
        {OtelMetricExporter,
         name: @clickhouse_batch_exporter,
         metrics: clickhouse_batch_metrics(),
         export_period: :timer.minutes(5),
         otlp_protocol: :http_protobuf,
         otlp_endpoint: "http://localhost:4318",
         otlp_headers: %{},
         otlp_compression: nil}
      )

      event = [:logflare, :backends, :pipeline, :handle_batch]
      log_tags = %{backend_id: 1, event_type: :log, batch_trigger: :size}
      other_log_tags = %{backend_id: 2, event_type: :log, batch_trigger: :size}
      metric_tags = %{backend_id: 1, event_type: :metric, batch_trigger: :timeout}
      trace_tags = %{backend_id: 2, event_type: :trace, batch_trigger: :timeout}

      :telemetry.execute(
        event,
        %{batch_size: 20_000},
        Map.put(log_tags, :backend_type, :clickhouse)
      )

      :telemetry.execute(
        event,
        %{batch_size: 10_000},
        Map.put(other_log_tags, :backend_type, :clickhouse)
      )

      :telemetry.execute(
        event,
        %{batch_size: 500},
        Map.put(metric_tags, :backend_type, :clickhouse)
      )

      :telemetry.execute(
        event,
        %{batch_size: 125},
        Map.put(trace_tags, :backend_type, :clickhouse)
      )

      :telemetry.execute(event, %{batch_size: 999}, %{backend_type: :bigquery})

      assert %{
               {:distribution, @clickhouse_batch_metric_string} => distributions,
               {:sum, @clickhouse_batch_metric_string} => sums
             } = MetricStore.get_metrics(@clickhouse_batch_exporter)

      assert sums == %{
               log_tags => 20_000,
               other_log_tags => 10_000,
               metric_tags => 500,
               trace_tags => 125
             }

      assert [{_bucket, {1, 20_000}}] = distributions |> Map.fetch!(log_tags) |> Map.to_list()

      assert [{_bucket, {1, 10_000}}] =
               distributions |> Map.fetch!(other_log_tags) |> Map.to_list()

      assert [{_bucket, {1, 500}}] = distributions |> Map.fetch!(metric_tags) |> Map.to_list()
      assert [{_bucket, {1, 125}}] = distributions |> Map.fetch!(trace_tags) |> Map.to_list()
    end

    test "aggregates spool batches by explicit pipeline tags" do
      name = [:logflare, :backends, :spool, :pipeline, :handle_batch, :batch_size]
      metrics = Enum.filter(Telemetry.metrics(), &(&1.name == name))
      assert length(metrics) == 2

      for metric <- metrics do
        assert metric.tags == [:pipeline, :batch_trigger]
        assert metric.keep.(%{pipeline: :spool_producer})
        assert metric.keep.(%{pipeline: :spool_consumer})
        refute metric.keep.(%{backend_type: :clickhouse})
        refute metric.keep.(%{pipeline: :user_monitoring})
      end

      exporter = :logflare_spool_pipeline_metrics_test

      start_supervised!(
        {OtelMetricExporter,
         name: exporter,
         metrics: metrics,
         export_period: :timer.minutes(5),
         otlp_protocol: :http_protobuf,
         otlp_endpoint: "http://localhost:4318",
         otlp_headers: %{},
         otlp_compression: nil}
      )

      event = [:logflare, :backends, :pipeline, :handle_batch]
      producer_tags = %{pipeline: :spool_producer, batch_trigger: nil}
      consumer_tags = %{pipeline: :spool_consumer, batch_trigger: :timeout}

      :telemetry.execute(event, %{batch_size: 3}, producer_tags)
      :telemetry.execute(event, %{batch_size: 5}, consumer_tags)
      :telemetry.execute(event, %{batch_size: 999}, %{backend_type: :clickhouse})

      metric_name = "logflare.backends.spool.pipeline.handle_batch.batch_size"

      assert %{
               {:distribution, ^metric_name} => distributions,
               {:sum, ^metric_name} => sums
             } = MetricStore.get_metrics(exporter)

      assert sums == %{producer_tags => 3, consumer_tags => 5}
      assert MapSet.new(Map.keys(distributions)) == MapSet.new([producer_tags, consumer_tags])
      assert [{_bucket, {1, 3}}] = distributions |> Map.fetch!(producer_tags) |> Map.to_list()
      assert [{_bucket, {1, 5}}] = distributions |> Map.fetch!(consumer_tags) |> Map.to_list()
    end

    test "tags stale event drops by backend" do
      [metric] = drop_stale_metrics()

      assert metric.event_name == @drop_stale_metric_name
      assert metric.measurement == :count
      assert metric.tags == [:backend_id, :backend_type]
    end

    test "keeps only stale event drops carrying backend metadata" do
      [metric] = drop_stale_metrics()

      assert metric.keep.(%{backend_id: 1, backend_type: :clickhouse})
      refute metric.keep.(%{source_id: 1, source_token: "abc"})
      refute metric.keep.(%{backend_id: 1})
      refute metric.keep.(%{backend_type: :clickhouse})
    end

    test "aggregates stale event drops per backend without source-level cardinality" do
      start_supervised!(
        {OtelMetricExporter,
         name: @drop_stale_exporter,
         metrics: drop_stale_metrics(),
         export_period: :timer.minutes(5),
         otlp_protocol: :http_protobuf,
         otlp_endpoint: "http://localhost:4318",
         otlp_headers: %{},
         otlp_compression: nil}
      )

      backend_one = %{backend_id: 1, backend_type: :clickhouse}
      backend_two = %{backend_id: 2, backend_type: :clickhouse}

      for {backend_tags, source_id, count} <- [
            {backend_one, 100, 5},
            {backend_one, 200, 7},
            {backend_two, 100, 3}
          ] do
        metadata =
          backend_tags
          |> Map.put(:source_id, source_id)
          |> Map.put(:source_token, "source-#{source_id}")

        :telemetry.execute(@drop_stale_metric_name, %{count: count}, metadata)
      end

      :telemetry.execute(@drop_stale_metric_name, %{count: 99}, %{source_id: 300})

      assert %{{:sum, @drop_stale_metric_string} => sums} =
               MetricStore.get_metrics(@drop_stale_exporter)

      assert sums == %{backend_one => 12, backend_two => 3}
    end
  end

  describe "service_attributes/1 commit normalization" do
    test "trims surrounding whitespace from the commit" do
      assert %{commit: "abc123"} = Telemetry.service_attributes("  abc123\n")
    end

    test "omits commit when the SHA is empty or whitespace-only" do
      refute Map.has_key?(Telemetry.service_attributes(""), :commit)
      refute Map.has_key?(Telemetry.service_attributes("   "), :commit)
    end
  end

  describe "repo_pool_metrics/1" do
    setup do
      TestUtils.attach_forwarder(@repo_pool_status_event)
      :ok
    end

    test "emits ready and queued counts with the configured pool size for the Repo pool" do
      Telemetry.repo_pool_metrics()

      pool_size = Logflare.Repo.config()[:pool_size]

      assert_receive {:telemetry_event, @repo_pool_status_event,
                      %{
                        ready_conn_count: ready,
                        checkout_queue_length: queued,
                        pool_size: ^pool_size
                      }, %{}}

      assert is_integer(ready) and ready >= 0
      assert is_integer(queued) and queued >= 0
      refute_received {:telemetry_event, @repo_pool_status_event, _, _}
    end

    test "emits nothing for a repo that is not running" do
      Telemetry.repo_pool_metrics(Logflare.NotStartedRepo)

      refute_received {:telemetry_event, @repo_pool_status_event, _, _}
    end
  end

  describe "clickhouse_read_pool_metrics/2" do
    setup do
      insert(:plan, name: "Free")
      {_source, backend} = setup_clickhouse_test()
      TestUtils.attach_forwarder(@ch_read_pool_status_event)
      TestUtils.attach_forwarder(@ch_read_pool_poll_failure_event)

      [backend: backend]
    end

    test "emits ready and queued counts for every active pool, tagged by read cluster", %{
      backend: backend
    } do
      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend, "api")

      Telemetry.clickhouse_read_pool_metrics()

      backend_id = backend.id

      assert_receive {:telemetry_event, @ch_read_pool_status_event, default_measurements,
                      %{backend_id: ^backend_id, read_cluster: "(unlabeled)"}}

      assert_receive {:telemetry_event, @ch_read_pool_status_event, api_measurements,
                      %{backend_id: ^backend_id, read_cluster: "api"}}

      for measurements <- [default_measurements, api_measurements] do
        assert %{ready_conn_count: ready, checkout_queue_length: queued, pool_size: pool_size} =
                 measurements

        assert is_integer(ready) and ready >= 0
        assert is_integer(queued) and queued >= 0
        assert is_integer(pool_size) and pool_size > 0
      end

      refute_received {:telemetry_event, @ch_read_pool_status_event, _, _}
    end

    test "emits the configured pool size per read cluster in the same sample" do
      {_source, backend} =
        setup_clickhouse_test(config: %{read_pool_size: 7, labeled_read_pool_size: 4})

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend, "api"))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      assert :ok == ConnectionManager.ensure_pool_started(backend, "api")

      Telemetry.clickhouse_read_pool_metrics()

      backend_id = backend.id

      assert_receive {:telemetry_event, @ch_read_pool_status_event, %{pool_size: 7},
                      %{backend_id: ^backend_id, read_cluster: "(unlabeled)"}}

      assert_receive {:telemetry_event, @ch_read_pool_status_event, %{pool_size: 4},
                      %{backend_id: ^backend_id, read_cluster: "api"}}
    end

    test "emits nothing when no read pool is running" do
      Telemetry.clickhouse_read_pool_metrics()

      refute_received {:telemetry_event, @ch_read_pool_status_event, _, _}
    end

    test "skips a pool that exited between enumeration and poll", %{backend: backend} do
      {:ok, _} =
        QueryConnectionSup.start_connection_manager(ConnectionManager.child_spec(backend))

      assert :ok == ConnectionManager.ensure_pool_started(backend)
      live_pool = ConnectionManager.get_pool_pid(backend)

      dead_pool = spawn(fn -> :ok end)
      TestUtils.retry_assert(fn -> refute Process.alive?(dead_pool) end)

      Telemetry.clickhouse_read_pool_metrics([
        {backend.id, "gone", dead_pool, 32},
        {backend.id, nil, live_pool, 50}
      ])

      backend_id = backend.id

      assert_receive {:telemetry_event, @ch_read_pool_status_event, _,
                      %{backend_id: ^backend_id, read_cluster: "(unlabeled)"}}

      refute_received {:telemetry_event, @ch_read_pool_status_event, _, %{read_cluster: "gone"}}
    end

    test "gives up on a pool that does not answer within the timeout and logs it", %{
      backend: backend
    } do
      stuck_pool = spawn(fn -> Process.sleep(:infinity) end)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          Telemetry.clickhouse_read_pool_metrics([{backend.id, "stuck", stuck_pool, 32}], 50)
        end)

      assert log =~ "ClickHouse read pool did not answer the metrics poll"

      backend_id = backend.id

      assert_receive {:telemetry_event, @ch_read_pool_poll_failure_event, %{count: 1},
                      %{backend_id: ^backend_id, read_cluster: "stuck", reason: :timeout}}

      refute_received {:telemetry_event, @ch_read_pool_status_event, _, _}

      Process.exit(stuck_pool, :kill)
    end

    test "counts an unexpected result as a poll failure and keeps sweeping", %{
      backend: backend
    } do
      odd_pool =
        spawn(fn ->
          receive do
            {:"$gen_call", from, :get_connection_metrics} -> GenServer.reply(from, :unexpected)
          end
        end)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert :ok ==
                   Telemetry.clickhouse_read_pool_metrics([{backend.id, "odd", odd_pool, 32}])
        end)

      assert log =~ "ClickHouse read pool metrics poll returned an unexpected result"

      backend_id = backend.id

      assert_receive {:telemetry_event, @ch_read_pool_poll_failure_event, %{count: 1},
                      %{backend_id: ^backend_id, read_cluster: "odd", reason: :unexpected_result}}

      refute_received {:telemetry_event, @ch_read_pool_status_event, _, _}
    end
  end

  describe "process metrics" do
    test "retrieves and emits top 10 by memory" do
      event = [:logflare, :system, :top_processes, :memory]
      TestUtils.attach_forwarder(event)
      Telemetry.process_memory_metrics()

      assert_receive {:telemetry_event, ^event, metrics, meta}
      assert match?(%{size: _}, metrics)
      assert match?(%{name: _}, meta)
    end

    test "retrieves and emits top 10 by message queue" do
      event = [:logflare, :system, :top_processes, :message_queue]
      TestUtils.attach_forwarder(event)
      Telemetry.process_message_queue_metrics()

      assert_receive {:telemetry_event, ^event, metrics, meta}
      assert match?(%{length: _}, metrics)
      assert match?(%{name: _}, meta)
    end

    test "names an unregistered process by its process label" do
      event = [:logflare, :system, :top_processes, :message_queue]
      parent = self()

      pid =
        spawn(fn ->
          Process.set_label({:ch_read_pool_manager, 123, "(unlabeled)"})
          send(parent, :labeled)
          Process.sleep(:infinity)
        end)

      on_exit(fn -> Process.exit(pid, :kill) end)

      assert_receive :labeled
      Enum.each(1..5_000, fn _ -> send(pid, :fill_the_mailbox) end)

      TestUtils.attach_forwarder(event)
      Telemetry.process_message_queue_metrics()

      inspected_pid = inspect(pid)

      expected_single_line_name = "{ch_read_pool_manager,123,<<\"(unlabeled)\">>}"

      assert_receive {:telemetry_event, ^event, %{length: 5_000},
                      %{pid: ^inspected_pid, name: ^expected_single_line_name}}
    end
  end

  describe "ets_table_metrics/1" do
    test "retrieves and emits top 10 by memory usage" do
      event = [:logflare, :system, :top_ets_tables, :individual]
      TestUtils.attach_forwarder(event)
      Telemetry.ets_table_metrics()

      assert_receive {:telemetry_event, ^event, metrics, meta}
      assert match?(%{memory: _}, metrics)
      assert match?(%{name: _}, meta)
    end

    test "retrieves and emits top 100 by memory usage" do
      event = [:logflare, :system, :top_ets_tables, :grouped]
      TestUtils.attach_forwarder(event)
      Telemetry.ets_table_metrics()

      assert_receive {:telemetry_event, ^event, metrics, meta}
      assert match?(%{memory: _}, metrics)
      assert match?(%{name: _}, meta)
    end

    test "ignores tables that were deleted during listing" do
      # simulates all tables being deleted to simplify testing, so we can
      # just check if all tables were skipped for returning :undefined
      Logflare.Utils
      |> stub(:ets_info, fn _ -> :undefined end)

      event = [:logflare, :system, :top_ets_tables, :individual]
      TestUtils.attach_forwarder(event)
      Telemetry.ets_table_metrics()

      refute_receive {:telemetry_event, ^event, _, _}
    end
  end

  test "observer metrics" do
    ref =
      :telemetry_test.attach_event_handlers(self(), [
        [:logflare, :system, :observer, :metrics],
        [:logflare, :system, :observer, :memory]
      ])

    on_exit(fn -> :telemetry.detach(ref) end)
    Observer.dispatch_stats()

    assert_receive {[:logflare, :system, :observer, :metrics], ^ref, metrics_measurements,
                    metrics_metadata}

    assert_receive {[:logflare, :system, :observer, :memory], ^ref, memory_measurements,
                    memory_metadata}

    assert metrics_measurements |> Map.keys() |> Enum.sort() == [
             :atom_count,
             :atom_limit,
             :ets_count,
             :ets_limit,
             :io_input,
             :io_output,
             :logical_processors,
             :logical_processors_online,
             :otp_release,
             :port_count,
             :port_limit,
             :process_count,
             :process_limit,
             :run_queue,
             :schedulers_online,
             :total_active_tasks,
             :uptime
           ]

    # All measurement values must be numeric (integers or floats)
    for {key, value} <- metrics_measurements do
      assert is_number(value), "expected #{key} to be numeric, got: #{inspect(value)}"
    end

    assert metrics_metadata == %{}

    assert memory_measurements |> Map.keys() |> Enum.sort() == [
             :atom,
             :atom_used,
             :binary,
             :code,
             :ets,
             :persistent_term,
             :processes,
             :processes_used,
             :system,
             :total
           ]

    for {key, value} <- memory_measurements do
      assert is_number(value), "expected #{key} to be numeric, got: #{inspect(value)}"
    end

    assert memory_metadata == %{}
  end

  test "scheduler metrics" do
    event = [:logflare, :system, :scheduler]
    ref = :telemetry_test.attach_event_handlers(self(), [event])
    on_exit(fn -> :telemetry.detach(ref) end)

    sample_duration = to_timeout(millisecond: 10)
    Schedulers.collect_dispatch_stats(sample_duration)

    assert_receive {^event, ^ref, %{utilization: _}, %{name: "total", type: "total"}}
    assert_receive {^event, ^ref, %{utilization: _}, %{name: "weighted", type: "weighted"}}

    for id <- 1..:erlang.system_info(:schedulers) do
      id = Integer.to_string(id)
      assert_receive {^event, ^ref, %{utilization: _}, %{name: ^id, type: "normal"}}
    end

    dirty_cpu_offset = :erlang.system_info(:schedulers)

    for id <-
          (dirty_cpu_offset + 1)..(dirty_cpu_offset + :erlang.system_info(:dirty_cpu_schedulers)) do
      id = Integer.to_string(id)
      assert_receive {^event, ^ref, %{utilization: _}, %{name: ^id, type: "dirty"}}
    end

    dirty_io_offset = dirty_cpu_offset + :erlang.system_info(:dirty_cpu_schedulers)

    for id <- (dirty_io_offset + 1)..(dirty_io_offset + :erlang.system_info(:dirty_io_schedulers)) do
      id = Integer.to_string(id)
      assert_receive {^event, ^ref, %{utilization: _}, %{name: ^id, type: "dirty (io)"}}
    end
  end

  describe "cachex_metrics/0" do
    test "retrieves and emits stats for caches with all metrics" do
      expected_metrics = [
        :log_events,
        :rejected_log_events,
        :pub_sub_rates,
        :record_usages,
        :team_users,
        :partners,
        :users,
        :backends,
        :sources,
        :billing,
        :source_schemas,
        :auth,
        :endpoints,
        :rules,
        :key_values,
        :saved_searches
      ]

      events = Enum.map(expected_metrics, fn metric -> [:cachex, metric] end)
      ref = :telemetry_test.attach_event_handlers(self(), events)
      on_exit(fn -> :telemetry.detach(ref) end)

      # simulates telemetry_poller tick
      Telemetry.cachex_metrics()

      for event <- events do
        assert_receive {^event, ^ref, measurements, metadata}

        assert measurements |> Map.keys() |> Enum.sort() == [
                 :evictions,
                 :expirations,
                 :hit_rate,
                 :hits,
                 :miss_rate,
                 :misses,
                 :operations,
                 :total_heap_size
               ]

        for {key, value} <- measurements do
          assert is_number(value),
                 "expected #{key} for #{inspect(event)} to be numeric, got: #{inspect(value)}"
        end

        assert metadata == %{}
      end

      refute_received _anything_else
    end
  end

  defp broadway_duration_metrics do
    names = MapSet.new(@broadway_duration_metric_names)
    Enum.filter(Telemetry.metrics(), &MapSet.member?(names, &1.name))
  end

  defp metric_by_name(name), do: Enum.find(Telemetry.metrics(), &(&1.name == name))

  defp clickhouse_batch_metrics do
    Enum.filter(Telemetry.metrics(), &(&1.name == @clickhouse_batch_metric_name))
  end

  defp drop_stale_metrics do
    Enum.filter(Telemetry.metrics(), &(&1.name == @drop_stale_metric_name))
  end

  defp requeue_deduplicated_metrics do
    Enum.filter(Telemetry.metrics(), &(&1.name == @requeue_deduplicated_metric_name))
  end

  defp ch_metric(name) do
    [metric] = Enum.filter(Telemetry.metrics(), &(&1.name == name))
    metric
  end

  defp read_pool_metric(name) do
    [metric] = Enum.filter(Telemetry.metrics(), &(&1.name == name))
    metric
  end
end
