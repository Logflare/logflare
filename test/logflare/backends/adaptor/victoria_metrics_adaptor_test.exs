defmodule Logflare.Backends.Adaptor.VictoriaMetricsAdaptorTest do
  use Logflare.DataCase, async: false

  import ExUnit.CaptureLog

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.SourceSup
  alias Logflare.LogEvent
  alias Logflare.SystemMetrics.AllLogsLogged
  alias Logflare.Utils.SSRF

  @subject Logflare.Backends.Adaptor.VictoriaMetricsAdaptor
  @client Logflare.Backends.Adaptor.WebhookAdaptor.Client

  # docker-compose `vm` service — see docker-compose.yml
  @vm_base_url "http://localhost:8428"
  @vm_remote_write_url @vm_base_url <> "/api/v1/write"
  # Freshly written samples take a few seconds to become searchable in VM.
  @vm_retry [sleep: 250, duration: 30_000]

  setup do
    start_supervised!(AllLogsLogged)
    :ok
  end

  describe "cast_config/validate_config" do
    setup do
      stub(SSRF, :safe_resolve, fn _ -> {:ok, {1, 2, 3, 4}} end)
      :ok
    end

    test "skips further validation when the URL already has an error" do
      reject(&SSRF.safe_resolve/1)

      missing = Adaptor.cast_and_validate_config(@subject, %{})
      assert %{url: ["can't be blank"]} = errors_on(missing)

      invalid =
        Adaptor.cast_and_validate_config(@subject, %{url: 42}, %{url: @vm_remote_write_url})

      assert %{url: ["is invalid"]} = errors_on(invalid)
    end

    test "valid with url only" do
      assert Adaptor.cast_and_validate_config(@subject, %{"url" => @vm_remote_write_url}).valid?
    end

    test "rejects invalid remote write URLs" do
      for url <- [
            "not-a-url",
            "ftp://example.com/api/v1/write",
            "https:///api/v1/write",
            "https://example.com:65536/api/v1/write",
            "https://example.com/api/v1/write with spaces"
          ] do
        changeset = Adaptor.cast_and_validate_config(@subject, %{url: url})
        assert %{url: ["must be a valid HTTP or HTTPS URL with a host"]} = errors_on(changeset)
      end
    end

    test "requires URL credentials to be supplied as an Authorization header" do
      changeset =
        Adaptor.cast_and_validate_config(@subject, %{
          url: "https://example-user:example-password@example.com/api/v1/write"
        })

      assert %{url: ["remove credentials from the URL and use the Authorization header"]} =
               errors_on(changeset)
    end

    test "rejects invalid header names and non-string values" do
      for {headers, message} <- [
            {%{"" => "1"}, "names must be valid HTTP field names"},
            {%{"x retry" => "1"}, "names must be valid HTTP field names"},
            {%{"x-retry" => 42}, "values must be strings"},
            {%{"x-retry" => nil}, "values must be strings"}
          ] do
        changeset =
          Adaptor.cast_and_validate_config(@subject, %{
            url: @vm_remote_write_url,
            headers: headers
          })

        assert %{headers: [^message]} = errors_on(changeset)
      end
    end

    test "accepts optional labels map" do
      assert Adaptor.cast_and_validate_config(@subject, %{
               "url" => "http://vm:8428/api/v1/write",
               "labels" => %{"env" => "prod"}
             }).valid?
    end

    test "partial updates preserve omitted fields and restore masked credentials" do
      existing = %{
        url: "https://vm.example.com/api/v1/write",
        headers: %{"authorization" => "Bearer token"},
        labels: %{"env" => "prod"}
      }

      labels = %{"env" => "test"}
      params = %{@subject.redact_config(existing) | labels: labels}

      changeset = Adaptor.cast_and_validate_config(@subject, params, existing)

      assert changeset.valid?

      assert Ecto.Changeset.apply_changes(changeset) == %{existing | labels: labels}

      url = "https://vm.example.com/api/v1/another"
      partial = Adaptor.cast_and_validate_config(@subject, %{url: url}, existing)

      assert partial.valid?
      assert Ecto.Changeset.apply_changes(partial) == %{existing | url: url}
    end
  end

  describe "validate_config/1 SSRF" do
    test "rejects private destinations" do
      changeset =
        Adaptor.cast_and_validate_config(@subject, %{
          "url" => "http://127.0.0.1:8428/api/v1/write"
        })

      refute changeset.valid?
      assert {_msg, [validation: :ssrf]} = changeset.errors[:url]
    end
  end

  describe "redact_config/1" do
    test "redacts credentials in headers and URL userinfo and omits legacy fields" do
      redacted =
        @subject.redact_config(%{
          url: "https://user:secret@vm.example.com/api/v1/write",
          username: "user",
          password: "secret",
          headers: %{"authorization" => "Bearer token", "x-tenant" => "acme"}
        })

      assert redacted == %{
               url: "https://REDACTED@vm.example.com/api/v1/write",
               headers: %{"authorization" => "REDACTED", "x-tenant" => "acme"}
             }
    end

    test "leaves a config without secrets readable" do
      assert @subject.redact_config(%{url: @vm_remote_write_url}) ==
               %{url: @vm_remote_write_url, headers: %{}}
    end
  end

  describe "transform_config/1" do
    test "sends one canonical copy of each protocol header" do
      authorization = "Basic " <> Base.encode64("user:pass")

      backend =
        build(:backend,
          type: :victoria_metrics,
          config: %{
            url: @vm_remote_write_url,
            headers: %{
              "Authorization" => authorization,
              "Content-Type" => "text/plain",
              "X-Tenant" => "acme"
            }
          }
        )

      assert %{headers: headers, gzip: false, http: "http1"} = @subject.transform_config(backend)

      assert headers == %{
               "authorization" => authorization,
               "content-encoding" => "snappy",
               "content-type" => "application/x-protobuf",
               "x-prometheus-remote-write-version" => "0.1.0",
               "x-tenant" => "acme"
             }
    end
  end

  describe "test_connection/1 (error handling)" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)

      backend =
        insert(:backend,
          type: :victoria_metrics,
          sources: [source],
          config: %{url: "http://vm:8428/api/v1/write"}
        )

      [backend: backend]
    end

    test "returns error on non-2xx response", %{backend: backend} do
      @client
      |> expect(:send, fn _req -> {:ok, %Tesla.Env{status: 401, body: "unauthorized"}} end)

      assert {:error, :http_client_error} = @subject.test_connection(backend)
    end

    test "sends a valid snappy-encoded empty write request", %{backend: backend} do
      test_pid = self()

      @client
      |> expect(:send, fn opts ->
        send(test_pid, {:body, opts[:body]})
        {:ok, %Tesla.Env{status: 204}}
      end)

      assert :ok = @subject.test_connection(backend)
      assert_received {:body, <<0>>}
      assert {:ok, ""} = :snappyer.decompress(<<0>>)
    end

    test "returns error on transport failure", %{backend: backend} do
      @client
      |> expect(:send, fn _req -> {:error, :nxdomain} end)

      assert {:error, :unknown_error} = @subject.test_connection(backend)
    end
  end

  describe "format_batch/1" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user, name: "myservice")
      [source: source]
    end

    test "gauge event produces single TimeSeries", %{source: source} do
      le =
        metric_event(source,
          event_message: "http.server.duration",
          metric_type: "gauge",
          value: 42.5,
          timestamp: 1_700_000_000_000_000_000,
          attributes: %{"method" => "GET", "status" => "200"}
        )

      assert [ts] = decode([le])
      assert [sample] = ts.samples
      assert sample.value == 42.5
      assert sample.timestamp == 1_700_000_000_000

      assert %{
               "__name__" => "http_server_duration",
               "source" => "myservice",
               "method" => "GET",
               "status" => "200"
             } = label_map(ts)
    end

    test "exports native JSON gauges", %{source: source} do
      timestamp_ms = 1_700_000_000_123

      params = %{
        "metric" => "queue.depth",
        "gauge" => 42.5,
        "timestamp" => timestamp_ms * 1_000_000
      }

      le =
        params |> LogEvent.make(%{source: source}) |> LogEvent.apply_custom_event_message(source)

      assert le.event_type == :metric
      assert [ts] = decode([le])
      assert %{"__name__" => "queue_depth", "source" => "myservice"} = label_map(ts)
      assert [%{value: 42.5, timestamp: ^timestamp_ms}] = ts.samples
    end

    test "gauge collisions keep the latest timestamp per series and millisecond",
         %{source: source} do
      timestamp_ms = 1_700_000_000_000

      events =
        for {offset_ns, value, method} <- [
              {1_000_000, 3, "GET"},
              {900_000, 7, "GET"},
              {900_000, 2, "GET"},
              {100_000, 9, "GET"},
              {100_000, 4, "POST"}
            ] do
          metric_event(source,
            metric_type: "gauge",
            value: value,
            timestamp: timestamp_ms * 1_000_000 + offset_ns,
            attributes: %{"method" => method}
          )
        end

      assert [get, post] = events |> decode() |> Enum.sort_by(&label_map(&1)["method"])
      assert label_map(get)["method"] == "GET"
      assert label_map(post)["method"] == "POST"

      assert Enum.map(get.samples, &{&1.timestamp, &1.value}) == [
               {timestamp_ms, 2.0},
               {timestamp_ms + 1, 3.0}
             ]

      assert [%{timestamp: ^timestamp_ms, value: 4.0}] = post.samples
    end

    test "sum samples share a series sorted by timestamp", %{source: source} do
      events =
        for {offset, value} <- [{0, 100}, {2, 300}, {1, 200}] do
          metric_event(source,
            event_message: "requests_total",
            metric_type: "sum",
            value: value,
            timestamp: 1_700_000_000_000_000_000 + offset * 1_000_000_000
          )
        end

      assert [ts] = decode(events)
      assert label_map(ts)["__name__"] == "requests_total"

      assert Enum.map(ts.samples, &{&1.timestamp, &1.value}) == [
               {1_700_000_000_000, 100.0},
               {1_700_000_001_000, 200.0},
               {1_700_000_002_000, 300.0}
             ]
    end

    test "histogram event produces _count, _sum, and cumulative _bucket series",
         %{source: source} do
      le =
        metric_event(source,
          event_message: "latency",
          metric_type: "histogram",
          count: 10,
          sum: 500.0,
          bucket_counts: [2, 5, 3],
          explicit_bounds: [100.0, 500.0]
        )

      timeseries = decode([le])
      names = Enum.map(timeseries, &label_map(&1)["__name__"])

      assert "latency_count" in names
      assert "latency_sum" in names
      assert "latency_bucket" in names

      assert %{
               "100" => [%{value: 2.0}],
               "500" => [%{value: 7.0}],
               "+Inf" => [%{value: 10.0}]
             } = buckets(timeseries, "latency_bucket")
    end

    test "histogram collisions keep all components from the same point", %{source: source} do
      timestamp_ms = 1_700_000_000_000

      latest =
        metric_event(source,
          event_message: "latency",
          metric_type: "histogram",
          count: 6,
          sum: 250.0,
          bucket_counts: [1, 3, 2],
          explicit_bounds: [100.0, 300.0],
          timestamp: timestamp_ms * 1_000_000 + 900_000
        )

      older =
        metric_event(source,
          event_message: "latency",
          metric_type: "histogram",
          count: 10,
          sum: 500.0,
          bucket_counts: [2, 5, 3],
          explicit_bounds: [100.0, 500.0],
          timestamp: timestamp_ms * 1_000_000 + 100_000
        )

      samples =
        for ts <- decode([latest, older]), into: %{} do
          labels = label_map(ts)
          assert [%{timestamp: ^timestamp_ms, value: value}] = ts.samples
          {{labels["__name__"], labels["le"]}, value}
        end

      assert samples == %{
               {"latency_count", nil} => 6.0,
               {"latency_sum", nil} => 250.0,
               {"latency_bucket", "100"} => 1.0,
               {"latency_bucket", "300"} => 4.0,
               {"latency_bucket", "+Inf"} => 6.0
             }
    end

    test "formats le bounds as plain decimals", %{source: source} do
      le =
        metric_event(source,
          event_message: "latency",
          metric_type: "histogram",
          count: 4,
          sum: 1.0,
          bucket_counts: [1, 1, 1, 1, 0],
          explicit_bounds: [1.0e-9, 0.005, 2.5, 1000.0]
        )

      assert ["+Inf", "0.000000001", "0.005", "1000", "2.5"] =
               [le] |> decode() |> buckets("latency_bucket") |> Map.keys() |> Enum.sort()
    end

    test "maps service resource attributes to job and instance", %{source: source} do
      le =
        metric_event(source,
          metric_type: "gauge",
          value: 1.0,
          resource: %{
            "service.name" => "checkout",
            "service.namespace" => "shop",
            "service.instance.id" => "checkout-1"
          }
        )

      assert [ts] = decode([le])
      assert %{"job" => "shop/checkout", "instance" => "checkout-1"} = label_map(ts)
    end

    test "uses service.name alone as job when there is no namespace", %{source: source} do
      le =
        metric_event(source,
          metric_type: "gauge",
          value: 1.0,
          resource: %{"service.name" => "checkout"}
        )

      assert [ts] = decode([le])
      labels = label_map(ts)
      assert labels["job"] == "checkout"
      refute Map.has_key?(labels, "instance")
    end

    test "keeps colliding attributes as exported_ labels", %{source: source} do
      le =
        metric_event(source,
          metric_type: "gauge",
          value: 1.0,
          resource: %{"service.name" => "checkout"},
          attributes: %{"source" => "client", "job" => "batch", "region" => "eu"}
        )

      assert [ts] = decode([le])

      assert %{
               "source" => "myservice",
               "job" => "checkout",
               "exported_source" => "client",
               "exported_job" => "batch",
               "region" => "eu"
             } = label_map(ts)
    end

    test "omits attribute values that cannot be encoded as labels", %{source: source} do
      le =
        metric_event(source,
          event_message: "jobs",
          metric_type: "gauge",
          value: 1.0,
          resource: %{"service.name" => "checkout", "service.instance.id" => <<255>>},
          attributes: %{
            "queue" => "défaut",
            "retry" => true,
            "ratio" => 1000.0,
            "raw" => <<255>>,
            "tags" => ["a", 0.3],
            "http" => %{"method" => "GET"}
          }
        )

      assert [ts] = decode([le])
      labels = label_map(ts)

      assert %{"queue" => "défaut", "retry" => "true", "ratio" => "1000", "job" => "checkout"} =
               labels

      refute Map.has_key?(labels, "raw")
      refute Map.has_key?(labels, "instance")
      refute Map.has_key?(labels, "tags")
      refute Map.has_key?(labels, "http")
    end

    test "sanitizes metric and label names into Prometheus identifiers", %{source: source} do
      le =
        metric_event(source,
          event_message: "9lives.req/sec-é:x",
          metric_type: "gauge",
          value: 1.0,
          attributes: %{"http.route" => "/", "1st" => "a"}
        )

      assert [ts] = decode([le])
      labels = label_map(ts)

      assert labels["__name__"] == "_9lives_req_sec___:x"
      # LogEvent.make/2 has already normalized the attribute keys
      assert labels["_http_route"] == "/"
      assert labels["_1st"] == "a"
    end

    test "drops unrepresentable events with a warning and telemetry", %{source: source} do
      attach_drop_handler()

      json_delta =
        LogEvent.make(
          %{
            "event_message" => "native.delta",
            "metric_type" => "sum",
            "aggregationTemporality" => "delta",
            "value" => 9
          },
          %{source: source}
        )

      events = [
        build(:log_event, source: source, event_message: "hello"),
        json_delta,
        metric_event(source, metric_type: "exponential_histogram", count: 1),
        metric_event(source,
          metric_type: "sum",
          is_monotonic: true,
          aggregation_temporality: "delta",
          value: 1
        ),
        metric_event(source,
          metric_type: "sum",
          is_monotonic: false,
          aggregation_temporality: "cumulative",
          aggregationTemporality: "delta",
          value: 3
        ),
        metric_event(source,
          metric_type: "histogram",
          aggregation_temporality: "delta",
          count: 1,
          bucket_counts: [1],
          explicit_bounds: []
        ),
        metric_event(source, event_message: "kept", metric_type: "gauge", value: 1.0)
      ]

      log = capture_log(fn -> assert [_ts] = decode(events) end)

      assert log =~ "Dropping 5 of 7 VictoriaMetrics metric event(s)"
      assert_received {:drop, %{count: 1}, %{reason: :not_a_metric}}
      assert_received {:drop, %{count: 1}, %{reason: :unsupported_type}}
      assert_received {:drop, %{count: 4}, %{reason: :non_cumulative}}
    end

    test "drops malformed data points without losing the batch", %{source: source} do
      attach_drop_handler()

      malformed = [
        [event_message: 123, metric_type: "gauge", value: 1.0],
        [metric_type: "gauge"],
        [metric_type: "gauge", value: "12"],
        [metric_type: "histogram", count: 1, bucket_counts: ["1"]],
        [metric_type: "histogram", count: 2, bucket_counts: [1, 1], explicit_bounds: ["1"]],
        [
          metric_type: "histogram",
          count: 3,
          bucket_counts: [1, 1, 1],
          explicit_bounds: [2.0, 1.0]
        ],
        [metric_type: "histogram", count: 3, bucket_counts: [1, 1, 1], explicit_bounds: [1.0, 1]],
        [metric_type: "histogram", count: 5, bucket_counts: [2, 3], explicit_bounds: [1.0, 2.0]],
        [metric_type: "histogram", count: 1, explicit_bounds: [1.0]],
        [metric_type: "histogram", count: 1, bucket_counts: [5, 0], explicit_bounds: [1.0]],
        [metric_type: "histogram", count: -1]
      ]

      events =
        Enum.map(malformed, &metric_event(source, &1)) ++
          [metric_event(source, event_message: "kept", metric_type: "gauge", value: 1.0)]

      log = capture_log(fn -> assert [_ts] = decode(events) end)

      assert log =~ "Dropping 11 of 12"
      assert_received {:drop, %{count: 11}, %{reason: :invalid}}
    end

    test "sends NaN, infinite and out-of-range values as IEEE specials", %{source: source} do
      events =
        for {name, value} <- [nan: :nan, inf: :infinity, neg: :negative_infinity, big: 10 ** 400] do
          metric_event(source, event_message: "#{name}", metric_type: "gauge", value: value)
        end

      values = Map.new(decode(events), &{label_map(&1)["__name__"], hd(&1.samples).value})

      assert values == %{
               "nan" => :nan,
               "inf" => :infinity,
               "neg" => :negative_infinity,
               "big" => :infinity
             }
    end

    test "leaves out _sum when the histogram has no sum", %{source: source} do
      le =
        metric_event(source,
          event_message: "latency",
          metric_type: "histogram",
          count: 3,
          bucket_counts: [1, 2],
          explicit_bounds: [1.0]
        )

      names = [le] |> decode() |> Enum.map(&label_map(&1)["__name__"]) |> Enum.uniq()

      assert Enum.sort(names) == ["latency_bucket", "latency_count"]
    end

    test "always sends a +Inf bucket holding the count", %{source: source} do
      without_buckets =
        metric_event(source, event_message: "no_buckets", metric_type: "histogram", count: 4)

      with_buckets =
        metric_event(source,
          event_message: "overflow",
          metric_type: "histogram",
          count: 9,
          bucket_counts: [1, 2, 6],
          explicit_bounds: [1.0, 2.0]
        )

      timeseries = decode([without_buckets, with_buckets])

      assert %{"+Inf" => [%{value: 4.0}]} = buckets(timeseries, "no_buckets_bucket")

      assert %{"1" => [%{value: 1.0}], "2" => [%{value: 3.0}], "+Inf" => [%{value: 9.0}]} =
               buckets(timeseries, "overflow_bucket")
    end

    test "skips empty label names and values", %{source: source} do
      le = metric_event(source, metric_type: "gauge", value: 1.0, attributes: %{"kept" => "x"})

      [ts] =
        [le]
        |> @subject.format_batch(%{labels: %{"" => "x", "empty" => ""}})
        |> decode_payload()

      labels = label_map(ts)
      assert labels["kept"] == "x"
      refute Map.has_key?(labels, "")
      refute Map.has_key?(labels, "empty")
    end

    test "prefixes exported_ again when the exported name is taken", %{source: source} do
      le =
        metric_event(source,
          metric_type: "gauge",
          value: 1.0,
          attributes: %{"source" => "client", "exported_source" => "proxy"}
        )

      assert [ts] = decode([le])

      assert %{
               "source" => "myservice",
               "exported_source" => "proxy",
               "exported_exported_source" => "client"
             } = label_map(ts)
    end

    test "does not warn when every event is sent", %{source: source} do
      le = metric_event(source, metric_type: "gauge", value: 1.0)

      refute capture_log(fn -> assert [_ts] = decode([le]) end) =~ "VictoriaMetrics"
    end
  end

  describe "format_batch/2" do
    test "merges config labels into every series, overriding attributes" do
      insert(:plan)
      source = insert(:source, user: insert(:user))

      le =
        metric_event(source,
          event_message: "jobs",
          metric_type: "gauge",
          value: 1.0,
          attributes: %{"env" => "staging", "queue" => "default"}
        )

      [ts] =
        [le]
        |> @subject.format_batch(%{labels: %{"env" => "prod", "deploy.region" => "eu"}})
        |> decode_payload()

      assert %{"env" => "prod", "deploy_region" => "eu", "queue" => "default"} = label_map(ts)
    end

    test "keeps config labels with reserved names as exported_ labels" do
      insert(:plan)
      source = insert(:source, user: insert(:user), name: "configured")
      le = metric_event(source, metric_type: "gauge", value: 1.0)

      [ts] =
        [le]
        |> @subject.format_batch(%{labels: %{"job" => "static", "source" => "static"}})
        |> decode_payload()

      labels = label_map(ts)
      assert %{"source" => "configured", "exported_job" => "static"} = labels
      assert labels["exported_source"] == "static"
      refute Map.has_key?(labels, "job")
    end
  end

  # Runs in CI: drives the real Broadway pipeline and captures the HTTP request at the
  # client boundary, so no VictoriaMetrics instance is needed.
  describe "pipeline" do
    setup :set_mimic_global

    setup do
      stub(Logflare.Google.BigQuery, :get_table, fn _ -> {:error, :not_found} end)
      insert(:plan)
      source = insert(:source, user: insert(:user), name: "pipeline_source")

      backend =
        insert(:backend,
          type: :victoria_metrics,
          user: source.user,
          sources: [source],
          config: %{url: @vm_remote_write_url, labels: %{"env" => "test"}}
        )

      start_supervised!({SourceSup, source})
      [source: source, backend: backend]
    end

    test "quietly filters batches containing only logs and traces", %{
      source: source,
      backend: backend
    } do
      attach_drop_handler()
      reject(&@client.send/1)

      pipeline =
        Backends.via_source(source, Logflare.Backends.Adaptor.WebhookAdaptor.Pipeline, backend)

      log = build(:log_event, source: source, event_message: "hello")
      trace = build(:log_event, source: source, metadata: %{"type" => "span"})

      output =
        capture_log(fn ->
          ref = Broadway.test_batch(pipeline, [log, trace])
          assert_receive {:ack, ^ref, [_, _], []}, 5_000
        end)

      assert_received {:drop, %{count: 2}, %{reason: :not_a_metric}}
      refute output =~ "Skipped webhook batch"
      refute output =~ "VictoriaMetrics metric event(s)"
    end

    test "sends metric batches as snappy remote write requests", %{source: source} do
      test_pid = self()

      expect(@client, :send, fn opts ->
        send(test_pid, {:sent, opts})
        {:ok, %Tesla.Env{status: 204}}
      end)

      le =
        metric_event(source,
          event_message: "pipeline.gauge",
          metric_type: "gauge",
          value: 2.0,
          attributes: %{"queue" => "default"}
        )

      assert {:ok, _} = Backends.ingest_logs([le], source)
      assert_receive {:sent, opts}, 5_000

      assert opts[:url] == @vm_remote_write_url
      assert opts[:gzip] == false
      assert opts[:headers]["content-encoding"] == "snappy"

      assert [ts] = decode_payload(opts[:body])

      assert %{
               "__name__" => "pipeline_gauge",
               "source" => "pipeline_source",
               "queue" => "default",
               "env" => "test"
             } = label_map(ts)
    end
  end

  # Run with the docker-compose vm service and --include integration.
  describe "victoriametrics e2e" do
    @tag :integration
    test "routes ingested metrics through a drain rule to VictoriaMetrics" do
      # Allow the local receiver through the loopback check from the supervised pipeline.
      stub(SSRF, :safe_resolve, fn
        host when host in ["localhost", "127.0.0.1"] -> {:ok, {127, 0, 0, 1}}
        host -> Mimic.call_original(SSRF, :safe_resolve, [host])
      end)

      stub(Finch, :request, fn
        %{host: host, port: 8428} = request, pool, opts when host in ["localhost", "127.0.0.1"] ->
          Mimic.call_original(Finch, :request, [request, pool, opts])

        _request, _pool, _opts ->
          {:error, :unexpected_external_request}
      end)

      stub(Logflare.Google.BigQuery, :get_table, fn _ -> {:error, :not_found} end)
      insert(:plan)
      user = insert(:user)

      assert {:ok, backend} =
               Backends.create_backend(user, %{
                 name: "VictoriaMetrics",
                 type: :victoria_metrics,
                 config: %{url: @vm_remote_write_url}
               })

      rule = build(:rule, backend: backend, lql_string: "event_message:~vm")

      source =
        insert(:source, user: user, name: "vm_e2e_#{Ecto.UUID.generate()}", rules: [rule])

      start_supervised!({SourceSup, source})
      assert :ok = Backends.test_connection(backend)

      timestamp_ms = System.system_time(:millisecond) - 10_000
      timestamp_ns = timestamp_ms * 1_000_000 + 123_456
      attributes = %{"env" => "test"}
      resource = %{"service.name" => "checkout"}

      gauge =
        metric_event(source,
          event_message: "vm.gauge",
          metric_type: "gauge",
          value: 42.0,
          timestamp: timestamp_ns,
          attributes: attributes,
          resource: resource
        )

      histogram =
        metric_event(source,
          event_message: "vm.histogram",
          metric_type: "histogram",
          aggregation_temporality: "cumulative",
          count: 3,
          sum: 6.25,
          bucket_counts: [1, 1, 1],
          explicit_bounds: [1.0, 2.0],
          timestamp: timestamp_ns,
          attributes: attributes,
          resource: resource
        )

      unmatched_gauge =
        metric_event(source, event_message: "other.gauge", metric_type: "gauge", value: 42.0)

      assert {:ok, 3} = Backends.ingest_logs([gauge, histogram, unmatched_gauge], source)

      params = URI.encode_query(%{"match[]" => ~s({source="#{source.name}"})})

      TestUtils.retry_assert(@vm_retry, fn ->
        assert {:ok, %{status_code: 200, body: body}} =
                 HTTPoison.get(@vm_base_url <> "/api/v1/export?" <> params)

        rows = String.split(body, "\n", trim: true)
        assert length(rows) == 6

        samples =
          for line <- rows, into: %{} do
            assert %{"metric" => labels, "timestamps" => [^timestamp_ms], "values" => [value]} =
                     Jason.decode!(line)

            assert %{"source" => source_name, "job" => "checkout", "env" => "test"} = labels
            assert source_name == source.name
            {{labels["__name__"], labels["le"]}, value}
          end

        assert samples == %{
                 {"vm_gauge", nil} => 42,
                 {"vm_histogram_count", nil} => 3,
                 {"vm_histogram_sum", nil} => 6.25,
                 {"vm_histogram_bucket", "1"} => 1,
                 {"vm_histogram_bucket", "2"} => 2,
                 {"vm_histogram_bucket", "+Inf"} => 3
               }
      end)
    end
  end

  defp decode(log_events) do
    log_events
    |> @subject.format_batch()
    |> decode_payload()
  end

  defp decode_payload(payload) do
    {:ok, decompressed} = :snappyer.decompress(payload)
    Prometheus.WriteRequest.decode(decompressed).timeseries
  end

  defp metric_event(source, attrs) do
    defaults = %{source: source, event_message: "metric", metadata: %{"type" => "metric"}}
    build(:log_event, Map.merge(defaults, Map.new(attrs)))
  end

  defp buckets(timeseries, name) do
    for ts <- timeseries, labels = label_map(ts), labels["__name__"] == name, into: %{} do
      {labels["le"], ts.samples}
    end
  end

  defp attach_drop_handler do
    test_pid = self()
    handler_id = {__MODULE__, make_ref()}

    :telemetry.attach(
      handler_id,
      [:logflare, :backends, :victoria_metrics, :drop],
      fn _event, measurements, metadata, _config ->
        send(test_pid, {:drop, measurements, metadata})
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach(handler_id) end)
  end

  defp label_map(timeseries) do
    Map.new(timeseries.labels, fn %{name: k, value: v} -> {k, v} end)
  end
end
