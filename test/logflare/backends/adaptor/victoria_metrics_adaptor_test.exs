defmodule Logflare.Backends.Adaptor.VictoriaMetricsAdaptorTest do
  use Logflare.DataCase, async: false

  import ExUnit.CaptureLog

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.SourceSup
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

    test "requires URL credentials to be supplied as an Authorization header" do
      changeset =
        Adaptor.cast_and_validate_config(@subject, %{
          url: "https://example-user:example-password@example.com/api/v1/write"
        })

      assert %{url: ["remove credentials from the URL and use the Authorization header"]} =
               errors_on(changeset)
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

  describe "format_batch" do
    setup do
      insert(:plan)
      [source: insert(:source, user: insert(:user), name: "myservice")]
    end

    test "gauge event produces single TimeSeries", %{source: source} do
      le =
        build(:metric_event,
          source: source,
          event_message: "http.server.duration",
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
               "source_name" => "myservice",
               "method" => "GET",
               "status" => "200"
             } = label_map(ts)
    end

    test "sum samples share a series sorted by timestamp", %{source: source} do
      events =
        for {offset, value} <- [{0, 100}, {2, 300}, {1, 200}] do
          build(:metric_event,
            source: source,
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

    test "drops unrepresentable events with a warning and telemetry", %{source: source} do
      attach_drop_handler()

      events = [
        build(:log_event, source: source),
        build(:metric_event, source: source, metric_type: "summary"),
        build(:metric_event, source: source, value: nil),
        build(:histogram_event, source: source, aggregation_temporality: "delta"),
        build(:metric_event, source: source)
      ]

      log = capture_log(fn -> assert [_ts] = decode(events) end)

      assert log =~ "Dropping 3 of 5 VictoriaMetrics metric event(s)"

      for reason <- [:not_a_metric, :unsupported_type, :invalid, :non_cumulative] do
        assert_received {:drop, %{count: 1}, %{reason: ^reason}}
      end
    end

    test "does not warn when every event is sent", %{source: source} do
      le = build(:metric_event, source: source)

      refute capture_log(fn -> assert [_ts] = decode([le]) end) =~ "VictoriaMetrics"
    end

    test "merges config labels into every series, overriding attributes", %{source: source} do
      le =
        build(:metric_event,
          source: source,
          event_message: "jobs",
          attributes: %{"env" => "staging", "queue" => "default"}
        )

      [ts] =
        [le]
        |> @subject.format_batch(%{labels: %{"env" => "prod", "deploy.region" => "eu"}})
        |> decode_payload()

      assert %{"env" => "prod", "deploy_region" => "eu", "queue" => "default"} = label_map(ts)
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
        build(:metric_event,
          source: source,
          event_message: "pipeline.gauge",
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
               "source_name" => "pipeline_source",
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
        build(:metric_event,
          source: source,
          event_message: "vm.gauge",
          value: 42.0,
          timestamp: timestamp_ns,
          attributes: attributes,
          resource: resource
        )

      histogram =
        build(:histogram_event,
          source: source,
          event_message: "vm.histogram",
          count: 3,
          sum: 6.25,
          bucket_counts: [1, 1, 1],
          explicit_bounds: [1.0, 2.0],
          timestamp: timestamp_ns,
          attributes: attributes,
          resource: resource
        )

      unmatched_gauge =
        build(:metric_event, source: source, event_message: "other.gauge", value: 42.0)

      assert {:ok, 3} = Backends.ingest_logs([gauge, histogram, unmatched_gauge], source)

      params = URI.encode_query(%{"match[]" => ~s({source_name="#{source.name}"})})

      TestUtils.retry_assert(@vm_retry, fn ->
        assert {:ok, %{status_code: 200, body: body}} =
                 HTTPoison.get(@vm_base_url <> "/api/v1/export?" <> params)

        rows = String.split(body, "\n", trim: true)
        assert length(rows) == 6

        samples =
          for line <- rows, into: %{} do
            assert %{"metric" => labels, "timestamps" => [^timestamp_ms], "values" => [value]} =
                     Jason.decode!(line)

            assert %{"source_name" => source_name, "job" => "checkout", "env" => "test"} = labels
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
