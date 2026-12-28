defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.IngesterTest do
  use Logflare.DataCase, async: false

  import Logflare.ClickHouseMappedEvents
  import Mimic

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.Ingester
  alias Logflare.Mapper.ConfigStore

  setup_all do
    case ConfigStore.start_link([]) do
      {:ok, _pid} -> :ok
      {:error, {:already_started, _pid}} -> :ok
    end

    :ok
  end

  setup :verify_on_exit!

  describe "encode_row/2 for logs" do
    test "encodes as iodata" do
      event = build_mapped_log_event(message: "test message")

      encoded = Ingester.encode_row(event, :log)
      assert is_list(encoded)
      assert IO.iodata_length(encoded) > 0
    end

    test "encodes source_uuid as string (not UUID binary)" do
      source = build(:source)
      event = build_mapped_log_event(source: source, message: "test")

      encoded = Ingester.encode_row(event, :log)
      binary = IO.iodata_to_binary(encoded)

      source_uuid_str = Atom.to_string(event.source_uuid)

      <<_id::binary-size(16), rest::binary>> = binary

      source_uuid_len = byte_size(source_uuid_str)
      <<^source_uuid_len, encoded_uuid::binary-size(source_uuid_len), _rest::binary>> = rest
      assert encoded_uuid == source_uuid_str
    end

    test "includes event_message in encoded output" do
      event = build_mapped_log_event(message: "hello world")

      encoded = Ingester.encode_row(event, :log)
      binary = IO.iodata_to_binary(encoded)

      assert binary =~ "hello world"
    end

    test "includes mapped scalar fields from realistic input" do
      event =
        build_mapped_log_event(
          message: "test msg",
          body: %{
            "trace_id" => "trace-123",
            "metadata" => %{"level" => "error"},
            "project" => "my-project"
          }
        )

      encoded = Ingester.encode_row(event, :log)
      binary = IO.iodata_to_binary(encoded)

      assert binary =~ "trace-123"
      assert binary =~ "ERROR"
      assert binary =~ "my-project"
    end

    test "encodes log_attributes from mapped input" do
      event =
        build_mapped_log_event(
          message: "test msg",
          body: %{"custom_field" => "custom_value"}
        )

      encoded = Ingester.encode_row(event, :log)
      binary = IO.iodata_to_binary(encoded)

      assert binary =~ "custom_field"
      assert binary =~ "custom_value"
    end

    test "encodes a batch-constant mapping config without storing it in every body" do
      event = build_mapped_log_event(message: "test message")
      config_id = Ingester.encode_mapping_config_id(event.body["mapping_config_id"])
      event_without_config = %{event | body: Map.delete(event.body, "mapping_config_id")}

      assert IO.iodata_to_binary(Ingester.encode_row(event, :log)) ==
               IO.iodata_to_binary(Ingester.encode_row(event_without_config, :log, config_id))
    end
  end

  describe "encode_row/2 for metrics" do
    test "encodes as iodata" do
      event = build_mapped_metric_event()

      encoded = Ingester.encode_row(event, :metric)
      assert is_list(encoded)
      assert IO.iodata_length(encoded) > 0
    end

    test "encodes a batch-constant mapping config without storing it in every body" do
      event = build_mapped_metric_event()
      config_id = Ingester.encode_mapping_config_id(event.body["mapping_config_id"])
      event_without_config = %{event | body: Map.delete(event.body, "mapping_config_id")}

      assert IO.iodata_to_binary(Ingester.encode_row(event, :metric)) ==
               IO.iodata_to_binary(Ingester.encode_row(event_without_config, :metric, config_id))
    end

    test "includes metric fields in encoded output" do
      event =
        build_mapped_metric_event(body: %{"metric_name" => "http_requests"})

      encoded = Ingester.encode_row(event, :metric)
      binary = IO.iodata_to_binary(encoded)

      assert binary =~ "http_requests"
    end

    test "includes attributes as JSON" do
      event = build_mapped_metric_event(body: %{"host" => "web-1"})

      encoded = Ingester.encode_row(event, :metric)
      binary = IO.iodata_to_binary(encoded)

      assert binary =~ "host"
    end
  end

  describe "encode_row/2 for traces" do
    test "encodes as iodata" do
      event = build_mapped_trace_event()

      encoded = Ingester.encode_row(event, :trace)
      assert is_list(encoded)
      assert IO.iodata_length(encoded) > 0
    end

    test "encodes a batch-constant mapping config without storing it in every body" do
      event = build_mapped_trace_event()
      config_id = Ingester.encode_mapping_config_id(event.body["mapping_config_id"])
      event_without_config = %{event | body: Map.delete(event.body, "mapping_config_id")}

      assert IO.iodata_to_binary(Ingester.encode_row(event, :trace)) ==
               IO.iodata_to_binary(Ingester.encode_row(event_without_config, :trace, config_id))
    end

    test "includes trace fields in encoded output" do
      event =
        build_mapped_trace_event(
          body: %{
            "trace_id" => "t-abc",
            "span_id" => "s-def",
            "span_name" => "GET /users"
          }
        )

      encoded = Ingester.encode_row(event, :trace)
      binary = IO.iodata_to_binary(encoded)

      assert binary =~ "t-abc"
      assert binary =~ "s-def"
      assert binary =~ "GET /users"
    end

    test "includes span_attributes as JSON" do
      event = build_mapped_trace_event(body: %{"http.status_code" => "200"})

      encoded = Ingester.encode_row(event, :trace)
      binary = IO.iodata_to_binary(encoded)

      assert binary =~ "http.status_code"
    end
  end

  describe "encode_batch/2 for logs" do
    test "encodes multiple LogEvents" do
      events = [
        build_mapped_log_event(message: "first"),
        build_mapped_log_event(message: "second")
      ]

      batch = Ingester.encode_batch(events, :log)
      assert is_list(batch)

      encoded_row1 = Ingester.encode_row(Enum.at(events, 0), :log)
      encoded_row2 = Ingester.encode_row(Enum.at(events, 1), :log)

      assert IO.iodata_length(batch) ==
               IO.iodata_length(encoded_row1) + IO.iodata_length(encoded_row2)
    end

    test "handles single LogEvent" do
      events = [build_mapped_log_event(message: "only")]

      batch = Ingester.encode_batch(events, :log)
      single = Ingester.encode_row(Enum.at(events, 0), :log)
      assert batch == [single]
    end
  end

  describe "encode_batch/2 for metrics" do
    test "encodes multiple LogEvents" do
      events = [
        build_mapped_metric_event(message: "m1"),
        build_mapped_metric_event(message: "m2")
      ]

      batch = Ingester.encode_batch(events, :metric)
      assert is_list(batch)
      assert length(batch) == 2
    end
  end

  describe "encode_batch/2 for traces" do
    test "encodes single LogEvent" do
      events = [build_mapped_trace_event(message: "t1")]

      batch = Ingester.encode_batch(events, :trace)
      assert is_list(batch)
      assert length(batch) == 1
    end
  end

  describe "columns_for_type/1" do
    test "returns log columns" do
      columns = Ingester.columns_for_type(:log)
      assert "id" in columns
      assert "source_uuid" in columns
      assert "source_name" in columns
      assert "project" in columns
      assert "trace_id" in columns
      assert "span_id" in columns
      assert "trace_flags" in columns
      assert "severity_text" in columns
      assert "severity_number" in columns
      assert "service_name" in columns
      assert "event_message" in columns
      assert "scope_name" in columns
      assert "scope_version" in columns
      assert "scope_schema_url" in columns
      assert "resource_schema_url" in columns
      assert "resource_attributes" in columns
      assert "scope_attributes" in columns
      assert "log_attributes" in columns
      assert "ingested_at" in columns
      assert "timestamp" in columns
    end

    test "returns metric columns" do
      columns = Ingester.columns_for_type(:metric)
      assert "id" in columns
      assert "source_uuid" in columns
      assert "source_name" in columns
      assert "project" in columns
      assert "time_unix" in columns
      assert "start_time_unix" in columns
      assert "metric_name" in columns
      assert "metric_description" in columns
      assert "metric_unit" in columns
      assert "metric_type" in columns
      assert "service_name" in columns
      assert "event_message" in columns
      assert "scope_name" in columns
      assert "scope_version" in columns
      assert "resource_attributes" in columns
      assert "scope_attributes" in columns
      assert "attributes" in columns
      assert "aggregation_temporality" in columns
      assert "is_monotonic" in columns
      assert "flags" in columns
      assert "value" in columns
      assert "count" in columns
      assert "sum" in columns
      assert "min" in columns
      assert "max" in columns
      assert "scale" in columns
      assert "zero_count" in columns
      assert "positive_offset" in columns
      assert "negative_offset" in columns
      assert "ingested_at" in columns
      assert "timestamp" in columns
    end

    test "returns trace columns" do
      columns = Ingester.columns_for_type(:trace)
      assert "id" in columns
      assert "source_uuid" in columns
      assert "source_name" in columns
      assert "project" in columns
      assert "timestamp" in columns
      assert "trace_id" in columns
      assert "span_id" in columns
      assert "parent_span_id" in columns
      assert "trace_state" in columns
      assert "span_name" in columns
      assert "span_kind" in columns
      assert "service_name" in columns
      assert "event_message" in columns
      assert "duration" in columns
      assert "status_code" in columns
      assert "status_message" in columns
      assert "scope_name" in columns
      assert "scope_version" in columns
      assert "resource_attributes" in columns
      assert "span_attributes" in columns
      assert "ingested_at" in columns
    end
  end

  describe "too_many_parts?/1" do
    test "matches only the exact ClickHouse error code" do
      assert Ingester.too_many_parts?("Code: 252. DB::Exception: Too many parts in table.")
      refute Ingester.too_many_parts?("Code: 2529. DB::Exception: A hypothetical future error.")
    end
  end

  describe "error_class/1" do
    test "classifies a too-many-parts response body ahead of its HTTP status" do
      assert Ingester.error_class({:http, 500, "Code: 252. DB::Exception: Too many parts"}) ==
               :too_many_parts
    end

    test "classifies HTTP status ranges" do
      assert Ingester.error_class({:http, 429, "slow down"}) == :http_too_many_requests
      assert Ingester.error_class({:http, 503, "unavailable"}) == :http_server_error
      assert Ingester.error_class({:http, 400, "bad request"}) == :http_client_error
      assert Ingester.error_class({:http, 302, "moved"}) == :http_error
    end

    test "classifies wrapped Finch and Mint transport errors" do
      assert Ingester.error_class(%Finch.Error{reason: :pool_timeout}) == :pool_timeout
      assert Ingester.error_class(%Mint.TransportError{reason: :closed}) == :connection_closed

      assert Ingester.error_class(%Mint.TransportError{
               reason: {:tls_alert, {:bad_record_mac, "handshake failure"}}
             }) == :tls_alert
    end

    test "classifies Finch transport errors by their reason" do
      for {reason, class} <- [
            timeout: :timeout,
            econnrefused: :connection_refused,
            econnreset: :connection_reset,
            closed: :connection_closed,
            nxdomain: :dns_error
          ] do
        assert Ingester.error_class(%Finch.TransportError{reason: reason}) == class

        assert Ingester.error_class(%Finch.TransportError{reason: reason, phase: :connect}) ==
                 class
      end

      assert Ingester.error_class(%Finch.TransportError{
               reason: {:tls_alert, {:bad_certificate, ""}}
             }) ==
               :tls_alert

      assert Ingester.error_class(%Finch.TransportError{reason: :something_else}) == :unknown
    end

    test "classifies bare transport atoms" do
      assert Ingester.error_class(:timeout) == :timeout
      assert Ingester.error_class(:econnrefused) == :connection_refused
      assert Ingester.error_class(:econnreset) == :connection_reset
      assert Ingester.error_class(:nxdomain) == :dns_error
    end

    test "falls back to :unknown for unrecognized shapes" do
      assert Ingester.error_class("something unstructured") == :unknown
      assert Ingester.error_class({:weird, :shape}) == :unknown
      assert Ingester.error_class(:some_unmapped_atom) == :unknown
    end
  end

  describe "error_string/1" do
    test "renders a structured HTTP error exactly as the call site logged it before" do
      assert Ingester.error_string({:http, 400, "boom"}) == inspect("HTTP 400: boom")
    end

    test "escapes a multiline response body so the log entry stays on one line" do
      rendered = Ingester.error_string({:http, 500, "line one\nline two"})

      assert rendered == inspect("HTTP 500: line one\nline two")
      refute rendered =~ "\n"
    end

    test "bounds an oversized response body" do
      body = String.duplicate("x", 9_000)

      assert String.length(Ingester.error_string({:http, 500, body})) < String.length(body)
    end

    test "inspects any other reason" do
      assert Ingester.error_string(%Finch.Error{reason: :pool_timeout}) ==
               inspect(%Finch.Error{reason: :pool_timeout})

      assert Ingester.error_string(:closed) == ":closed"
    end
  end

  describe "insert/4" do
    setup do
      insert(:plan, name: "Free")
      {source, backend} = setup_clickhouse_test()

      {:ok, _supervisor_pid} = ClickHouseAdaptor.start_link(backend)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      Process.sleep(200)

      [source: source, backend: backend, table_name: table_name]
    end

    test "sends gzip-compressed body and content encoding in headers", %{
      backend: backend,
      table_name: table_name,
      source: source
    } do
      log_event = build_mapped_log_event(source: source, message: "Test compression default")

      Finch
      |> expect(:request, fn request, _pool, _opts ->
        headers = request.headers

        assert {"content-encoding", "gzip"} in headers,
               "Expected gzip content encoding in headers"

        <<first_byte, second_byte, _rest::binary>> = IO.iodata_to_binary(request.body)
        assert first_byte == 0x1F && second_byte == 0x8B, "Expected gzip compression in body"

        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok = Ingester.insert(backend, table_name, [log_event], :log)
    end

    test "does not retry TOO_MANY_PARTS responses", %{
      backend: backend,
      table_name: table_name
    } do
      response_body = "Code: 252. DB::Exception: Too many parts in table."

      Finch
      |> expect(:request, fn _request, _pool, _opts ->
        {:ok, %Finch.Response{status: 500, body: response_body}}
      end)

      assert {:error, {:http, 500, ^response_body}} =
               Ingester.insert_compressed(backend, table_name, :log, :zlib.gzip(""))
    end

    test "normalizes and retries a Finch pool checkout timeout", %{
      backend: backend,
      table_name: table_name
    } do
      # The real failure shape for an HTTP/1 pool: Finch.HTTP1.Pool catches NimblePool's
      # checkout exit and re-raises it, so this arrives as an exception rather than an
      # {:error, _} tuple. Two calls asserts the retry still happens after normalizing.
      Finch
      |> expect(:request, 2, fn _request, _pool, _opts ->
        raise """
        Finch was unable to provide a connection within the timeout due to excess queuing         for connections. Consider adjusting the pool size, count, timeout or reducing the         rate of requests if it is possible that the downstream service is unable to keep up         with the current rate.
        """
      end)

      assert {:error, :pool_timeout} =
               Ingester.insert_compressed(backend, table_name, :log, :zlib.gzip(""))
    end

    test "does not swallow an unrelated exception from the adapter", %{
      backend: backend,
      table_name: table_name
    } do
      Finch
      |> expect(:request, fn _request, _pool, _opts -> raise "unrelated boom" end)

      assert_raise RuntimeError, "unrelated boom", fn ->
        Ingester.insert_compressed(backend, table_name, :log, :zlib.gzip(""))
      end
    end

    test "retries a TLS alert transport error", %{
      backend: backend,
      table_name: table_name
    } do
      tls_alert = {:tls_alert, {:bad_record_mac, "decryption failed"}}

      Finch
      |> expect(:request, 2, fn _request, _pool, _opts ->
        {:error, tls_alert}
      end)

      assert {:error, ^tls_alert} =
               Ingester.insert_compressed(backend, table_name, :log, :zlib.gzip(""))
    end

    test "does not retry an unrecognized transport error", %{
      backend: backend,
      table_name: table_name
    } do
      Finch
      |> expect(:request, fn _request, _pool, _opts ->
        {:error, :ehostunreach}
      end)

      assert {:error, :ehostunreach} =
               Ingester.insert_compressed(backend, table_name, :log, :zlib.gzip(""))
    end

    test "includes column list in INSERT query", %{
      backend: backend,
      table_name: table_name,
      source: source
    } do
      log_event = build_mapped_log_event(source: source, message: "Test")

      Finch
      |> expect(:request, fn request, _pool, _opts ->
        url =
          to_string(request.scheme) <>
            "://" <>
            request.host <> ":" <> to_string(request.port) <> request.path <> "?" <> request.query

        assert url =~ "id",
               "Expected URL to contain column list, got: #{url}"

        assert url =~ "source_uuid",
               "Expected URL to contain source_uuid column, got: #{url}"

        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok = Ingester.insert(backend, table_name, [log_event], :log)
    end

    test "uses synchronous inserts when no settings are passed (no async parameters in URL)", %{
      backend: backend,
      table_name: table_name,
      source: source
    } do
      log_event = build_mapped_log_event(source: source, message: "Test")

      Finch
      |> expect(:request, fn request, _pool, _opts ->
        url =
          to_string(request.scheme) <>
            "://" <>
            request.host <> ":" <> to_string(request.port) <> request.path <> "?" <> request.query

        assert url =~ "query=INSERT",
               "Expected URL to contain INSERT query, got: #{url}"

        refute url =~ "async_insert",
               "Expected URL to NOT contain async_insert parameter, got: #{url}"

        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok = Ingester.insert(backend, table_name, [log_event], :log)
    end

    test "appends async insert settings to the URL when passed", %{
      backend: backend,
      table_name: table_name,
      source: source
    } do
      log_event = build_mapped_log_event(source: source, message: "Test async")

      opts = [
        async_insert: 1,
        wait_for_async_insert: 1,
        async_insert_busy_timeout_max_ms: 3_000
      ]

      Finch
      |> expect(:request, fn request, _pool, _opts ->
        url =
          to_string(request.scheme) <>
            "://" <>
            request.host <> ":" <> to_string(request.port) <> request.path <> "?" <> request.query

        assert url =~ "query=INSERT",
               "Expected URL to contain INSERT query, got: #{url}"

        assert url =~ "async_insert=1",
               "Expected URL to contain async_insert=1 parameter, got: #{url}"

        assert url =~ "wait_for_async_insert=1",
               "Expected URL to contain wait_for_async_insert=1 parameter, got: #{url}"

        assert url =~ "async_insert_busy_timeout_max_ms=3000",
               "Expected URL to contain async_insert_busy_timeout_max_ms=3000 parameter, got: #{url}"

        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok = Ingester.insert(backend, table_name, [log_event], :log, opts)
    end
  end

  describe "insert routing" do
    @async_opts [
      async: true,
      async_insert: 1,
      wait_for_async_insert: 1,
      async_insert_busy_timeout_max_ms: 3_000
    ]

    setup do
      insert(:plan, name: "Free")
      :ok
    end

    test "omits authorization when no username is configured" do
      {backend, table} = ingest_target(%{username: nil, password: nil})

      expect(Finch, :request, fn request, _pool, _opts ->
        refute List.keymember?(request.headers, "authorization", 0)
        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok = Ingester.insert_compressed(backend, table, :log, :zlib.gzip(""))
    end

    test "sends basic authorization for a username without a password" do
      {backend, table} = ingest_target(%{username: "default", password: nil})

      expect(Finch, :request, fn request, _pool, _opts ->
        assert {"authorization", "Basic " <> Base.encode64("default:")} in request.headers
        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok = Ingester.insert_compressed(backend, table, :log, :zlib.gzip(""))
    end

    test "sync insert uses the primary URL, port, and primary Finch pool" do
      {backend, table} =
        ingest_target(%{async_insert_cluster_url: "http://async-cluster.local:9000"})

      # ensure the sync pool is utilized
      expect_ingest_request("localhost", 8123, Logflare.FinchClickHouseIngest)

      assert :ok = Ingester.insert_compressed(backend, table, :log, :zlib.gzip(""))
    end

    test "async insert uses a dedicated cluster host and port when specified" do
      {backend, table} =
        ingest_target(%{async_insert_cluster_url: "http://async-cluster.local:9000"})

      # ensure the async pool is utilized
      expect_ingest_request("async-cluster.local", 9000, Logflare.FinchClickHouseAsyncIngest)

      assert :ok = Ingester.insert_compressed(backend, table, :log, :zlib.gzip(""), @async_opts)
    end

    test "async insert honors an explicit standard port on the cluster URL" do
      {backend, table} =
        ingest_target(%{async_insert_cluster_url: "http://async-cluster.local:80"})

      # an explicit :80 must be preserved, not mistaken for "absent" and overwritten
      expect_ingest_request("async-cluster.local", 80, Logflare.FinchClickHouseAsyncIngest)

      assert :ok = Ingester.insert_compressed(backend, table, :log, :zlib.gzip(""), @async_opts)
    end

    test "async insert falls back to the primary port when the async cluster URL omits one" do
      {backend, table} =
        ingest_target(%{async_insert_cluster_url: "https://async-cluster.local"})

      # ensure the async pool is utilized
      expect_ingest_request("async-cluster.local", 8123, Logflare.FinchClickHouseAsyncIngest)

      assert :ok = Ingester.insert_compressed(backend, table, :log, :zlib.gzip(""), @async_opts)
    end

    test "async insert falls back to the primary URL/port when no cluster URL is configured" do
      {backend, table} = ingest_target(%{})

      # ensure the async pool is utilized
      expect_ingest_request("localhost", 8123, Logflare.FinchClickHouseAsyncIngest)

      assert :ok = Ingester.insert_compressed(backend, table, :log, :zlib.gzip(""), @async_opts)
    end

    test "async insert falls back to the primary URL/port when the dedicated async cluster URL an empty string" do
      {backend, table} = ingest_target(%{async_insert_cluster_url: ""})

      # ensure the async pool is utilized
      expect_ingest_request("localhost", 8123, Logflare.FinchClickHouseAsyncIngest)

      assert :ok = Ingester.insert_compressed(backend, table, :log, :zlib.gzip(""), @async_opts)
    end
  end

  # Persists a ClickHouse backend with `config` merged over the defaults and returns it
  # alongside its :log ingest table name. Finch.request/3 is mocked in these tests, so no
  # adaptor/supervision needs starting — insert_compressed/5 reads only the backend struct.
  defp ingest_target(config) do
    {_source, backend} = setup_clickhouse_test(config: config)
    {backend, ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)}
  end

  # Asserts the next Finch request targets `host`/`port` on `pool`, and returns a 200.
  defp expect_ingest_request(host, port, pool) do
    expect(Finch, :request, fn request, req_pool, _opts ->
      assert request.host == host
      assert request.port == port
      assert req_pool == pool
      {:ok, %Finch.Response{status: 200, body: ""}}
    end)
  end
end
