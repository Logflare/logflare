defmodule Logflare.Backends.Adaptor.ClickHouseAdaptorTest do
  use Logflare.DataCase, async: false

  import Ecto.Query
  import Logflare.ClickHouseMappedEvents
  import Logflare.Utils.Guards

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.Pipeline
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryConnectionSup
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryTemplates
  alias Logflare.Backends.Backend
  alias Logflare.Backends.DynamicPipeline
  alias Logflare.Backends.Ecto.SqlUtils
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.QueryError
  alias Logflare.Endpoints
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Endpoints.Resolver
  alias Logflare.LogEvent
  alias Logflare.Lql.BackendTransformer.ClickHouse, as: ClickHouseLQLTransformer
  alias Logflare.Lql.Rules.FilterRule

  doctest ClickHouseAdaptor

  describe "table name generation" do
    TestUtils.setup_single_tenant(backend_type: :clickhouse)

    setup do
      insert(:plan, name: "Free")

      previous_table_suffix = Application.fetch_env(:logflare, :clickhouse_table_suffix)
      Application.put_env(:logflare, :clickhouse_table_suffix, "default")

      on_exit(fn ->
        case previous_table_suffix do
          {:ok, suffix} -> Application.put_env(:logflare, :clickhouse_table_suffix, suffix)
          :error -> Application.delete_env(:logflare, :clickhouse_table_suffix)
        end
      end)

      {source, backend} = setup_clickhouse_test()

      stringified_backend_token =
        backend.token
        |> String.replace("-", "_")

      [source: source, backend: backend, stringified_backend_token: stringified_backend_token]
    end

    test "raises when table name is equal to or exceeds 200 chars",
         %{backend: backend} do
      assert_raise RuntimeError,
                   ~r/must be less than 200 characters/,
                   fn ->
                     backend
                     |> modify_backend_with_long_token()
                     |> ClickHouseAdaptor.clickhouse_ingest_table_name(:log)
                   end
    end

    test "generates otel-prefixed table names per log type",
         %{backend: backend, stringified_backend_token: stringified_backend_token} do
      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log) ==
               "otel_logs_#{stringified_backend_token}"

      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :metric) ==
               "otel_metrics_#{stringified_backend_token}"

      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :trace) ==
               "otel_traces_#{stringified_backend_token}"
    end

    test "uses default table names for the synthetic single-tenant backend", %{backend: backend} do
      backend = %{backend | id: 0, token: nil}

      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log) ==
               "otel_logs_default"

      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :metric) ==
               "otel_metrics_default"

      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :trace) ==
               "otel_traces_default"
    end

    test "uses the configured suffix for the synthetic single-tenant backend", %{
      backend: backend
    } do
      Application.put_env(:logflare, :clickhouse_table_suffix, "custom")
      backend = %{backend | id: 0, token: nil}

      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log) ==
               "otel_logs_custom"

      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :metric) ==
               "otel_metrics_custom"

      assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :trace) ==
               "otel_traces_custom"
    end

    test "does not use the configured suffix outside single-tenant ClickHouse mode", %{
      backend: backend,
      stringified_backend_token: token
    } do
      backend = %{backend | id: 0}

      for {single_tenant, backend_type} <- [
            {false, :clickhouse},
            {true, :postgres},
            {true, :bigquery}
          ] do
        Application.put_env(:logflare, :single_tenant, single_tenant)
        Application.put_env(:logflare, :single_tenant_backend, backend_type)

        assert ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log) ==
                 "otel_logs_#{token}"
      end
    end
  end

  describe "connection and basic functionality" do
    setup do
      insert(:plan, name: "Free")

      {source, backend} = setup_clickhouse_test()

      start_supervised!({ClickHouseAdaptor, backend})

      [source: source, backend: backend]
    end

    test "can test connection using a `backend` struct", %{
      backend: backend
    } do
      result = ClickHouseAdaptor.test_connection(backend)
      assert :ok = result
    end

    test "can execute queries", %{backend: backend} do
      result =
        ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      assert {:ok, {[%{"test" => 1}], bytes}} = result
      assert is_integer(bytes)
    end

    test "can execute queries for the single tenant backend", %{backend: backend} do
      backend = %{backend | id: 0}
      refute Backends.Cache.get_backend(backend.id)
      Logflare.ContextCache.update(Backends, :get_backend, [backend.id], backend)

      assert {:ok, {[%{"test" => 1}], bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      assert is_integer(bytes)
    end

    test "handles query errors", %{backend: backend} do
      result =
        ClickHouseAdaptor.execute_ch_query(backend, "INVALID SQL QUERY")

      assert {:error, %QueryError{} = error} = result
      assert error.backend == ClickHouseAdaptor
      assert error.kind in [:invalid_query, :connection_error]

      if error.kind == :invalid_query do
        assert %Ch.Error{} = error.raw_error
        assert error.description =~ "(SYNTAX_ERROR)"
      end
    end

    test "normalizes missing field query errors", %{backend: backend} do
      expect(Ch, :query, fn _pool, _statement, _params, _opts ->
        {:error,
         %Ch.Error{
           code: 47,
           message:
             "Code: 47. DB::Exception: Unknown expression identifier `notthere` in scope SELECT notthere. (UNKNOWN_IDENTIFIER)"
         }}
      end)

      assert {:error,
              %QueryError{
                kind: :invalid_query,
                backend: Logflare.Backends.Adaptor.ClickHouseAdaptor,
                raw_error: %Ch.Error{
                  code: 47,
                  message:
                    "Code: 47. DB::Exception: Unknown expression identifier `notthere` in scope SELECT notthere. (UNKNOWN_IDENTIFIER)"
                },
                description: ~s(Field "notthere" does not exist.)
              }} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT notthere")
    end

    test "normalizes ClickHouse server errors as backend errors", %{backend: backend} do
      expect(Ch, :query, fn _pool, _statement, _params, _opts ->
        {:error, %Ch.Error{code: 999, message: "Backend server error"}}
      end)

      assert {:error,
              %QueryError{
                kind: :backend_error,
                backend: Logflare.Backends.Adaptor.ClickHouseAdaptor,
                raw_error: %Ch.Error{code: 999, message: "Backend server error"},
                description: nil
              }} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1")
    end

    test "describes a real ClickHouse NOT_AN_AGGREGATE error without the physical table", %{
      backend: backend
    } do
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)
      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      assert {:error,
              %QueryError{
                kind: :invalid_query,
                raw_error: %Ch.Error{code: 215, message: raw_message},
                description: description
              }} =
               ClickHouseAdaptor.execute_ch_query(
                 backend,
                 "SELECT event_message, count() FROM #{table_name}"
               )

      assert raw_message =~ table_name

      assert description ==
               "Column 'event_message' is not under aggregate function and not in GROUP BY keys. (NOT_AN_AGGREGATE)"
    end

    test "classifies allowlisted ClickHouse error codes as invalid queries", %{backend: backend} do
      message =
        "Code: 215. DB::Exception: Column 'a' is not under aggregate function and not in GROUP BY keys. (NOT_AN_AGGREGATE)"

      expect(Ch, :query, fn _pool, _statement, _params, _opts ->
        {:error, %Ch.Error{code: 215, message: message}}
      end)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:error, %QueryError{kind: :invalid_query, raw_error: %Ch.Error{code: 215}}} =
                   ClickHouseAdaptor.execute_ch_query(backend, "SELECT a, count()")
        end)

      refute log =~ "Backend query error"
    end

    test "logs a warning when connection checkout is slow", %{backend: backend} do
      original = Application.get_env(:logflare, ClickHouseAdaptor)

      on_exit(fn ->
        if original do
          Application.put_env(:logflare, ClickHouseAdaptor, original)
        else
          Application.delete_env(:logflare, ClickHouseAdaptor)
        end
      end)

      Application.put_env(:logflare, ClickHouseAdaptor, slow_pool_checkout_ms: 0)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")
        end)

      assert log =~ "ClickHouse slow connection checkout"
      assert log =~ "for a pool connection"
    end

    test "does not log when connection checkout is within threshold", %{backend: backend} do
      original = Application.get_env(:logflare, ClickHouseAdaptor)

      on_exit(fn ->
        if original do
          Application.put_env(:logflare, ClickHouseAdaptor, original)
        else
          Application.delete_env(:logflare, ClickHouseAdaptor)
        end
      end)

      Application.put_env(:logflare, ClickHouseAdaptor, slow_pool_checkout_ms: 60_000)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")
        end)

      refute log =~ "ClickHouse slow connection checkout"
    end

    test "emits checkout telemetry with timing measurements in native units", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :checkout])

      assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :checkout],
                      measurements, metadata}

      assert is_integer(measurements.pool_time)
      assert measurements.pool_time >= 0
      assert is_integer(measurements.connection_time)
      assert measurements.connection_time > System.convert_time_unit(10, :microsecond, :native)
      assert metadata.backend_id == backend.id
      assert metadata.read_cluster == "(unlabeled)"
    end

    test "emits a plausible idle_time on a checked-in connection", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :checkout])

      assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :checkout], _, _}

      assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 2 as test")

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :checkout],
                      measurements, _metadata}

      minute_in_native = System.convert_time_unit(60_000, :millisecond, :native)

      assert is_integer(measurements.idle_time)
      assert measurements.idle_time >= 0
      assert measurements.idle_time < minute_in_native
    end

    test "emits checkout error telemetry when the pool sheds a checkout", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :checkout_error])

      error = %DBConnection.ConnectionError{message: "dropped", reason: :queue_timeout}
      stub_failed_checkout(error)

      assert {:error, %QueryError{kind: :pool_exhausted}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :checkout_error],
                      %{count: 1}, metadata}

      assert metadata.backend_id == backend.id
      assert metadata.read_cluster == "(unlabeled)"
      assert metadata.reason == :queue_timeout
    end

    test "tags non-queue checkout failures with the error reason", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :checkout_error])

      error = %DBConnection.ConnectionError{
        message: "connection not available because deadline reached while in queue"
      }

      stub_failed_checkout(error)

      assert {:error, %QueryError{kind: :connection_error}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :checkout_error],
                      %{count: 1}, %{reason: :error}}
    end

    test "does not record checkout latency for a failed checkout", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :checkout])

      error = %DBConnection.ConnectionError{message: "dropped", reason: :queue_timeout}
      stub_failed_checkout(error)

      assert {:error, %QueryError{kind: :pool_exhausted}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :checkout], _, _}
    end

    test "does not warn about a slow checkout that never got a connection", %{backend: backend} do
      original = Application.get_env(:logflare, ClickHouseAdaptor)

      on_exit(fn ->
        if original do
          Application.put_env(:logflare, ClickHouseAdaptor, original)
        else
          Application.delete_env(:logflare, ClickHouseAdaptor)
        end
      end)

      Application.put_env(:logflare, ClickHouseAdaptor, slow_pool_checkout_ms: 0)

      error = %DBConnection.ConnectionError{message: "dropped", reason: :queue_timeout}
      stub_failed_checkout(error)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:error, %QueryError{kind: :pool_exhausted}} =
                   ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")
        end)

      refute log =~ "ClickHouse slow connection checkout"
    end

    test "still emits query error telemetry for a connection error after checkout",
         %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :checkout_error])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :checkout])

      error = %DBConnection.ConnectionError{message: "socket closed"}

      expect(Ch, :query, fn _pool, statement, params, opts ->
        entry = %DBConnection.LogEntry{
          call: :execute,
          query: statement,
          params: params,
          result: {:error, error},
          pool_time: System.convert_time_unit(1, :millisecond, :native),
          connection_time: System.convert_time_unit(5, :millisecond, :native)
        }

        opts[:log].(entry)
        {:error, error}
      end)

      assert {:error, %QueryError{kind: :connection_error}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :checkout_error], _,
                       _}

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :checkout],
                      %{connection_time: _}, _}
    end

    test "emits query error telemetry with the error kind", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])

      expect(Ch, :query, fn _pool, _statement, _params, _opts ->
        {:error, %DBConnection.ConnectionError{message: "unreachable"}}
      end)

      assert {:error, %QueryError{kind: :connection_error}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error],
                      %{count: 1}, metadata}

      assert metadata.backend_id == backend.id
      assert metadata.read_cluster == "(unlabeled)"
      assert metadata.error_kind == :connection_error
    end

    test "does not emit query error telemetry for invalid queries", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])

      assert {:error, %QueryError{kind: :invalid_query}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT notthere")

      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error], _, _}
    end

    test "does not emit query error telemetry on successful queries", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])

      assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error], _, _}
    end

    test "preserves 16-byte strings while converting UUID columns", %{backend: backend} do
      # A 16-byte string that could be mistaken for a UUID binary
      sixteen_byte_str = "exactly16bytesXX"
      assert byte_size(sixteen_byte_str) == 16

      uuid_hex = "550e8400-e29b-41d4-a716-446655440000"

      {:ok, {rows, _bytes}} =
        ClickHouseAdaptor.execute_ch_query(
          backend,
          "SELECT toFixedString('exactly16bytesXX', 16) AS fixed_str, toUUID('#{uuid_hex}') AS uuid_col"
        )

      assert [%{"fixed_str" => ^sixteen_byte_str, "uuid_col" => ^uuid_hex}] = rows
    end

    test "handles Nullable(UUID) values", %{backend: backend} do
      uuid_hex = "660e8400-e29b-41d4-a716-446655440001"

      {:ok, {rows, _bytes}} =
        ClickHouseAdaptor.execute_ch_query(
          backend,
          "SELECT NULL::Nullable(UUID) AS null_uuid, toUUID('#{uuid_hex}')::Nullable(UUID) AS present_uuid"
        )

      assert [%{"null_uuid" => nil, "present_uuid" => ^uuid_hex}] = rows
    end
  end

  describe "sanitize_config_for_display/1" do
    test "masks credentials while preserving displayable keys" do
      config = %{
        url: "https://clickhouse.example.com:8443",
        username: "user",
        password: "secret123",
        database: "logs",
        port: 8443,
        read_pool_size: 10
      }

      assert %{
               url: "https://clickhouse.example.com:8443",
               username: "**********",
               password: "**********",
               database: "logs",
               port: 8443,
               read_pool_size: 10
             } == ClickHouseAdaptor.sanitize_config_for_display(config)
    end

    test "preserves replica_routing_param for display" do
      config = %{
        url: "https://clickhouse.example.com:8443",
        database: "logs",
        port: 8443,
        replica_routing_param: "project"
      }

      assert %{replica_routing_param: "project"} =
               ClickHouseAdaptor.sanitize_config_for_display(config)
    end
  end

  describe "redact_config/1" do
    test "redacts password field" do
      config = %{password: "secret123", database: "logs"}
      assert %{password: "REDACTED"} = ClickHouseAdaptor.redact_config(config)
    end

    test "redacts query_password when populated" do
      config = %{password: "secret123", query_password: "reader_pa55", query_user: "ch_reader"}

      assert %{password: "REDACTED", query_password: "REDACTED", query_user: "ch_reader"} =
               ClickHouseAdaptor.redact_config(config)
    end

    test "does not introduce a query_password key when it is not configured" do
      redacted = ClickHouseAdaptor.redact_config(%{password: "secret123", database: "logs"})

      refute Map.has_key?(redacted, :query_password)
    end

    test "leaves a blank query_password untouched" do
      assert %{query_password: nil} =
               ClickHouseAdaptor.redact_config(%{password: "secret123", query_password: nil})
    end
  end

  describe "query_credentials/1" do
    test "returns the dedicated query credentials when both are populated" do
      config = %{
        username: "ingest_user",
        password: "ingest_pa55",
        query_user: "ch_reader",
        query_password: "reader_pa55"
      }

      assert ClickHouseAdaptor.query_credentials(config) == {"ch_reader", "reader_pa55"}
    end

    test "accepts a backend struct" do
      backend =
        build(:backend,
          type: :clickhouse,
          config: %{
            url: "http://localhost",
            username: "ingest_user",
            password: "ingest_pa55",
            query_user: "ch_reader",
            query_password: "reader_pa55"
          }
        )

      assert ClickHouseAdaptor.query_credentials(backend) == {"ch_reader", "reader_pa55"}
    end

    test "falls back to the default credentials when only query_user is populated" do
      config = %{username: "ingest_user", password: "ingest_pa55", query_user: "ch_reader"}

      assert ClickHouseAdaptor.query_credentials(config) == {"ingest_user", "ingest_pa55"}
    end

    test "falls back to the default credentials when only query_password is populated" do
      config = %{username: "ingest_user", password: "ingest_pa55", query_password: "reader_pa55"}

      assert ClickHouseAdaptor.query_credentials(config) == {"ingest_user", "ingest_pa55"}
    end

    test "falls back to the default credentials when the query values are blank" do
      config = %{
        username: "ingest_user",
        password: "ingest_pa55",
        query_user: "",
        query_password: ""
      }

      assert ClickHouseAdaptor.query_credentials(config) == {"ingest_user", "ingest_pa55"}
    end

    test "falls back to the default credentials when no query values are set" do
      config = %{username: "ingest_user", password: "ingest_pa55"}

      assert ClickHouseAdaptor.query_credentials(config) == {"ingest_user", "ingest_pa55"}
    end
  end

  describe "dedicated_query_user?/1" do
    test "is true only when both query values are populated" do
      assert ClickHouseAdaptor.dedicated_query_user?(%{
               query_user: "ch_reader",
               query_password: "reader_pa55"
             })

      refute ClickHouseAdaptor.dedicated_query_user?(%{query_user: "ch_reader"})
      refute ClickHouseAdaptor.dedicated_query_user?(%{query_password: "reader_pa55"})
      refute ClickHouseAdaptor.dedicated_query_user?(%{query_user: "", query_password: ""})
      refute ClickHouseAdaptor.dedicated_query_user?(%{username: "ingest_user"})
    end
  end

  describe "cast_and_validate_config" do
    test "accepts a boolean opt-in for read query comments" do
      changeset = cast_and_validate_config(log_read_query_comments: true)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :log_read_query_comments)
    end

    test "casts read_only_urls map when provided" do
      urls = %{
        "dashboard_logs" => "http://logs-read.local:8123",
        "dashboard_metrics" => "http://metrics-read.local:8123"
      }

      changeset = cast_and_validate_config(read_only_urls: urls)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :read_only_urls) == urls
    end

    test "read_only_urls defaults to nil when not provided" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :read_only_urls) == nil
    end

    test "rejects a malformed URL in read_only_urls" do
      changeset =
        cast_and_validate_config(read_only_urls: %{"dashboard_logs" => "not-a-url"})

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :read_only_urls)
    end

    test "rejects the read cluster label reserved for the unlabeled pool" do
      changeset =
        cast_and_validate_config(
          read_only_urls: %{"(unlabeled)" => "http://logs-read.local:8123"}
        )

      refute changeset.valid?
      assert {message, _opts} = changeset.errors[:read_only_urls]
      assert message =~ "reserved"
    end

    test "accepts a read cluster labeled \"default\"" do
      urls = %{"default" => "http://logs-read.local:8123"}

      changeset = cast_and_validate_config(read_only_urls: urls)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :read_only_urls) == urls
    end

    test "strips basic auth credentials from every URL config field" do
      changeset =
        cast_and_validate_config(
          url: "http://ingest_user:ingest_pa55@ingest.local:8123",
          read_only_urls: %{
            "dashboard_logs" => "http://logs_user:logs_pa55@logs-read.local:8123",
            "api" => "https://api_user@api-read.local:8443"
          },
          async_insert_cluster_url: "http://async_user:async_pa55@async.local:8123"
        )

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :url) == "http://ingest.local:8123"

      assert Ecto.Changeset.get_field(changeset, :read_only_urls) == %{
               "dashboard_logs" => "http://logs-read.local:8123",
               "api" => "https://api-read.local:8443"
             }

      assert Ecto.Changeset.get_field(changeset, :async_insert_cluster_url) ==
               "http://async.local:8123"
    end

    test "leaves URLs without basic auth credentials untouched" do
      changeset =
        cast_and_validate_config(
          url: "http://localhost:8123",
          read_only_urls: %{"dashboard_logs" => "https://logs-read.local:8443/db"}
        )

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :url) == "http://localhost:8123"

      assert Ecto.Changeset.get_field(changeset, :read_only_urls) == %{
               "dashboard_logs" => "https://logs-read.local:8443/db"
             }
    end

    test "casts default_read_cluster when it names a configured label" do
      changeset =
        cast_and_validate_config(
          read_only_urls: %{"dashboard_logs" => "http://logs-read.local:8123"},
          default_read_cluster: "dashboard_logs"
        )

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :default_read_cluster) == "dashboard_logs"
    end

    test "rejects default_read_cluster that is not a configured label" do
      changeset =
        cast_and_validate_config(
          read_only_urls: %{"dashboard_logs" => "http://logs-read.local:8123"},
          default_read_cluster: "api"
        )

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :default_read_cluster)
    end

    test "does not validate default_read_cluster when read_only_urls is empty" do
      changeset = cast_and_validate_config(default_read_cluster: "reporting")

      assert changeset.valid?
      refute Keyword.has_key?(changeset.errors, :default_read_cluster)
    end

    test "use_async_inserts_for_small_batches defaults to false when not provided" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :use_async_inserts_for_small_batches) == false
    end

    test "casts use_async_inserts_for_small_batches when provided" do
      changeset = cast_and_validate_config(use_async_inserts_for_small_batches: true)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :use_async_inserts_for_small_batches) == true
    end

    test "async_insert_max_rows defaults to 1000 when not provided" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :async_insert_max_rows) == 1_000
    end

    test "casts a custom async_insert_max_rows" do
      changeset = cast_and_validate_config(async_insert_max_rows: 500)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :async_insert_max_rows) == 500
    end

    test "rejects a non-positive async_insert_max_rows" do
      changeset = cast_and_validate_config(async_insert_max_rows: 0)

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :async_insert_max_rows)
    end

    test "async flush metadata defines the supported defaults and bounds" do
      assert ClickHouseAdaptor.default_async_insert_busy_timeout_max_ms() == 3_000

      assert ClickHouseAdaptor.async_insert_flush_bounds() == %{
               async_insert_busy_timeout_max_ms: %{min: 200, max: 4_000},
               async_insert_max_data_size: %{min: 52_428_800, max: 268_435_456}
             }
    end

    test "async_insert_busy_timeout_max_ms stays unset when not provided" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :async_insert_busy_timeout_max_ms) == nil
    end

    test "partial updates preserve explicit async flush overrides, including the default" do
      for timeout_ms <- [3_000, 4_000] do
        existing_config = %{
          url: "http://localhost",
          database: "logflare_test",
          port: 8123,
          async_insert_busy_timeout_max_ms: timeout_ms,
          async_insert_max_data_size: 209_715_200
        }

        changeset =
          Adaptor.cast_and_validate_config(
            ClickHouseAdaptor,
            %{use_async_inserts_only: true},
            existing_config
          )

        assert changeset.valid?

        assert Ecto.Changeset.get_field(changeset, :async_insert_busy_timeout_max_ms) ==
                 timeout_ms

        assert Ecto.Changeset.get_field(changeset, :async_insert_max_data_size) == 209_715_200
      end
    end

    test "casts both inclusive async_insert_busy_timeout_max_ms boundaries" do
      for timeout_ms <- [200, 4_000] do
        changeset =
          cast_and_validate_config(async_insert_busy_timeout_max_ms: to_string(timeout_ms))

        assert changeset.valid?

        assert Ecto.Changeset.get_field(changeset, :async_insert_busy_timeout_max_ms) ==
                 timeout_ms
      end
    end

    test "rejects an async_insert_busy_timeout_max_ms outside 200–4,000 ms" do
      for timeout_ms <- [-1, 0, 1, 199, 4_001, 5_000, 9_999, 10_000, "invalid", "200.5"] do
        changeset = cast_and_validate_config(async_insert_busy_timeout_max_ms: timeout_ms)

        refute changeset.valid?
        assert Keyword.has_key?(changeset.errors, :async_insert_busy_timeout_max_ms)
      end
    end

    test "async_insert_max_data_size is unset when not provided" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :async_insert_max_data_size) == nil
    end

    test "casts both inclusive async_insert_max_data_size boundaries" do
      for max_bytes <- [52_428_800, 268_435_456] do
        changeset = cast_and_validate_config(async_insert_max_data_size: to_string(max_bytes))

        assert changeset.valid?
        assert Ecto.Changeset.get_field(changeset, :async_insert_max_data_size) == max_bytes
      end
    end

    test "rejects an async_insert_max_data_size outside 50–256 MiB" do
      for max_bytes <- [-1, 0, 1, 52_428_799, 268_435_457, 1_073_741_824, "invalid", "52428800.5"] do
        changeset = cast_and_validate_config(async_insert_max_data_size: max_bytes)

        refute changeset.valid?
        assert Keyword.has_key?(changeset.errors, :async_insert_max_data_size)
      end
    end

    test "clearing async flush settings removes stored overrides" do
      existing_config = %{
        url: "http://localhost",
        database: "logflare_test",
        port: 8123,
        async_insert_busy_timeout_max_ms: 4_000,
        async_insert_max_data_size: 209_715_200
      }

      for blank <- [nil, ""] do
        changeset =
          Adaptor.cast_and_validate_config(
            ClickHouseAdaptor,
            %{async_insert_busy_timeout_max_ms: blank, async_insert_max_data_size: blank},
            existing_config
          )

        assert changeset.valid?
        assert Ecto.Changeset.get_field(changeset, :async_insert_busy_timeout_max_ms) == nil
        assert Ecto.Changeset.get_field(changeset, :async_insert_max_data_size) == nil
      end
    end

    test "use_async_inserts_only defaults to false" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :use_async_inserts_only) == false
    end

    test "casts use_async_inserts_only" do
      changeset = cast_and_validate_config(use_async_inserts_only: true)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :use_async_inserts_only) == true
    end

    test "batch_size and batch_timeout default to the pipeline defaults" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :batch_size) == 60_000
      assert Ecto.Changeset.get_field(changeset, :batch_timeout) == 5_000
    end

    test "accepts batch_size and batch_timeout at their bounds" do
      for {batch_size, batch_timeout} <- [{1_000, 1_000}, {60_000, 30_000}] do
        changeset =
          cast_and_validate_config(batch_size: batch_size, batch_timeout: batch_timeout)

        assert changeset.valid?
        assert Ecto.Changeset.get_field(changeset, :batch_size) == batch_size
        assert Ecto.Changeset.get_field(changeset, :batch_timeout) == batch_timeout
      end
    end

    test "rejects batch_size outside 1,000..60,000" do
      for batch_size <- [999, 60_001] do
        changeset = cast_and_validate_config(batch_size: batch_size)

        refute changeset.valid?
        assert Keyword.has_key?(changeset.errors, :batch_size)
      end
    end

    test "rejects batch_timeout outside 1,000..30,000 ms" do
      for batch_timeout <- [999, 30_001] do
        changeset = cast_and_validate_config(batch_timeout: batch_timeout)

        refute changeset.valid?
        assert Keyword.has_key?(changeset.errors, :batch_timeout)
      end
    end

    test "async_insert_cluster_url defaults to nil when not provided" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :async_insert_cluster_url) == nil
    end

    test "casts a valid async_insert_cluster_url" do
      changeset =
        cast_and_validate_config(async_insert_cluster_url: "https://async.clickhouse.cloud:8443")

      assert changeset.valid?

      assert Ecto.Changeset.get_field(changeset, :async_insert_cluster_url) ==
               "https://async.clickhouse.cloud:8443"
    end

    test "rejects an invalid async_insert_cluster_url format" do
      changeset = cast_and_validate_config(async_insert_cluster_url: "not-a-url")

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :async_insert_cluster_url)
    end

    test "max_event_age_hours defaults to 24 when not provided" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :max_event_age_hours) == 24
    end

    test "casts a custom max_event_age_hours" do
      changeset = cast_and_validate_config(max_event_age_hours: 72)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :max_event_age_hours) == 72
    end

    test "accepts a max_event_age_hours of zero to disable age filtering" do
      changeset = cast_and_validate_config(max_event_age_hours: 0)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :max_event_age_hours) == 0
    end

    test "rejects a negative max_event_age_hours" do
      changeset = cast_and_validate_config(max_event_age_hours: -1)

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :max_event_age_hours)
    end

    test "casts replica_routing_param when provided" do
      changeset = cast_and_validate_config(replica_routing_param: "project")

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :replica_routing_param) == "project"
    end

    test "replica_routing_param defaults to nil when not provided" do
      changeset = cast_and_validate_config()

      assert Ecto.Changeset.get_field(changeset, :replica_routing_param) == nil
    end

    test "casts a blank replica_routing_param to nil" do
      changeset = cast_and_validate_config(replica_routing_param: "")

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :replica_routing_param) == nil
    end

    test "casts a whitespace-only replica_routing_param to nil" do
      changeset = cast_and_validate_config(replica_routing_param: "   ")

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :replica_routing_param) == nil
    end

    test "rejects a replica_routing_param containing whitespace" do
      changeset = cast_and_validate_config(replica_routing_param: " project ")

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :replica_routing_param)
    end

    test "rejects a replica_routing_param that is not a bare parameter name" do
      changeset = cast_and_validate_config(replica_routing_param: "@project")

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :replica_routing_param)
    end

    test "casts query_user and query_password when both are provided" do
      changeset =
        cast_and_validate_config(query_user: "ch_reader", query_password: "reader_pa55")

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :query_user) == "ch_reader"
      assert Ecto.Changeset.get_field(changeset, :query_password) == "reader_pa55"
    end

    test "query_user and query_password default to nil when not provided" do
      changeset = cast_and_validate_config()

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :query_user) == nil
      assert Ecto.Changeset.get_field(changeset, :query_password) == nil
    end

    test "rejects a query_user without a query_password" do
      changeset = cast_and_validate_config(query_user: "ch_reader")

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :query_user)
      assert Keyword.has_key?(changeset.errors, :query_password)
    end

    test "rejects a query_password without a query_user" do
      changeset = cast_and_validate_config(query_password: "reader_pa55")

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :query_user)
      assert Keyword.has_key?(changeset.errors, :query_password)
    end

    test "rejects a blank query_user paired with a query_password" do
      changeset = cast_and_validate_config(query_user: "", query_password: "reader_pa55")

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :query_user)
    end

    test "preserves the existing query_password when submitted blank" do
      existing_config = %{query_user: "ch_reader", query_password: "reader_pa55"}

      params = %{
        url: "http://localhost",
        database: "test",
        port: 8123,
        query_user: "ch_reader",
        query_password: ""
      }

      changeset = Adaptor.cast_and_validate_config(ClickHouseAdaptor, params, existing_config)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :query_password) == "reader_pa55"
    end

    test "overwrites the existing query_password when a new value is submitted" do
      existing_config = %{query_user: "ch_reader", query_password: "reader_pa55"}

      params = %{
        url: "http://localhost",
        database: "test",
        port: 8123,
        query_user: "ch_reader",
        query_password: "new_pa55"
      }

      changeset = Adaptor.cast_and_validate_config(ClickHouseAdaptor, params, existing_config)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :query_password) == "new_pa55"
    end

    test "allows revoking the dedicated query user by clearing query_user, even though query_password is submitted blank" do
      existing_config = %{query_user: "ch_reader", query_password: "reader_pa55"}

      params = %{
        url: "http://localhost",
        database: "test",
        port: 8123,
        query_user: "",
        query_password: ""
      }

      changeset = Adaptor.cast_and_validate_config(ClickHouseAdaptor, params, existing_config)

      assert changeset.valid?
      assert Ecto.Changeset.get_field(changeset, :query_user) == nil
      assert Ecto.Changeset.get_field(changeset, :query_password) == nil
    end

    test "requires a new query_password when query_user changes and the password is submitted blank" do
      existing_config = %{query_user: "reader_a", query_password: "reader_pa55"}

      params = %{
        url: "http://localhost",
        database: "test",
        port: 8123,
        query_user: "reader_b",
        query_password: ""
      }

      changeset = Adaptor.cast_and_validate_config(ClickHouseAdaptor, params, existing_config)

      refute changeset.valid?
      assert Keyword.has_key?(changeset.errors, :query_user)
      assert Keyword.has_key?(changeset.errors, :query_password)
    end
  end

  describe "pre_ingest/3 event age filtering" do
    setup do
      [source: build(:source)]
    end

    test "drops events older than the default max event age", %{source: source} do
      backend = clickhouse_backend()
      recent = log_event_aged_hours(source, 1)
      stale = log_event_aged_hours(source, 25)

      assert ClickHouseAdaptor.pre_ingest(source, backend, [recent, stale]) == [recent]
    end

    test "keeps every event when all are within the default max event age", %{source: source} do
      backend = clickhouse_backend()
      events = [log_event_aged_hours(source, 0), log_event_aged_hours(source, 23)]

      assert ClickHouseAdaptor.pre_ingest(source, backend, events) == events
    end

    test "honors a custom max_event_age_hours", %{source: source} do
      backend = clickhouse_backend(max_event_age_hours: 72)
      within = log_event_aged_hours(source, 48)
      stale = log_event_aged_hours(source, 96)

      assert ClickHouseAdaptor.pre_ingest(source, backend, [within, stale]) == [within]
    end

    test "does no filtering when max_event_age_hours is zero", %{source: source} do
      backend = clickhouse_backend(max_event_age_hours: 0)
      events = [log_event_aged_hours(source, 1), log_event_aged_hours(source, 5_000)]

      assert ClickHouseAdaptor.pre_ingest(source, backend, events) == events
    end

    test "falls back to the default when max_event_age_hours is absent", %{source: source} do
      backend = build(:backend, type: :clickhouse, config: %{url: "http://localhost"})
      recent = log_event_aged_hours(source, 1)
      stale = log_event_aged_hours(source, 25)

      assert ClickHouseAdaptor.pre_ingest(source, backend, [recent, stale]) == [recent]
    end

    test "emits drop_stale telemetry tagged with the backend", %{source: source} do
      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :drop_stale])

      backend = clickhouse_backend()
      events = [log_event_aged_hours(source, 25), log_event_aged_hours(source, 30)]

      assert ClickHouseAdaptor.pre_ingest(source, backend, events) == []

      source_id = source.id
      source_token = source.token
      backend_id = backend.id

      assert_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_stale],
                      %{count: 2},
                      %{
                        source_id: ^source_id,
                        source_token: ^source_token,
                        backend_id: ^backend_id,
                        backend_type: :clickhouse
                      }}
    end

    test "does not emit drop_stale telemetry when nothing is dropped", %{source: source} do
      TestUtils.attach_forwarder([:logflare, :logs, :ingest_logs, :drop_stale])

      backend = clickhouse_backend()

      assert ClickHouseAdaptor.pre_ingest(source, backend, [log_event_aged_hours(source, 2)]) !=
               []

      refute_receive {:telemetry_event, [:logflare, :logs, :ingest_logs, :drop_stale], _, _}
    end

    test "keeps events without an integer timestamp", %{source: source} do
      backend = clickhouse_backend()
      event = %LogEvent{body: %{"timestamp" => nil}}

      assert ClickHouseAdaptor.pre_ingest(source, backend, [event]) == [event]
    end

    test "handles an empty event list", %{source: source} do
      assert ClickHouseAdaptor.pre_ingest(source, clickhouse_backend(), []) == []
    end
  end

  defp clickhouse_backend(config_overrides \\ []) do
    config =
      Enum.into(config_overrides, %{
        url: "http://localhost",
        database: "test",
        port: 8123
      })

    build(:backend, type: :clickhouse, config: config)
  end

  defp log_event_aged_hours(source, hours) do
    timestamp = System.system_time(:microsecond) - hours * 3_600 * 1_000_000
    build(:log_event, source: source, timestamp: timestamp)
  end

  defp cast_and_validate_config(attrs \\ []) do
    default_attrs = %{
      url: "http://localhost",
      database: "test",
      port: 8123
    }

    Adaptor.cast_and_validate_config(ClickHouseAdaptor, Map.merge(default_attrs, Map.new(attrs)))
  end

  describe "resolve_read_cluster_label/2" do
    setup do
      config = %{
        url: "http://ingest.local:8123",
        read_only_urls: %{
          "dashboard_metrics" => "http://metrics-read.local:8123",
          "dashboard_logs" => "http://logs-read.local:8123",
          "api" => "http://api-read.local:8123",
          "mcp" => "http://mcp-read.local:8123"
        },
        default_read_cluster: "dashboard_logs"
      }

      %{config: config}
    end

    test "returns the requested label when it is a configured key", %{config: config} do
      assert ClickHouseAdaptor.resolve_read_cluster_label(config, "api") == "api"
      assert ClickHouseAdaptor.resolve_read_cluster_label(config, "mcp") == "mcp"
    end

    test "falls back to default_read_cluster for an unknown label", %{config: config} do
      assert ClickHouseAdaptor.resolve_read_cluster_label(config, "does_not_exist") ==
               "dashboard_logs"
    end

    test "falls back to default_read_cluster for an absent label", %{config: config} do
      assert ClickHouseAdaptor.resolve_read_cluster_label(config, nil) == "dashboard_logs"
    end

    test "returns nil when no labels are configured" do
      config = %{url: "http://ingest.local:8123"}

      assert ClickHouseAdaptor.resolve_read_cluster_label(config, "api") == nil
      assert ClickHouseAdaptor.resolve_read_cluster_label(config, nil) == nil
    end

    test "returns nil when a label is requested but no default and no match", %{config: config} do
      config = Map.delete(config, :default_read_cluster)

      assert ClickHouseAdaptor.resolve_read_cluster_label(config, "unmapped") == nil
    end

    test "prefers the requested label over the default", %{config: config} do
      assert ClickHouseAdaptor.resolve_read_cluster_label(config, "dashboard_metrics") ==
               "dashboard_metrics"
    end

    test "accepts a Backend struct", %{config: config} do
      backend = %Backend{config: config}

      assert ClickHouseAdaptor.resolve_read_cluster_label(backend, "api") == "api"
    end
  end

  describe "read_cluster_tag/1" do
    test "returns a configured label unchanged" do
      assert ClickHouseAdaptor.read_cluster_tag("api") == "api"
    end

    test "returns a stable tag for the unlabeled pool" do
      assert ClickHouseAdaptor.read_cluster_tag(nil) == "(unlabeled)"
      assert ClickHouseAdaptor.read_cluster_tag("") == "(unlabeled)"
    end

    test "keeps the unlabeled pool distinct from a cluster labeled \"default\"" do
      config = %{
        url: "http://ingest.local:8123",
        read_only_urls: %{"default" => "http://named-default-read.local:8123"}
      }

      unlabeled_label = ClickHouseAdaptor.resolve_read_cluster_label(config, nil)
      named_label = ClickHouseAdaptor.resolve_read_cluster_label(config, "default")

      assert unlabeled_label == nil
      assert named_label == "default"

      refute ClickHouseAdaptor.read_cluster_tag(unlabeled_label) ==
               ClickHouseAdaptor.read_cluster_tag(named_label)
    end
  end

  describe "read cluster routing" do
    setup do
      insert(:plan, name: "Free")

      {source, backend} =
        setup_clickhouse_test(
          config: %{
            read_only_urls: %{
              "api" => "http://localhost:8123",
              "dashboard_logs" => "http://localhost:8123"
            },
            default_read_cluster: "dashboard_logs"
          }
        )

      start_supervised!({ClickHouseAdaptor, backend})

      [source: source, backend: backend]
    end

    test "routes to the labeled pool for a configured read cluster", %{backend: backend} do
      assert {:ok, {[%{"test" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                 read_cluster: "api"
               )

      assert ConnectionManager.pool_active?(backend, "api")
      refute ConnectionManager.pool_active?(backend, "dashboard_logs")
      refute ConnectionManager.pool_active?(backend)
    end

    test "routes an unknown read cluster to the default and warns", %{backend: backend} do
      log =
        ExUnit.CaptureLog.capture_log(
          [format: "$metadata$message", metadata: [:user_id]],
          fn ->
            assert {:ok, {[%{"test" => 1}], _bytes}} =
                     ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                       read_cluster: "nope"
                     )
          end
        )

      assert log =~ "read cluster not configured"
      assert log =~ "user_id=#{backend.user_id}"
      assert ConnectionManager.pool_active?(backend, "dashboard_logs")
      refute ConnectionManager.pool_active?(backend, "api")
    end

    test "routes an absent read cluster to the default", %{backend: backend} do
      assert {:ok, {[%{"test" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test")

      assert ConnectionManager.pool_active?(backend, "dashboard_logs")
    end
  end

  describe "read cluster routing without configured clusters" do
    setup do
      insert(:plan, name: "Free")

      {source, backend} = setup_clickhouse_test()

      start_supervised!({ClickHouseAdaptor, backend})

      [source: source, backend: backend]
    end

    test "warns and uses the legacy pool when a label is requested", %{backend: backend} do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, {[%{"test" => 1}], _bytes}} =
                   ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                     read_cluster: "api"
                   )
        end)

      assert log =~ "read cluster not configured"
      assert ConnectionManager.pool_active?(backend)
      refute ConnectionManager.pool_active?(backend, "api")
    end
  end

  describe "query class telemetry" do
    setup do
      insert(:plan, name: "Free")
      {_source, backend} = setup_clickhouse_test()
      start_supervised!({ClickHouseAdaptor, backend})
      [backend: backend]
    end

    test "emits a stop and a read event tagged with the query class", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :stop])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :read])

      assert {:ok, {[%{"test" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                 read_cluster: "dashboard_logs_free"
               )

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :query, :stop],
                      %{duration: duration, count: 1}, stop_metadata}

      assert is_integer(duration)
      assert stop_metadata.backend_id == backend.id
      assert stop_metadata.class == "dashboard_logs_free"
      assert stop_metadata.outcome == :ok

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :query, :read],
                      %{read_bytes: read_bytes, read_rows: read_rows}, read_metadata}

      assert is_integer(read_bytes) and is_integer(read_rows)
      assert read_metadata.class == "dashboard_logs_free"
      refute Map.has_key?(read_metadata, :outcome)
    end

    test "reports a decode failure without emitting read stats", %{backend: backend} do
      expect(Ch, :query, fn _pool, _statement, _params, _opts ->
        {:ok,
         %Ch.Result{
           data: <<>>,
           headers: [
             {"x-clickhouse-format", "RowBinaryWithNamesAndTypes"},
             {"x-clickhouse-summary", ~s({"read_bytes":"8","read_rows":"1"})}
           ]
         }}
      end)

      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :stop])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :read])
      backend_id = backend.id

      assert_raise FunctionClauseError, fn ->
        ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 AS test", [],
          read_cluster: "api_paid"
        )
      end

      assert_received {:telemetry_event, [:logflare, :clickhouse, :query, :stop], %{count: 1},
                       %{backend_id: ^backend_id, class: "api_paid", outcome: :other_error}}

      refute_received {:telemetry_event, [:logflare, :clickhouse, :query, :stop], _,
                       %{backend_id: ^backend_id}}

      refute_received {:telemetry_event, [:logflare, :clickhouse, :query, :read], _,
                       %{backend_id: ^backend_id}}
    end

    test "unusable summary stats do not affect successful reads", %{backend: backend} do
      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :stop])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :read])

      for {summary, expected_bytes} <- [
            {nil, :not_supported},
            {"{", :not_supported},
            {~s({"read_bytes":"8"}), 8},
            {~s({"read_bytes":"8","read_rows":{}}), 8},
            {~s({"read_bytes":"8","read_rows":"1x"}), 8},
            {~s({"read_bytes":"8","read_rows":-1}), 8},
            {~s({"read_bytes":[],"read_rows":"1"}), :not_supported},
            {~s({"read_bytes":9223372036854775808,"read_rows":"1"}), :not_supported},
            {~s({"read_bytes":"8","read_rows":"9223372036854775808"}), 8}
          ] do
        stub(Ch, :query, fn pool, statement, params, opts ->
          {:ok, result} = Mimic.call_original(Ch, :query, [pool, statement, params, opts])
          header = "x-clickhouse-summary"

          headers =
            if is_nil(summary),
              do: List.keydelete(result.headers, header, 0),
              else: List.keystore(result.headers, header, 0, {header, summary})

          {:ok, %{result | headers: headers}}
        end)

        assert {:ok, {[%{"test" => 1}], ^expected_bytes}} =
                 ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 AS test")

        assert_received {:telemetry_event, [:logflare, :clickhouse, :query, :stop], %{count: 1},
                         %{outcome: :ok}}

        refute_received {:telemetry_event, [:logflare, :clickhouse, :query, :read], _, _}
      end
    end

    test "allows reads in a readonly session when query comments are not enabled", %{
      backend: backend
    } do
      session_settings = [session_id: Ecto.UUID.generate(), session_timeout: 5]

      readonly_with_driver_settings = """
      SET input_format_binary_read_json_as_string = 1,
          output_format_binary_write_json_as_string = 1,
          readonly = 1
      """

      stub(Ch, :query, fn pool, statement, params, opts ->
        assert {:ok, _} =
                 Mimic.call_original(Ch, :query, [
                   pool,
                   readonly_with_driver_settings,
                   [],
                   [settings: session_settings]
                 ])

        opts = Keyword.update(opts, :settings, session_settings, &(&1 ++ session_settings))
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, {[%{"test" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 AS test")
    end

    test "sanitizes and byte-bounds the requested label in enabled query comments", %{
      backend: backend
    } do
      backend = %{backend | config: Map.put(backend.config, :log_read_query_comments, true)}
      caller = self()

      stub(Ch, :query, fn pool, statement, params, opts ->
        send(caller, {:query_comment, Jason.decode!(opts[:settings][:log_comment])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      for {requested, sanitized} <- [
            {"legacy-" <> <<0xE9>>, "legacy-\uFFFD"},
            {"e" <> String.duplicate("\u0301", 64), "e" <> String.duplicate("\u0301", 31)}
          ] do
        assert {:ok, {[%{"test" => 1}], _bytes}} =
                 ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 AS test", [],
                   read_cluster: "api_paid",
                   requested_read_cluster: requested
                 )

        assert_received {:query_comment, %{"class" => "api_paid", "requested" => ^sanitized}}
      end
    end

    test "reports a ClickHouse timeout as the timeout outcome", %{backend: backend} do
      stub(Ch, :query, fn _pool, _statement, _params, _opts ->
        {:error, %Ch.Error{code: 159, message: "Code: 159. DB::Exception: Timeout exceeded"}}
      end)

      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :stop])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :read])

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:error, %QueryError{}} =
                 ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                   read_cluster: "api_paid"
                 )
      end)

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :query, :stop], _,
                      %{outcome: :timeout, class: "api_paid"}}

      refute_received {:telemetry_event, [:logflare, :clickhouse, :query, :read], _, _}
    end

    test "folds unknown and missing labels into fixed class tags" do
      assert ClickHouseAdaptor.query_class_tag("api_paid") == "api_paid"
      assert ClickHouseAdaptor.query_class_tag("quarantine") == "quarantine"
      assert ClickHouseAdaptor.query_class_tag("anything-a-caller-sends") == "other"
      assert ClickHouseAdaptor.query_class_tag(nil) == "(unlabeled)"
      assert ClickHouseAdaptor.query_class_tag("") == "(unlabeled)"
    end
  end

  describe "read cluster unhealthy fallback" do
    setup do
      insert(:plan, name: "Free")
      :ok
    end

    test "preserves the query class and comment when a checkout exit triggers failover" do
      backend =
        start_read_failover_backend("http://localhost:8123", %{
          read_only_urls: %{
            "api_paid" => "http://localhost:8123",
            "dashboard_logs" => "http://localhost:8123"
          },
          log_read_query_comments: true
        })

      stub_read_cluster_checkout_exit(backend, "api_paid")
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :failover])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :stop])

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, {[%{"comment" => comment}], _bytes}} =
                 ClickHouseAdaptor.execute_ch_query(
                   backend,
                   "SELECT getSetting('log_comment') AS comment",
                   [],
                   read_cluster: "api_paid",
                   requested_read_cluster: "api_free",
                   endpoint_id: 42,
                   read_cluster_rule: 1
                 )

        assert Jason.decode!(comment) == %{
                 "class" => "api_paid",
                 "requested" => "api_free",
                 "endpoint_id" => 42,
                 "rule" => 1
               }
      end)

      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error], _, _}

      backend_id = backend.id

      assert_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :failover],
                       %{count: 1},
                       %{backend_id: ^backend_id, read_cluster: "api_paid", class: "api_paid"}}

      assert_received {:telemetry_event, [:logflare, :clickhouse, :query, :stop], %{count: 1},
                       %{
                         backend_id: ^backend_id,
                         read_cluster: "api_paid",
                         class: "api_paid",
                         outcome: :connection_error
                       }}

      assert_received {:telemetry_event, [:logflare, :clickhouse, :query, :stop], %{count: 1},
                       %{
                         backend_id: ^backend_id,
                         read_cluster: "dashboard_logs",
                         class: "api_paid",
                         outcome: :ok
                       }}

      refute_received {:telemetry_event, [:logflare, :clickhouse, :query, :stop], _, _}
      assert ConnectionManager.pool_active?(backend, "dashboard_logs")
    end

    test "emits a single query error when the failover attempt also fails before sending" do
      backend = start_read_failover_backend()
      stub_read_cluster_checkout_exit(backend, ["api", "dashboard_logs"])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:error, %QueryError{kind: :connection_error}} =
                 ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                   read_cluster: "api"
                 )
      end)

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error],
                      %{count: 1}, metadata}

      assert metadata.backend_id == backend.id
      assert metadata.read_cluster == "dashboard_logs"
      assert metadata.error_kind == :connection_error

      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error], _, _}
    end

    test "preserves the endpoint limit when falling back to the default cluster" do
      backend = start_read_failover_backend()
      stub_read_cluster_checkout_exit(backend, "api", notify: self())

      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args("SELECT number FROM numbers(100) ORDER BY number", 10),
                 read_cluster: "api"
               )

      assert Enum.map(rows, & &1["number"]) == Enum.to_list(0..9)

      assert_receive {:ch_query, _api_pool,
                      "SELECT number FROM numbers(100) ORDER BY number LIMIT 10"}

      assert_receive {:ch_query, _default_pool,
                      "SELECT number FROM numbers(100) ORDER BY number LIMIT 10"}

      assert ConnectionManager.pool_active?(backend, "dashboard_logs")
    end

    test "does not fall back when the requested cluster pool is exhausted" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            read_only_urls: %{
              "api_free" => "http://localhost:8123",
              "dashboard_logs" => "http://localhost:8123"
            },
            default_read_cluster: "dashboard_logs"
          }
        )

      start_supervised!({ClickHouseAdaptor, backend})
      stub_read_cluster_queue_timeout(backend, "api_free")

      assert {:error, %QueryError{kind: :pool_exhausted}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                 read_cluster: "api_free"
               )

      refute ConnectionManager.pool_active?(backend, "dashboard_logs")
    end

    test "does not fall back when the checkout exits during shutdown" do
      backend = start_read_failover_backend()
      stub_read_cluster_checkout_exit(backend, "api", reason: :shutdown)

      assert {:error, %QueryError{kind: :connection_error, raw_error: :shutdown}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                 read_cluster: "api"
               )

      refute ConnectionManager.pool_active?(backend, "dashboard_logs")
    end

    test "falls back to the default cluster when the requested cluster pool cannot start" do
      backend = start_read_failover_backend()
      stub_read_cluster_pool_start_error(backend, "api")
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :failover])

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, {[%{"test" => 1}], _bytes}} =
                   ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                     read_cluster: "api"
                   )
        end)

      assert log =~ "read cluster unhealthy"

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :failover],
                      %{count: 1}, %{read_cluster: "api"}}

      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error], _, _}
      assert ConnectionManager.pool_active?(backend, "dashboard_logs")
    end

    test "returns a connection error when the default cluster pool cannot start" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            read_only_urls: %{"dashboard_logs" => "http://localhost:8123"},
            default_read_cluster: "dashboard_logs"
          }
        )

      start_supervised!({ClickHouseAdaptor, backend})
      stub_read_cluster_pool_start_error(backend, "dashboard_logs")
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:error, %QueryError{kind: :connection_error}} =
                 ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                   read_cluster: "dashboard_logs"
                 )
      end)

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error],
                      %{count: 1}, metadata}

      assert metadata.read_cluster == "dashboard_logs"
      assert metadata.error_kind == :connection_error
      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error], _, _}
      refute ConnectionManager.pool_active?(backend, "dashboard_logs")
    end

    test "attributes the query error to the read cluster that was actually queried" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            read_only_urls: %{"adhoc" => "http://adhoc-read.local:8123"},
            default_read_cluster: "adhoc"
          }
        )

      start_supervised!({ClickHouseAdaptor, backend})
      stub_read_cluster_checkout_exit(backend, "adhoc")

      log =
        ExUnit.CaptureLog.capture_log(
          [format: "$metadata$message", metadata: [:host, :clickhouse_read_cluster]],
          fn ->
            assert {:error, %QueryError{}} =
                     ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                       read_cluster: "adhoc"
                     )
          end
        )

      assert log =~ "host=adhoc-read.local"
      assert log =~ "clickhouse_read_cluster=adhoc"
      refute log =~ "host=localhost"
    end

    test "does not fall back on an ambiguous driver connection error" do
      backend = start_read_failover_backend()
      error = %DBConnection.ConnectionError{message: "connection lost"}
      expect(Ch, :query, fn _pool, _statement, _params, _opts -> {:error, error} end)

      assert {:error, %QueryError{kind: :connection_error, raw_error: ^error}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as test", [],
                 read_cluster: "api"
               )

      refute ConnectionManager.pool_active?(backend, "dashboard_logs")
    end

    test "retries on the same cluster when the previous response closed the connection" do
      api_url = start_clickhouse_http_server(1, &serve_closing_clickhouse_responses/2)
      backend = start_read_failover_backend(api_url, %{labeled_read_pool_size: 1})
      failover_event = [:logflare, :clickhouse, :read_pool, :failover]
      checkout_event = [:logflare, :clickhouse, :read_pool, :checkout]
      TestUtils.attach_forwarder(failover_event)
      TestUtils.attach_forwarder(checkout_event)
      metadata = %{backend_id: backend.id, read_cluster: "api"}

      assert {:ok, {[%{"value" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1", [], read_cluster: "api")

      assert_received {:telemetry_event, ^checkout_event, %{connection_time: _}, ^metadata}

      assert {:ok, {[%{"value" => 2}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 2", [], read_cluster: "api")

      assert_received {:telemetry_event, ^checkout_event, %{pool_time: _} = pre_send, ^metadata}
      refute Map.has_key?(pre_send, :connection_time)
      assert_received {:telemetry_event, ^checkout_event, %{connection_time: _}, ^metadata}
      refute_received {:telemetry_event, ^checkout_event, _, ^metadata}

      assert_received {:query_post, "SELECT 1"}
      assert_received {:query_post, "SELECT 2"}
      refute_received {:query_post, _}
      refute ConnectionManager.pool_active?(backend, "dashboard_logs")
      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :failover], _, _}
    end

    test "falls back after two known-closed connections on the selected cluster" do
      api_url = start_clickhouse_http_server(2, &serve_closing_clickhouse_handshake/2)
      backend = start_read_failover_backend(api_url, %{labeled_read_pool_size: 1})
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :failover])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])

      assert {:ok, {[%{"value" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 AS value", [],
                 read_cluster: "api"
               )

      assert_receive :closed_before_query
      assert_receive :closed_before_query

      assert_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :failover],
                       %{count: 1}, %{backend_id: backend_id, read_cluster: "api"}}

      assert backend_id == backend.id
      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :failover], _, _}
      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error], _, _}
    end

    test "shares one same-cluster retry between a normal checkout exit and a known-closed socket" do
      api_url = start_clickhouse_http_server(1, &serve_closing_clickhouse_handshake/2)
      backend = start_read_failover_backend(api_url, %{labeled_read_pool_size: 1})
      failover_event = [:logflare, :clickhouse, :read_pool, :failover]
      TestUtils.attach_forwarder(failover_event)

      expect(Ch, :query, fn pool, _statement, _params, opts ->
        assert read_pool_label(backend.id, pool) == {:ok, "api"}
        exit({:normal, {DBConnection.Holder, :checkout, [pool, opts]}})
      end)

      expect(Ch, :query, fn pool, statement, params, opts ->
        assert read_pool_label(backend.id, pool) == {:ok, "api"}
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      expect(Ch, :query, fn pool, statement, params, opts ->
        assert read_pool_label(backend.id, pool) == {:ok, "dashboard_logs"}
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, {[%{"value" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 AS value", [],
                 read_cluster: "api"
               )

      assert_receive :closed_before_query
      metadata = %{backend_id: backend.id, read_cluster: "api", class: "other"}
      assert_received {:telemetry_event, ^failover_event, %{count: 1}, ^metadata}
      refute_received {:telemetry_event, ^failover_event, _, _}
    end

    test "preserves the known-closed error when already on the default cluster" do
      backend = start_read_failover_backend()
      error = %Mint.HTTPError{module: Mint.HTTP1, reason: :closed}
      expect(Ch, :query, 2, fn _pool, _statement, _params, _opts -> {:error, error} end)
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :failover])

      assert {:error, %QueryError{kind: :connection_error, raw_error: ^error}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1", [],
                 read_cluster: "dashboard_logs"
               )

      refute ConnectionManager.pool_active?(backend, "api")
      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :failover], _, _}
    end

    test "does not replay a read when the peer silently closed the idle connection" do
      api_url = start_clickhouse_http_server(1, &serve_silent_clickhouse_close/2)
      backend = start_read_failover_backend(api_url, %{labeled_read_pool_size: 1})
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :failover])

      assert {:ok, {[%{"value" => 1}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1", [], read_cluster: "api")

      assert_received {:query_post, "SELECT 1"}
      close_idle_clickhouse_socket()

      assert {:error,
              %QueryError{
                kind: :connection_error,
                raw_error: %Mint.TransportError{reason: :closed}
              }} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 2", [], read_cluster: "api")

      assert {:ok, {[%{"value" => 3}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 3", [], read_cluster: "api")

      assert_received {:query_post, "SELECT 3"}
      refute_received {:query_post, _}
      refute ConnectionManager.pool_active?(backend, "dashboard_logs")
      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :failover], _, _}
    end

    test "retains a cached endpoint until its original expiry when an idle socket closes" do
      api_url = start_clickhouse_http_server(1, &serve_silent_clickhouse_close/2)
      backend = start_read_failover_backend(api_url, %{labeled_read_pool_size: 1})
      opts = [read_cluster: "api"]

      endpoint =
        insert(:endpoint,
          user: backend.user,
          backend: backend,
          language: :ch_sql,
          query: "SELECT 1 AS value",
          cache_duration_seconds: 60,
          proactive_requerying_seconds: 30
        )

      query_error_event = [:logflare, :clickhouse, :read_pool, :query_error]
      TestUtils.attach_forwarder(query_error_event)

      assert {:ok, %{rows: [%{"value" => 1}]}} = Endpoints.run_cached_query(endpoint, %{}, opts)
      assert [cache] = Resolver.list_caches(endpoint)
      original = :sys.get_state(cache)
      assert_received {:query_post, statement}
      close_idle_clickhouse_socket()

      send(cache, :refresh)

      assert_receive {:telemetry_event, ^query_error_event, %{count: 1},
                      %{read_cluster: "api", error_kind: :connection_error}}

      TestUtils.retry_assert(fn ->
        assert Process.alive?(cache)
        state = :sys.get_state(cache)
        assert state.query_tasks == []
        assert is_reference(state.refresh_timer)
        assert state.refresh_timer != original.refresh_timer
        assert state.shutdown_timer == original.shutdown_timer
      end)

      assert {:ok, %{rows: [%{"value" => 1}]}} = Endpoints.run_cached_query(endpoint, %{}, opts)
      refute_received {:query_post, _}
      refute ConnectionManager.pool_active?(backend, "dashboard_logs")

      send(cache, :refresh)
      assert_receive {:query_post, ^statement}

      TestUtils.retry_assert(fn ->
        assert {:ok, %{rows: [%{"value" => 3}]}} = Endpoints.run_cached_query(endpoint, %{}, opts)
      end)

      monitor = Process.monitor(cache)
      send(cache, :shutdown)
      assert_receive {:DOWN, ^monitor, :process, ^cache, :normal}
    end

    test "does not replay a read after the HTTP response starts" do
      api_url = start_clickhouse_http_server(4, &serve_truncated_clickhouse_response/2)

      backend =
        start_read_failover_backend(api_url, %{
          labeled_read_pool_size: 4,
          read_only_urls: %{"api_paid" => api_url, "dashboard_logs" => "http://localhost:8123"}
        })

      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :failover])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])
      TestUtils.attach_forwarder([:logflare, :clickhouse, :query, :stop])

      assert {:error,
              %QueryError{
                kind: :connection_error,
                raw_error: %Mint.TransportError{reason: :closed}
              }} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 42", [],
                 read_cluster: "api_paid"
               )

      assert_received {:query_post, "SELECT 42"}
      refute_received {:query_post, _}
      refute ConnectionManager.pool_active?(backend, "dashboard_logs")
      refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :failover], _, _}

      assert_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error],
                       %{count: 1}, %{read_cluster: "api_paid", error_kind: :connection_error}}

      backend_id = backend.id

      assert_received {:telemetry_event, [:logflare, :clickhouse, :query, :stop], %{count: 1},
                       %{
                         backend_id: ^backend_id,
                         read_cluster: "api_paid",
                         class: "api_paid",
                         outcome: :connection_error
                       }}

      refute_received {:telemetry_event, [:logflare, :clickhouse, :query, :stop], _, _}
    end

    test "returns a truncated response error without replaying a cold cached endpoint query" do
      api_url = start_clickhouse_http_server(4, &serve_truncated_clickhouse_response/2)
      backend = start_read_failover_backend(api_url, %{labeled_read_pool_size: 4})

      endpoint =
        insert(:endpoint,
          user: backend.user,
          backend: backend,
          language: :ch_sql,
          query: "SELECT 'cold_cache_failure' AS value",
          cache_duration_seconds: 60,
          proactive_requerying_seconds: 30
        )

      assert {:error,
              %QueryError{
                kind: :connection_error,
                raw_error: %Mint.TransportError{reason: :closed}
              }} = Endpoints.run_cached_query(endpoint, %{}, read_cluster: "api")

      assert_received {:query_post, statement}
      assert statement =~ "cold_cache_failure"
      refute_received {:query_post, _}
      refute ConnectionManager.pool_active?(backend, "dashboard_logs")

      TestUtils.retry_assert(fn -> assert Resolver.list_caches(endpoint) == [] end)
    end
  end

  describe "test_connection/1 with dual cluster config" do
    setup do
      insert(:plan, name: "Free")
      :ok
    end

    test "fails when the ingest cluster returns a connection error and logs the ingest URL" do
      {_source, backend} = setup_clickhouse_test(cleanup?: false)

      stub(Ch, :query, fn _pool, _statement, _params, _opts ->
        {:error, %DBConnection.ConnectionError{message: "unreachable"}}
      end)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:error, :grant_check_unknown_failure} =
                   ClickHouseAdaptor.test_connection(backend)
        end)

      assert log =~ "ingest cluster"
      assert log =~ backend.config.url
    end

    test "fails when the read cluster returns a connection error" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{read_only_urls: %{"reporting" => "http://localhost:8123"}},
          cleanup?: false
        )

      read_grant_statement = QueryTemplates.read_grant_check_statement()

      stub(Ch, :query, fn pool, statement, params, opts ->
        if statement == read_grant_statement do
          {:error, %DBConnection.ConnectionError{message: "unreachable"}}
        else
          Mimic.call_original(Ch, :query, [pool, statement, params, opts])
        end
      end)

      assert {:error, :grant_check_unknown_failure} = ClickHouseAdaptor.test_connection(backend)
      QueryConnectionSup.terminate_backend_local(backend.id)
    end

    test "passes when every labeled read cluster is valid" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            read_only_urls: %{
              "reporting" => "http://localhost:8123",
              "adhoc" => "http://localhost:8123"
            }
          }
        )

      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.test_connection(backend)
    end

    test "fails when any labeled read cluster is unreachable and logs which one" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            read_only_urls: %{
              "reporting" => "http://localhost:8123",
              "adhoc" => "http://localhost:8124"
            }
          },
          cleanup?: false
        )

      stub(Ch, :start_link, fn opts ->
        if Keyword.get(opts, :port) == 8124 do
          {:error, %DBConnection.ConnectionError{message: "unreachable"}}
        else
          Mimic.call_original(Ch, :start_link, [opts])
        end
      end)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:error, :grant_check_unknown_failure} =
                   ClickHouseAdaptor.test_connection(backend)
        end)

      assert log =~ "read cluster"
      assert log =~ "adhoc"
      assert log =~ "http://localhost:8124"
    end

    test "passes when async is enabled and async_insert_cluster_url points to a valid cluster" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            use_async_inserts_for_small_batches: true,
            async_insert_cluster_url: "http://localhost:8123"
          }
        )

      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.test_connection(backend)
    end

    test "fails when async is enabled but async_insert_cluster_url is unreachable" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            use_async_inserts_for_small_batches: true,
            async_insert_cluster_url: "http://localhost:19999"
          }
        )

      start_supervised!({ClickHouseAdaptor, backend})
      assert {:error, _} = ClickHouseAdaptor.test_connection(backend)
    end

    test "skips the async check when async is disabled even if the cluster URL is unreachable" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            use_async_inserts_for_small_batches: false,
            async_insert_cluster_url: "http://localhost:19999"
          }
        )

      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.test_connection(backend)
    end
  end

  describe "test_connection/1 async insert grants" do
    test "checks the async cluster grants when async-only inserts are enabled" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            use_async_inserts_only: true,
            async_insert_cluster_url: "http://localhost:8123"
          },
          cleanup?: false
        )

      assert {:ok, true} = test_connection_running?(backend, async_grant_statement())
    end

    test "skips the async cluster grant check when async inserts are disabled" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{async_insert_cluster_url: "http://localhost:8123"},
          cleanup?: false
        )

      assert {:ok, false} = test_connection_running?(backend, async_grant_statement())
    end
  end

  describe "test_connection/1 with a dedicated query user" do
    setup do
      insert(:plan, name: "Free")
      :ok
    end

    test "checks the ingest cluster with the default user and read clusters with the query user" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            read_only_urls: %{"reporting" => "http://localhost:8123"},
            query_user: "ch_reader",
            query_password: "reader_pa55"
          },
          cleanup?: false
        )

      test_pid = self()

      stub(Ch, :start_link, fn opts ->
        send(test_pid, {:ch_start_link, Keyword.take(opts, [:username, :password])})
        Mimic.call_original(Ch, :start_link, [opts])
      end)

      ExUnit.CaptureLog.capture_log(fn -> ClickHouseAdaptor.test_connection(backend) end)

      assert_received {:ch_start_link, [username: "logflare", password: "logflare"]}
      assert_received {:ch_start_link, [username: "ch_reader", password: "reader_pa55"]}
    end

    test "validates the query credentials against the primary url when no read cluster is set" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{query_user: "logflare", query_password: "logflare"},
          cleanup?: false
        )

      read_grant_statement = QueryTemplates.read_grant_check_statement()
      test_pid = self()

      stub(Ch, :query, fn pool, statement, params, opts ->
        if statement == read_grant_statement, do: send(test_pid, :read_grant_checked)

        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert :ok = ClickHouseAdaptor.test_connection(backend)
      assert_received :read_grant_checked
    end

    test "skips the read grant check when neither a query user nor a read cluster is set" do
      {_source, backend} = setup_clickhouse_test(cleanup?: false)

      read_grant_statement = QueryTemplates.read_grant_check_statement()
      test_pid = self()

      stub(Ch, :query, fn pool, statement, params, opts ->
        if statement == read_grant_statement, do: send(test_pid, :read_grant_checked)

        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert :ok = ClickHouseAdaptor.test_connection(backend)
      refute_received :read_grant_checked
    end

    test "fails when the dedicated query user cannot authenticate" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{query_user: "ch_reader", query_password: "reader_pa55"},
          cleanup?: false
        )

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:error, :grant_check_unknown_failure} =
                   ClickHouseAdaptor.test_connection(backend)
        end)

      assert log =~ "read cluster"
      assert log =~ "ch_reader: Authentication failed"
    end

    test "falls back to the default credentials when only query_user is set" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            read_only_urls: %{"reporting" => "http://localhost:8123"},
            query_user: "ch_reader"
          },
          cleanup?: false
        )

      test_pid = self()

      stub(Ch, :start_link, fn opts ->
        send(test_pid, {:ch_start_link, Keyword.take(opts, [:username, :password])})
        Mimic.call_original(Ch, :start_link, [opts])
      end)

      assert :ok = ClickHouseAdaptor.test_connection(backend)

      refute_received {:ch_start_link, [username: "ch_reader", password: _]}
    end
  end

  describe "test_ingest_connection/1" do
    setup do
      insert(:plan, name: "Free")
      :ok
    end

    test "succeeds when only the read grant check fails" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{query_user: "ch_reader", query_password: "reader_pa55"},
          cleanup?: false
        )

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert :ok = ClickHouseAdaptor.test_ingest_connection(backend)
        end)

      assert log =~ "read cluster"
      assert log =~ "ch_reader: Authentication failed"
    end

    test "a failing ingest grant check query" do
      grant_check_statement = QueryTemplates.grant_check_statement()

      for grant_check <- [
            fn _pool, _statement, _params, _opts ->
              {:error, %DBConnection.ConnectionError{message: "unreachable"}}
            end,
            fn pool, statement, params, opts ->
              Process.unlink(pool)
              ref = Process.monitor(pool)
              Process.exit(pool, :kill)
              assert_receive {:DOWN, ^ref, :process, ^pool, :killed}
              Mimic.call_original(Ch, :query, [pool, statement, params, opts])
            end
          ] do
        {_source, backend} = setup_clickhouse_test(cleanup?: false)

        stub(Ch, :query, fn
          pool, ^grant_check_statement, params, opts ->
            grant_check.(pool, grant_check_statement, params, opts)

          pool, statement, params, opts ->
            Mimic.call_original(Ch, :query, [pool, statement, params, opts])
        end)

        log =
          ExUnit.CaptureLog.capture_log(fn ->
            assert {:error, :grant_check_unknown_failure} =
                     ClickHouseAdaptor.test_ingest_connection(backend)
          end)

        assert log =~ "ingest cluster"
      end
    end
  end

  describe "insert settings" do
    setup do
      insert(:plan, name: "Free")
      {source, backend} = setup_clickhouse_test()

      [source: source, backend: backend]
    end

    test "sync inserts set max_execution_time and no async settings", %{backend: backend} do
      Mimic.expect(Finch, :request, fn request, _pool, _opts ->
        params = URI.decode_query(request.query)

        assert params["max_execution_time"] == "10"
        refute Map.has_key?(params, "async_insert")

        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok = ClickHouseAdaptor.insert_log_events_compressed(backend, :log, :zlib.gzip(""))
    end

    test "async inserts set max_execution_time alongside async settings", %{backend: backend} do
      Mimic.expect(Finch, :request, fn request, _pool, _opts ->
        params = URI.decode_query(request.query)

        assert params["max_execution_time"] == "10"
        assert params["async_insert"] == "1"
        assert params["wait_for_async_insert"] == "1"
        assert params["wait_for_async_insert_timeout"] == "10"

        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok =
               ClickHouseAdaptor.insert_log_events_compressed(
                 backend,
                 :log,
                 :zlib.gzip(""),
                 async: true
               )
    end

    for mode <- [:compressed, :uncompressed], config_state <- [:missing, :cleared, :invalid] do
      test "#{mode} async inserts use default flush settings when #{config_state}",
           %{backend: backend, source: source} do
        config =
          case unquote(config_state) do
            :missing ->
              Map.drop(backend.config, [
                :async_insert_busy_timeout_max_ms,
                :async_insert_max_data_size
              ])

            :cleared ->
              backend.config
              |> Map.merge(%{
                async_insert_busy_timeout_max_ms: 4_000,
                async_insert_max_data_size: 209_715_200
              })
              |> then(fn existing_config ->
                ClickHouseAdaptor
                |> Adaptor.cast_and_validate_config(
                  %{async_insert_busy_timeout_max_ms: nil, async_insert_max_data_size: nil},
                  existing_config
                )
                |> Ecto.Changeset.apply_changes()
              end)

            :invalid ->
              Map.merge(backend.config, %{
                async_insert_busy_timeout_max_ms: "invalid",
                async_insert_max_data_size: "invalid"
              })
          end

        backend = %{backend | config: config}

        Mimic.expect(Finch, :request, fn request, _pool, _opts ->
          params = URI.decode_query(request.query)

          assert params["async_insert_busy_timeout_max_ms"] == "3000"
          refute Map.has_key?(params, "async_insert_max_data_size")

          {:ok, %Finch.Response{status: 200, body: ""}}
        end)

        result =
          case unquote(mode) do
            :compressed ->
              ClickHouseAdaptor.insert_log_events_compressed(
                backend,
                :log,
                :zlib.gzip(""),
                async: true
              )

            :uncompressed ->
              event = build_mapped_log_event(source: source, message: "default flush settings")
              ClickHouseAdaptor.insert_log_events(backend, [event], :log, async: true)
          end

        assert :ok = result
      end
    end

    for mode <- [:compressed, :uncompressed],
        async? <- [true, false],
        {timeout_ms, max_bytes, expected_timeout_ms, expected_max_bytes} <- [
          {200, 52_428_800, 200, 52_428_800},
          {3_500, 209_715_200, 3_500, 209_715_200},
          {4_000, 268_435_456, 4_000, 268_435_456},
          {199, 52_428_799, 200, 52_428_800},
          {4_001, 268_435_457, 4_000, 268_435_456},
          {5_000, 1_073_741_824, 4_000, 268_435_456},
          {0, 0, 200, 52_428_800},
          {-1, -1, 200, 52_428_800}
        ] do
      test "#{mode} inserts clamp stored flush settings #{timeout_ms}/#{max_bytes} only when async=#{async?}",
           %{backend: backend, source: source} do
        backend = %{
          backend
          | config:
              Map.merge(backend.config, %{
                async_insert_busy_timeout_max_ms: unquote(timeout_ms),
                async_insert_max_data_size: unquote(max_bytes)
              })
        }

        Mimic.expect(Finch, :request, fn request, _pool, _opts ->
          params = URI.decode_query(request.query)

          assert params["max_execution_time"] == "10"

          if unquote(async?) do
            assert params["async_insert_busy_timeout_max_ms"] ==
                     to_string(unquote(expected_timeout_ms))

            assert params["async_insert_max_data_size"] == to_string(unquote(expected_max_bytes))
            assert params["wait_for_async_insert_timeout"] == "10"
          else
            refute Map.has_key?(params, "async_insert_busy_timeout_max_ms")
            refute Map.has_key?(params, "async_insert_max_data_size")
          end

          {:ok, %Finch.Response{status: 200, body: ""}}
        end)

        result =
          case unquote(mode) do
            :compressed ->
              ClickHouseAdaptor.insert_log_events_compressed(backend, :log, :zlib.gzip(""),
                async: unquote(async?)
              )

            :uncompressed ->
              event = build_mapped_log_event(source: source, message: "configured flush settings")
              ClickHouseAdaptor.insert_log_events(backend, [event], :log, async: unquote(async?))
          end

        assert :ok = result
      end
    end
  end

  describe "insert_log_events_compressed/4 failure logging" do
    setup do
      insert(:plan, name: "Free")
      :ok
    end

    test "logs the dedicated async cluster host when an async insert fails" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            use_async_inserts_for_small_batches: true,
            async_insert_cluster_url: "http://async-cluster.local:9000"
          }
        )

      Mimic.expect(Finch, :request, fn _request, _pool, _opts ->
        {:ok, %Finch.Response{status: 400, body: "boom"}}
      end)

      log =
        ExUnit.CaptureLog.capture_log([format: "$metadata$message", metadata: [:host]], fn ->
          assert {:error, _} =
                   ClickHouseAdaptor.insert_log_events_compressed(
                     backend,
                     :log,
                     :zlib.gzip(""),
                     async: true
                   )
        end)

      assert log =~ "host=async-cluster.local"
      refute log =~ "localhost"
    end
  end

  describe "insert outcome telemetry" do
    setup do
      insert(:plan, name: "Free")
      {_source, backend} = setup_clickhouse_test()

      TestUtils.attach_forwarder([:logflare, :clickhouse, :insert, :result])

      [backend: backend]
    end

    test "emits an :ok result for a successful insert", %{backend: backend} do
      Mimic.expect(Finch, :request, fn _request, _pool, _opts ->
        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok = ClickHouseAdaptor.insert_log_events_compressed(backend, :log, :zlib.gzip(""))

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :insert, :result], %{count: 1},
                      metadata}

      assert metadata.backend_id == backend.id
      assert metadata.event_type == :log
      assert metadata.async == false
      assert metadata.result == :ok
      assert metadata.error_class == :none
    end

    test "tags the error class for a failed insert", %{backend: backend} do
      Mimic.expect(Finch, :request, fn _request, _pool, _opts ->
        {:ok, %Finch.Response{status: 400, body: "boom"}}
      end)

      assert {:error, _reason} =
               ClickHouseAdaptor.insert_log_events_compressed(backend, :log, :zlib.gzip(""))

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :insert, :result], %{count: 1},
                      metadata}

      assert metadata.result == :error
      assert metadata.error_class == :http_client_error
    end

    test "counts a pool checkout timeout as :pool_timeout", %{backend: backend} do
      # Raised, not returned — the real HTTP/1 pool behaviour. Before FinchPoolTimeoutNormalizer
      # normalized it, this exception escaped handle_insert_result/4 entirely and the
      # insert never appeared in this metric at all.
      Mimic.stub(Finch, :request, fn _request, _pool, _opts ->
        raise """
        Finch was unable to provide a connection within the timeout due to excess queuing         for connections. Consider adjusting the pool size, count, timeout or reducing the         rate of requests if it is possible that the downstream service is unable to keep up         with the current rate.
        """
      end)

      assert {:error, :pool_timeout} =
               ClickHouseAdaptor.insert_log_events_compressed(backend, :log, :zlib.gzip(""))

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :insert, :result], %{count: 1},
                      metadata}

      assert metadata.result == :error
      assert metadata.error_class == :pool_timeout
    end

    test "distinguishes too-many-parts rejections", %{backend: backend} do
      Mimic.stub(Finch, :request, fn _request, _pool, _opts ->
        {:ok, %Finch.Response{status: 500, body: "Code: 252. DB::Exception: Too many parts"}}
      end)

      assert {:error, _reason} =
               ClickHouseAdaptor.insert_log_events_compressed(backend, :log, :zlib.gzip(""))

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :insert, :result], %{count: 1},
                      metadata}

      assert metadata.error_class == :too_many_parts
    end

    test "counts a retried insert once", %{backend: backend} do
      Mimic.stub(Finch, :request, fn _request, _pool, _opts ->
        {:ok, %Finch.Response{status: 503, body: "unavailable"}}
      end)

      assert {:error, _reason} =
               ClickHouseAdaptor.insert_log_events_compressed(backend, :log, :zlib.gzip(""))

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :insert, :result], %{count: 1},
                      metadata}

      assert metadata.error_class == :http_server_error

      refute_received {:telemetry_event, [:logflare, :clickhouse, :insert, :result], _, _}
    end

    test "flags async inserts", %{backend: backend} do
      Mimic.expect(Finch, :request, fn _request, _pool, _opts ->
        {:ok, %Finch.Response{status: 200, body: ""}}
      end)

      assert :ok =
               ClickHouseAdaptor.insert_log_events_compressed(
                 backend,
                 :log,
                 :zlib.gzip(""),
                 async: true
               )

      assert_receive {:telemetry_event, [:logflare, :clickhouse, :insert, :result], %{count: 1},
                      metadata}

      assert metadata.async == true
    end
  end

  describe "log event insertion and retrieval" do
    setup do
      insert(:plan, name: "Free")

      {source, backend} =
        setup_clickhouse_test()

      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

      [source: source, backend: backend]
    end

    test "can insert log events with async enabled", %{source: source, backend: backend} do
      log_event =
        build_mapped_log_event(source: source, message: "Async test message")
        |> Map.put(:id, "660e8400-e29b-41d4-a716-446655440001")

      result = ClickHouseAdaptor.insert_log_events(backend, [log_event], :log, async: true)
      assert :ok = result

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      query_result =
        ClickHouseAdaptor.execute_ch_query(
          backend,
          "SELECT id, source_name FROM #{table_name} WHERE id = '660e8400-e29b-41d4-a716-446655440001'"
        )

      assert {:ok, {[row], _bytes}} = query_result
      assert row["id"] == "660e8400-e29b-41d4-a716-446655440001"
      assert row["source_name"] == source.name
    end

    test "can insert and retrieve log events", %{source: source, backend: backend} do
      log_events = [
        build_mapped_log_event(
          source: source,
          message: "Test message 1",
          body: %{"metadata" => %{"level" => "info", "user_id" => 123}}
        )
        |> Map.put(:id, "550e8400-e29b-41d4-a716-446655440000"),
        build_mapped_log_event(
          source: source,
          message: "Test message 2",
          body: %{"metadata" => %{"level" => "error", "user_id" => 456}}
        )
        |> Map.put(:id, "9bc07845-9859-4163-bfe5-a74c1a1443a2")
      ]

      result = ClickHouseAdaptor.insert_log_events(backend, log_events, :log)
      assert :ok = result

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      query_result =
        ClickHouseAdaptor.execute_ch_query(
          backend,
          "SELECT id, source_uuid, source_name, event_message, log_attributes, timestamp FROM #{table_name} ORDER BY timestamp"
        )

      assert {:ok, {rows, bytes}} = query_result
      assert length(rows) == 2
      assert bytes > 0

      assert [
               %{
                 "id" => "550e8400-e29b-41d4-a716-446655440000",
                 "source_uuid" => source_uuid1,
                 "source_name" => source_name1,
                 "event_message" => "Test message 1",
                 "log_attributes" => log_attributes1,
                 "timestamp" => _
               },
               %{
                 "id" => "9bc07845-9859-4163-bfe5-a74c1a1443a2",
                 "source_uuid" => source_uuid2,
                 "source_name" => source_name2,
                 "event_message" => "Test message 2",
                 "log_attributes" => log_attributes2,
                 "timestamp" => _
               }
             ] = rows

      expected_source_uuid = Atom.to_string(source.token)
      assert source_uuid1 == expected_source_uuid
      assert source_uuid2 == expected_source_uuid

      assert source_name1 == source.name
      assert source_name2 == source.name

      # mapper elevates metadata keys and excludes event_message from log_attributes
      assert log_attributes1["level"] == "info"
      assert log_attributes1["user_id"] == "123"
      refute Map.has_key?(log_attributes1, "event_message")

      assert log_attributes2["level"] == "error"
      assert log_attributes2["user_id"] == "456"
      refute Map.has_key?(log_attributes2, "event_message")
    end

    test "handles empty event list", %{backend: backend} do
      result = ClickHouseAdaptor.insert_log_events(backend, [], :log)
      assert :ok = result
    end

    test "insert_log_events/3 inserts logs with Map attributes", %{
      source: source,
      backend: backend
    } do
      log_event =
        build_mapped_log_event(
          source: source,
          message: "Map log insert",
          body: %{"metadata" => %{"level" => "warn", "region" => "us-west-2"}}
        )

      :ok = ClickHouseAdaptor.insert_log_events(backend, [log_event], :log)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      {:ok, {[row], _bytes}} =
        ClickHouseAdaptor.execute_ch_query(
          backend,
          "SELECT event_message, resource_attributes, scope_attributes, log_attributes, ingested_at FROM #{table_name}"
        )

      assert row["event_message"] == "Map log insert"
      assert is_map(row["resource_attributes"])
      assert is_map(row["scope_attributes"])
      assert is_map(row["log_attributes"])
      assert row["log_attributes"]["level"] == "warn"
      assert row["log_attributes"]["region"] == "us-west-2"
      assert %NaiveDateTime{} = row["ingested_at"]
    end

    test "insert_log_events/3 inserts metrics with Map attributes", %{
      source: source,
      backend: backend
    } do
      metric_event =
        build_mapped_metric_event(
          source: source,
          message: "Map metric insert"
        )

      :ok = ClickHouseAdaptor.insert_log_events(backend, [metric_event], :metric)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :metric)

      {:ok, {[row], _bytes}} =
        ClickHouseAdaptor.execute_ch_query(
          backend,
          "SELECT event_message, resource_attributes, scope_attributes, attributes, ingested_at FROM #{table_name}"
        )

      assert row["event_message"] == "Map metric insert"
      assert is_map(row["resource_attributes"])
      assert is_map(row["scope_attributes"])
      assert is_map(row["attributes"])
      assert %NaiveDateTime{} = row["ingested_at"]
    end

    test "insert_log_events/3 inserts traces with Map attributes", %{
      source: source,
      backend: backend
    } do
      trace_event =
        build_mapped_trace_event(
          source: source,
          message: "Map trace insert"
        )

      :ok = ClickHouseAdaptor.insert_log_events(backend, [trace_event], :trace)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :trace)

      {:ok, {[row], _bytes}} =
        ClickHouseAdaptor.execute_ch_query(
          backend,
          "SELECT event_message, resource_attributes, span_attributes, ingested_at FROM #{table_name}"
        )

      assert row["event_message"] == "Map trace insert"
      assert is_map(row["resource_attributes"])
      assert is_map(row["span_attributes"])
      assert %NaiveDateTime{} = row["ingested_at"]
    end

    test "insert_log_events/3 inserts into type-specific table", %{
      source: source,
      backend: backend
    } do
      for event_type <- [:log, :metric, :trace] do
        log_event =
          case event_type do
            :log -> build_mapped_log_event(source: source, message: "Typed insert test")
            :metric -> build_mapped_metric_event(source: source, message: "Typed insert test")
            :trace -> build_mapped_trace_event(source: source, message: "Typed insert test")
          end

        :ok = ClickHouseAdaptor.insert_log_events(backend, [log_event], event_type)

        table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, event_type)

        {:ok, {query_result, _bytes}} =
          ClickHouseAdaptor.execute_ch_query(
            backend,
            "SELECT count(*) as count FROM #{table_name}"
          )

        assert [%{"count" => 1}] = query_result
      end
    end
  end

  describe "SAMPLE and query-level SETTINGS execution" do
    setup do
      insert(:plan, name: "Free")

      {source, backend} = setup_clickhouse_test()

      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

      [source: source, backend: backend]
    end

    test "executes a query with query-level SETTINGS", %{source: source, backend: backend} do
      log_event = build_mapped_log_event(source: source, message: "settings exec test")
      assert :ok = ClickHouseAdaptor.insert_log_events(backend, [log_event], :log)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      query =
        "SELECT source_name, count(*) AS event_count FROM #{table_name} " <>
          "GROUP BY source_name SETTINGS max_threads = 4, max_execution_time = 10"

      assert {:ok, {[row], bytes}} = ClickHouseAdaptor.execute_ch_query(backend, query)
      assert row["source_name"] == source.name
      assert row["event_count"] >= 1
      assert is_integer(bytes)
    end

    test "executes a SAMPLE query against a sampling-keyed table", %{backend: backend} do
      table_name = "sample_test_#{System.unique_integer([:positive])}"

      ddl =
        "CREATE TABLE #{table_name} (id UInt64, val String) " <>
          "ENGINE = MergeTree ORDER BY cityHash64(id) SAMPLE BY cityHash64(id)"

      assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, ddl)

      on_exit(fn ->
        ClickHouseAdaptor.execute_ch_query(backend, "DROP TABLE IF EXISTS #{table_name}")
      end)

      values = Enum.map_join(1..100, ", ", fn i -> "(#{i}, 'v#{i}')" end)

      assert {:ok, _} =
               ClickHouseAdaptor.execute_ch_query(
                 backend,
                 "INSERT INTO #{table_name} (id, val) VALUES #{values}"
               )

      assert {:ok, {[%{"sampled" => sampled}], bytes}} =
               ClickHouseAdaptor.execute_ch_query(
                 backend,
                 "SELECT count(*) AS sampled FROM #{table_name} SAMPLE 0.1"
               )

      assert is_integer(sampled)
      assert sampled <= 100
      assert is_integer(bytes)
    end
  end

  describe "LQL query integration" do
    setup do
      insert(:plan, name: "Free")

      {source, backend} =
        setup_clickhouse_test()

      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

      [source: source, backend: backend]
    end

    test "dot-key filter produces valid ClickHouse Map access query", %{
      source: source,
      backend: backend
    } do
      log_events = [
        build_mapped_log_event(
          source: source,
          message: "dot-key match",
          body: %{"metadata" => %{"parsed.backend_type" => "client"}}
        ),
        build_mapped_log_event(
          source: source,
          message: "dot-key no match",
          body: %{"metadata" => %{"parsed.backend_type" => "server"}}
        )
      ]

      :ok = ClickHouseAdaptor.insert_log_events(backend, log_events, :log)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      filter_rule =
        FilterRule.build(
          path: "log_attributes.parsed.backend_type",
          operator: :=,
          value: "client",
          modifiers: %{}
        )

      query =
        from(l in table_name,
          select: l.event_message
        )
        |> ClickHouseLQLTransformer.apply_filter_rules_to_query(
          [filter_rule],
          []
        )

      {:ok, %QueryResult{rows: rows}} = ClickHouseAdaptor.execute_query(backend, query, [])

      assert [%{"event_message" => "dot-key match"}] = rows
    end
  end

  describe "execute_query/2" do
    setup do
      insert(:plan, name: "Free")

      {source, backend} = setup_clickhouse_test()

      start_supervised!({ClickHouseAdaptor, backend})

      [source: source, backend: backend]
    end

    test "executes simple queries using backend-only interface", %{backend: backend} do
      result = ClickHouseAdaptor.execute_query(backend, "SELECT 1 as test_value", [])

      assert {:ok, %QueryResult{rows: [%{"test_value" => 1}]}} = result
    end

    test "converts `@param` syntax to ClickHouse `{param:String}` format", %{backend: backend} do
      result =
        ClickHouseAdaptor.execute_query(
          backend,
          {"SELECT @test_value as param_result", ["test_value"], %{"test_value" => "hello"}},
          []
        )

      assert {:ok, %QueryResult{rows: [%{"param_result" => "hello"}]}} = result
    end

    test "binds `@param` outside quotes and leaves quoted text containing it unchanged", %{
      backend: backend
    } do
      query = """
      SELECT @email AS bound, 'team@email.org' AS plain, 'it''s @email' AS doubled,
        'a\\'@email' AS escaped, 1 AS "col@email", 2 AS `tick@email` -- @email
      """

      assert {:ok, %QueryResult{rows: [row]}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {query, ["email"], %{"email" => "ops@example.org"}},
                 []
               )

      assert row == %{
               "bound" => "ops@example.org",
               "plain" => "team@email.org",
               "doubled" => "it's @email",
               "escaped" => "a'@email",
               "col@email" => 1,
               "tick@email" => 2
             }
    end

    test "binds `@param` after a heredoc and leaves heredoc text containing it unchanged", %{
      backend: backend
    } do
      query = "SELECT $$it's$$ AS quoted, @email AS bound, $t$team@email$t$ AS heredoc"

      assert {:ok, %QueryResult{rows: [row]}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {query, ["email"], %{"email" => "ops@example.org"}},
                 []
               )

      assert row == %{
               "quoted" => "it's",
               "bound" => "ops@example.org",
               "heredoc" => "team@email"
             }
    end

    test "binds `@param` after each ClickHouse line comment form containing an apostrophe", %{
      backend: backend
    } do
      for comment <- ["-- it's @email", "# it's @email", "// it's @email"] do
        query = "SELECT 1 AS one #{comment}\n, @email AS bound, 'x' AS literal"

        assert {:ok, %QueryResult{rows: [row]}} =
                 ClickHouseAdaptor.execute_query(
                   backend,
                   {query, ["email"], %{"email" => "ops@example.org"}},
                   []
                 )

        assert row == %{"one" => 1, "bound" => "ops@example.org", "literal" => "x"}
      end
    end

    test "binds `@param` after nested and adjacent block comments containing an apostrophe", %{
      backend: backend
    } do
      for comments <- [
            "/* outer /* inner */ it's @email */",
            "/* it's @email */",
            "/* it's */ /* @email */"
          ] do
        query = "SELECT 1 AS one #{comments}\n, @email AS bound, 'x' AS literal"

        assert {:ok, %QueryResult{rows: [row]}} =
                 ClickHouseAdaptor.execute_query(
                   backend,
                   {query, ["email"], %{"email" => "ops@example.org"}},
                   []
                 )

        assert row == %{"one" => 1, "bound" => "ops@example.org", "literal" => "x"}
      end

      assert {:ok, %QueryResult{rows: [%{"a" => "ops@example.org", "b" => "ops@example.org"}]}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT /* x */ @email AS a, /* y */ @email AS b", ["email"],
                  %{"email" => "ops@example.org"}},
                 []
               )
    end

    test "binds every occurrence of a declared `@param`", %{
      backend: backend
    } do
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_statement, statement})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{rows: [%{"a" => "x", "b" => "x"}]}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT @v AS a, @v AS b", ["v"], %{"v" => "x"}},
                 []
               )

      assert_received {:ch_statement, statement}
      assert statement =~ "{v:String} AS a, {v:String} AS b"
    end

    test "sends the configured routing param as the replica tag header" do
      backend = start_replica_routing_backend("project")
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers)})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT 1 as test", [], %{"project" => "abcdefghij"}},
                 []
               )

      assert_received {:ch_headers, [{"x-clickhouse-replica-tag", "abcdefghij"}]}
    end

    test "sends the replica tag header on the max_limit endpoint path" do
      backend = start_replica_routing_backend("project")
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers)})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args("SELECT 1 as test", 10, [], %{"project" => "abcdefghij"}),
                 []
               )

      assert_received {:ch_headers, [{"x-clickhouse-replica-tag", "abcdefghij"}]}
    end

    test "does not send a replica tag header when the routing param is absent from the request" do
      backend = start_replica_routing_backend("project")
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers, [])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT 1 as test", [], %{"other" => "value"}},
                 []
               )

      assert_received {:ch_headers, []}
    end

    test "does not send a replica tag header when the backend has no routing param configured",
         %{backend: backend} do
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers, [])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT 1 as test", [], %{"project" => "abcdefghij"}},
                 []
               )

      assert_received {:ch_headers, []}
    end

    test "does not send a replica tag header for raw string queries without request params" do
      backend = start_replica_routing_backend("project")
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers, [])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(backend, "SELECT 1 as test", [])

      assert_received {:ch_headers, []}
    end

    test "ignores a routing param value that is not a printable token" do
      backend = start_replica_routing_backend("project")
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers, [])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT 1 as test", [], %{"project" => "abc\r\nX-Injected: 1"}},
                 []
               )

      assert_received {:ch_headers, []}
    end

    test "ignores a routing param value that is not a string" do
      backend = start_replica_routing_backend("project")
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers, [])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT 1 as test", [], %{"project" => ["a", "b"]}},
                 []
               )

      assert_received {:ch_headers, []}
    end

    test "ignores a routing param value containing non-ASCII characters" do
      backend = start_replica_routing_backend("project")
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers, [])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT 1 as test", [], %{"project" => "café"}},
                 []
               )

      assert_received {:ch_headers, []}
    end

    test "sends a routing param value of exactly 256 bytes" do
      backend = start_replica_routing_backend("project")
      parent = self()
      value = String.duplicate("a", 256)

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers, [])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT 1 as test", [], %{"project" => value}},
                 []
               )

      assert_received {:ch_headers, [{"x-clickhouse-replica-tag", ^value}]}
    end

    test "ignores a routing param value of 257 bytes" do
      backend = start_replica_routing_backend("project")
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:ch_headers, Keyword.get(opts, :headers, [])})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 {"SELECT 1 as test", [], %{"project" => String.duplicate("a", 257)}},
                 []
               )

      assert_received {:ch_headers, []}
    end

    test "keeps the replica tag header on the default cluster failover retry" do
      {_source, backend} =
        setup_clickhouse_test(
          config: %{
            replica_routing_param: "project",
            read_only_urls: %{
              "api" => "http://localhost:8123",
              "dashboard_logs" => "http://localhost:8123"
            },
            default_read_cluster: "dashboard_logs"
          }
        )

      start_supervised!({ClickHouseAdaptor, backend}, id: {:replica_routing, backend.id})
      parent = self()
      backend_id = backend.id

      stub(Ch, :query, fn pool, statement, params, opts ->
        {:ok, label} = read_pool_label(backend_id, pool)
        send(parent, {:ch_query, label, Keyword.get(opts, :headers, [])})

        case label do
          "api" ->
            exit({:killed, {DBConnection.Holder, :checkout, [pool, opts]}})

          "dashboard_logs" ->
            assert opts[:checkout_retries] == 0
            Mimic.call_original(Ch, :query, [pool, statement, params, opts])
        end
      end)

      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, %QueryResult{}} =
                 ClickHouseAdaptor.execute_query(
                   backend,
                   {"SELECT 1 as test", [], %{"project" => "abcdefghij"}},
                   read_cluster: "api"
                 )
      end)

      assert_received {:ch_query, "api", [{"x-clickhouse-replica-tag", "abcdefghij"}]}

      assert_received {:ch_query, "dashboard_logs", [{"x-clickhouse-replica-tag", "abcdefghij"}]}
    end

    test "enforces an endpoint max_limit exactly in the submitted SQL", %{backend: backend} do
      query = "SELECT number FROM numbers(100) ORDER BY number"
      parent = self()

      expect(Ch, :query, fn pool, statement, params, opts ->
        send(parent, {:submitted_sql, IO.iodata_to_binary(statement)})
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end)

      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args(query, 10),
                 []
               )

      assert_received {:submitted_sql, "SELECT number FROM numbers(100) ORDER BY number LIMIT 10"}

      assert Enum.map(rows, & &1["number"]) == Enum.to_list(0..9)
    end

    test "truncates decoded rows as a fallback", %{backend: backend} do
      data = [
        Ch.RowBinary.encode_names_and_types(["number"], ["UInt64"]),
        Ch.RowBinary.encode_rows(Enum.map(0..9, &[&1]), ["UInt64"])
      ]

      expect(Ch, :query, fn _pool, statement, _params, _opts ->
        assert IO.iodata_to_binary(statement) ==
                 "SELECT number FROM numbers(10) ORDER BY number LIMIT 3"

        {:ok,
         %Ch.Result{
           headers: [{"x-clickhouse-format", "RowBinaryWithNamesAndTypes"}],
           data: data
         }}
      end)

      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args("SELECT number FROM numbers(10) ORDER BY number", 3),
                 []
               )

      assert Enum.map(rows, & &1["number"]) == [0, 1, 2]
    end

    test "returns all endpoint rows when fewer than max_limit are available", %{backend: backend} do
      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args("SELECT number FROM numbers(3) ORDER BY number", 10),
                 []
               )

      assert Enum.map(rows, & &1["number"]) == [0, 1, 2]
    end

    test "preserves a stricter endpoint limit and offset", %{backend: backend} do
      query = "SELECT number FROM numbers(100) ORDER BY number LIMIT 5 OFFSET 2"

      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args(query, 10),
                 []
               )

      assert Enum.map(rows, & &1["number"]) == Enum.to_list(2..6)
    end

    test "caps an endpoint limit larger than max_limit", %{backend: backend} do
      query = "SELECT number FROM numbers(100) ORDER BY number LIMIT 50"

      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args(query, 10),
                 []
               )

      assert Enum.map(rows, & &1["number"]) == Enum.to_list(0..9)
    end

    test "caps endpoint LIMIT BY results globally", %{backend: backend} do
      query = "SELECT number FROM numbers(100) ORDER BY number LIMIT 1 BY number"

      assert_endpoint_query(
        backend,
        query,
        3,
        "SELECT * FROM (#{query}) LIMIT 3",
        [0, 1, 2]
      )
    end

    test "caps negative endpoint limits after selecting from the end", %{backend: backend} do
      query = "SELECT number FROM numbers(100) ORDER BY number LIMIT -50"

      assert_endpoint_query(
        backend,
        query,
        10,
        "SELECT * FROM (#{query}) LIMIT 10",
        Enum.to_list(50..59)
      )
    end

    test "caps fractional endpoint limits", %{backend: backend} do
      query = "SELECT number FROM numbers(100) ORDER BY number LIMIT 0.5"

      assert_endpoint_query(
        backend,
        query,
        10,
        "SELECT * FROM (#{query}) LIMIT 10",
        Enum.to_list(0..9)
      )
    end

    test "preserves supported non-query endpoint statements", %{backend: backend} do
      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args("EXPLAIN SELECT 1", 10),
                 []
               )

      assert rows != []
    end

    test "limits endpoint groups after computing aggregates", %{backend: backend} do
      query = """
      SELECT number % 20 AS bucket, count() AS total
      FROM numbers(100)
      GROUP BY bucket
      ORDER BY bucket
      """

      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args(query, 10),
                 []
               )

      assert Enum.map(rows, & &1["bucket"]) == Enum.to_list(0..9)
      assert Enum.all?(rows, &(&1["total"] == 5))
    end

    test "wraps the completed endpoint UNION result before adding the limit", %{backend: backend} do
      query = """
      WITH query_rows AS (SELECT number FROM numbers(10))
      SELECT number * 2 AS number FROM query_rows
      UNION ALL
      SELECT number * 2 + 1 AS number FROM query_rows
      """

      expected_sql =
        "SELECT * FROM (WITH query_rows AS (SELECT number FROM numbers(10)) SELECT number * 2 AS number FROM query_rows UNION ALL SELECT number * 2 + 1 AS number FROM query_rows) LIMIT 10"

      rows = assert_endpoint_query(backend, query, 10, expected_sql, {:count, 10})

      assert Enum.all?(rows, &(&1["number"] in 0..19))
    end

    test "wraps a parenthesized plain endpoint query before adding the limit", %{
      backend: backend
    } do
      query = "(SELECT number FROM numbers(5))"
      expected_sql = "SELECT * FROM ((SELECT number FROM numbers(5))) LIMIT 3"
      rows = assert_endpoint_query(backend, query, 3, expected_sql, {:count, 3})

      assert Enum.all?(rows, &(&1["number"] in 0..4))
    end

    test "wraps endpoint OFFSET ROWS before adding the limit", %{backend: backend} do
      query = "SELECT number FROM numbers(10) ORDER BY number OFFSET 2 ROWS"
      expected_sql = "SELECT * FROM (#{query}) LIMIT 3"
      rows = assert_endpoint_query(backend, query, 3, expected_sql, {:count, 3})

      assert Enum.all?(rows, &(&1["number"] in 2..9))
    end

    test "keeps final-branch ordering inside a parenthesized endpoint UNION subquery", %{
      backend: backend
    } do
      query = "(SELECT 1 AS number UNION ALL SELECT 2 AS number ORDER BY number DESC)"

      expected_sql =
        "SELECT * FROM (SELECT 1 AS number UNION ALL SELECT 2 AS number ORDER BY number DESC) LIMIT 1"

      rows = assert_endpoint_query(backend, query, 1, expected_sql, {:count, 1})

      assert hd(rows)["number"] in [1, 2]
    end

    test "keeps parenthesized endpoint UNION settings outside the result cap", %{
      backend: backend
    } do
      query =
        "(SELECT 1 AS number UNION ALL SELECT 2 AS number UNION ALL SELECT 3 AS number UNION ALL SELECT 4 AS number UNION ALL SELECT 5 AS number ORDER BY number DESC) SETTINGS max_threads = 1"

      expected_sql =
        "SELECT * FROM (SELECT 1 AS number UNION ALL SELECT 2 AS number UNION ALL SELECT 3 AS number UNION ALL SELECT 4 AS number UNION ALL SELECT 5 AS number ORDER BY number DESC) LIMIT 2 SETTINGS max_threads = 1"

      rows = assert_endpoint_query(backend, query, 2, expected_sql, {:count, 2})

      assert Enum.all?(rows, &(&1["number"] in 1..5))
    end

    test "keeps endpoint UNION FETCH in the final branch under the exact cap", %{
      backend: backend
    } do
      query =
        "SELECT 1 AS number UNION ALL SELECT 1 AS number UNION ALL SELECT 2 AS number ORDER BY number FETCH FIRST 1 ROWS WITH TIES"

      expected_sql = "SELECT * FROM (#{query}) LIMIT 1"

      rows = assert_endpoint_query(backend, query, 1, expected_sql, {:count, 1})

      assert hd(rows)["number"] in [1, 2]
    end

    test "keeps CTE-dependent endpoint UNION WITH FILL bounds in scope", %{backend: backend} do
      query =
        "WITH bounds AS (SELECT 5 AS max) SELECT 0 AS number UNION ALL SELECT 2 AS number ORDER BY number WITH FILL TO assumeNotNull((SELECT max FROM bounds)) STEP 1"

      expected_sql = "SELECT * FROM (#{query}) LIMIT 2"

      rows = assert_endpoint_query(backend, query, 2, expected_sql, {:count, 2})

      assert Enum.all?(rows, &(&1["number"] in 0..4))
    end

    test "keeps constant endpoint UNION WITH FILL bounds in the final branch", %{
      backend: backend
    } do
      query =
        "SELECT 0 AS number UNION ALL SELECT 2 AS number ORDER BY number WITH FILL FROM 0 TO 5 STEP 1"

      expected_sql = "SELECT * FROM (#{query}) LIMIT 2"

      rows = assert_endpoint_query(backend, query, 2, expected_sql, {:count, 2})

      assert Enum.all?(rows, &(&1["number"] in 0..4))
    end

    test "keeps final-branch ordering inside the endpoint UNION subquery", %{
      backend: backend
    } do
      query = """
      SELECT number FROM numbers(100)
      UNION ALL
      SELECT number + 100 AS number FROM numbers(100)
      ORDER BY number DESC
      """

      expected_sql =
        "SELECT * FROM (SELECT number FROM numbers(100) UNION ALL SELECT number + 100 AS number FROM numbers(100) ORDER BY number DESC) LIMIT 5"

      rows = assert_endpoint_query(backend, query, 5, expected_sql, {:count, 5})

      assert Enum.all?(rows, &(&1["number"] in 0..199))
    end

    test "preserves a final-branch limit before applying the endpoint cap", %{backend: backend} do
      query =
        "SELECT 100 AS number UNION ALL SELECT number AS number FROM numbers(2) ORDER BY number LIMIT 1"

      expected_sql = "SELECT * FROM (#{query}) LIMIT 10"
      rows = assert_endpoint_query(backend, query, 10, expected_sql, {:count, 2})

      assert rows |> Enum.map(& &1["number"]) |> Enum.sort() == [0, 100]
    end

    test "supports explicit global ordering around an endpoint UNION", %{backend: backend} do
      query =
        "SELECT * FROM (SELECT number FROM numbers(5) UNION ALL SELECT number + 5 AS number FROM numbers(5)) ORDER BY number DESC"

      expected_sql = "#{query} LIMIT 3"

      assert_endpoint_query(backend, query, 3, expected_sql, [9, 8, 7])
    end

    test "preserves an endpoint UNION branch limit and offset", %{backend: backend} do
      query = """
      SELECT number FROM numbers(10)
      UNION ALL
      SELECT number + 10 AS number FROM numbers(10)
      ORDER BY number
      LIMIT 4 OFFSET 2
      """

      expected_sql =
        "SELECT * FROM (SELECT number FROM numbers(10) UNION ALL SELECT number + 10 AS number FROM numbers(10) ORDER BY number LIMIT 4 OFFSET 2) LIMIT 3"

      rows = assert_endpoint_query(backend, query, 3, expected_sql, {:count, 3})

      assert Enum.all?(rows, &(&1["number"] in 0..19))
    end

    test "caps an endpoint UNION while preserving final-branch LIMIT BY", %{backend: backend} do
      query =
        "SELECT 1 AS number UNION ALL SELECT 2 AS number UNION ALL SELECT 3 AS number UNION ALL SELECT 4 AS number LIMIT 1 BY number"

      expected_sql = "SELECT * FROM (#{query}) LIMIT 3"
      rows = assert_endpoint_query(backend, query, 3, expected_sql, {:count, 3})

      assert Enum.all?(rows, &(&1["number"] in 1..4))
    end

    test "preserves endpoint UNION modifiers when LIMIT BY is not exposed", %{backend: backend} do
      query =
        "SELECT number AS value FROM numbers(5) UNION ALL SELECT number AS value FROM numbers(5) ORDER BY value DESC LIMIT 1 BY number"

      expected_sql = "SELECT * FROM (#{query}) LIMIT 2"
      rows = assert_endpoint_query(backend, query, 2, expected_sql, {:count, 2})

      assert Enum.all?(rows, &(&1["value"] in 0..4))
    end

    test "keeps CTE-dependent endpoint UNION modifiers in scope", %{backend: backend} do
      queries = [
        "WITH cap AS (SELECT 3 AS n) SELECT number FROM numbers(5) UNION ALL SELECT number FROM numbers(5) LIMIT (SELECT n FROM cap)",
        "WITH offset_rows AS (SELECT 2 AS n) SELECT number FROM numbers(5) UNION ALL SELECT number FROM numbers(5) LIMIT 3 OFFSET (SELECT n FROM offset_rows)",
        "WITH groups AS (SELECT 1 AS g) SELECT number FROM numbers(5) UNION ALL SELECT number FROM numbers(5) LIMIT 1 BY (SELECT g FROM groups)"
      ]

      for query <- queries do
        rows =
          assert_endpoint_query(
            backend,
            query,
            2,
            "SELECT * FROM (#{query}) LIMIT 2",
            {:count, 2}
          )

        assert Enum.all?(rows, &(&1["number"] in 0..4))
      end
    end

    test "keeps an endpoint UNION branch alias used by LIMIT in scope", %{backend: backend} do
      query = "SELECT number FROM numbers(5) UNION ALL SELECT 3 AS cap FROM numbers(5) LIMIT cap"
      expected_sql = "SELECT * FROM (#{query}) LIMIT 10"
      rows = assert_endpoint_query(backend, query, 10, expected_sql, {:count, 8})

      assert Enum.all?(rows, &(&1["number"] in 0..4))
    end

    test "keeps allowed endpoint UNION settings outside branch modifiers", %{backend: backend} do
      query =
        "SELECT number FROM numbers(5) UNION ALL SELECT number + 5 AS number FROM numbers(5) ORDER BY number LIMIT 100 SETTINGS max_threads = 1"

      expected_sql =
        "SELECT * FROM (SELECT number FROM numbers(5) UNION ALL SELECT number + 5 AS number FROM numbers(5) ORDER BY number LIMIT 100) LIMIT 3 SETTINGS max_threads = 1"

      rows = assert_endpoint_query(backend, query, 3, expected_sql, {:count, 3})

      assert Enum.all?(rows, &(&1["number"] in 0..9))
    end

    test "preserves an endpoint UNION ordered by an unexposed source column", %{backend: backend} do
      query =
        "SELECT number AS value FROM numbers(5) UNION ALL SELECT number AS value FROM numbers(5) ORDER BY number DESC LIMIT 3"

      expected_sql =
        "SELECT * FROM (SELECT number AS value FROM numbers(5) UNION ALL SELECT number AS value FROM numbers(5) ORDER BY number DESC LIMIT 3) LIMIT 2"

      rows = assert_endpoint_query(backend, query, 2, expected_sql, {:count, 2})

      assert Enum.all?(rows, &(&1["value"] in 0..4))
    end

    test "preserves endpoint UNION wildcard modifiers in branch scope", %{backend: backend} do
      base_query =
        "SELECT * FROM numbers(5) UNION ALL SELECT number AS value FROM numbers(5)"

      for modifier <- ["ORDER BY value DESC LIMIT 3", "LIMIT 1 BY value"] do
        query = "#{base_query} #{modifier}"
        expected_sql = "SELECT * FROM (#{query}) LIMIT 2"
        rows = assert_endpoint_query(backend, query, 2, expected_sql, {:count, 2})

        assert Enum.all?(rows, &(&1["number"] in 0..4))
      end
    end

    test "caps endpoint UNIONs while preserving complex branch limits", %{backend: backend} do
      for existing_limit <- ["-5", "0.5"] do
        query =
          "SELECT number FROM numbers(10) UNION ALL SELECT number + 10 AS number FROM numbers(10) ORDER BY number LIMIT #{existing_limit}"

        expected_sql = "SELECT * FROM (#{query}) LIMIT 3"

        rows = assert_endpoint_query(backend, query, 3, expected_sql, {:count, 3})

        assert Enum.all?(rows, &(&1["number"] in 0..19))
      end
    end

    test "limits parameterized endpoint queries", %{backend: backend} do
      args =
        endpoint_query_args(
          "SELECT @test_value AS value FROM numbers(20)",
          3,
          ["test_value"],
          %{"test_value" => "hello"}
        )

      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(backend, args, [])

      assert rows == List.duplicate(%{"value" => "hello"}, 3)
    end

    test "limits endpoint queries with allowed query-level settings", %{backend: backend} do
      query = "SELECT number FROM numbers(20) ORDER BY number SETTINGS max_threads = 1"

      assert {:ok, %QueryResult{rows: rows}} =
               ClickHouseAdaptor.execute_query(
                 backend,
                 endpoint_query_args(query, 3),
                 []
               )

      assert Enum.map(rows, & &1["number"]) == [0, 1, 2]
    end

    test "handles query errors gracefully", %{backend: backend} do
      result = ClickHouseAdaptor.execute_query(backend, "INVALID SQL SYNTAX", [])

      assert {:error, _error_message} = result
    end

    test "populates total_bytes_processed from X-ClickHouse-Summary header", %{
      source: source,
      backend: backend
    } do
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

      log_events =
        for i <- 1..5 do
          build_mapped_log_event(
            source: source,
            message: "bytes processed test #{i}",
            body: %{"metadata" => %{"level" => "info", "request_id" => "req-#{i}"}}
          )
        end

      assert :ok = ClickHouseAdaptor.insert_log_events(backend, log_events, :log)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      query = """
      SELECT event_message
      FROM #{table_name}
      WHERE source_name = '#{source.name}'
      """

      result = ClickHouseAdaptor.execute_query(backend, query, [])

      assert {:ok, %QueryResult{rows: rows, total_bytes_processed: bytes}} = result
      assert length(rows) == length(log_events)
      assert is_integer(bytes) and bytes > 0
    end

    test "converts Ecto queries to ClickHouse SQL format" do
      query =
        from(l in "logs",
          where: fragment("? ~ ?", l.event_message, ^"error.*timeout") and l.level == ^"error",
          select: l.event_message
        )

      {:ok, {pg_sql, pg_params}} = SqlUtils.ecto_to_pg_sql(query)

      converted_param = SqlUtils.normalize_datetime_param("error.*timeout")

      assert converted_param == "error.*timeout"

      converted_sql = SqlUtils.pg_params_to_question_marks("SELECT * FROM logs WHERE level = $1")

      assert converted_sql == "SELECT * FROM logs WHERE level = ?"

      assert pg_sql =~ "SELECT "
      assert is_list(pg_params)
      assert "error.*timeout" in pg_params
      assert "error" in pg_params
    end
  end

  describe "connection pool collision handling" do
    setup do
      insert(:plan, name: "Free")
      user = insert(:user)
      source1 = insert(:source, user: user, default_ingest_backend_enabled?: true)
      source2 = insert(:source, user: user, default_ingest_backend_enabled?: true)

      {source1_with_backend, backend} =
        setup_clickhouse_test(
          source: source1,
          user: user,
          default_ingest?: true
        )

      start_supervised!({ClickHouseAdaptor, backend})

      [backend: backend, user: user, source1: source1_with_backend, source2: source2]
    end

    test "multiple sources with same backend share the connection manager", %{
      backend: backend,
      source2: source2
    } do
      {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1")

      initial_manager_via = Backends.via_backend(backend, ConnectionManager)
      initial_manager_pid = GenServer.whereis(initial_manager_via)

      assert is_pid(initial_manager_pid)
      assert Process.alive?(initial_manager_pid)
      assert ConnectionManager.pool_active?(backend)

      # Associate source2 with the backend
      {:ok, _source2} = Backends.update_source_backends(source2, [backend])

      # The connection manager should still be the same
      manager_via2 = Backends.via_backend(backend, ConnectionManager)
      manager_pid2 = GenServer.whereis(manager_via2)

      assert is_pid(manager_pid2)
      assert Process.alive?(manager_pid2)
      assert ConnectionManager.pool_active?(backend)

      assert initial_manager_pid == manager_pid2,
             "Both sources should share the same ConnectionManager"
    end
  end

  describe "ecto_to_sql/2" do
    test "converts Ecto query to ClickHouse SQL format" do
      query =
        from("test_table")
        |> select([t], %{id: t.id, value: t.value})
        |> where([t], t.id > ^1)

      {:ok, {sql, params}} = ClickHouseAdaptor.ecto_to_sql(query, [])

      assert is_non_empty_binary(sql)
      assert is_list(params)

      # Should contain basic query structure
      assert sql =~ "SELECT"
      assert sql =~ "FROM \"test_table\""
      assert sql =~ "WHERE"
      assert sql =~ "t0.\"id\" >"
      assert sql =~ "$0"

      # Parameters should be normalized
      assert length(params) == 1
      assert params == [1]
    end

    test "converts complex query with ClickHouse-specific transformations" do
      query =
        from("test_table")
        |> select([t], %{id: t.id, name: t.name})
        |> where([t], fragment("? ~ ?", t.name, ^"pattern"))

      {:ok, {sql, params}} = ClickHouseAdaptor.ecto_to_sql(query, [])

      assert is_binary(sql)
      assert is_list(params)

      # Should have the regex operator (transformation may not apply to fragment)
      assert sql =~ "~"

      assert length(params) == 1
      assert params == ["pattern"]
    end

    test "converts datetime parameters correctly in ClickHouse SQL format" do
      datetime = ~U[2023-12-25 10:30:45Z]

      query =
        from("test_table")
        |> select([t], %{id: t.id, timestamp: t.timestamp})
        |> where([t], t.timestamp > ^datetime)

      {:ok, {sql, params}} = ClickHouseAdaptor.ecto_to_sql(query, [])

      assert is_non_empty_binary(sql)
      assert is_list(params)

      # Should contain basic query structure
      assert sql =~ "SELECT"
      assert sql =~ "FROM \"test_table\""
      assert sql =~ "WHERE"
      assert sql =~ "t0.\"timestamp\" >"
      assert sql =~ "$0"

      # Parameters should be normalized
      assert ["2023-12-25 10:30:45Z"] = params
    end

    test "handles query conversion errors gracefully" do
      # Create an invalid query that should fail conversion
      invalid_query = %Ecto.Query{from: nil}

      assert {:error, _reason} = ClickHouseAdaptor.ecto_to_sql(invalid_query, [])
    end
  end

  describe "read query `ConnectionManager` automatic wake-up" do
    setup do
      insert(:plan, name: "Free")
      {source, backend} = setup_clickhouse_test()

      start_supervised!({ClickHouseAdaptor, backend})
      [source: source, backend: backend]
    end

    test "multiple concurrent read queries handle race conditions correctly", %{
      backend: backend
    } do
      via = Backends.via_backend(backend, ConnectionManager)

      results =
        for i <- 1..10 do
          Task.async(fn ->
            ClickHouseAdaptor.execute_ch_query(backend, "SELECT #{i} as result")
          end)
        end
        |> Task.await_many(1_000)

      assert Enum.all?(results, &match?({:ok, {[%{"result" => _}], _}}, &1))
      assert connection_manager_pid = GenServer.whereis(via)

      children =
        DynamicSupervisor.which_children(QueryConnectionSup.DynamicSupervisor)

      assert [_] = Enum.filter(children, &match?({_, ^connection_manager_pid, _, _}, &1))
    end

    test "`ConnectionManager` restarts if it crashes", %{backend: backend} do
      {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1")

      via = Backends.via_backend(backend, ConnectionManager)
      assert original_pid = GenServer.whereis(via)

      Process.exit(original_pid, :kill)

      TestUtils.retry_assert(fn ->
        result =
          try do
            ClickHouseAdaptor.execute_ch_query(backend, "SELECT 2 as result")
          catch
            :exit, reason -> flunk("pool still restarting: #{inspect(reason)}")
          end

        assert {:ok, {[%{"result" => 2}], _bytes}} = result
        assert new_pid = GenServer.whereis(via)
        assert new_pid != original_pid
        assert ConnectionManager.pool_active?(backend)
      end)
    end

    test "`ConnectionManager` for different backends are independent", %{
      source: source,
      backend: backend1
    } do
      {_source2, backend2} = setup_clickhouse_test(source: source)
      start_supervised!({ClickHouseAdaptor, backend2}, id: :adaptor2)

      {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend2, "SELECT 1")
      assert ConnectionManager.pool_active?(backend2)

      via1 = Backends.via_backend(backend1, ConnectionManager)
      via2 = Backends.via_backend(backend2, ConnectionManager)

      refute GenServer.whereis(via2) == GenServer.whereis(via1)
      assert QueryConnectionSup.count_query_connection_managers() >= 1
    end
  end

  describe "read pool refresh during a query" do
    setup do
      config = Application.get_env(:logflare, ConnectionManager)
      Application.put_env(:logflare, ConnectionManager, drain_check_interval: 10)
      on_exit(fn -> Application.put_env(:logflare, ConnectionManager, config) end)

      insert(:plan, name: "Free")
      {_source, backend} = setup_clickhouse_test(config: %{read_pool_size: 1})

      start_supervised!({ClickHouseAdaptor, backend})
      [backend: backend]
    end

    test "query running on the pool when its options change", %{backend: backend} do
      {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1")
      pool = ConnectionManager.get_pool_pid(backend)

      query =
        Task.async(fn ->
          ClickHouseAdaptor.execute_ch_query(backend, "SELECT sleep(0.5), 3 AS result")
        end)

      await_pool_queue(backend, 0, 0)

      backend = save_backend_config!(backend, %{read_pool_size: 2})
      assert :ok == ConnectionManager.refresh_pool(backend)
      assert {:ok, {[%{"result" => 3}], _bytes}} = Task.await(query)
      TestUtils.retry_assert(fn -> refute Process.alive?(pool) end)
    end

    test "query waiting for a connection when the pool is refreshed", %{backend: backend} do
      task_sup = start_supervised!(Task.Supervisor)
      {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1")

      {:ok, _blocker} =
        Task.Supervisor.start_child(task_sup, fn ->
          ClickHouseAdaptor.execute_ch_query(backend, "SELECT sleep(0.5)")
        end)

      await_pool_queue(backend, 0, 0)

      waiter =
        Task.Supervisor.async(task_sup, fn ->
          ClickHouseAdaptor.execute_ch_query(backend, "SELECT 2 AS result")
        end)

      await_pool_queue(backend, 0, 1)

      backend = save_backend_config!(backend, %{read_pool_size: 2})
      assert :ok == ConnectionManager.refresh_pool(backend)
      assert {:ok, {[%{"result" => 2}], _bytes}} = Task.await(waiter)
    end

    test "pool that stops on every checkout", %{backend: backend} do
      stub(Ch, :query, fn pool, _statement, _params, opts ->
        exit({:normal, {DBConnection.Holder, :checkout, [pool, opts]}})
      end)

      assert {:error, %QueryError{kind: :connection_error}} =
               ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1")
    end
  end

  describe "ConnectionManager process reuse" do
    setup do
      insert(:plan, name: "Free")
      {source, backend} = setup_clickhouse_test()

      start_supervised!({ClickHouseAdaptor, backend})
      [source: source, backend: backend]
    end

    test "reuses the same ConnectionManager and connection pool for sequential queries", %{
      backend: backend
    } do
      via = Backends.via_backend(backend, ConnectionManager)

      # First query lazily starts the ConnectionManager and pool
      {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1 as result")

      manager_pid = GenServer.whereis(via)
      pool_pid = ConnectionManager.get_pool_pid(backend)

      assert is_pid(manager_pid)
      assert is_pid(pool_pid)
      assert ConnectionManager.pool_active?(backend)

      # Subsequent queries reuse the same ConnectionManager and pool
      for i <- 2..5 do
        {:ok, {[%{"result" => ^i}], _bytes}} =
          ClickHouseAdaptor.execute_ch_query(backend, "SELECT #{i} as result")

        assert GenServer.whereis(via) == manager_pid,
               "ConnectionManager PID should be reused across queries"

        assert ConnectionManager.get_pool_pid(backend) == pool_pid,
               "Connection pool PID should be reused across queries"
      end

      assert ConnectionManager.pool_active?(backend)
    end

    test "reuses the same ConnectionManager for concurrent queries", %{backend: backend} do
      via = Backends.via_backend(backend, ConnectionManager)

      {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SELECT 0 as result")
      manager_pid = GenServer.whereis(via)
      pool_pid = ConnectionManager.get_pool_pid(backend)

      assert is_pid(manager_pid)
      assert is_pid(pool_pid)

      results =
        for i <- 1..10 do
          Task.async(fn ->
            ClickHouseAdaptor.execute_ch_query(backend, "SELECT #{i} as result")
          end)
        end
        |> Task.await_many(5_000)

      assert Enum.all?(results, &match?({:ok, _}, &1))

      # ConnectionManager and pool should be the same processes
      assert GenServer.whereis(via) == manager_pid,
             "ConnectionManager PID should be reused across concurrent queries"

      assert ConnectionManager.get_pool_pid(backend) == pool_pid,
             "Connection pool PID should be reused across concurrent queries"

      assert ConnectionManager.pool_active?(backend)
    end
  end

  describe "init/1" do
    test "gives ingest pipelines a 30 second shutdown to drain in-flight inserts" do
      backend = %Backend{id: System.unique_integer([:positive]), type: :clickhouse}

      {:ok, {_flags, children}} = ClickHouseAdaptor.init(backend)

      assert %{start: {DynamicPipeline, :start_link, [opts]}} =
               Enum.find(children, &(&1.id == DynamicPipeline))

      assert Keyword.fetch!(opts, :shutdown) == 30_000
    end
  end

  describe "start_link/1" do
    setup do
      started_with =
        insert(:backend,
          type: :clickhouse,
          user: insert(:user),
          config: %{
            url: "http://localhost",
            port: 8123,
            database: "db",
            batch_size: 2_000,
            batch_timeout: 1_500
          }
        )

      save_backend_config!(started_with, %{batch_size: 3_000, batch_timeout: 2_500})

      [backend: started_with]
    end

    test "backend saved since it was loaded", %{backend: backend} do
      start_supervised!({ClickHouseAdaptor, backend})

      assert %{batch_size: 3_000, batch_timeout: 2_500} =
               TestUtils.clickhouse_batcher_state(backend)
    end

    test "backend missing from the read replica", %{backend: backend} do
      stub(Backends, :get_backend, fn _backend_id -> nil end)
      start_supervised!({ClickHouseAdaptor, backend})

      assert %{batch_size: 3_000, batch_timeout: 2_500} =
               TestUtils.clickhouse_batcher_state(backend)

      assert %Backend{config: %{batch_size: 3_000}} = Backends.Cache.get_backend(backend.id)
    end

    for cache_failure <- [:missing, :database_unavailable, :query_error, :exit] do
      test "cache lookup failing with #{cache_failure}", %{backend: backend} do
        stub_cache_failure(unquote(cache_failure))
        start_supervised!({ClickHouseAdaptor, backend})

        assert %{batch_size: 3_000, batch_timeout: 2_500} =
                 TestUtils.clickhouse_batcher_state(backend)
      end

      test "cache lookup of a deleted backend failing with #{cache_failure}", %{backend: backend} do
        Repo.delete!(backend)
        stub_cache_failure(unquote(cache_failure))
        start_supervised!({ClickHouseAdaptor, backend})

        assert DynamicPipeline.whereis(Backends.via_backend(backend, Pipeline)) == nil
      end
    end

    for {cache_failure, primary_failure} <- [
          missing: :connection_error,
          database_unavailable: :connection_error,
          query_error: :connection_error,
          exit: :connection_error,
          database_unavailable: :exit,
          database_unavailable: :repo_not_started,
          hang: :connection_error,
          missing: :hang
        ] do
      test "cache lookup failing with #{cache_failure}, primary lookup with #{primary_failure}",
           %{backend: backend} do
        stub_cache_failure(unquote(cache_failure))

        stub(Backends, :read_backend_from_primary, fn _backend_id ->
          fail_lookup(unquote(primary_failure))
        end)

        log =
          ExUnit.CaptureLog.capture_log([level: :error], fn ->
            start_supervised!({ClickHouseAdaptor, backend})
          end)

        assert log =~ "starting with the last known config"

        assert %{batch_size: 2_000, batch_timeout: 1_500} =
                 TestUtils.clickhouse_batcher_state(backend)
      end
    end
  end

  describe "resolve_pipeline_count/2" do
    test "scales up when every queue is above the scaling threshold" do
      state = %{pipeline_count: 3, last_count_decrease: nil}

      lens = [
        {{:consolidated, 1, nil}, 0},
        {{:consolidated, 1, self()}, 16_000},
        {{:consolidated, 1, self()}, 16_000},
        {{:consolidated, 1, self()}, 16_000}
      ]

      assert ClickHouseAdaptor.resolve_pipeline_count(state, lens) == 4
    end

    test "does not scale up when only one queue is over threshold and the rest are idle" do
      state = %{pipeline_count: 4, last_count_decrease: nil}

      lens = [
        {{:consolidated, 1, nil}, 0},
        {{:consolidated, 1, self()}, 40_000},
        {{:consolidated, 1, self()}, 0},
        {{:consolidated, 1, self()}, 0},
        {{:consolidated, 1, self()}, 0}
      ]

      assert ClickHouseAdaptor.resolve_pipeline_count(state, lens) == 4
    end

    test "does not scale up on a single outlier even when it drags the fleet average over threshold" do
      state = %{pipeline_count: 2, last_count_decrease: nil}

      # [30_000, 0] averages to exactly @scaling_threshold despite one queue being
      # completely idle — averaging alone would incorrectly scale up here.
      lens = [
        {{:consolidated, 1, nil}, 0},
        {{:consolidated, 1, self()}, 30_000},
        {{:consolidated, 1, self()}, 0}
      ]

      assert ClickHouseAdaptor.resolve_pipeline_count(state, lens) == 2
    end

    test "scales up when the startup queue has events, regardless of the average" do
      state = %{pipeline_count: 2, last_count_decrease: nil}

      lens = [
        {{:consolidated, 1, nil}, 500},
        {{:consolidated, 1, self()}, 0}
      ]

      assert ClickHouseAdaptor.resolve_pipeline_count(state, lens) == 3
    end

    test "scales down when every queue is well below threshold and enough time has passed" do
      state = %{
        pipeline_count: 3,
        last_count_decrease: NaiveDateTime.utc_now() |> NaiveDateTime.add(-60)
      }

      lens = [
        {{:consolidated, 1, nil}, 0},
        {{:consolidated, 1, self()}, 0},
        {{:consolidated, 1, self()}, 0}
      ]

      assert ClickHouseAdaptor.resolve_pipeline_count(state, lens) == 2
    end

    test "does not scale down again within 30 seconds of the last decrease" do
      state = %{pipeline_count: 3, last_count_decrease: NaiveDateTime.utc_now()}

      lens = [
        {{:consolidated, 1, nil}, 0},
        {{:consolidated, 1, self()}, 0},
        {{:consolidated, 1, self()}, 0}
      ]

      assert ClickHouseAdaptor.resolve_pipeline_count(state, lens) == 3
    end

    test "holds steady when nothing warrants scaling up or down" do
      state = %{pipeline_count: 3, last_count_decrease: nil}

      lens = [
        {{:consolidated, 1, nil}, 0},
        {{:consolidated, 1, self()}, 2_000},
        {{:consolidated, 1, self()}, 2_000},
        {{:consolidated, 1, self()}, 2_000}
      ]

      assert ClickHouseAdaptor.resolve_pipeline_count(state, lens) == 3
    end

    test "handles an empty lens list without dividing by zero" do
      state = %{pipeline_count: 1, last_count_decrease: nil}

      assert ClickHouseAdaptor.resolve_pipeline_count(state, []) == 1
    end
  end

  defp assert_endpoint_query(backend, query, max_limit, expected_sql, expected_result) do
    parent = self()

    expect(Ch, :query, fn pool, statement, params, opts ->
      send(parent, {:submitted_sql, IO.iodata_to_binary(statement)})
      Mimic.call_original(Ch, :query, [pool, statement, params, opts])
    end)

    assert {:ok, %QueryResult{rows: rows}} =
             ClickHouseAdaptor.execute_query(
               backend,
               endpoint_query_args(query, max_limit),
               []
             )

    assert_received {:submitted_sql, ^expected_sql}

    case expected_result do
      {:count, count} -> assert length(rows) == count
      expected_numbers -> assert Enum.map(rows, & &1["number"]) == expected_numbers
    end

    rows
  end

  defp endpoint_query_args(query, max_limit, declared_params \\ [], input_params \\ %{}) do
    {query, declared_params, input_params, %EndpointQuery{max_limit: max_limit}}
  end

  defp start_replica_routing_backend(param) do
    {_source, backend} = setup_clickhouse_test(config: %{replica_routing_param: param})
    start_supervised!({ClickHouseAdaptor, backend}, id: {:replica_routing, backend.id})
    backend
  end

  defp start_read_failover_backend(api_url \\ "http://localhost:8123", extra_config \\ %{}) do
    config = %{
      read_only_urls: %{"api" => api_url, "dashboard_logs" => "http://localhost:8123"},
      default_read_cluster: "dashboard_logs"
    }

    {_source, backend} = setup_clickhouse_test(config: Map.merge(config, extra_config))
    start_supervised!({ClickHouseAdaptor, backend})
    backend
  end

  defp start_clickhouse_http_server(pool_size, serve) do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false])
    {:ok, port} = :inet.port(listener)
    test_pid = self()
    supervisor = start_supervised!(Task.Supervisor)

    for _ <- 1..pool_size do
      {:ok, _pid} = Task.Supervisor.start_child(supervisor, fn -> serve.(listener, test_pid) end)
    end

    "http://127.0.0.1:#{port}"
  end

  defp serve_truncated_clickhouse_response(listener, test_pid) do
    socket = accept_clickhouse_connection(listener)
    send(test_pid, {:query_post, read_clickhouse_post(socket)})
    :ok = :gen_tcp.send(socket, "HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\npartial")
    :ok = :gen_tcp.close(socket)
  end

  defp serve_closing_clickhouse_responses(listener, test_pid) do
    for value <- [1, 2] do
      socket = accept_clickhouse_connection(listener)
      send(test_pid, {:query_post, read_clickhouse_post(socket)})
      :ok = send_clickhouse_rows(socket, ["value"], [:u8], [[value]], "connection: close\r\n")
      :ok = :gen_tcp.close(socket)
    end
  end

  defp serve_closing_clickhouse_handshake(listener, test_pid) do
    socket = accept_clickhouse_connection(listener, "connection: close\r\n")
    assert :gen_tcp.recv(socket, 0, 2_000) == {:error, :closed}
    send(test_pid, :closed_before_query)
  end

  defp close_idle_clickhouse_socket do
    assert_receive {:idle_socket, server}
    send(server, :close_idle_socket)
    assert_receive :idle_socket_closed
  end

  defp serve_silent_clickhouse_close(listener, test_pid) do
    socket = accept_clickhouse_connection(listener)
    send(test_pid, {:query_post, read_clickhouse_post(socket)})
    :ok = send_clickhouse_rows(socket, ["value"], [:u8], [[1]], "")
    send(test_pid, {:idle_socket, self()})

    receive do
      :close_idle_socket -> :ok
    after
      2_000 -> flunk("idle socket close was not requested")
    end

    :ok = :gen_tcp.close(socket)
    send(test_pid, :idle_socket_closed)

    socket = accept_clickhouse_connection(listener)
    send(test_pid, {:query_post, read_clickhouse_post(socket)})
    :ok = send_clickhouse_rows(socket, ["value"], [:u8], [[3]], "")
    :ok = :gen_tcp.close(socket)
  end

  defp accept_clickhouse_connection(listener, extra_headers \\ "") do
    {:ok, socket} = :gen_tcp.accept(listener)
    assert read_clickhouse_post(socket) == "select 1, version()"

    :ok =
      send_clickhouse_rows(
        socket,
        ["1", "version()"],
        [:u8, :string],
        [[1, "26.2.1.1"]],
        extra_headers
      )

    socket
  end

  defp send_clickhouse_rows(socket, names, types, rows, extra_headers) do
    body = [
      Ch.RowBinary.encode_names_and_types(names, types),
      Ch.RowBinary.encode_rows(rows, types)
    ]

    :gen_tcp.send(socket, [
      "HTTP/1.1 200 OK\r\nx-clickhouse-format: RowBinaryWithNamesAndTypes\r\ncontent-length: ",
      Integer.to_string(IO.iodata_length(body)),
      "\r\n",
      extra_headers,
      "\r\n",
      body
    ])
  end

  defp read_clickhouse_post(socket) do
    :ok = :inet.setopts(socket, packet: :http_bin)
    {:ok, {:http_request, :POST, _path, _version}} = :gen_tcp.recv(socket, 0)

    content_length =
      Stream.repeatedly(fn ->
        {:ok, header} = :gen_tcp.recv(socket, 0)
        header
      end)
      |> Enum.reduce_while(nil, fn
        {:http_header, _, :"Content-Length", _, length}, _ -> {:cont, String.to_integer(length)}
        :http_eoh, length -> {:halt, length}
        _header, length -> {:cont, length}
      end)

    :ok = :inet.setopts(socket, packet: :raw)
    {:ok, statement} = :gen_tcp.recv(socket, content_length)
    statement
  end

  defp stub_read_cluster_checkout_exit(%Backend{id: backend_id}, labels, opts \\ []) do
    notify = Keyword.get(opts, :notify)
    reason = Keyword.get(opts, :reason, :killed)
    failed_pools = Enum.map(List.wrap(labels), &{:ok, &1})

    stub(Ch, :query, fn pool, statement, params, opts ->
      if is_pid(notify) do
        send(notify, {:ch_query, pool, IO.iodata_to_binary(statement)})
      end

      if read_pool_label(backend_id, pool) in failed_pools do
        exit({reason, {DBConnection.Holder, :checkout, [pool, opts]}})
      else
        Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end
    end)
  end

  defp stub_read_cluster_pool_start_error(%Backend{id: backend_id}, label) do
    stub(ConnectionManager, :fetch_pool, fn
      %Backend{id: ^backend_id}, ^label ->
        {:error, :pool_start_failed}

      backend, other_label ->
        Mimic.call_original(ConnectionManager, :fetch_pool, [backend, other_label])
    end)
  end

  defp stub_read_cluster_queue_timeout(%Backend{id: backend_id}, label) do
    stub(Ch, :query, fn pool, statement, params, opts ->
      case read_pool_label(backend_id, pool) do
        {:ok, ^label} ->
          {:error,
           %DBConnection.ConnectionError{
             message: "connection not available and request was dropped from queue",
             reason: :queue_timeout
           }}

        _ ->
          Mimic.call_original(Ch, :query, [pool, statement, params, opts])
      end
    end)
  end

  defp read_pool_label(backend_id, pool) do
    Enum.find_value(QueryConnectionSup.list_read_pools(), :error, fn
      {^backend_id, label, ^pool, _pool_size} -> {:ok, label}
      _read_pool -> nil
    end)
  end

  defp stub_failed_checkout(%DBConnection.ConnectionError{} = error) do
    expect(Ch, :query, fn _pool, statement, params, opts ->
      entry = %DBConnection.LogEntry{
        call: :execute,
        query: statement,
        params: params,
        result: {:error, error},
        pool_time: System.convert_time_unit(12_000, :millisecond, :native)
      }

      opts[:log].(entry)
      {:error, error}
    end)
  end

  defp modify_backend_with_long_token(%Backend{} = backend) do
    long_token = random_string(200)

    %Backend{
      backend
      | token: long_token
    }
  end

  defp async_grant_statement, do: QueryTemplates.async_insert_grant_check_statement()

  defp test_connection_running?(backend, statement) do
    test_pid = self()

    stub(Ch, :query, fn pool, query_statement, params, opts ->
      if query_statement == statement, do: send(test_pid, :statement_ran)

      Mimic.call_original(Ch, :query, [pool, query_statement, params, opts])
    end)

    with :ok <- ClickHouseAdaptor.test_connection(backend) do
      receive do
        :statement_ran -> {:ok, true}
      after
        0 -> {:ok, false}
      end
    end
  end

  defp await_pool_queue(backend, ready, queued) do
    TestUtils.retry_assert(fn ->
      assert [%{ready_conn_count: ^ready, checkout_queue_length: ^queued}] =
               backend
               |> ConnectionManager.get_pool_pid()
               |> DBConnection.get_connection_metrics()
    end)
  end

  defp random_string(length) do
    alphanumeric = Enum.concat([?0..?9, ?a..?z])

    1..length
    |> Enum.map(fn _ -> Enum.random(alphanumeric) end)
    |> List.to_string()
  end

  defp stub_cache_failure(failure) do
    stub(Backends.Cache, :get_backend, fn _backend_id -> fail_lookup(failure) end)
  end

  defp fail_lookup(:missing), do: nil
  defp fail_lookup(:hang), do: Process.sleep(:infinity)
  defp fail_lookup(:database_unavailable), do: {:error, :database_unavailable}

  defp fail_lookup(:connection_error),
    do: {:error, %DBConnection.ConnectionError{message: "connection not available"}}

  defp fail_lookup(:query_error), do: raise(Postgrex.Error, message: "terminating connection")
  defp fail_lookup(:exit), do: exit({:noproc, {DBConnection.Holder, :checkout, []}})
  defp fail_lookup(:repo_not_started), do: raise(ArgumentError, "unknown registry key")
end
