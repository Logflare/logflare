defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryClassExecutionTest do
  use Logflare.DataCase

  import Logflare.ClickHouseMappedEvents, only: [build_mapped_log_event: 1]

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.QueryError
  alias Logflare.ClickHouseRequests
  alias Logflare.Endpoints

  @policy %{
    "default" => %{"priority" => 5},
    "api_free" => %{"priority" => 10, "max_threads" => 4},
    "api_paid" => %{"priority" => 10, "max_threads" => 4},
    "mcp" => %{"priority" => 10, "max_threads" => 4},
    "dashboard_logs_free" => %{"priority" => 1},
    "dashboard_logs_paid" => %{"priority" => 1},
    "dashboard_reports_free" => %{"priority" => 1},
    "dashboard_reports_paid" => %{"priority" => 1},
    "dashboard_observability" => %{"priority" => 1}
  }

  setup do
    insert(:plan)
    admin = insert(:user, admin: true)

    {source, original} =
      setup_clickhouse_test(
        config: %{
          read_only_urls: %{"dashboard_logs_paid" => "http://localhost:8123"},
          default_read_cluster: "dashboard_logs_paid"
        }
      )

    assert {:ok, backend} = Backends.configure_query_class_settings(admin, original, @policy)
    start_supervised!({ClickHouseAdaptor, backend})
    %{backend: backend, original: original, admin: admin, source: source}
  end

  test "raw DDL and metadata operations work with the configured backend", context do
    table = "maintenance_#{Ecto.UUID.generate() |> String.replace("-", "")}"

    try do
      assert {:ok, _} =
               ClickHouseAdaptor.execute_ch_query(
                 context.backend,
                 "CREATE TABLE #{table} (n UInt64) ENGINE = Memory"
               )

      assert {:ok, {[%{"result" => 1}], _}} =
               ClickHouseAdaptor.execute_ch_query(context.backend, "EXISTS TABLE #{table}")

      assert {:ok, {[%{"priority" => 10}], _}} =
               ClickHouseAdaptor.execute_ch_query(
                 context.backend,
                 "SELECT toInt64(getSetting('priority')) AS priority",
                 [],
                 read_cluster: "api_paid"
               )
    after
      assert {:ok, _} =
               ClickHouseAdaptor.execute_ch_query(
                 context.backend,
                 "DROP TABLE IF EXISTS #{table}"
               )
    end
  end

  test "native positional parameters preserve values and enforce policy", %{backend: backend} do
    sql =
      "SELECT {$0:Int64} + {$0:Int64} AS n, {$1:Array(String)} AS values, " <>
        "{$2:String} AS literal, toInt64(getSetting('priority')) AS priority"

    assert {:ok,
            {[%{"n" => 6, "values" => ["a", "b"], "literal" => "{$0:String}", "priority" => 10}],
             _}} =
             ClickHouseAdaptor.execute_ch_query(backend, sql, [3, ["a", "b"], "{$0:String}"],
               read_cluster: "api_paid"
             )

    assert {:error, %QueryError{kind: :invalid_query}} =
             ClickHouseAdaptor.execute_ch_query(
               backend,
               "SELECT {$0:Int64} AS n SETTINGS priority = 0",
               [3],
               read_cluster: "api_paid"
             )
  end

  test "policy rejections emit one low-cardinality error event before querying", context do
    TestUtils.attach_forwarder([:logflare, :clickhouse, :read_pool, :query_error])
    reject(Ch, :query, 4)

    assert {:error, %QueryError{kind: :invalid_query}} =
             ClickHouseAdaptor.execute_ch_query(
               context.backend,
               "SELECT 1 SETTINGS priority = 0",
               [],
               read_cluster: "api_paid"
             )

    assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error],
                    %{count: 1}, metadata}

    assert metadata == %{
             backend_id: context.backend.id,
             read_cluster: "dashboard_logs_paid",
             error_kind: :policy_rejection
           }

    refute_received {:telemetry_event, [:logflare, :clickhouse, :read_pool, :query_error], _, _}
  end

  test "tuple endpoint execution preserves enforced settings supplied through opts", context do
    endpoint = %{max_limit: 10, enforced_clickhouse_settings: %{"max_threads" => 8}}

    for endpoint_arg <- [endpoint, nil] do
      assert {:ok, %{rows: [%{"threads" => 2}]}} =
               ClickHouseAdaptor.execute_query(
                 context.backend,
                 {"SELECT toUInt64(getSetting('max_threads')) AS threads", [], %{}, endpoint_arg},
                 enforced_clickhouse_settings: %{"max_threads" => 2}
               )
    end
  end

  test "generated Ecto parameters work before and after enabling policy", context do
    assert :ok = ClickHouseAdaptor.provision_ingest_tables(context.backend)
    event = build_mapped_log_event(source: context.source, message: "parameter-policy")
    assert :ok = ClickHouseAdaptor.insert_log_events(context.backend, [event], :log)
    table = ClickHouseAdaptor.clickhouse_ingest_table_name(context.backend, :log)

    query =
      from(t in table,
        where: t.source_name == ^context.source.name,
        select: %{
          event_message: t.event_message,
          priority: fragment("toInt64(getSetting('priority'))")
        }
      )

    assert {:ok, %{rows: [%{"event_message" => "parameter-policy"}]}} =
             ClickHouseAdaptor.execute_query(context.original, query, [])

    assert {:ok, %{rows: [%{"event_message" => "parameter-policy", "priority" => 1}]}} =
             ClickHouseAdaptor.execute_query(context.backend, query,
               read_cluster: "dashboard_logs_paid"
             )
  end

  test "quarantine uses its built-in limits on the default cluster without a named pool",
       %{original: backend} do
    sql = """
    SELECT toUInt64(getSetting('priority')) AS priority,
           toUInt64(getSetting('max_threads')) AS threads,
           toUInt64(getSetting('max_execution_time')) AS seconds,
           toUInt64(getSetting('max_bytes_to_read')) AS bytes
    """

    assert {:ok,
            {[%{"priority" => 20, "threads" => 2, "seconds" => 10, "bytes" => 1_073_741_824}], _}} =
             ClickHouseAdaptor.execute_ch_query(backend, sql, [], read_cluster: "quarantine")
  end

  test "effective priorities use requested classes despite routing fallback", %{backend: backend} do
    for {label, priority} <-
          Enum.map(@policy, fn {label, settings} -> {label, settings["priority"]} end) ++
            [{nil, 5}, {"unknown", 5}] do
      log =
        ExUnit.CaptureLog.capture_log(fn ->
          assert {:ok, {[%{"priority" => ^priority}], _}} =
                   ClickHouseAdaptor.execute_ch_query(
                     backend,
                     "SELECT toInt64(getSetting('priority')) AS priority",
                     [],
                     read_cluster: label
                   )
        end)

      if label in ["api_free", "api_paid", "mcp"] do
        refute log =~ "read cluster not configured"
      end
    end
  end

  test "pre-send failover retains the requested API policy", context do
    assert {:ok, backend} =
             Backends.update_backend(context.backend, %{
               config: %{
                 password: context.backend.config.password,
                 read_only_urls: %{
                   "api_paid" => "http://127.0.0.1:8123",
                   "dashboard_logs_paid" => "http://localhost:8123"
                 }
               }
             })

    ClickHouseRequests.stub_closed_queries("127.0.0.1", "getSetting('priority')")

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, {[%{"priority" => 10}], _}} =
                 ClickHouseAdaptor.execute_ch_query(
                   backend,
                   "SELECT toInt64(getSetting('priority')) AS priority",
                   [],
                   read_cluster: "api_paid"
                 )
      end)

    assert log =~ "read cluster unhealthy"
    assert_received {:closed_before_query, "127.0.0.1"}
    assert_received {:closed_before_query, "127.0.0.1"}
    refute_received {:closed_before_query, _host}
  end

  test "ordinary results stay class-agnostic while refreshes use live policy and the original class",
       context do
    endpoint =
      insert(:endpoint,
        user: Logflare.Users.get(context.backend.user_id),
        backend: context.backend,
        language: :ch_sql,
        query: "SELECT 'cached-policy' AS value SETTINGS max_threads = 3",
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 60
      )

    test_pid = self()

    stub(Ch, :query, fn conn, sql, params, opts ->
      sql = IO.iodata_to_binary(sql)
      if sql =~ "cached-policy", do: send(test_pid, {:executed, sql})
      Mimic.call_original(Ch, :query, [conn, sql, params, opts])
    end)

    pid = start_supervised!({Endpoints.ResultsCache, {endpoint, %{}, [read_cluster: "api_paid"]}})

    assert {:ok, %{rows: [%{"value" => "cached-policy"}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "api_paid")

    assert_received {:executed, first_sql}
    assert first_sql =~ "priority = 10"
    assert first_sql =~ "max_threads = 3"

    assert {:ok, %{rows: [%{"value" => "cached-policy"}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "dashboard_logs_paid")

    refute_received {:executed, _}

    policy = Map.put(@policy, "api_paid", %{"priority" => 12, "max_threads" => 2})

    pool_pid = ConnectionManager.get_pool_pid(context.backend, "dashboard_logs_paid")
    assert is_pid(pool_pid)
    assert Backends.Cache.get_backend(context.backend.id).config.query_class_settings == @policy

    assert {:ok, _} =
             Backends.configure_query_class_settings(context.admin, context.backend, policy)

    assert Backends.Cache.get_backend(context.backend.id).config.query_class_settings == policy
    assert ConnectionManager.get_pool_pid(context.backend, "dashboard_logs_paid") == pool_pid
    send(pid, :refresh)
    assert_receive {:executed, refreshed_sql}, 5_000
    assert refreshed_sql =~ "priority = 12"
    assert refreshed_sql =~ "max_threads = 2"
    TestUtils.retry_assert(fn -> assert :sys.get_state(pid).query_tasks == [] end)
  end

  for {first_class, second_class} <- [{"quarantine", "api_paid"}, {"api_paid", "quarantine"}] do
    @tag first_class: first_class, second_class: second_class
    test "quarantine fills are isolated when #{first_class} arrives first", context do
      endpoint =
        insert(:endpoint,
          user: Logflare.Users.get(context.backend.user_id),
          backend: context.backend,
          language: :ch_sql,
          query: "SELECT 'quarantine-cache-fill' AS value",
          cache_duration_seconds: 60
        )

      test_pid = self()
      timeout = %Ch.Error{code: 159, message: "Timeout exceeded"}

      stub(Ch, :query, fn conn, sql, params, opts ->
        sql = IO.iodata_to_binary(sql)

        if sql =~ "quarantine-cache-fill" do
          class = if sql =~ "max_threads = 2", do: "quarantine", else: "api_paid"
          send(test_pid, {:filling, class, self()})

          receive do
            :finish ->
              if class == "quarantine",
                do: {:error, timeout},
                else: Mimic.call_original(Ch, :query, [conn, sql, params, opts])
          after
            10_000 -> raise "test did not release the cache fill"
          end
        else
          Mimic.call_original(Ch, :query, [conn, sql, params, opts])
        end
      end)

      %{first_class: first, second_class: second} = context

      first_call =
        Task.async(fn -> Endpoints.run_cached_query(endpoint, %{}, read_cluster: first) end)

      assert_receive {:filling, ^first, first_fill}, 5_000

      second_call =
        Task.async(fn -> Endpoints.run_cached_query(endpoint, %{}, read_cluster: second) end)

      assert_receive {:filling, ^second, second_fill}, 5_000
      assert first_fill != second_fill
      assert length(Endpoints.Resolver.list_caches(endpoint)) == 2
      assert length(Endpoints.Resolver.list_caches(endpoint, :all_versions)) == 2

      send(second_fill, :finish)
      second_result = Task.await(second_call)
      send(first_fill, :finish)
      first_result = Task.await(first_call)
      results = %{first => first_result, second => second_result}

      assert {:error, %QueryError{raw_error: ^timeout}} = results["quarantine"]
      assert {:ok, %{rows: [%{"value" => "quarantine-cache-fill"}]}} = results["api_paid"]

      assert results["api_paid"] ==
               Endpoints.run_cached_query(endpoint, %{}, read_cluster: "api_free")

      refute_received {:filling, _, _}
    end
  end

  test "concurrent cross-class retries share one successful cache fill", %{backend: backend} do
    endpoint =
      insert(:endpoint,
        user: Logflare.Users.get(backend.user_id),
        backend: backend,
        language: :ch_sql,
        query: "SELECT 3 AS threads SETTINGS max_threads = 3",
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 60
      )

    test_pid = self()
    backend_id = backend.id
    handler_id = make_ref()

    :ok =
      :telemetry.attach(
        handler_id,
        [:logflare, :clickhouse, :read_pool, :query_error],
        fn _event, _measurements, metadata, _config ->
          if metadata.backend_id == backend_id and metadata.error_kind == :policy_rejection do
            send(test_pid, {:policy_rejection, self()})

            receive do
              :continue -> :ok
            after
              5_000 -> raise "test did not release rejected query"
            end
          end
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler_id) end)
    TestUtils.attach_forwarder([:logflare, :endpoints, :query])

    pid =
      start_supervised!(
        {Endpoints.ResultsCache, {endpoint, %{}, [read_cluster: "dashboard_logs_paid"]}}
      )

    first =
      Task.async(fn ->
        Endpoints.run_cached_query(endpoint, %{}, read_cluster: "dashboard_logs_paid")
      end)

    assert_receive {:policy_rejection, rejected_task}, 5_000

    callers =
      for _ <- 1..3 do
        Task.async(fn -> Endpoints.run_cached_query(endpoint, %{}, read_cluster: "api_paid") end)
      end

    TestUtils.retry_assert(fn -> assert length(:sys.get_state(pid).waiting_callers) == 4 end)
    send(rejected_task, :continue)

    assert {:error, %QueryError{description: reason}} = Task.await(first)
    assert reason == "ClickHouse setting max_threads requires an explicit inherited policy limit"

    for caller <- callers do
      assert {:ok, %{rows: [%{"threads" => 3}]}} = Task.await(caller)
    end

    endpoint_id = endpoint.id

    assert_received {:telemetry_event, [:logflare, :endpoints, :query], _,
                     %{"endpoint_id" => ^endpoint_id}}

    refute_received {:telemetry_event, [:logflare, :endpoints, :query], _,
                     %{"endpoint_id" => ^endpoint_id}}

    assert {:ok, %{rows: [%{"threads" => 3}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "dashboard_logs_paid")

    refute_received {:telemetry_event, [:logflare, :endpoints, :query], _,
                     %{"endpoint_id" => ^endpoint_id}}

    refute_received {:policy_rejection, _}
  end

  test "endpoint previews and execution merge class policy with endpoint policy",
       context do
    backend = context.backend

    endpoint =
      insert(:endpoint,
        user: Logflare.Users.get(backend.user_id),
        backend: backend,
        language: :ch_sql,
        query: "SELECT @value AS value",
        enforced_clickhouse_settings: %{"max_threads" => 2, "max_execution_time" => 0.5}
      )

    assert {:ok, preview} =
             Endpoints.get_transformed_query(endpoint, %{"value" => "hello"},
               read_cluster: "api_paid"
             )

    assert preview =~ "priority = 10"

    assert {:ok, default_preview} =
             Endpoints.get_transformed_query(endpoint, %{"value" => "hello"})

    assert default_preview =~ "priority = 5"

    for sql <- [preview, default_preview] do
      assert sql =~ "max_threads = 2"
      assert sql =~ "max_execution_time = 0.5"
    end

    test_pid = self()

    stub(Ch, :query, fn pool, statement, params, opts ->
      send(test_pid, {:clickhouse_statement, statement})
      Mimic.call_original(Ch, :query, [pool, statement, params, opts])
    end)

    assert {:ok, %{rows: [%{"value" => "hello"}]}} =
             Endpoints.run_query(endpoint, %{"value" => "hello"},
               read_cluster: "api_paid",
               enforced_clickhouse_settings: %{"priority" => 1}
             )

    assert_received {:clickhouse_statement, statement}
    assert statement =~ ~r/\bpriority = 10\b/
    assert statement =~ ~r/\bmax_threads = 2\b/

    assert {:error, %QueryError{kind: :invalid_query, description: reason}} =
             ClickHouseAdaptor.execute_ch_query(
               backend,
               "SELECT 1 AS n SETTINGS priority = 0",
               [],
               read_cluster: "api_paid"
             )

    assert reason =~ "priority is enforced"
  end

  test "endpoint timeouts reject unrepresentable requests and reach ClickHouse at supported precision",
       %{backend: backend} do
    endpoint =
      insert(:endpoint,
        user: Logflare.Users.get(backend.user_id),
        backend: backend,
        language: :ch_sql,
        query: "SELECT 1 AS n SETTINGS max_execution_time = 0.25",
        enforced_clickhouse_settings: %{"max_execution_time" => 2}
      )

    test_pid = self()

    stub(Ch, :query, fn pool, statement, params, opts ->
      send(test_pid, {:clickhouse_statement, statement})
      Mimic.call_original(Ch, :query, [pool, statement, params, opts])
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_query(endpoint)
    assert_received {:clickhouse_statement, statement}
    assert statement =~ ~r/\bmax_execution_time = 0\.25\b/

    query = String.replace(endpoint.query, "0.25", "9e-7")

    assert {:error, message} = Endpoints.run_query(%{endpoint | query: query})
    assert message =~ "positive signed 64-bit microsecond duration"
  end

  test "effective API settings are recorded in system.query_log.Settings", context do
    id = Ecto.UUID.generate()

    assert {:ok, _} =
             ClickHouseAdaptor.execute_ch_query(
               context.backend,
               "SELECT 1 AS n SETTINGS log_queries = 1, log_query_settings = 1",
               [],
               read_cluster: "api_paid",
               headers: [{"x-clickhouse-query-id", id}]
             )

    settings_query =
      "SELECT Settings['priority'] AS priority, Settings['max_threads'] AS threads " <>
        "FROM system.query_log WHERE query_id = '#{id}' AND type = 'QueryFinish'"

    stub(ClickHouseAdaptor, :execute_ch_query, fn backend, sql ->
      Mimic.call_original(ClickHouseAdaptor, :execute_ch_query, [backend, sql])
    end)

    flush_query_log = fn backend, "SYSTEM FLUSH LOGS system.query_log" = sql ->
      Mimic.call_original(ClickHouseAdaptor, :execute_ch_query, [backend, sql])
    end

    expect(ClickHouseAdaptor, :execute_ch_query, flush_query_log)

    expect(ClickHouseAdaptor, :execute_ch_query, fn _backend, ^settings_query ->
      {:ok, {[], 0}}
    end)

    expect(ClickHouseAdaptor, :execute_ch_query, flush_query_log)

    TestUtils.retry_assert(fn ->
      assert {:ok, _} =
               ClickHouseAdaptor.execute_ch_query(
                 context.backend,
                 "SYSTEM FLUSH LOGS system.query_log"
               )

      assert {:ok, {[%{"priority" => "10", "threads" => "4"}], _}} =
               ClickHouseAdaptor.execute_ch_query(context.original, settings_query)
    end)
  end

  test "all allowed keys work under readonly=2 and profile ceilings remain enforced", context do
    name = "query_class_reader_#{Ecto.UUID.generate() |> String.replace("-", "")}"
    admin_backend = context.backend

    assert {:ok, _} =
             ClickHouseAdaptor.execute_ch_query(
               admin_backend,
               "CREATE USER #{name} IDENTIFIED BY 'test-secret' SETTINGS " <>
                 "readonly = 2 READONLY, priority = 5 MIN 1, max_threads = 8 MAX 8, " <>
                 "max_execution_time = 2 MAX 2, max_memory_usage = 10000000 MAX 10000000, " <>
                 "max_bytes_to_read = 1000000 MAX 1000000, max_rows_to_read = 1000 MAX 1000"
             )

    uri = URI.parse(admin_backend.config.url)

    admin_opts =
      [
        scheme: uri.scheme,
        hostname: uri.host,
        port: uri.port,
        database: admin_backend.config.database,
        username: Map.get(admin_backend.config, :username),
        password: Map.get(admin_backend.config, :password)
      ]
      |> Enum.reject(fn {_key, value} -> is_nil(value) end)

    on_exit(fn ->
      {:ok, pool} = Ch.start_link(admin_opts)

      try do
        assert {:ok, _} = Ch.query(pool, "DROP USER IF EXISTS #{name}")
      after
        GenServer.stop(pool)
      end
    end)

    assert {:ok, _} =
             ClickHouseAdaptor.execute_ch_query(admin_backend, "GRANT SELECT ON *.* TO #{name}")

    policy = %{
      "default" => %{"priority" => 5},
      "api_paid" => %{
        "priority" => 10,
        "max_threads" => 4,
        "max_execution_time" => 1.5,
        "max_memory_usage" => 1_000_000,
        "max_bytes_to_read" => 100_000,
        "max_rows_to_read" => 100
      }
    }

    assert {:ok, backend} =
             Backends.configure_query_class_settings(context.admin, context.backend, policy)

    assert {:ok, backend} =
             Backends.update_backend(backend, %{
               config: %{query_user: name, query_password: "test-secret"}
             })

    keys =
      ~w(priority max_threads max_execution_time max_memory_usage max_bytes_to_read max_rows_to_read read_overflow_mode timeout_overflow_mode readonly)

    sql = "SELECT " <> Enum.map_join(keys, ", ", &"toString(getSetting('#{&1}')) AS #{&1}")

    TestUtils.retry_assert(fn ->
      assert {:ok, {[settings], _}} =
               ClickHouseAdaptor.execute_ch_query(backend, sql, [], read_cluster: "api_paid")

      assert settings == %{
               "priority" => "10",
               "max_threads" => "4",
               "max_execution_time" => "1.5",
               "max_memory_usage" => "1000000",
               "max_bytes_to_read" => "100000",
               "max_rows_to_read" => "100",
               "read_overflow_mode" => "throw",
               "timeout_overflow_mode" => "throw",
               "readonly" => "2"
             }
    end)

    assert {:error, %QueryError{}} =
             ClickHouseAdaptor.execute_ch_query(backend, "SELECT 1", [],
               enforced_clickhouse_settings: %{"max_memory_usage" => 20_000_000}
             )

    assert {:ok, backend} =
             Backends.update_backend(backend, %{config: %{query_user: nil, query_password: nil}})

    TestUtils.retry_assert(fn ->
      assert {:ok, {[%{"readonly" => 0}], _}} =
               ClickHouseAdaptor.execute_ch_query(
                 backend,
                 "SELECT toInt64(getSetting('readonly')) AS readonly"
               )
    end)
  end
end
