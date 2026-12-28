defmodule Logflare.Endpoints.CacheTest do
  use Logflare.DataCase

  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.QueryError
  alias Logflare.Endpoints
  alias Logflare.Lql
  alias Logflare.Sql.AstUtils
  alias Logflare.Sql.Parser

  describe "cache behavior" do
    setup do
      user = insert(:user)

      endpoint =
        insert(:endpoint,
          user: user,
          query: "select current_datetime() as testing",
          proactive_requerying_seconds: 1,
          cache_duration_seconds: 2
        )

      endpoint_2 =
        insert(:endpoint,
          user: user,
          query: "select current_datetime() as testing",
          proactive_requerying_seconds: 3,
          cache_duration_seconds: 1
        )

      _plan = insert(:plan, name: "Free")

      %{user: user, endpoint: endpoint, endpoint_2: endpoint_2}
    end

    setup context do
      if context[:clickhouse_cache] do
        {_source, backend} = setup_clickhouse_test(user: context.user)
        start_supervised!({ClickHouseAdaptor, backend})

        %{clickhouse_backend: backend}
      else
        :ok
      end
    end

    test "cache starts and serves cached results", %{endpoint: endpoint} do
      # Mock response by setting up test backend
      test_response = [%{"testing" => "123"}]

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response(test_response)}
      end)

      # Start cache process
      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert Process.alive?(cache_pid)

      # First query should hit backend
      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)

      # Second query should hit cache without calling backend again
      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)
    end

    @tag :clickhouse_cache
    test "cache separates current and versioned endpoint results", %{
      user: user,
      clickhouse_backend: backend
    } do
      endpoint = insert_versioned_endpoint(user, backend)

      assert {:ok, versioned_endpoint} = Endpoints.get_endpoint_query_at_version(endpoint, 1)

      assert {:ok, %{rows: [%{"testing" => "current"}]}} = Endpoints.run_cached_query(endpoint)

      assert {:ok, %{rows: [%{"testing" => "historical"}]}} =
               Endpoints.run_cached_query(versioned_endpoint)

      assert {:ok, %{rows: [%{"testing" => "current"}]}} = Endpoints.run_cached_query(endpoint)

      assert {:ok, %{rows: [%{"testing" => "historical"}]}} =
               Endpoints.run_cached_query(versioned_endpoint)
    end

    @tag :clickhouse_cache
    test "versioned cache refresh keeps running the selected snapshot", %{
      user: user,
      clickhouse_backend: backend
    } do
      endpoint =
        insert_versioned_endpoint(
          user,
          backend,
          [proactive_requerying_seconds: 1],
          %{"query" => "SELECT concat('historical-', toString(generateUUIDv4())) AS testing"}
        )

      assert {:ok, versioned_endpoint} = Endpoints.get_endpoint_query_at_version(endpoint, 1)

      assert {:ok, %{rows: [%{"testing" => first_value}]}} =
               Endpoints.run_cached_query(versioned_endpoint)

      assert String.starts_with?(first_value, "historical-")

      endpoint_id = endpoint.id

      Logflare.Repo.update_all(
        from(endpoint_query in Endpoints.EndpointQuery, where: endpoint_query.id == ^endpoint_id),
        set: [query: "SELECT 'current updated' AS testing"]
      )

      Process.sleep(versioned_endpoint.proactive_requerying_seconds * 1000 + 100)

      TestUtils.retry_assert(fn ->
        assert {:ok, %{rows: [%{"testing" => second_value}]}} =
                 Endpoints.run_cached_query(versioned_endpoint)

        assert String.starts_with?(second_value, "historical-")
        assert second_value != first_value
      end)

      versioned_endpoint
      |> Endpoints.ResultsCache.name(%{})
      |> GenServer.whereis()
      |> Endpoints.ResultsCache.invalidate()
    end

    @tag :clickhouse_cache
    test "endpoint updates invalidate latest caches without touching versioned caches", %{
      user: user,
      clickhouse_backend: backend
    } do
      endpoint = insert_versioned_endpoint(user, backend)

      assert {:ok, versioned_endpoint} = Endpoints.get_endpoint_query_at_version(endpoint, 1)

      assert {:ok, %{rows: [%{"testing" => "current"}]}} = Endpoints.run_cached_query(endpoint)

      assert {:ok, %{rows: [%{"testing" => "historical"}]}} =
               Endpoints.run_cached_query(versioned_endpoint)

      latest_cache_pid =
        endpoint
        |> Endpoints.ResultsCache.name(%{})
        |> GenServer.whereis()

      versioned_cache_pid =
        versioned_endpoint
        |> Endpoints.ResultsCache.name(%{})
        |> GenServer.whereis()

      assert is_pid(latest_cache_pid)
      assert is_pid(versioned_cache_pid)

      assert {:ok, _updated_endpoint} =
               Endpoints.update_query(
                 user,
                 endpoint,
                 %{query: "select 'updated' as testing"},
                 user
               )

      TestUtils.retry_assert(fn ->
        refute Process.alive?(latest_cache_pid)
      end)

      assert Process.alive?(versioned_cache_pid)
      Endpoints.ResultsCache.invalidate(versioned_cache_pid)
    end

    test "operator limit changes stop every version cache and active refresh", %{user: user} do
      backend = insert(:backend, user: user, type: :clickhouse)
      endpoint = insert_versioned_endpoint(user, backend)
      insert(:endpoint_version, endpoint: endpoint, version_number: 2)
      admin = insert(:user, admin: true)
      test_pid = self()

      other_endpoint = insert_versioned_endpoint(user, backend)

      other_pid =
        start_supervised!({Endpoints.ResultsCache, {other_endpoint, %{}, []}},
          id: :other_endpoint
        )

      for settings <- [%{"max_execution_time" => 5}, %{}] do
        assert {:ok, first_version} = Endpoints.get_endpoint_query_at_version(endpoint.id, 1)
        assert {:ok, second_version} = Endpoints.get_endpoint_query_at_version(endpoint.id, 2)
        Endpoints.Cache.get_endpoint_query(endpoint.id)

        caches =
          for {query, params} <- [
                {endpoint, %{}},
                {first_version, %{}},
                {first_version, %{"variant" => "another"}},
                {second_version, %{}}
              ] do
            pid =
              start_supervised!({Endpoints.ResultsCache, {query, params, []}},
                id: {query.version_number, params, settings}
              )

            {pid, Process.monitor(pid)}
          end

        cache_pids = Enum.map(caches, &elem(&1, 0))

        assert Enum.sort(Endpoints.Resolver.list_caches(endpoint, :all_versions)) ==
                 Enum.sort(cache_pids)

        expect(ClickHouseAdaptor, :execute_query, fn _backend, _query_args, _opts ->
          send(test_pid, {:refresh_started, self()})

          receive do
            :finish -> {:ok, QueryResult.new([], %{total_bytes_processed: 0})}
          end
        end)

        {refresh_cache, _} = Enum.at(caches, 1)
        send(refresh_cache, :refresh)
        assert_receive {:refresh_started, task_pid}, 5_000
        task_monitor = Process.monitor(task_pid)

        assert {:ok, current} =
                 Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, settings)

        for {pid, monitor} <- caches do
          assert_receive {:DOWN, ^monitor, :process, ^pid, :normal}
        end

        assert_receive {:DOWN, ^task_monitor, :process, ^task_pid, :killed}

        TestUtils.retry_assert(fn ->
          assert Endpoints.Resolver.list_caches(endpoint, :all_versions) == []
        end)

        assert Endpoints.Cache.get_endpoint_query(endpoint.id).enforced_clickhouse_settings ==
                 current.enforced_clickhouse_settings

        assert Process.alive?(other_pid)
      end
    end

    test "versioned cache queries overlay current limits on a memoized snapshot", %{user: user} do
      backend = insert(:backend, user: user, type: :clickhouse)
      endpoint = insert_versioned_endpoint(user, backend)
      assert {:ok, snapshot} = Endpoints.Cache.get_endpoint_query_at_version(endpoint.id, 1)
      assert snapshot.enforced_clickhouse_settings == %{}

      admin = insert(:user, admin: true)

      assert {:ok, current} =
               Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, %{
                 "max_execution_time" => 5
               })

      Logflare.ContextCache.bust_keys([{Endpoints, endpoint.id}])

      Cachex.put(
        Endpoints.Cache,
        {:get_endpoint_query_at_version, [endpoint.id, 1]},
        {:cached, {:ok, snapshot}}
      )

      expect(ClickHouseAdaptor, :execute_query, fn backend, query_args, opts ->
        assert opts[:enforced_clickhouse_settings]["max_execution_time"] == 5
        assert {:ok, sql} = ClickHouseAdaptor.prepare_query(backend, elem(query_args, 0), opts)
        assert sql =~ "'historical'"
        assert sql =~ "max_execution_time = 5"
        {:ok, QueryResult.new([%{"testing" => "historical"}], %{total_bytes_processed: 0})}
      end)

      state = %Endpoints.ResultsCache{
        endpoint_query_id: endpoint.id,
        endpoint_version_number: 1,
        params: %{},
        opts: []
      }

      assert {:ok, %{rows: [%{"testing" => "historical"}]}, query} =
               Endpoints.ResultsCache.do_query(state)

      assert query.enforced_clickhouse_settings == current.enforced_clickhouse_settings
    end

    @tag :clickhouse_cache
    test "refreshed versioned caches use current sandboxable setting", %{
      user: user,
      clickhouse_backend: backend
    } do
      test_pid = self()

      for {params, historical_sandboxable, expected} <- [
            {%{"sql" => "select 'override' as testing"}, true, "override"},
            {%{"lql" => "testing:historical s:testing"}, false, "historical"}
          ] do
        endpoint =
          insert_versioned_endpoint(
            user,
            backend,
            [
              sandboxable: true,
              query: "WITH data AS (SELECT 'current' AS testing) SELECT testing FROM data"
            ],
            %{
              "query" =>
                "WITH data AS (SELECT 'historical' AS testing UNION ALL SELECT 'discard' AS testing) SELECT testing FROM data",
              "sandboxable" => historical_sandboxable
            }
          )

        assert {:ok, snapshot} = Endpoints.get_endpoint_query_at_version(endpoint, 1)
        assert snapshot.sandboxable == historical_sandboxable
        query = %{snapshot | sandboxable: endpoint.sandboxable}
        endpoint_id = endpoint.id

        stub(ClickHouseAdaptor, :execute_query, fn backend, sql, opts ->
          send(test_pid, {:backend_query, endpoint_id})
          Mimic.call_original(ClickHouseAdaptor, :execute_query, [backend, sql, opts])
        end)

        assert {:ok, %{rows: [%{"testing" => ^expected}]}} =
                 Endpoints.run_cached_query(query, params)

        assert_received {:backend_query, ^endpoint_id}

        cache_pid = query |> Endpoints.ResultsCache.name(params) |> GenServer.whereis()
        monitor = Process.monitor(cache_pid)

        assert {:ok, endpoint} =
                 Endpoints.update_query(user, endpoint, %{sandboxable: false}, user)

        Logflare.ContextCache.bust_keys([{Endpoints, endpoint.id}])
        assert Process.alive?(cache_pid)

        send(cache_pid, :refresh)
        assert_receive {:DOWN, ^monitor, :process, ^cache_pid, :normal}, 5_000
        refute_received {:backend_query, ^endpoint_id}
      end
    end

    test "different parameters never share a result cache name, even when their phash2 values match",
         %{user: user} do
      endpoint = insert(:endpoint, user: user, query: "select @project as project")
      first = %{"project" => "project-8986"}
      second = %{"project" => "project-10511"}

      assert :erlang.phash2(first) == :erlang.phash2(second)

      assert {:via, :syn, {_scope, first_key}} = Endpoints.ResultsCache.name(endpoint, first)
      assert {:via, :syn, {_scope, second_key}} = Endpoints.ResultsCache.name(endpoint, second)
      assert first_key != second_key

      for override <- [%{"sql" => "select project from src"}, %{"lql" => "s:project"}] do
        assert {:via, :syn, {_scope, first_override_key}} =
                 Endpoints.ResultsCache.name(endpoint, Map.merge(first, override))

        assert {:via, :syn, {_scope, second_override_key}} =
                 Endpoints.ResultsCache.name(endpoint, Map.merge(second, override))

        assert first_override_key != second_override_key
      end
    end

    test "a caller never receives cached rows computed for different parameters", %{user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          query: "select @project as project",
          cache_duration_seconds: 60,
          proactive_requerying_seconds: 60
        )

      {first, second} = colliding_params(endpoint)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"project" => first["project"]}])}
      end)
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"project" => second["project"]}])}
      end)

      first_project = first["project"]
      second_project = second["project"]

      assert {:ok, %{rows: [%{"project" => ^first_project}]}} =
               Endpoints.run_cached_query(endpoint, first)

      assert {:ok, %{rows: [%{"project" => ^second_project}]}} =
               Endpoints.run_cached_query(endpoint, second)
    end

    test "identical parameters share a result cache name", %{user: user} do
      endpoint = insert(:endpoint, user: user, query: "select @project as project")
      params = %{"project" => "project-8986", "iso_timestamp_start" => "2026-12-01T00:00:00Z"}

      rebuilt = params |> Map.to_list() |> Enum.reverse() |> Map.new()

      assert Endpoints.ResultsCache.name(endpoint, params) ==
               Endpoints.ResultsCache.name(endpoint, rebuilt)
    end

    @tag :clickhouse_cache
    test "sandboxed ClickHouse overrides do not reuse result caches from earlier validation policies",
         %{
           user: user,
           clickhouse_backend: backend
         } do
      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          sandboxable: true,
          query: "WITH data AS (SELECT 'current' AS testing) SELECT testing FROM data",
          cache_duration_seconds: 60,
          proactive_requerying_seconds: 60
        )

      params = %{"sql" => ~S(SELECT testing AS "output label" FROM data)}
      {id, version} = Endpoints.ResultsCache.endpoint_cache_key(endpoint)
      {:via, :syn, {scope, _key}} = Endpoints.ResultsCache.name(endpoint, params)
      hash = :crypto.hash(:sha256, :erlang.term_to_binary(params, [:deterministic]))

      for old_key <- [
            :erlang.phash2(params),
            {:clickhouse_sandbox_v1, hash},
            {:clickhouse_sandbox_v2, hash},
            {:clickhouse_sandbox_v3, hash},
            {:clickhouse_sandbox_v4, hash}
          ] do
        assert :ok = :syn.register(scope, {id, version, old_key}, self())
      end

      expect(ClickHouseAdaptor, :execute_query, 1, fn backend, query, opts ->
        Mimic.call_original(ClickHouseAdaptor, :execute_query, [backend, query, opts])
      end)

      assert {:ok, %{rows: [%{"output label" => "current"}]}} =
               Endpoints.run_cached_query(endpoint, params)

      assert {:ok, %{rows: [%{"output label" => "current"}]}} =
               Endpoints.run_cached_query(endpoint, params)

      rejected = %{"sql" => ~S(SELECT testing AS "output\label" FROM data)}

      assert {:error, "Quoted identifiers in sandboxed ClickHouse SQL" <> _} =
               Endpoints.run_cached_query(endpoint, rejected)
    end

    @tag :clickhouse_cache
    test "sandboxed ClickHouse SQL and LQL apply the same literal policy", %{
      user: user,
      clickhouse_backend: backend
    } do
      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          sandboxable: true,
          max_limit: 5,
          enforced_clickhouse_settings: %{"max_threads" => 1},
          query: """
          WITH data AS (
            SELECT 'O''Reilly settings 123' AS event_message
            UNION ALL SELECT 'other settings 456' AS event_message
          ) SELECT event_message FROM data
          """
        )

      expect(ClickHouseAdaptor, :execute_query, 2, fn backend, query, opts ->
        assert opts[:sandboxed_clickhouse_sql]
        Mimic.call_original(ClickHouseAdaptor, :execute_query, [backend, query, opts])
      end)

      for params <- [
            %{
              "sql" =>
                "SELECT event_message FROM data WHERE match(event_message, '^O''Reilly settings [0-9]+$')"
            },
            %{"lql" => ~S|~"^O'Reilly settings [0-9]+$" s:event_message|}
          ] do
        assert {:ok, %{rows: [%{"event_message" => "O'Reilly settings 123"}]}} =
                 Endpoints.run_query(endpoint, params)
      end

      lql = ~S(event_message:"workspace\\folder" s:event_message)
      assert {:ok, sql} = Lql.to_sandboxed_sql(lql, "data", :clickhouse)
      assert {:ok, ast} = Parser.parse("clickhouse", sql)

      literals =
        AstUtils.collect_from_ast(ast, fn
          {"SingleQuotedString", value} -> {:collect, value}
          _node -> :skip
        end)

      assert ~S(workspace\folder) in literals

      for params <- [
            %{"sql" => ~S(SELECT 'workspace\\folder' AS event_message FROM data)},
            %{"lql" => lql}
          ] do
        assert {:error, "String literals in sandboxed ClickHouse SQL" <> _} =
                 Endpoints.run_query(endpoint, params)
      end
    end

    test "cache dies on timeout error from query", %{endpoint: endpoint} do
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:error, :timeout}
      end)

      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert Process.alive?(cache_pid)

      assert {:error,
              %QueryError{
                kind: :connection_error,
                backend: Logflare.Backends.Adaptor.BigQueryAdaptor,
                raw_error: :timeout
              }} = Endpoints.run_cached_query(endpoint)

      refute Process.alive?(cache_pid)
    end

    test "cache dies on timeout from query task", %{endpoint: endpoint} do
      endpoint = %{endpoint | proactive_requerying_seconds: 3}
      test_response = [%{"testing" => "123"}]

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response(test_response)}
      end)

      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert Process.alive?(cache_pid)

      # First query should succeed
      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)

      # Mock error response for refresh task
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:error, :timeout}
      end)

      monitor_ref = Process.monitor(cache_pid)
      send(cache_pid, :refresh)
      assert_receive {:DOWN, ^monitor_ref, :process, ^cache_pid, :normal}, 1_500
    end

    test "cache handles BigQuery error response bodies", %{endpoint: endpoint} do
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:error, TestUtils.gen_bq_error("BQ Error")}
      end)

      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert Process.alive?(cache_pid)

      assert {:error,
              %QueryError{
                kind: :backend_error,
                backend: Logflare.Backends.Adaptor.BigQueryAdaptor,
                raw_error: %{"message" => "BQ Error"}
              }} = Endpoints.run_cached_query(endpoint)

      refute Process.alive?(cache_pid)
    end

    test "cache dies after cache_duration_seconds", %{endpoint: endpoint} do
      test_response = [%{"testing" => "123"}]

      expected_calls =
        (endpoint.cache_duration_seconds / endpoint.proactive_requerying_seconds) |> floor()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, expected_calls, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response(test_response)}
      end)

      started_at = System.monotonic_time(:millisecond)
      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      monitor_ref = Process.monitor(cache_pid)
      assert Process.alive?(cache_pid)

      # First query should succeed
      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)

      assert_receive {:DOWN, ^monitor_ref, :process, ^cache_pid, :normal},
                     endpoint.cache_duration_seconds * 1_000 + 500

      elapsed = System.monotonic_time(:millisecond) - started_at
      assert elapsed >= endpoint.cache_duration_seconds * 1_000
    end

    test "cache dies after cache_duration_seconds gets set to 0", %{endpoint: endpoint} do
      endpoint = %{endpoint | proactive_requerying_seconds: 3}
      test_response = [%{"testing" => "123"}]

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 2, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response(test_response)}
      end)

      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert Process.alive?(cache_pid)

      # First query should succeed
      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)
      assert Process.alive?(cache_pid)

      assert Logflare.Repo.update_all(Endpoints.EndpointQuery, set: [cache_duration_seconds: 0]) ==
               {2, nil}

      assert Logflare.ContextCache.bust_keys([{Logflare.Endpoints, endpoint.id}]) == {:ok, 1}

      monitor_ref = Process.monitor(cache_pid)
      send(cache_pid, :refresh)
      assert_receive {:DOWN, ^monitor_ref, :process, ^cache_pid, :normal}, 1_500
    end

    test "cache updates cached results after proactive_requerying_seconds", %{endpoint: endpoint} do
      test_response = [%{"testing" => "123"}]

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response(test_response)}
      end)

      started_at = System.monotonic_time(:millisecond)
      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert Process.alive?(cache_pid)

      # First query should return first test response
      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)

      # Cache should still return first response before proactive_requerying_seconds
      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)

      test_response = [%{"testing" => "456"}]
      test_pid = self()
      refresh_ref = make_ref()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> stub(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        send(test_pid, {refresh_ref, System.monotonic_time(:millisecond)})
        {:ok, TestUtils.gen_bq_response(test_response)}
      end)

      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)

      assert_receive {^refresh_ref, refreshed_at},
                     endpoint.proactive_requerying_seconds * 1_000 + 500

      assert refreshed_at - started_at >= endpoint.proactive_requerying_seconds * 1_000

      TestUtils.retry_assert(fn ->
        assert {:ok, %{rows: [%{"testing" => "456"}]}} = Endpoints.run_cached_query(endpoint)
      end)
    end

    test "cache dies after cache_duration_seconds after proactive requery ", %{user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          query: "select current_datetime() as testing",
          proactive_requerying_seconds: 1,
          cache_duration_seconds: 3
        )

      # The initial query and two proactive refreshes must run before expiry.
      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 3, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert Process.alive?(cache_pid)
      assert {:ok, %{rows: [_]}} = Endpoints.run_cached_query(endpoint)

      Process.sleep(700)
      assert {:ok, %{rows: [_]}} = Endpoints.run_cached_query(endpoint)

      # should terminate after cache_duration_seconds
      monitor_ref = Process.monitor(cache_pid)

      assert_receive {:DOWN, ^monitor_ref, :process, ^cache_pid, :normal},
                     endpoint.cache_duration_seconds * 1000
    end

    test "endpoint 2: cache dies before proactive query", %{endpoint_2: endpoint} do
      test_response = [%{"testing" => "123"}]

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response(test_response)}
      end)

      {:ok, cache_pid} = start_supervised({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert Process.alive?(cache_pid)

      # First query should succeed
      assert {:ok, %{rows: [%{"testing" => "123"}]}} = Endpoints.run_cached_query(endpoint)

      reject(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 4)

      monitor_ref = Process.monitor(cache_pid)

      assert_receive {:DOWN, ^monitor_ref, :process, ^cache_pid, :normal},
                     endpoint.cache_duration_seconds * 1000 + 500
    end
  end

  describe "ResultsCache execution options" do
    test "legacy cache keys isolate options that change execution" do
      endpoint = insert(:endpoint, redact_pii: false)
      params = %{"region" => "east"}

      plain = Endpoints.ResultsCache.name(endpoint, params)

      assert plain ==
               Endpoints.ResultsCache.name(endpoint, params, :legacy,
                 redact_pii: false,
                 reservation: nil,
                 read_cluster: nil
               )

      for opts <- [[redact_pii: true], [reservation: "reserved"]] do
        refute plain == Endpoints.ResultsCache.name(endpoint, params, :legacy, opts)
      end

      assert plain ==
               Endpoints.ResultsCache.name(endpoint, params, :legacy, read_cluster: "free")

      assert Endpoints.ResultsCache.name(endpoint, params, :legacy,
               redact_pii: true,
               read_cluster: "free"
             ) ==
               Endpoints.ResultsCache.name(endpoint, params, :legacy,
                 read_cluster: "free",
                 redact_pii: true
               )

      refute plain == Endpoints.ResultsCache.name(%{endpoint | redact_pii: true}, params)
    end
  end

  defp insert_versioned_endpoint(user, backend, attrs \\ [], snapshot_overrides \\ %{}) do
    endpoint =
      insert(
        :endpoint,
        Keyword.merge(
          [
            user: user,
            backend: backend,
            language: :ch_sql,
            query: "SELECT 'current' AS testing",
            cache_duration_seconds: 60,
            proactive_requerying_seconds: 60
          ],
          attrs
        )
      )

    insert(:endpoint_version,
      endpoint: endpoint,
      version_number: 1,
      snapshot_overrides:
        Map.merge(%{"query" => "SELECT 'historical' AS testing"}, snapshot_overrides)
    )

    endpoint
  end

  @spec colliding_params(Endpoints.EndpointQuery.t()) :: {map(), map()}
  defp colliding_params(endpoint) do
    {id, version} = Endpoints.ResultsCache.endpoint_cache_key(endpoint)

    1..500_000
    |> Stream.map(&%{"project" => "project-#{&1}"})
    |> Enum.reduce_while(%{}, fn params, seen ->
      [scope | _isolated] = Endpoints.ResultsCache.version_cache_scopes({id, version, params})
      key = {:erlang.phash2(params), scope}

      case seen do
        %{^key => earlier} -> {:halt, {earlier, params}}
        _seen -> {:cont, Map.put(seen, key, params)}
      end
    end)
  end
end
