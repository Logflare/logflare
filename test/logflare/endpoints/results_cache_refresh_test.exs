defmodule Logflare.Endpoints.ResultsCacheRefreshTest do
  use Logflare.DataCase

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Endpoints
  alias Logflare.Endpoints.Resolver
  alias Logflare.Endpoints.ResultsCache
  alias Logflare.QueryContext

  setup do
    insert(:plan)
    user = insert(:user)

    backend =
      insert(:backend,
        user: user,
        type: :clickhouse,
        config: %{url: "http://localhost:8123", port: 8123, database: "default"}
      )

    %{user: user, backend: backend}
  end

  for interval <- [0, -1, nil] do
    @tag interval: interval
    @tag real_expiry?: interval == 0
    test "interval #{inspect(interval)} executes once per cache lifetime without background refresh",
         context do
      endpoint =
        build(:endpoint,
          user: context.user,
          backend: context.backend,
          language: :ch_sql,
          query: "SELECT 1 AS n",
          cache_duration_seconds: if(context.real_expiry?, do: 1, else: 60)
        )
        |> change(proactive_requerying_seconds: context.interval)
        |> Repo.insert!()

      expect(ClickHouseAdaptor, :execute_query, 2, fn _, _, _ ->
        {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
      end)

      cache = start_supervised!({ResultsCache, {endpoint, %{}, []}})
      monitor = Process.monitor(cache)
      assert :sys.get_state(cache).refresh_timer == nil

      for _ <- 1..3 do
        assert {:ok, %{rows: [%{"n" => 1}]}} = ResultsCache.query(cache)
      end

      assert :sys.get_state(cache).refresh_timer == nil

      unless context.real_expiry?, do: send(cache, :shutdown)
      assert_receive {:DOWN, ^monitor, :process, ^cache, :normal}, 2_000

      replacement = start_supervised!({ResultsCache, {endpoint, %{}, []}})
      assert {:ok, %{rows: [%{"n" => 1}]}} = ResultsCache.query(replacement)
      assert :sys.get_state(replacement).refresh_timer == nil
    end
  end

  test "a surviving cache stops after loading an endpoint with a null TTL", context do
    endpoint =
      insert(:endpoint,
        user: context.user,
        backend: context.backend,
        language: :ch_sql,
        query: "SELECT 1 AS n",
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 60
      )

    cache = start_supervised!({ResultsCache, {endpoint, %{}, []}})
    monitor = Process.monitor(cache)

    endpoint
    |> change(cache_duration_seconds: nil)
    |> Repo.update!()

    expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = ResultsCache.query(cache)
    assert_receive {:DOWN, ^monitor, :process, ^cache, :normal}, 1_000
  end

  test "a warm cache retires before refreshing under a new routing rule", context do
    endpoint = cached_endpoint(context)
    requested = [read_cluster: "api_paid"]

    expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint, %{}, requested)
    assert [cache] = Resolver.list_caches(endpoint)
    monitor = Process.monitor(cache)

    rules = [%{"match" => %{"label" => "api_paid"}, "read_cluster" => "quarantine"}]

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, rules)

    send(cache, :refresh)
    assert_receive {:DOWN, ^monitor, :process, ^cache, :normal}, 2_000
    refute GenServer.whereis(ResultsCache.name(endpoint, %{}))
  end

  test "ClickHouse routing uses the backend, not the SQL dialect, on cold and warm caches",
       context do
    endpoint = cached_endpoint(context, language: :bq_sql)
    rules = [%{"match" => %{"label" => "api_paid"}, "read_cluster" => "quarantine"}]

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, rules)

    expect(ClickHouseAdaptor, :execute_query, 3, fn _, _, opts ->
      case {opts[:read_cluster], opts[:shared_results_cache]} do
        {"quarantine", nil} -> {:ok, QueryResult.new([%{"n" => 2}], %{total_bytes_processed: 0})}
        {"default", true} -> {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
      end
    end)

    assert {:ok, %{rows: [%{"n" => 2}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "api_paid")

    assert Resolver.list_caches(endpoint) == []

    assert {:ok, %{rows: [%{"n" => 1}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "default")

    assert [cache] = Resolver.list_caches(endpoint)

    assert {:ok, %{rows: [%{"n" => 2}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "api_paid")

    assert {:ok, %{rows: [%{"n" => 1}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "default")

    assert Resolver.list_caches(endpoint) == [cache]
  end

  test "unavailable backend metadata does not allow a warm cache hit", context do
    endpoint = cached_endpoint(context)

    expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, _} = Endpoints.run_cached_query(endpoint)
    assert [_cache] = Resolver.list_caches(endpoint)
    expect(QueryContext, :get_backend, fn _id -> {:error, :database_unavailable} end)
    assert {:error, :database_unavailable} = Endpoints.run_cached_query(endpoint)
  end

  for {requested, expected, cached?} <-
        [{"api_paid", "quarantine", false}, {"api_free", "api_free", true}] do
    @tag requested: requested, expected: expected, cached?: cached?
    test "rechecks the waiting caller after a stale worker for #{requested}", context do
      endpoint = cached_endpoint(context)
      old_backend = Backends.get_backend(context.backend.id)
      old_cache = start_supervised!({ResultsCache, {endpoint, %{}, [read_cluster: "api_paid"]}})
      old_cache_monitor = Process.monitor(old_cache)

      rules = [%{"match" => %{"label" => "api_paid"}, "read_cluster" => "quarantine"}]

      assert {:ok, _} =
               Backends.configure_read_cluster_overrides(context.user, context.backend, rules)

      caller = self()

      stub(QueryContext, :get_backend, fn id ->
        if self() == caller and is_nil(Process.put(:read_routing_recheck, true)),
          do: old_backend,
          else: Mimic.call_original(QueryContext, :get_backend, [id])
      end)

      expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
        assert opts[:read_cluster] == context.expected
        assert opts[:shared_results_cache] == if(context.cached?, do: true, else: nil)
        {:ok, QueryResult.new([%{"n" => 2}], %{total_bytes_processed: 0})}
      end)

      assert {:ok, %{rows: [%{"n" => 2}]}} =
               Endpoints.run_cached_query(endpoint, %{}, read_cluster: context.requested)

      assert_receive {:DOWN, ^old_cache_monitor, :process, ^old_cache, :normal}
      assert is_pid(GenServer.whereis(ResultsCache.name(endpoint, %{}))) == context.cached?
    end
  end

  test "only an explicitly selected version bypasses the cache and selects policy in preview",
       context do
    endpoint = cached_endpoint(context, labels: "endpoint_version")
    insert(:endpoint_version, endpoint: endpoint, version_number: 1)
    assert {:ok, version} = Endpoints.get_endpoint_query_at_version(endpoint, 1)

    expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(version)
    assert [_cache] = Resolver.list_caches(version)

    rules = [%{"match" => %{"endpoint_version" => "1"}, "read_cluster" => "quarantine"}]

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, rules)

    expect(ClickHouseAdaptor, :execute_query, fn _, {_, _, _, query}, opts ->
      assert query.parsed_labels["endpoint_version"] == "1"
      refute opts[:shared_results_cache]
      {:ok, QueryResult.new([%{"n" => 2}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 2}]}} = Endpoints.run_cached_query(version)
    assert {:ok, preview} = Endpoints.get_transformed_query(version)
    assert preview =~ "max_threads = 2"

    labels = Endpoints.parse_labels(endpoint.labels, "endpoint_version=1", %{})
    latest = %{endpoint | parsed_labels: labels}

    expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
      assert opts[:shared_results_cache]
      refute opts[:read_cluster]
      {:ok, QueryResult.new([%{"n" => 3}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 3}]}} = Endpoints.run_cached_query(latest)
    assert {:ok, preview} = Endpoints.get_transformed_query(latest)
    refute preview =~ "max_threads = 2"
  end

  test "positive intervals refresh and reschedule while retaining the TTL", context do
    endpoint =
      insert(:endpoint,
        user: context.user,
        backend: context.backend,
        language: :ch_sql,
        query: "SELECT 1 AS n",
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 1
      )

    test_pid = self()

    expect(ClickHouseAdaptor, :execute_query, 2, fn _, _, _ ->
      send(test_pid, :executed)
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    cache = start_supervised!({ResultsCache, {endpoint, %{}, []}})
    initial_state = :sys.get_state(cache)
    assert is_reference(initial_state.refresh_timer)
    assert {:ok, %{rows: [%{"n" => 1}]}} = ResultsCache.query(cache)
    assert_receive :executed

    after_query = :sys.get_state(cache)
    assert is_reference(after_query.refresh_timer)
    assert after_query.refresh_timer != initial_state.refresh_timer
    assert Process.read_timer(initial_state.refresh_timer) == false

    assert_receive :executed, 2_000

    TestUtils.retry_assert(fn ->
      state = :sys.get_state(cache)
      assert state.query_tasks == []
      assert is_reference(state.refresh_timer)
      assert state.refresh_timer != after_query.refresh_timer
      assert state.shutdown_timer == initial_state.shutdown_timer
    end)
  end

  defp cached_endpoint(context, attrs \\ []) do
    defaults = [
      user: context.user,
      backend: context.backend,
      language: :ch_sql,
      query: "SELECT 1 AS n",
      cache_duration_seconds: 60,
      proactive_requerying_seconds: 60
    ]

    insert(:endpoint, Keyword.merge(defaults, attrs))
  end
end
