defmodule Logflare.Endpoints.ResultsCacheRefreshTest do
  use Logflare.DataCase

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.ContextCache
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

  test "different labels routed to quarantine share a fill only within one redaction mode",
       context do
    endpoint = cached_endpoint(context)
    test_pid = self()
    routed_labels = ["api_paid", "api_free"]

    expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
    assert [ordinary_cache] = Resolver.list_caches(endpoint)

    rules =
      for label <- routed_labels,
          do: %{"match" => %{"label" => label}, "read_cluster" => "quarantine"}

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, rules)

    result = {:ok, QueryResult.new([%{"ip" => "192.0.2.1"}], %{total_bytes_processed: 0})}

    expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
      assert opts[:read_cluster] == "quarantine"
      send(test_pid, {:filling, self()})

      receive do
        :finish -> result
      after
        10_000 -> flunk("test did not release the routed fill")
      end
    end)

    calls =
      for label <- routed_labels do
        Task.async(fn ->
          Endpoints.run_cached_query(endpoint, %{}, read_cluster: label, redact_pii: false)
        end)
      end

    assert_receive {:filling, fill}, 5_000
    assert [routed_cache] = Resolver.list_caches(endpoint) -- [ordinary_cache]

    TestUtils.retry_assert(fn ->
      assert length(:sys.get_state(routed_cache).waiting_callers) == length(calls)
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
    send(fill, :finish)

    for call <- calls do
      assert {:ok, %{rows: [%{"ip" => "192.0.2.1"}]}} = Task.await(call)
    end

    expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
      assert opts[:read_cluster] == "quarantine"
      result
    end)

    for label <- routed_labels do
      assert {:ok, %{rows: [%{"ip" => "REDACTED"}]}} =
               Endpoints.run_cached_query(endpoint, %{}, read_cluster: label, redact_pii: true)

      assert {:ok, %{rows: [%{"ip" => "192.0.2.1"}]}} =
               Endpoints.run_cached_query(endpoint, %{}, read_cluster: label, redact_pii: false)
    end

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
    assert [_redacted_cache] = Resolver.list_caches(endpoint) -- [ordinary_cache, routed_cache]
  end

  test "a routed cache retires after its rule is retargeted", context do
    endpoint = cached_endpoint(context)
    rule = %{"match" => %{"endpoint_id" => endpoint.id}, "read_cluster" => "quarantine"}

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, [rule])

    expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
      assert opts[:read_cluster] == "quarantine"
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
    assert [old_cache] = Resolver.list_caches(endpoint)
    monitor = Process.monitor(old_cache)

    assert {:ok, _} =
             Backends.configure_query_class_settings(context.user, context.backend, %{
               "default" => %{"priority" => 5},
               "api_free" => %{"priority" => 10}
             })

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, [
               %{rule | "read_cluster" => "api_free"}
             ])

    expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
      assert opts[:read_cluster] == "api_free"
      {:ok, QueryResult.new([%{"n" => 2}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 2}]}} = Endpoints.run_cached_query(endpoint)
    send(old_cache, :refresh)
    assert_receive {:DOWN, ^monitor, :process, ^old_cache, :normal}, 2_000
    assert {:ok, %{rows: [%{"n" => 2}]}} = Endpoints.run_cached_query(endpoint)
    assert [_new_cache] = Resolver.list_caches(endpoint)
  end

  test "stale endpoint label definitions are rejected before a fill", context do
    endpoint = cached_endpoint(context, labels: "project=old")
    rule = %{"match" => %{"project" => "old"}, "read_cluster" => "quarantine"}

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, [rule])

    in_flight = %{endpoint | parsed_labels: Endpoints.parse_labels(endpoint.labels, "", %{})}

    stub(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 0}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, updated} =
             Endpoints.update_query(
               context.user,
               endpoint,
               %{"labels" => "project=new"},
               context.user
             )

    assert {:error, %{"code" => 503, "status" => "CACHE_REPLACED"}} =
             Endpoints.run_cached_query(in_flight)

    assert [] = Resolver.list_caches(endpoint)

    expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
      assert opts[:read_cluster] == nil
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    fresh = %{updated | parsed_labels: Endpoints.parse_labels(updated.labels, "", %{})}
    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(fresh)
  end

  test "a warm routed cache retires when the label definition changes but the target does not",
       context do
    endpoint = cached_endpoint(context, labels: "project=old")
    rule = %{"match" => %{"project" => "old"}, "read_cluster" => "quarantine"}

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, [rule])

    test_pid = self()

    stub(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
      send(test_pid, {:executed, opts[:read_cluster]})
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    in_flight = %{endpoint | parsed_labels: Endpoints.parse_labels(endpoint.labels, "", %{})}
    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(in_flight)
    assert_received {:executed, "quarantine"}
    assert [cache] = Resolver.list_caches(endpoint)
    monitor = Process.monitor(cache)

    endpoint |> change(labels: "project=old,extra") |> Repo.update!()
    assert {:ok, _} = ContextCache.bust_keys([{Endpoints, endpoint.id}])

    send(cache, :refresh)
    assert_receive {:DOWN, ^monitor, :process, ^cache, :normal}, 2_000
    refute_received {:executed, _cluster}
  end

  test "ClickHouse routing uses the backend, not the SQL dialect, on cold and warm caches",
       context do
    endpoint = cached_endpoint(context, language: :bq_sql)
    rules = [%{"match" => %{"label" => "api_paid"}, "read_cluster" => "quarantine"}]

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, rules)

    expect(ClickHouseAdaptor, :execute_query, 2, fn _, _, opts ->
      n = if opts[:read_cluster] == "quarantine", do: 2, else: 1
      {:ok, QueryResult.new([%{"n" => n}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 2}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "api_paid")

    assert [routed_cache] = Resolver.list_caches(endpoint)

    assert {:ok, %{rows: [%{"n" => 1}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "default")

    assert {:ok, %{rows: [%{"n" => 2}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "api_paid")

    assert {:ok, %{rows: [%{"n" => 1}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "default")

    assert [ordinary_cache] = Resolver.list_caches(endpoint) -- [routed_cache]
    assert ordinary_cache == GenServer.whereis(ResultsCache.name(endpoint, %{}))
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

    expect(QueryContext, :get_backend_type, fn _id -> {:error, :database_unavailable} end)
    assert {:error, :database_unavailable} = Endpoints.run_cached_query(endpoint)
  end

  for {requested, expected, ordinary?} <-
        [{"api_paid", "quarantine", false}, {"api_free", "api_free", true}] do
    @tag requested: requested, expected: expected, ordinary?: ordinary?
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
        {:ok, QueryResult.new([%{"n" => 2}], %{total_bytes_processed: 0})}
      end)

      assert {:ok, %{rows: [%{"n" => 2}]}} =
               Endpoints.run_cached_query(endpoint, %{}, read_cluster: context.requested)

      assert_receive {:DOWN, ^old_cache_monitor, :process, ^old_cache, :normal}
      assert [_replacement] = Resolver.list_caches(endpoint)
      assert is_pid(GenServer.whereis(ResultsCache.name(endpoint, %{}))) == context.ordinary?
    end
  end

  test "only an explicitly selected version uses the routed cache and policy in preview",
       context do
    endpoint = cached_endpoint(context, labels: "endpoint_version")
    insert(:endpoint_version, endpoint: endpoint, version_number: 1)
    assert {:ok, version} = Endpoints.get_endpoint_query_at_version(endpoint, 1)

    expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(version)
    assert [ordinary_cache] = Resolver.list_caches(version)

    rules = [%{"match" => %{"endpoint_version" => "1"}, "read_cluster" => "quarantine"}]

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, rules)

    expect(ClickHouseAdaptor, :execute_query, fn _, {_, _, _, query}, opts ->
      assert query.parsed_labels["endpoint_version"] == "1"
      assert opts[:read_cluster] == "quarantine"
      {:ok, QueryResult.new([%{"n" => 2}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 2}]}} = Endpoints.run_cached_query(version)
    assert [_routed_cache] = Resolver.list_caches(version) -- [ordinary_cache]
    assert {:ok, preview} = Endpoints.get_transformed_query(version)
    assert preview =~ "max_threads = 2"

    labels = Endpoints.parse_labels(endpoint.labels, "endpoint_version=1", %{})
    latest = %{endpoint | parsed_labels: labels}

    expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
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
