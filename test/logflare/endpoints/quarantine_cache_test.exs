defmodule Logflare.Endpoints.QuarantineCacheTest do
  use Logflare.DataCase

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.ContextCache.CatalogCache
  alias Logflare.Endpoints
  alias Logflare.Endpoints.Cache
  alias Logflare.Endpoints.Resolver
  alias Logflare.Endpoints.ResultsCache
  alias Logflare.QueryContext

  test "the ClickHouse quarantine header does not split a warm BigQuery result cache" do
    user = insert(:user)

    backend =
      insert(:backend,
        type: :bigquery,
        user: user,
        config: %{project_id: "local", dataset_id: "local"}
      )

    endpoint =
      insert(:endpoint,
        user: user,
        backend: backend,
        query: "SELECT 1 AS n",
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 0
      )

    expect(BigQueryAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
    assert [cache] = Resolver.list_caches(endpoint)
    assert %{backend_type_snapshot: {_, :bigquery, _}} = Cache.get_by(token: endpoint.token)

    Cachex.del!(CatalogCache, {QueryContext.Cache, {:get_backend_type, [backend.id]}})
    stub(QueryContext, :get_backend_type, fn _id -> {:error, :database_unavailable} end)
    endpoint = Cache.get_by(token: endpoint.token)

    assert {:ok, %{rows: [%{"n" => 1}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "quarantine")

    stub(QueryContext, :get_backend, fn _id -> {:error, :database_unavailable} end)
    assert {:ok, _} = Backends.update_backend(backend, %{name: "Renamed BigQuery backend"})
    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
    assert [^cache] = Resolver.list_caches(endpoint)

    assert {:ok, _} =
             Backends.update_backend(backend, %{
               type: :clickhouse,
               config: %{url: "http://localhost:8123", port: 8123, database: "default"}
             })

    assert {:error, :database_unavailable} = Endpoints.run_cached_query(endpoint)
  end

  test "warm BigQuery override caches keep serving when backend reloads fail" do
    user = insert(:user)
    insert(:source, user: user, name: "override_source")

    backend =
      insert(:backend,
        type: :bigquery,
        user: user,
        config: %{project_id: "local", dataset_id: "local"}
      )

    query = "WITH src AS (SELECT a FROM override_source) SELECT a FROM src"
    override = %{"sql" => "SELECT a FROM src WHERE a > 0"}

    explicit =
      insert(:endpoint,
        user: user,
        backend: backend,
        sandboxable: true,
        query: query,
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 0
      )

    implicit =
      insert(:endpoint,
        user: user,
        backend: nil,
        sandboxable: true,
        query: query,
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 0
      )

    expect(BigQueryAdaptor, :execute_query, 2, fn _, _, _ ->
      {:ok, QueryResult.new([%{"a" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"a" => 1}]}} = Endpoints.run_cached_query(explicit, override)
    assert {:ok, %{rows: [%{"a" => 1}]}} = Endpoints.run_cached_query(implicit, override)

    assert {:ok, _} = Backends.update_backend(backend, %{name: "Renamed BigQuery backend"})
    stub(QueryContext, :get_backend, fn _id -> {:error, :database_unavailable} end)
    stub(QueryContext, :list_backends, fn _id -> {:error, :database_unavailable} end)
    explicit = Cache.get_by(token: explicit.token)

    assert {:ok, %{rows: [%{"a" => 1}]}} = Endpoints.run_cached_query(explicit, override)
    assert {:ok, %{rows: [%{"a" => 1}]}} = Endpoints.run_cached_query(implicit, override)
  end

  test "quarantine does not reuse a warm ordinary result when the explicit backend is gone" do
    user = insert(:user)
    backend = insert(:backend, type: :clickhouse, user: user)

    endpoint =
      insert(:endpoint,
        user: user,
        backend: backend,
        language: :ch_sql,
        query: "SELECT 1 AS n",
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 0
      )

    expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
    assert [cache] = Resolver.list_caches(endpoint)

    in_flight = Cache.get_by(token: endpoint.token)
    assert %{backend_type_snapshot: {_, :clickhouse, _}} = in_flight
    assert {:ok, _} = Backends.delete_backend(backend)
    assert [^cache] = Resolver.list_caches(endpoint)

    assert {:error, "Backend not found"} =
             Endpoints.run_cached_query(in_flight, %{}, read_cluster: "quarantine")
  end

  for first_redacts? <- [false, true] do
    @tag first_redacts?: first_redacts?
    test "quarantine separates cached results when the first caller redacts: #{first_redacts?}",
         %{first_redacts?: first_redacts?} do
      user = insert(:user)
      backend = insert(:backend, type: :clickhouse, user: user)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          query: "SELECT '192.0.2.1' AS ip",
          cache_duration_seconds: 60,
          proactive_requerying_seconds: 0,
          redact_pii: true
        )

      expect(ClickHouseAdaptor, :execute_query, 2, fn _, _, _ ->
        {:ok, QueryResult.new([%{"ip" => "192.0.2.1"}], %{total_bytes_processed: 0})}
      end)

      other_redacts? = not first_redacts?

      for redact? <- [first_redacts?, other_redacts?, first_redacts?, other_redacts?] do
        opts = [read_cluster: "quarantine"]
        opts = if redact?, do: opts, else: Keyword.put(opts, :redact_pii, false)
        ip = if redact?, do: "REDACTED", else: "192.0.2.1"
        assert {:ok, %{rows: [%{"ip" => ^ip}]}} = Endpoints.run_cached_query(endpoint, %{}, opts)
      end

      assert [_, _] = Resolver.list_caches(endpoint)
    end
  end

  test "moving an endpoint retires its latest caches without touching historical caches" do
    user = insert(:user)
    first = insert(:backend, type: :clickhouse, user: user)
    second = insert(:backend, type: :clickhouse, user: user)

    endpoint =
      insert(:endpoint,
        user: user,
        backend: first,
        language: :ch_sql,
        query: "SELECT 1 AS n",
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 0
      )

    insert(:endpoint_version, endpoint: endpoint, version_number: 1)
    assert {:ok, historical} = Endpoints.get_endpoint_query_at_version(endpoint, 1)

    expect(ClickHouseAdaptor, :execute_query, 5, fn backend, _, _ ->
      {:ok, QueryResult.new([%{"backend_id" => backend.id}], %{total_bytes_processed: 0})}
    end)

    first_id = first.id
    second_id = second.id
    quarantine = [read_cluster: "quarantine"]

    for opts <- [[], quarantine] do
      assert {:ok, %{rows: [%{"backend_id" => ^first_id}]}} =
               Endpoints.run_cached_query(endpoint, %{}, opts)
    end

    assert {:ok, %{rows: [%{"backend_id" => ^first_id}]}} =
             Endpoints.run_cached_query(historical, %{}, quarantine)

    assert [historical_cache] = Resolver.list_caches(historical)
    assert {:ok, updated} = Endpoints.update_query(user, endpoint, %{backend_id: second_id}, user)
    assert updated.backend_id == second_id
    assert [] = Resolver.list_caches(updated)

    stub(Resolver, :resolve, fn query, params, opts, route ->
      send(self(), {:cache_lookup, query.backend_id})
      Mimic.call_original(Resolver, :resolve, [query, params, opts, route])
    end)

    assert {:error, %{"status" => "CACHE_REPLACED"}} =
             Endpoints.run_cached_query(endpoint, %{}, quarantine)

    assert_received {:cache_lookup, ^first_id}
    refute_received {:cache_lookup, _}
    assert [] = Resolver.list_caches(updated)
    assert [^historical_cache] = Resolver.list_caches(updated, :all_versions)

    for opts <- [[], quarantine] do
      assert {:ok, %{rows: [%{"backend_id" => ^second_id}]}} =
               Endpoints.run_cached_query(updated, %{}, opts)
    end

    assert {:ok, %{rows: [%{"backend_id" => ^first_id}]}} =
             Endpoints.run_cached_query(historical, %{}, quarantine)

    assert [^historical_cache] = Resolver.list_caches(historical)
  end

  test "quarantine uses distinct cache keys when implicit ClickHouse backend selection changes" do
    user = insert(:user)
    first = insert(:backend, type: :clickhouse, user: user)
    second = insert(:backend, type: :clickhouse, user: user)

    endpoint =
      insert(:endpoint,
        user: user,
        backend_id: nil,
        language: :ch_sql,
        query: "SELECT 1 AS n",
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 0
      )

    expect(ClickHouseAdaptor, :execute_query, 2, fn backend, _, _ ->
      {:ok, QueryResult.new([%{"backend_id" => backend.id}], %{total_bytes_processed: 0})}
    end)

    for backend <- [first, second, second] do
      stub(QueryContext, :list_backends, fn _user_id -> [backend] end)
      backend_id = backend.id

      assert {:ok, %{rows: [%{"backend_id" => ^backend_id}]}} =
               Endpoints.run_cached_query(endpoint, %{}, read_cluster: "quarantine")
    end
  end

  test "legacy, direct quarantine, and routed entries retain their distinct registry keys" do
    endpoint = insert(:endpoint)
    params = %{"region" => "east", "project" => "north"}
    quarantine = {:quarantine, 1, false}
    {id, version} = ResultsCache.endpoint_cache_key(endpoint)
    legacy_part = :erlang.phash2({id, version, params}, System.schedulers_online())
    legacy_scope = String.to_existing_atom("endpoints_#{legacy_part}")
    digest = :crypto.hash(:sha256, :erlang.term_to_binary(params, [:deterministic]))
    isolated_opts_digest = :crypto.hash(:sha256, :erlang.term_to_binary(%{}, [:deterministic]))

    legacy_opts_digest =
      :crypto.hash(
        :sha256,
        :erlang.term_to_binary(%{redact_pii: endpoint.redact_pii}, [:deterministic])
      )

    assert ResultsCache.name(endpoint, params, quarantine) ==
             {:via, :syn,
              {:endpoint_isolated_results,
               {id, version, {:params_v1, digest}, quarantine,
                {:execution_v1, isolated_opts_digest}}}}

    routed = {:routed, {1, "quarantine", false}}

    assert ResultsCache.name(endpoint, params, routed) ==
             {:via, :syn,
              {:endpoint_isolated_results,
               {id, version, {:params_v1, digest}, routed, {:execution_v1, isolated_opts_digest}}}}

    assert ResultsCache.name(endpoint, params, quarantine) ==
             ResultsCache.name(endpoint, Map.new(Enum.reverse(Map.to_list(params))), quarantine)

    refute ResultsCache.name(endpoint, params, quarantine) ==
             ResultsCache.name(endpoint, %{params | "region" => "west"}, quarantine)

    legacy =
      {:via, :syn,
       {legacy_scope, {id, version, {:params_v1, digest}, {:execution_v1, legacy_opts_digest}}}}

    assert ResultsCache.name(endpoint, params) == legacy
  end

  test "routed and quarantine entries for query overrides carry the sandbox policy version" do
    endpoint = insert(:endpoint)
    {id, version} = ResultsCache.endpoint_cache_key(endpoint)

    for override <- [%{"sql" => "select 1 as a"}, %{"lql" => "s:a"}],
        route <- [{:quarantine, 1, false}, {:routed, {1, "quarantine", false}}] do
      assert {:via, :syn,
              {:endpoint_isolated_results,
               {^id, ^version, {:sandbox_v5, _digest}, ^route, {:execution_v1, _opts_digest}}}} =
               ResultsCache.name(endpoint, override, route)
    end
  end

  test "a version carries the type of its own backend, not the latest backend" do
    user = insert(:user)
    backend = insert(:backend, user: user, type: :bigquery)

    latest =
      insert(:endpoint, user: user, backend: insert(:backend, user: user, type: :clickhouse))

    insert(:endpoint_version,
      endpoint: latest,
      version_number: 1,
      snapshot_overrides: %{"backend_id" => backend.id}
    )

    assert {:ok, %{backend_id: id, backend_type_snapshot: {id, :bigquery, _}}} =
             Endpoints.get_endpoint_query_at_version(latest, 1)

    assert id == backend.id
  end
end
