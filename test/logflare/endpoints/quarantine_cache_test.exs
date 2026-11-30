defmodule Logflare.Endpoints.QuarantineCacheTest do
  use Logflare.DataCase

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Endpoints
  alias Logflare.Endpoints.Cache
  alias Logflare.Endpoints.Resolver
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
