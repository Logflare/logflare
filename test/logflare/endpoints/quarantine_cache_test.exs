defmodule Logflare.Endpoints.QuarantineCacheTest do
  use Logflare.DataCase

  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Endpoints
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

    assert {:ok, %{rows: [%{"n" => 1}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "quarantine")

    stub(QueryContext, :get_backend, fn _id -> {:error, :database_unavailable} end)
    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
    assert [^cache] = Resolver.list_caches(endpoint)
  end
end
