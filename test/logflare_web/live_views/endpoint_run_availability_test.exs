defmodule LogflareWeb.EndpointRunAvailabilityTest do
  use LogflareWeb.ConnCase

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.QueryError
  alias Logflare.Endpoints
  alias Logflare.Endpoints.Cache
  alias LogflareWeb.QueryErrorHelpers

  setup %{conn: conn} do
    insert(:plan)
    user = insert(:user, endpoints_beta: true)

    backend =
      insert(:backend,
        user: user,
        type: :clickhouse,
        config: %{url: "http://localhost:8123", port: 8123, database: "default"}
      )

    endpoint =
      insert(:endpoint,
        user: user,
        backend: backend,
        language: :ch_sql,
        query: "SELECT 1",
        enable_auth: false,
        sandboxable: false
      )

    {:ok, view, _html} =
      conn |> login_user(user) |> live_with_redirect(~p"/endpoints/#{endpoint.id}/edit")

    :ok = Cache.invalidate_endpoint_policy(endpoint.id)
    %{view: view, endpoint: endpoint, user: user, backend: backend}
  end

  test "Run reports a primary database blip without crashing", context do
    expect(Endpoints, :get_endpoint_query, fn _id ->
      raise DBConnection.ConnectionError, message: "primary unavailable"
    end)

    html = run_query(context.view)
    assert html =~ "Endpoint policy is temporarily unavailable. Retry the query."
    assert Process.alive?(context.view.pid)

    expect(Endpoints, :run_query_string, fn _, _, _ -> {:ok, %{rows: [%{"n" => 1}]}} end)
    recovered = run_query(context.view)
    assert recovered =~ "Ran query successfully"
    refute recovered =~ "Endpoint policy is temporarily unavailable"
  end

  test "Run reports repeated policy changes without crashing", context do
    expect(Endpoints, :get_endpoint_query, 3, fn id ->
      :ok = Cache.invalidate_endpoint_policy(id)
      context.endpoint
    end)

    html = run_query(context.view)
    assert html =~ "Endpoint policy is temporarily unavailable. Retry the query."
    assert Process.alive?(context.view.pid)
  end

  test "Run and the endpoint API both apply endpoint-name routing rules", context do
    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, [
               %{
                 "match" => %{"endpoint_name" => context.endpoint.name},
                 "read_cluster" => "quarantine"
               }
             ])

    expect(ClickHouseAdaptor, :execute_query, 2, fn _, _, opts ->
      assert opts[:read_cluster] == "quarantine"
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert run_query(context.view) =~ "Ran query successfully"

    conn = get(build_conn(), ~p"/endpoints/query/#{context.endpoint.token}")
    assert json_response(conn, 200)
  end

  test "sandbox execution and SQL preview use fixed and parameter-backed endpoint labels",
       context do
    endpoint =
      insert(:endpoint,
        user: context.user,
        backend: context.backend,
        language: :ch_sql,
        query: "WITH src AS (SELECT 1 AS n) SELECT n FROM src",
        sandboxable: true,
        labels: "region=eu,project=@ref"
      )

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(context.user, context.backend, [
               %{
                 "match" => %{"region" => "eu", "project" => "example"},
                 "read_cluster" => "quarantine"
               }
             ])

    {:ok, view, _html} =
      build_conn()
      |> login_user(context.user)
      |> live_with_redirect(~p"/endpoints/#{endpoint.id}")

    for {ref, expected_class} <- [{"example", "quarantine"}, {"ordinary", nil}] do
      expect(ClickHouseAdaptor, :execute_query, fn _, _, opts ->
        assert opts[:read_cluster] == expected_class
        {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
      end)

      html =
        render_hook(view, "run-query", %{
          "run" => %{
            "sandbox_query" => "SELECT n FROM src",
            "params" => %{"ref" => ref},
            "show_transformed" => "true"
          }
        })

      assert html =~ "Ran sandbox query successfully"
      assert has_element?(view, "h5", "Sandbox Query Results")
      assert html =~ "max_threads = 2" == (expected_class == "quarantine")
    end
  end

  test "unexpected atom errors use a safe generic message", context do
    expect(Endpoints, :run_query_string, fn _, _, _ -> {:error, :unexpected_internal_state} end)
    html = run_query(context.view)
    assert html =~ QueryErrorHelpers.generic_query_error_message()
    refute html =~ "unexpected_internal_state"
    assert Process.alive?(context.view.pid)
  end

  test "string validation errors retain their message", context do
    expect(Endpoints, :run_query_string, fn _, _, _ -> {:error, "Only SELECT queries allowed"} end)

    assert run_query(context.view) =~ "Only SELECT queries allowed"
    assert Process.alive?(context.view.pid)
  end

  test "structured query errors retain their public description", context do
    error = %QueryError{
      kind: :invalid_query,
      description: "Invalid query column",
      raw_error: %{},
      backend: Logflare.Backends.Adaptor.ClickHouseAdaptor
    }

    expect(Endpoints, :run_query_string, fn _, _, _ -> {:error, error} end)
    assert run_query(context.view) =~ "Invalid query column"
    assert Process.alive?(context.view.pid)
  end

  defp run_query(view),
    do: render_hook(view, "run-query", %{"run" => %{"query" => "SELECT 1"}})
end
