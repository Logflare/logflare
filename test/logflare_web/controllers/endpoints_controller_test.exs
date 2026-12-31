defmodule LogflareWeb.EndpointsControllerTest do
  use LogflareWeb.ConnCase, async: false

  alias GoogleApi.BigQuery.V2.Api.Jobs, as: BigQueryJobs
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryErrorNormalizer
  alias Logflare.Backends.Adaptor.PostgresAdaptor.PgRepo
  alias Logflare.Backends.Adaptor.PostgresAdaptor.SharedRepo
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Endpoints
  alias Logflare.Endpoints.Resolver
  alias Logflare.Endpoints.ResultsCache
  alias Logflare.Google.BigQuery.GenUtils
  alias Logflare.SingleTenant
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.SystemMetrics.AllLogsLogged
  alias LogflareWeb.QueryErrorHelpers

  setup do
    start_supervised!(AllLogsLogged)
    :ok
  end

  describe "query" do
    setup do
      source = build(:source, rules: [])
      user = insert(:user, sources: [source])
      _plan = insert(:plan, name: "Free")

      {:ok, user: user, source: source}
    end

    for version <- [nil, "1"], cache_duration <- [0, 60] do
      @version version
      @cache_duration cache_duration

      test "missing saved sources return HTTP 400 for version #{inspect(version)} with cache #{cache_duration}",
           %{conn: conn, user: user} do
        insert(:source, user: user, name: "reused_source")

        endpoint =
          insert(:endpoint,
            user: user,
            enable_auth: false,
            cache_duration_seconds: @cache_duration,
            query: "SELECT id FROM reused_source",
            source_mapping: %{"reused_source" => Ecto.UUID.generate()}
          )

        insert(:endpoint_version,
          endpoint: endpoint,
          version_number: 1,
          snapshot_overrides: %{"source_mapping" => endpoint.source_mapping}
        )

        reject(&Endpoints.run_cached_query/3)

        conn = if @version, do: put_req_header(conn, "lf-endpoint-version", @version), else: conn
        conn = get(conn, ~p"/endpoints/query/#{endpoint.token}")

        assert %{"error" => "can't find source reused_source"} = json_response(conn, 400)
        assert conn.halted
      end
    end

    for version <- [nil, "1"] do
      @unavailable_version version

      test "catalog outages return HTTP 503 for version #{inspect(version)}", %{
        conn: conn,
        user: user
      } do
        endpoint = insert(:endpoint, user: user, enable_auth: false, query: "SELECT 1")
        insert(:endpoint_version, endpoint: endpoint, version_number: 1)
        Cachex.clear!(Logflare.Sources.Catalog.Cache)

        stub(Sources, :list_source_catalog_by_user, fn _ ->
          raise DBConnection.ConnectionError, message: "primary unavailable"
        end)

        reject(&Endpoints.run_cached_query/3)

        conn =
          if @unavailable_version,
            do: put_req_header(conn, "lf-endpoint-version", @unavailable_version),
            else: conn

        conn = get(conn, ~p"/endpoints/query/#{endpoint.token}")

        assert %{"error" => _message} = json_response(conn, 503)
        assert get_resp_header(conn, "retry-after") == ["5"]
        assert conn.halted
      end
    end

    test "an ordinary request with a replaced result cache returns a retryable HTTP 503", %{
      conn: conn,
      user: user
    } do
      endpoint = insert(:endpoint, user: user, enable_auth: false, query: "SELECT 1")

      expect(Endpoints, :run_cached_query, fn _, _, opts ->
        assert is_nil(opts[:read_cluster])

        {:error,
         %{"status" => "CACHE_REPLACED", "message" => "Retry the request.", "code" => 503}}
      end)

      conn = get(conn, ~p"/endpoints/query/#{endpoint.token}")

      assert %{"code" => "CACHE_REPLACED", "error" => "Retry the request."} =
               json_response(conn, 503)

      assert get_resp_header(conn, "retry-after") == ["5"]
    end

    test "a ClickHouse consumer quoting policy error is returned to the caller", %{
      conn: conn,
      user: user
    } do
      reject(&ClickHouseAdaptor.execute_query/3)
      backend = insert(:backend, type: :clickhouse, user: user)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          enable_auth: false,
          sandboxable: true,
          query: "WITH rows AS (SELECT 'a' AS value) SELECT value FROM rows"
        )

      conn =
        get(conn, ~p"/endpoints/query/#{endpoint.token}", %{
          "sql" => ~S|SELECT value FROM rows WHERE value = 'a\\b'|
        })

      assert %{
               "error" =>
                 "String literals in sandboxed ClickHouse SQL cannot contain backslashes, NUL bytes, or consecutive apostrophes"
             } = json_response(conn, 200)
    end

    test "a saved endpoint in another language that resolves to BigQuery returns the reason", %{
      conn: conn,
      user: user
    } do
      reject(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 3)

      for language <- [:ch_sql, :pg_sql] do
        endpoint =
          insert(:endpoint,
            user: user,
            language: language,
            enable_auth: false,
            query: "select 1 as a"
          )

        response =
          conn
          |> recycle()
          |> get(~p"/endpoints/query/#{endpoint.token}")
          |> json_response(200)

        assert %{"error" => "Only BigQuery SQL can run on a BigQuery backend"} = response
      end
    end

    test "a referenced endpoint's lower-only settings return an actionable error", %{
      conn: conn,
      user: user
    } do
      reject(&ClickHouseAdaptor.execute_query/3)
      backend = insert(:backend, type: :clickhouse, user: user)

      upstream =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          name: "upstream_query",
          query: "SELECT 1 AS value"
        )

      downstream =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          enable_auth: true,
          query: "SELECT value FROM upstream_query"
        )

      assert {:ok, _} =
               Endpoints.update_query(
                 user,
                 upstream,
                 %{query: "SELECT 1 AS value SETTINGS max_threads = 2"},
                 user
               )

      conn =
        conn
        |> add_access_token(user, "query")
        |> get(~p"/api/endpoints/query/#{downstream.name}")

      assert %{
               "error" =>
                 "Lower-only ClickHouse settings are only supported in the outer SETTINGS clause. Remove them from any referenced endpoint or subquery."
             } = json_response(conn, 200)
    end

    test "GET query", %{conn: init_conn, user: user} do
      endpoint = insert(:endpoint, user: user, enable_auth: false)
      pid = self()

      expect(BigQueryJobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:error, TestUtils.gen_bq_error("failed_request")}
      end)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}")

      response =
        conn
        |> json_response(200)

      assert response["error"] == QueryErrorHelpers.generic_query_error_message()
      refute response["result"]
      refute conn.halted

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn conn, _proj_id, _opts ->
        send(pid, {:conn_adapter, conn.adapter})

        {:ok, TestUtils.gen_bq_response()}
      end)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}")

      TestUtils.retry_assert(fn ->
        assert_received {:conn_adapter,
                         {Tesla.Adapter.Finch, :call,
                          [[name: Logflare.FinchQuery, receive_timeout: _, request_timeout: _]]}}
      end)

      response =
        conn
        |> json_response(200)

      assert [
               %{
                 "event_message" => "some event message",
                 "id" => _id,
                 "timestamp" => _timestamp
               }
             ] = response["result"]

      refute response["error"]
      refute conn.halted

      reject(&BigQueryJobs.bigquery_jobs_query/3)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}")

      response =
        conn
        |> json_response(200)

      assert [
               %{
                 "event_message" => "some event message",
                 "id" => _id,
                 "timestamp" => _timestamp
               }
             ] = response["result"]

      refute response["error"]

      refute conn.halted
    end

    test "GET query with an access token by UUID and by name", %{conn: init_conn, user: user} do
      endpoint = insert(:endpoint, user: user, enable_auth: true)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      conn =
        init_conn
        |> add_access_token(user, "query")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      response =
        conn
        |> json_response(200)

      assert [
               %{
                 "event_message" => "some event message",
                 "id" => _id,
                 "timestamp" => _timestamp
               }
             ] = response["result"]

      refute response["error"]
      refute conn.halted

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      # should be able to query with endpoint name (deprecated path)
      conn =
        init_conn
        |> add_access_token(user, "query")
        |> get(~p"/api/endpoints/query/name/#{endpoint.name}")

      response =
        conn
        |> json_response(200)

      assert [
               %{
                 "event_message" => "some event message",
                 "id" => _id,
                 "timestamp" => _timestamp
               }
             ] = response["result"]

      refute response["error"]
      refute conn.halted

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      # should be able to query with endpoint name
      conn =
        init_conn
        |> add_access_token(user, "query")
        |> get(~p"/api/endpoints/query/#{endpoint.name}")

      response =
        conn
        |> json_response(200)

      assert [
               %{
                 "event_message" => "some event message",
                 "id" => _id,
                 "timestamp" => _timestamp
               }
             ] = response["result"]

      refute response["error"]
      refute conn.halted
    end

    test "endpoints with authentication need an access token", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, enable_auth: true)
      reject(&BigQueryJobs.bigquery_jobs_query/3)

      for path <- [
            ~p"/endpoints/query/#{endpoint.token}",
            ~p"/api/endpoints/query/#{endpoint.token}",
            ~p"/api/endpoints/query/#{endpoint.name}",
            ~p"/api/endpoints/query/name/#{endpoint.name}"
          ],
          {header, value} <- [
            {"x-api-key", user.api_key},
            {"authorization", "Bearer #{user.api_key}"}
          ] do
        assert conn
               |> put_req_header(header, value)
               |> get(path)
               |> json_response(401) == %{"error" => "Unauthorized"}
      end

      assert conn
             |> get(~p"/api/endpoints/query/#{endpoint.token}?api_key=#{user.api_key}")
             |> json_response(401) == %{"error" => "Unauthorized"}

      assert conn
             |> put_req_header("x-api-key", user.api_key)
             |> post(~p"/api/endpoints/query/#{endpoint.token}", %{})
             |> json_response(401) == %{"error" => "Unauthorized"}
    end

    test "endpoints without authentication are found by UUID, not by name, with an account key",
         %{
           conn: conn,
           user: user
         } do
      endpoint = insert(:endpoint, user: user, enable_auth: false)
      conn = put_req_header(conn, "x-api-key", user.api_key)

      expect(BigQueryJobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      assert %{"result" => [_]} =
               conn |> get(~p"/api/endpoints/query/#{endpoint.token}") |> json_response(200)

      for path <- [
            ~p"/api/endpoints/query/#{endpoint.name}",
            ~p"/api/endpoints/query/name/#{endpoint.name}"
          ] do
        assert conn |> get(path) |> json_response(401) == %{"error" => "Unauthorized"}
      end
    end

    test "single tenant installs can query with the account key", %{conn: conn, user: user} do
      stub(SingleTenant, :single_tenant?, fn -> true end)
      endpoint = insert(:endpoint, user: user, enable_auth: true)

      expect(BigQueryJobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      assert %{"result" => [_]} =
               conn
               |> put_req_header("x-api-key", user.api_key)
               |> get(~p"/api/endpoints/query/#{endpoint.name}")
               |> json_response(200)
    end

    test "a partner token can query a partner user's endpoint", %{conn: conn} do
      partner = insert(:partner)
      user = insert(:user, partner: partner)
      endpoint = insert(:endpoint, user: user, enable_auth: true)

      expect(BigQueryJobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      assert %{"result" => [_]} =
               conn
               |> add_partner_access_token(partner)
               |> put_req_header("x-lf-partner-user", user.token)
               |> get(~p"/api/endpoints/query/#{endpoint.token}")
               |> json_response(200)
    end

    test "GET query with an access token from a different account", %{conn: init_conn, user: user} do
      user2 = insert(:user)
      endpoint = insert(:endpoint, user: user, enable_auth: true)

      conn =
        init_conn
        |> add_access_token(user2, "query")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert conn
             |> json_response(401) == %{"error" => "Unauthorized"}

      assert conn.halted == true
    end

    # ticket: https://www.notion.so/supabase/bug-Logflare-endpoint-query-by-name-sometimes-mistakes-a-string-for-a-uuid-0034097613954fafab27ed608e287f70?pvs=4
    test "bug: query by name uuid pattern check", %{conn: init_conn, user: user} do
      for name <- [
            "logs.all.staging",
            "logs-all-staging"
          ] do
        GoogleApi.BigQuery.V2.Api.Jobs
        |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
          {:ok, TestUtils.gen_bq_response()}
        end)

        endpoint = insert(:endpoint, name: name, user: user, enable_auth: true)

        conn =
          init_conn
          |> add_access_token(user, "query")
          |> get(~p"/api/endpoints/query/#{endpoint.name}")

        response =
          conn
          |> json_response(200)

        assert [
                 %{
                   "event_message" => "some event message",
                   "id" => _id,
                   "timestamp" => _timestamp
                 }
               ] = response["result"]

        refute response["error"]
        refute conn.halted
      end
    end

    test "GET query explains unsupported sandboxed LQL aggregates", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: false,
          sandboxable: true,
          query:
            "WITH sample AS (SELECT CURRENT_TIMESTAMP() AS timestamp, 1 AS latency) SELECT latency FROM sample"
        )

      response =
        conn
        |> get(~p"/endpoints/query/#{endpoint.token}", %{
          "lql" => "c:count(*) c:avg(latency) c:group_by(t::minute)"
        })
        |> json_response(200)

      assert response["error"] == "Sandboxed SQL supports at most one chart rule"
      refute response["result"]
    end

    test "GET query with lql and multiple CTEs requires `FromRule`", %{
      conn: init_conn,
      user: user
    } do
      query = """
      WITH
        first_cte AS (SELECT 'a' as col1),
        second_cte AS (SELECT 'b' as col2),
        final_data AS (SELECT 'c' as col3)
      SELECT col3 FROM final_data
      """

      endpoint =
        insert(:endpoint, user: user, enable_auth: false, query: query, sandboxable: true)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}?lql=s:col3")

      response =
        conn
        |> json_response(200)

      assert response["error"] == LogflareWeb.QueryErrorHelpers.generic_query_error_message()

      refute response["result"]
    end

    test "GET query with lql `f:table` overrides CTE fallback", %{
      conn: init_conn,
      user: user
    } do
      query = """
      WITH
        first_cte AS (SELECT 'a' as col1),
        second_cte AS (SELECT 'b' as col2),
        final_data AS (SELECT 'c' as col3)
      SELECT col3 FROM final_data
      """

      endpoint =
        insert(:endpoint, user: user, enable_auth: false, query: query, sandboxable: true)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        # Verify the generated SQL queries from `second_cte` (not from `final_data`)
        assert opts[:body].query =~ "FROM second_cte"
        assert opts[:body].query =~ "col2"
        refute opts[:body].query =~ "FROM final_data"

        {:ok, TestUtils.gen_bq_response([%{"col2" => "b"}])}
      end)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}?lql=f:second_cte s:col2")

      response =
        conn
        |> json_response(200)

      assert [%{"col2" => "b"}] = response["result"]
      refute response["error"]
    end

    test "GET query with lql and single CTE uses that CTE", %{conn: init_conn, user: user} do
      query = """
      WITH my_data AS (SELECT 'test' as value)
      SELECT value FROM my_data
      """

      endpoint =
        insert(:endpoint, user: user, enable_auth: false, query: query, sandboxable: true)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        assert opts[:body].query =~ "my_data"
        {:ok, TestUtils.gen_bq_response([%{"value" => "test"}])}
      end)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}?lql=s:value")

      response =
        conn
        |> json_response(200)

      assert [%{"value" => "test"}] = response["result"]
      refute response["error"]
    end

    test "GET query with lql and single CTE with explicit `from:table`", %{
      conn: init_conn,
      user: user
    } do
      query = """
      WITH my_data AS (SELECT 'test' as value)
      SELECT value FROM my_data
      """

      endpoint =
        insert(:endpoint, user: user, enable_auth: false, query: query, sandboxable: true)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        assert opts[:body].query =~ "my_data"
        {:ok, TestUtils.gen_bq_response([%{"value" => "test"}])}
      end)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}?lql=from:my_data s:value")

      response =
        conn
        |> json_response(200)

      assert [%{"value" => "test"}] = response["result"]
      refute response["error"]
    end

    test "GET query with lql `f:invalid_cte` returns error", %{conn: init_conn, user: user} do
      query = """
      WITH
        first_cte AS (SELECT 'a' as col1),
        second_cte AS (SELECT 'b' as col2)
      SELECT col1 FROM first_cte
      """

      endpoint =
        insert(:endpoint, user: user, enable_auth: false, query: query, sandboxable: true)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}?lql=f:nonexistent s:col1")

      response =
        conn
        |> json_response(200)

      assert response["error"] == LogflareWeb.QueryErrorHelpers.generic_query_error_message()

      refute response["result"]
    end
  end

  describe "lf-endpoint-version" do
    setup context do
      insert(:plan, name: "Free")
      user = insert(:user)
      {_source, backend} = Logflare.DataCase.setup_clickhouse_test(user: user)

      assert {:ok, endpoint} =
               Endpoints.create_query(
                 user,
                 %{
                   name: "versioned-clickhouse-endpoint",
                   query:
                     "with data as (select 'historical' as versioned_value) select versioned_value from data",
                   backend_id: backend.id,
                   cache_duration_seconds: context[:cache_duration_seconds] || 0,
                   enable_auth: false,
                   sandboxable: true,
                   labels: "endpoint_version=caller"
                 },
                 user
               )

      assert {:ok, endpoint} =
               Endpoints.update_query(
                 user,
                 endpoint,
                 %{
                   query:
                     "with data as (select 'current' as versioned_value) select versioned_value from data",
                   sandboxable: true
                 },
                 user
               )

      {:ok, user: user, endpoint: endpoint}
    end

    for cache_duration <- [0, 60] do
      @tag cache_duration_seconds: cache_duration
      test "version-pinned requests apply current limits with cache duration #{cache_duration}",
           %{
             conn: conn,
             endpoint: endpoint
           } do
        admin = insert(:user, admin: true)

        assert {:ok, _} =
                 Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, %{
                   "max_execution_time" => 5
                 })

        Logflare.ContextCache.bust_keys([{Endpoints, endpoint.id}])

        expect(ClickHouseAdaptor, :execute_query, fn backend, query_args, opts ->
          assert opts[:enforced_clickhouse_settings]["max_execution_time"] == 5
          assert {:ok, sql} = ClickHouseAdaptor.prepare_query(backend, elem(query_args, 0), opts)
          assert sql =~ "'historical'"
          assert sql =~ "max_execution_time = 5"

          {:ok,
           QueryResult.new([%{"versioned_value" => "historical"}], %{total_bytes_processed: 0})}
        end)

        response =
          conn
          |> put_req_header("lf-endpoint-version", "1")
          |> get(~p"/endpoints/query/#{endpoint.token}")
          |> json_response(200)

        assert response["result"] == [%{"versioned_value" => "historical"}]
      end
    end

    test "runs the requested endpoint version", %{
      conn: init_conn,
      endpoint: endpoint,
      user: user
    } do
      conn =
        init_conn
        |> put_req_header("lf-endpoint-version", "1")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert %{"result" => [%{"versioned_value" => "historical"}]} = json_response(conn, 200)

      conn =
        init_conn
        |> add_access_token(user, "query")
        |> put_req_header("lf-endpoint-version", "1")
        |> get(~p"/api/endpoints/query/#{endpoint.name}")

      assert %{"result" => [%{"versioned_value" => "historical"}]} = json_response(conn, 200)

      conn =
        init_conn
        |> add_access_token(user, "query")
        |> put_req_header("lf-endpoint-version", "1")
        |> post(~p"/api/endpoints/query/#{endpoint.name}", %{})

      assert %{"result" => [%{"versioned_value" => "historical"}]} = json_response(conn, 200)
    end

    @tag cache_duration_seconds: 60
    test "current sandboxing controls cached overrides for a sandboxable historical version", %{
      conn: init_conn,
      endpoint: endpoint,
      user: user
    } do
      assert {:ok, %{sandboxable: true} = versioned} =
               Endpoints.get_endpoint_query_at_version(endpoint, 1)

      conn =
        init_conn
        |> add_access_token(user, "query")
        |> put_req_header("content-type", "application/json")
        |> put_req_header("lf-endpoint-version", "1")

      path = ~p"/api/endpoints/query/#{endpoint.name}"
      params = %{"sql" => "SELECT 'override' AS versioned_value"}
      body = Jason.encode!(params)

      cache_pid =
        start_supervised!(
          {Endpoints.ResultsCache,
           {versioned, Map.put(params, "token_or_name", endpoint.name), []}}
        )

      response = get(conn, path, body)

      assert %{"result" => [%{"versioned_value" => "override"}]} = json_response(response, 200)

      reject(&ClickHouseAdaptor.execute_query/3)

      assert %{"result" => [%{"versioned_value" => "override"}]} =
               conn |> get(path, body) |> json_response(200)

      assert {:ok, endpoint} =
               Endpoints.update_query(user, endpoint, %{sandboxable: false}, user)

      Logflare.ContextCache.bust_keys([{Endpoints, endpoint.id}])

      assert {:ok, %{rows: [%{"versioned_value" => "override"}]}} =
               Endpoints.ResultsCache.query(cache_pid)

      assert %{"error" => "SQL and LQL overrides are disabled for this endpoint"} =
               conn |> get(path, body) |> json_response(400)
    end

    test "returns version not found for a missing version", %{
      conn: init_conn,
      endpoint: endpoint
    } do
      conn =
        init_conn
        |> put_req_header("lf-endpoint-version", "99")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert %{"error" => "version not found"} = json_response(conn, 404)

      conn =
        init_conn
        |> put_req_header("lf-endpoint-version", "2147483648")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert %{"error" => "version not found"} = json_response(conn, 404)
    end

    test "returns a client error for an invalid version", %{
      conn: init_conn,
      endpoint: endpoint
    } do
      for version <- ["latest", "0", "-1"] do
        conn =
          init_conn
          |> put_req_header("lf-endpoint-version", version)
          |> get(~p"/endpoints/query/#{endpoint.token}")

        assert %{"error" => "invalid lf-endpoint-version"} = json_response(conn, 400)
      end
    end

    test "adds the requested endpoint version to query telemetry labels", %{
      conn: init_conn,
      endpoint: endpoint,
      user: user
    } do
      test_pid = self()
      handler_id = "test-endpoint-version-label-#{inspect(self())}"

      :telemetry.attach(
        handler_id,
        [:logflare, :endpoints, :query],
        fn _event, _measurements, metadata, _config ->
          send(test_pid, {:endpoint_query_metadata, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      conn =
        init_conn
        |> add_access_token(user, "query")
        |> put_req_header("content-type", "application/json")
        |> put_req_header("lf-endpoint-version", "1")
        |> get(~p"/api/endpoints/query/#{endpoint.name}")

      assert [_] = json_response(conn, 200)["result"]
      assert conn.halted == false

      assert_received {:endpoint_query_metadata,
                       %{
                         "endpoint_id" => _endpoint_id,
                         "endpoint_version" => "1"
                       }}
    end
  end

  describe "bigquery with labels" do
    setup do
      _plan = insert(:plan, name: "Free")
      user = insert(:user)
      source = build(:source, user: user)
      {:ok, user: user, source: source}
    end

    test "reference params in label, my_label=@my_param", %{
      conn: conn,
      user: user
    } do
      pid = self()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> stub(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, opts[:body].labels)
        {:ok, TestUtils.gen_bq_response()}
      end)

      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: true,
          sandboxable: true,
          query: "with a as (select 1 as b) select b from a",
          labels: ",my_label=@my_param,other_value,my=value,"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> put_req_header("content-type", "application/json")
        |> put_req_header("lf-endpoint-labels", "other_value=1234,omit=334")
        |> get(
          ~p"/api/endpoints/query/#{endpoint.name}?#{%{"other_value" => 1234, "omit" => 333, "my_param" => "my_value", "sql" => "select 2"}}"
        )

      assert [_] = json_response(conn, 200)["result"]
      assert conn.halted == false
      assert_received labels

      assert labels == %{
               "my_label" => "my_value",
               "other_value" => "1234",
               "endpoint_id" => GenUtils.format_value(endpoint.id),
               "logflare_account" => GenUtils.format_value(user.id),
               "logflare_plan" => "free",
               "managed_by" => "logflare",
               "my" => "value"
             }
    end
  end

  describe "sandboxed query" do
    setup do
      _plan = insert(:plan, name: "Free")
      user = insert(:user)
      source = build(:source, user: user)
      {:ok, user: user, source: source}
    end

    test "params in GET body", %{conn: conn, user: user} do
      pid = self()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> stub(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:sql, opts[:body].query})

        {:ok, TestUtils.gen_bq_response()}
      end)

      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: true,
          sandboxable: true,
          query: "with a as (select 1 as b) select b from a"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> put_req_header("content-type", "application/json")
        |> get(~p"/api/endpoints/query/#{endpoint.name}", Jason.encode!(%{sql: "select 2"}))

      assert [%{"event_message" => "some event message"}] = json_response(conn, 200)["result"]
      assert conn.halted == false
      assert_received {:sql, sql}
      assert String.downcase(sql) =~ "select 2"
    end

    test "params in POST body", %{conn: conn, user: user} do
      pid = self()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> stub(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:sql, opts[:body].query})

        {:ok, TestUtils.gen_bq_response()}
      end)

      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: true,
          sandboxable: true,
          query: "with a as (select 1 as b) select b from a"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> post(~p"/api/endpoints/query/#{endpoint.name}", %{sql: "select 2"})

      assert [%{"event_message" => "some event message"}] = json_response(conn, 200)["result"]
      assert conn.halted == false
      assert_received {:sql, sql}
      assert String.downcase(sql) =~ "select 2"
    end

    test "ClickHouse rejects out-of-scope relations and IN operands before execution", %{
      conn: conn,
      user: user
    } do
      reject(&ClickHouseAdaptor.execute_query/3)

      backend = insert(:backend, type: :clickhouse, user: user)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          enable_auth: true,
          sandboxable: true,
          query: "with a as (select 1 as b) select b from a"
        )

      conn = add_access_token(conn, user, "query")

      for {sql, error_prefix} <- [
            {"SELECT b FROM unpublished", ~s(Table "unpublished" does not exist.)},
            {"SELECT a.b FROM a CROSS JOIN unpublished", ~s(Table "unpublished" does not exist.)},
            {"SELECT b FROM a WHERE b IN (unpublished)", ~s(Table "unpublished" does not exist.)},
            {"SELECT b FROM a WHERE in(b, unpublished)", ~s(Table "unpublished" does not exist.)},
            {"SELECT b FROM a WHERE b IN (1, a)",
             "Unsupported right operand for sandboxed ClickHouse IN"}
          ] do
        response = get(conn, ~p"/api/endpoints/query/#{endpoint.name}", %{sql: sql})
        assert %{"error" => error} = json_response(response, 200)
        assert String.starts_with?(error, error_prefix)
        refute json_response(response, 200)["result"]
      end
    end

    test "unsupported ClickHouse settings return the sandbox validation message", %{
      conn: conn,
      user: user
    } do
      reject(&ClickHouseAdaptor.execute_query/3)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: insert(:backend, type: :clickhouse, user: user),
          language: :ch_sql,
          enable_auth: true,
          sandboxable: true,
          query: "WITH a AS (SELECT 1 AS b) SELECT b FROM a"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> get(~p"/api/endpoints/query/#{endpoint.name}", %{
          sql: "SELECT b FROM a SETTINGS max_threads = 1"
        })

      assert %{"error" => "ClickHouse setting max_threads is not supported in sandboxed SQL"} =
               json_response(conn, 200)
    end

    test "sql that fails to parse returns the parser error", %{conn: conn, user: user} do
      reject(&ClickHouseAdaptor.execute_query/3)

      backend = insert(:backend, type: :clickhouse, user: user)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          enable_auth: true,
          sandboxable: true,
          query: "with a as (select 1 as b) select b from a"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> get(~p"/api/endpoints/query/#{endpoint.name}", %{sql: "select b from"})

      assert json_response(conn, 200)["error"] =~ "sql parser error: "
      refute json_response(conn, 200)["result"]
    end

    test "ClickHouse user errors return the sanitized ClickHouse message", %{
      conn: conn,
      user: user
    } do
      backend = insert(:backend, type: :clickhouse, user: user)

      expect(ClickHouseAdaptor, :execute_query, fn _backend, _query, _opts ->
        {:error,
         QueryErrorNormalizer.normalize(%Ch.Error{
           code: 215,
           message:
             "Code: 215. DB::Exception: Column 'b' is not under aggregate function and not in GROUP BY keys. In query WITH a AS (SELECT 1 AS b FROM otel_logs_abc123def) SELECT b, count() FROM a. (NOT_AN_AGGREGATE) (version 26.2.19.43 (official build))"
         })}
      end)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          enable_auth: true,
          sandboxable: true,
          query: "with a as (select 1 as b) select b from a"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> get(~p"/api/endpoints/query/#{endpoint.name}", %{sql: "select b, count() from a"})

      assert json_response(conn, 200)["error"] ==
               "Column 'b' is not under aggregate function and not in GROUP BY keys. (NOT_AN_AGGREGATE)"

      refute json_response(conn, 200)["result"]
    end

    test "LQL params in GET query string", %{conn: conn, user: user} do
      pid = self()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> stub(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:sql, opts[:body].query})

        {:ok, TestUtils.gen_bq_response()}
      end)

      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: true,
          sandboxable: true,
          query:
            "with errors as (select 'test error' as err, 123 as code) select err, code from errors"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> get(~p"/api/endpoints/query/#{endpoint.name}?lql=s:err")

      response = json_response(conn, 200)

      assert [%{"event_message" => "some event message"}] = response["result"]
      assert conn.halted == false
      assert_received {:sql, sql}
      # Should contain the LQL-generated SQL selecting from the CTE
      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "err"
    end

    test "LQL params in POST body", %{conn: conn, user: user} do
      pid = self()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> stub(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:sql, opts[:body].query})

        {:ok, TestUtils.gen_bq_response()}
      end)

      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: true,
          sandboxable: true,
          query:
            "with filtered_data as (select 1 as id, 20 as value union all select 2 as id, 30 as value) select id, value from filtered_data"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> post(~p"/api/endpoints/query/#{endpoint.name}", %{lql: "s:id s:value"})

      assert [%{"event_message" => "some event message"}] = json_response(conn, 200)["result"]
      assert conn.halted == false
      assert_received {:sql, sql}
      assert String.downcase(sql) =~ "select"
      assert String.downcase(sql) =~ "id"
      assert String.downcase(sql) =~ "value"
    end

    test "LQL chart aggregation", %{conn: conn, user: user} do
      pid = self()

      GoogleApi.BigQuery.V2.Api.Jobs
      |> stub(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:sql, opts[:body].query})

        {:ok, TestUtils.gen_bq_response()}
      end)

      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: true,
          sandboxable: true,
          query:
            "with logs as (select current_timestamp() as timestamp, 100 as count) select timestamp, count from logs"
        )

      conn =
        conn
        |> add_access_token(user, "query")
        |> post(~p"/api/endpoints/query/#{endpoint.name}", %{
          lql: "c:count(*) c:group_by(t::minute)"
        })

      response = json_response(conn, 200)

      assert [%{"event_message" => "some event message"}] = response["result"]
      assert conn.halted == false
      assert_received {:sql, sql}
      # Should contain GROUP BY and aggregation
      assert String.downcase(sql) =~ "group by"
      assert String.downcase(sql) =~ "count"
      assert String.downcase(sql) =~ "timestamp"
    end
  end

  describe "single tenant endpoint query" do
    setup :set_mimic_global

    TestUtils.setup_single_tenant(seed_user: true)

    setup do
      user = SingleTenant.get_default_user()
      {:ok, user: user}
    end

    test "single tenant endpoint GET", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, enable_auth: true)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> stub(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response()}
      end)

      conn =
        conn
        |> add_access_token(user, "query")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert [%{"event_message" => "some event message"}] = json_response(conn, 200)["result"]
      assert conn.halted == false
    end
  end

  describe "single tenant ui" do
    TestUtils.setup_single_tenant(seed_user: true)

    test "can view endpoints page", %{conn: conn} do
      conn = get(conn, ~p"/endpoints")

      assert redirected_to(conn) =~ ~p"/auth/login/single_tenant"

      conn =
        conn
        |> recycle()
        |> get(~p"/auth/login/single_tenant")

      assert redirected_to(conn) == ~p"/endpoints"
    end

    test "can make new endpoint", %{conn: conn} do
      conn = get(conn, ~p"/endpoints/new")
      assert redirected_to(conn) =~ ~p"/auth/login/single_tenant"

      conn =
        conn
        |> recycle()
        |> get(~p"/auth/login/single_tenant")

      assert redirected_to(conn) == ~p"/endpoints/new"
    end
  end

  describe "single tenant supabase mode" do
    # TODO: fix the flakyness of these tests and remove the skip tag
    @describetag :skip
    TestUtils.setup_single_tenant(
      seed_user: true,
      supabase_mode: true,
      backend_type: :postgres,
      pg_schema: "my_schema",
      seed_backend: true
    )

    setup do
      SingleTenant.create_supabase_sources()
      SingleTenant.create_supabase_endpoints()
      SingleTenant.ensure_supabase_sources_started()
      user = SingleTenant.get_default_user()

      # Wait for PostgresAdaptor to finish creating all tables asynchronously.
      # The adaptor GenServer creates tables in init/1, which races with test execution.
      backend = Backends.get_default_backend(user)

      for source <- Sources.list_sources_by_user(user) do
        table = PgRepo.table_name(source)
        schema = backend.config.schema || "public"

        TestUtils.retry_assert([duration: 5_000, sleep: 100], fn ->
          result =
            SharedRepo.with_repo(backend, fn ->
              SharedRepo.query(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2",
                [schema, table]
              )
            end)

          assert {:ok, %{num_rows: 1}} = result
        end)
      end

      %{user: user}
    end

    test "GET a basic sandboxed query", %{conn: conn, user: user} do
      conn =
        conn
        |> add_access_token(user, "query")
        |> get(~p"/endpoints/query/logs.all?#{%{sql: ~s(select 'hello' as world)}}")

      assert [%{"world" => "hello"}] = json_response(conn, 200)["result"]
      assert conn.halted == false
    end

    test "GET a basic sandboxed query with from table", %{conn: initial_conn, user: user} do
      for source <- Logflare.Repo.all(Source) do
        source = Sources.preload_defaults(source)

        Backends.ingest_logs(
          [%{"event_message" => "some message", "project" => "default"}],
          source
        )
      end

      params = %{
        iso_timestamp_start:
          DateTime.utc_now() |> DateTime.add(-3, :day) |> DateTime.to_iso8601(),
        project: "default",
        project_tier: "ENTERPRISE",
        sql: "select  timestamp,  event_message, metadata from edge_logs"
      }

      {conn, timestamp} =
        TestUtils.retry_assert(fn ->
          conn =
            initial_conn
            |> add_access_token(user, "query")
            |> get(~p"/endpoints/query/logs.all?#{params}")

          assert [%{"event_message" => "some message", "timestamp" => timestamp}] =
                   json_response(conn, 200)["result"]

          {conn, timestamp}
        end)

      # render as unix microsecond
      assert inspect(timestamp) |> String.length() == 16
      assert conn.halted == false

      # test a logs ui query
      params = %{
        iso_timestamp_start:
          DateTime.utc_now() |> DateTime.add(-3, :day) |> DateTime.to_iso8601(),
        project: "default",
        project_tier: "ENTERPRISE",
        sql:
          "select id, timestamp, event_message, request.method, request.path, response.status_code from edge_logs cross join unnest(metadata) as m cross join unnest(m.request) as request cross join unnest(m.response) as response limit 100 "
      }

      conn =
        initial_conn
        |> add_access_token(user, "query")
        |> get(~p"/endpoints/query/logs.all?#{params}")

      assert [%{"event_message" => "some message", "id" => log_id}] =
               json_response(conn, 200)["result"]

      assert conn.halted == false

      # different project filter
      params = %{
        iso_timestamp_start:
          DateTime.utc_now() |> DateTime.add(-3, :day) |> DateTime.to_iso8601(),
        project: "other",
        project_tier: "ENTERPRISE",
        sql:
          "select id, timestamp, event_message, request.method, request.path, response.status_code from edge_logs cross join unnest(metadata) as m cross join unnest(m.request) as request cross join unnest(m.response) as response limit 100 "
      }

      conn =
        initial_conn
        |> add_access_token(user, "query")
        |> get(~p"/endpoints/query/logs.all?#{params}")

      assert [] = json_response(conn, 200)["result"]
      assert conn.halted == false

      # log chart sql
      params = %{
        iso_timestamp_start:
          DateTime.utc_now() |> DateTime.add(-3, :day) |> DateTime.to_iso8601(),
        project: "default",
        project_tier: "ENTERPRISE",
        sql:
          "\nSELECT\n-- event-chart\n  timestamp_trunc(t.timestamp, minute) as timestamp,\n  count(t.timestamp) as count\nFROM\n  edge_logs t\n  cross join unnest(t.metadata) as metadata \n  cross join unnest(metadata.request) as request \n  cross join unnest(metadata.response) as response\n  where t.timestamp > '2023-08-05T09:00:00.000Z'\nGROUP BY\ntimestamp\nORDER BY\n  timestamp ASC\n"
      }

      conn =
        initial_conn
        |> add_access_token(user, "query")
        |> get(~p"/endpoints/query/logs.all?#{params}")

      assert [%{"count" => 1}] = json_response(conn, 200)["result"]
      assert conn.halted == false

      # log chart sql
      params = %{
        iso_timestamp_start:
          DateTime.utc_now() |> DateTime.add(-3, :day) |> DateTime.to_iso8601(),
        project: "default",
        project_tier: "ENTERPRISE",
        sql:
          "select id, timestamp, event_message, metadata from edge_logs where id = '#{log_id}' limit 1"
      }

      conn =
        initial_conn
        |> add_access_token(user, "query")
        |> get(~p"/endpoints/query/logs.all?#{params}")

      assert [%{"event_message" => "some message", "id" => ^log_id}] =
               json_response(conn, 200)["result"]

      assert conn.halted == false
    end
  end

  describe "PII redaction" do
    setup do
      _plan = insert(:plan, name: "Free")
      user = insert(:user)
      {:ok, user: user}
    end

    test "redacts IP addresses when redact_pii is enabled", %{conn: init_conn, user: user} do
      endpoint = insert(:endpoint, user: user, enable_auth: false, redact_pii: true)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        bq_response =
          TestUtils.gen_bq_response([
            %{"ip_address" => "192.168.1.1", "event_message" => "User 10.0.0.1 connected"}
          ])

        {:ok, bq_response}
      end)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}")

      response =
        conn
        |> json_response(200)

      assert [
               %{
                 "ip_address" => "REDACTED",
                 "event_message" => "User REDACTED connected"
               }
             ] = response["result"]

      refute response["error"]
      refute conn.halted
    end

    test "redacts IP addresses when header is set", %{conn: init_conn, user: user} do
      endpoint = insert(:endpoint, user: user, enable_auth: false, redact_pii: false)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        bq_response =
          TestUtils.gen_bq_response([
            %{"ip_address" => "192.168.1.1", "event_message" => "User 10.0.0.1 connected ::1"}
          ])

        {:ok, bq_response}
      end)

      conn =
        init_conn
        |> put_req_header("lf-endpoint-redact-pii", "true")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      response =
        conn
        |> json_response(200)

      assert [
               %{
                 "ip_address" => "REDACTED",
                 "event_message" => "User REDACTED connected REDACTED"
               }
             ] = response["result"]

      refute response["error"]
      refute conn.halted
    end

    test "keeps the endpoint setting for other header values", %{conn: conn, user: user} do
      endpoint = insert(:endpoint, user: user, enable_auth: false, redact_pii: true)
      stub_ip_rows()

      for value <- ["false", "FALSE", "", "no"] do
        assert query_ips(conn, endpoint, [{"lf-endpoint-redact-pii", value}]) == ["REDACTED"]
      end

      endpoint = insert(:endpoint, user: user, enable_auth: false, redact_pii: false)
      assert query_ips(conn, endpoint, [{"lf-endpoint-redact-pii", "false"}]) == ["192.168.1.1"]
      assert query_ips(conn, endpoint, [{"lf-endpoint-redact-pii", "TRUE"}]) == ["REDACTED"]
    end

    test "caches redacted and unredacted results separately", %{conn: conn, user: user} do
      endpoint =
        insert(:endpoint,
          user: user,
          enable_auth: false,
          redact_pii: false,
          cache_duration_seconds: 60
        )

      on_exit(fn ->
        for pid <- Resolver.list_caches(endpoint, :all_versions), do: ResultsCache.invalidate(pid)
      end)

      header = [{"lf-endpoint-redact-pii", "true"}]
      stub_ip_rows()

      assert query_ips(conn, endpoint, []) == ["192.168.1.1"]
      assert query_ips(conn, endpoint, header) == ["REDACTED"]
      assert query_ips(conn, endpoint, []) == ["192.168.1.1"]
      assert query_ips(conn, endpoint, header) == ["REDACTED"]
      assert length(Resolver.list_caches(endpoint)) == 2
      assert_received :queried
      assert_received :queried
      refute_received :queried
    end

    for {saved, current} <- [{false, true}, {true, false}], cache_duration <- [0, 60] do
      @saved saved
      @current current
      @cache_duration cache_duration
      test "a version saved with redact_pii #{saved} is redacted when the current setting is #{current}, cache #{cache_duration}",
           %{conn: conn, user: user} do
        attrs = %{
          name: "versioned-redaction",
          query: "select 'a' as ip",
          language: :bq_sql,
          enable_auth: false,
          cache_duration_seconds: @cache_duration,
          redact_pii: @saved
        }

        {:ok, endpoint} = Endpoints.create_query(user, attrs, user)
        {:ok, endpoint} = Endpoints.update_query(user, endpoint, %{redact_pii: @current}, user)

        on_exit(fn ->
          for pid <- Resolver.list_caches(endpoint, :all_versions),
              do: ResultsCache.invalidate(pid)
        end)

        stub_ip_rows()
        assert query_ips(conn, endpoint, [{"lf-endpoint-version", "1"}]) == ["REDACTED"]
      end
    end

    test "does not redact IP addresses when redact_pii is disabled", %{
      conn: init_conn,
      user: user
    } do
      endpoint = insert(:endpoint, user: user, enable_auth: false, redact_pii: false)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        bq_response =
          TestUtils.gen_bq_response([
            %{"ip_address" => "192.168.1.1", "message" => "User 10.0.0.1 connected"}
          ])

        {:ok, bq_response}
      end)

      conn =
        init_conn
        |> get(~p"/endpoints/query/#{endpoint.token}")

      response =
        conn
        |> json_response(200)

      assert [
               %{
                 "ip_address" => "192.168.1.1",
                 "message" => "User 10.0.0.1 connected"
               }
             ] = response["result"]

      refute response["error"]
      refute conn.halted
    end

    defp stub_ip_rows do
      pid = self()

      stub(BigQueryJobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        send(pid, :queried)
        {:ok, TestUtils.gen_bq_response([%{"ip" => "192.168.1.1"}])}
      end)
    end

    defp query_ips(conn, endpoint, headers) do
      headers
      |> Enum.reduce(conn, fn {name, value}, conn -> put_req_header(conn, name, value) end)
      |> get(~p"/endpoints/query/#{endpoint.token}")
      |> json_response(200)
      |> Map.fetch!("result")
      |> Enum.map(& &1["ip"])
    end
  end

  describe "dynamic BigQuery reservation" do
    setup do
      _plan = insert(:plan, name: "Free")
      user = insert(:user)
      {:ok, user: user}
    end

    test "passes reservation header to BigQuery when enable_dynamic_reservation is true", %{
      conn: init_conn,
      user: user
    } do
      pid = self()
      reservation = "projects/my-project/locations/us/reservations/my-reservation"

      endpoint =
        insert(:endpoint, user: user, enable_auth: false, enable_dynamic_reservation: true)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:reservation, opts[:body].reservation})
        {:ok, TestUtils.gen_bq_response()}
      end)

      conn =
        init_conn
        |> put_req_header("lf-endpoint-bigquery-reservation", reservation)
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert json_response(conn, 200)
      refute conn.halted

      assert_received {:reservation, ^reservation}
    end

    test "ignores reservation header when enable_dynamic_reservation is false", %{
      conn: init_conn,
      user: user
    } do
      pid = self()
      reservation = "projects/my-project/locations/us/reservations/my-reservation"

      endpoint =
        insert(:endpoint, user: user, enable_auth: false, enable_dynamic_reservation: false)

      GoogleApi.BigQuery.V2.Api.Jobs
      |> expect(:bigquery_jobs_query, fn _conn, _proj_id, opts ->
        send(pid, {:reservation, opts[:body].reservation})
        {:ok, TestUtils.gen_bq_response()}
      end)

      conn =
        init_conn
        |> put_req_header("lf-endpoint-bigquery-reservation", reservation)
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert json_response(conn, 200)
      refute conn.halted

      assert_received {:reservation, nil}
    end
  end

  describe "read cluster header" do
    setup do
      _plan = insert(:plan, name: "Free")
      user = insert(:user)

      backend =
        insert(:backend,
          type: :clickhouse,
          user: user,
          config: %{
            url: "http://localhost:8123",
            database: "logflare_test",
            username: "logflare",
            password: "logflare",
            port: 8123,
            read_only_urls: %{
              "api" => "http://api-read.local:8123",
              "dashboard_logs" => "http://logs-read.local:8123"
            },
            default_read_cluster: "dashboard_logs"
          }
        )

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          query: "select 1 as test",
          enable_auth: false
        )

      {:ok, user: user, backend: backend, endpoint: endpoint}
    end

    test "routes by the complete value of an endpoint label supplied in the header", %{
      conn: conn,
      user: user,
      backend: backend
    } do
      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :ch_sql,
          query: "select 1 as test",
          enable_auth: false,
          labels: "project"
        )

      assert {:ok, _} =
               Backends.configure_read_cluster_overrides(user, backend, [
                 %{"match" => %{"project" => "example=v2"}, "read_cluster" => "api"}
               ])

      pid = self()

      expect(Ch, :query, fn pool, _statement, _params, _opts ->
        send(pid, {:queried_pool, pool})
        {:ok, %Ch.Result{rows: [], columns: [], num_rows: 0, headers: []}}
      end)

      conn =
        conn
        |> put_req_header("lf-endpoint-labels", "project=example=v2")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert json_response(conn, 200)
      refute conn.halted

      assert_received {:queried_pool, pool}
      assert pool == ConnectionManager.get_pool_pid(backend, "api")
    end

    test "queries the read cluster named by the header", %{
      conn: init_conn,
      backend: backend,
      endpoint: endpoint
    } do
      pid = self()

      expect(Ch, :query, fn pool, _statement, _params, _opts ->
        send(pid, {:queried_pool, pool})
        {:ok, %Ch.Result{rows: [], columns: [], num_rows: 0, headers: []}}
      end)

      conn =
        init_conn
        |> put_req_header("lf-endpoint-clickhouse-read-cluster-label", "api")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert json_response(conn, 200)
      refute conn.halted

      assert_received {:queried_pool, pool}
      assert pool == ConnectionManager.get_pool_pid(backend, "api")
      assert ConnectionManager.read_host(backend, "api") == "api-read.local"
    end

    test "queries the default read cluster when the header is absent", %{
      conn: init_conn,
      backend: backend,
      endpoint: endpoint
    } do
      pid = self()

      expect(Ch, :query, fn pool, _statement, _params, _opts ->
        send(pid, {:queried_pool, pool})
        {:ok, %Ch.Result{rows: [], columns: [], num_rows: 0, headers: []}}
      end)

      conn = get(init_conn, ~p"/endpoints/query/#{endpoint.token}")

      assert json_response(conn, 200)
      refute conn.halted

      assert_received {:queried_pool, pool}
      assert pool == ConnectionManager.get_pool_pid(backend, "dashboard_logs")
      assert ConnectionManager.read_host(backend, "dashboard_logs") == "logs-read.local"
    end

    test "falls back to the default read cluster when the header names an unknown label", %{
      conn: init_conn,
      backend: backend,
      endpoint: endpoint
    } do
      pid = self()

      expect(Ch, :query, fn pool, _statement, _params, _opts ->
        send(pid, {:queried_pool, pool})
        {:ok, %Ch.Result{rows: [], columns: [], num_rows: 0, headers: []}}
      end)

      conn =
        init_conn
        |> put_req_header("lf-endpoint-clickhouse-read-cluster-label", "nope")
        |> get(~p"/endpoints/query/#{endpoint.token}")

      assert json_response(conn, 200)

      assert_received {:queried_pool, pool}
      assert pool == ConnectionManager.get_pool_pid(backend, "dashboard_logs")
    end
  end
end
