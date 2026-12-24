defmodule Logflare.EndpointsTest do
  use Logflare.DataCase

  import ExUnit.CaptureLog
  import Logflare.ClickHouseMappedEvents, only: [build_mapped_log_event: 1]

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.QueryErrorNormalizer
  alias Logflare.Backends.Adaptor.PostgresAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.QueryError
  alias Logflare.Endpoints
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.Endpoints.ResultsCache
  alias Logflare.QueryContext
  alias Logflare.SingleTenant
  alias Logflare.Sources.Catalog
  alias PaperTrail.Version

  @endpoint_query_attrs %{
    name: "history-endpoint",
    query: "select current_date() as date",
    language: :bq_sql
  }

  setup do
    insert(:plan)
    :ok
  end

  test "list_endpoints_by" do
    %{id: id, name: name} = insert(:endpoint)
    assert [%{id: ^id}] = Endpoints.list_endpoints_by(name: name)
  end

  test "list_endpoints_by_user_access" do
    user = insert(:user)
    team_user = insert(:team_user, email: user.email)

    %EndpointQuery{id: endpoint_id} = insert(:endpoint, user: user)
    %EndpointQuery{id: other_endpoint_id} = insert(:endpoint, user: team_user.team.user)
    %EndpointQuery{id: forbidden_endpoint_id} = insert(:endpoint, user: build(:user))

    endpoint_ids =
      Endpoints.list_endpoints_by_user_access(user)
      |> Enum.map(& &1.id)

    assert endpoint_id in endpoint_ids
    assert other_endpoint_id in endpoint_ids
    refute forbidden_endpoint_id in endpoint_ids
  end

  test "get_endpoint_query_by_user_access/2" do
    owner = insert(:user)
    team_user = insert(:team_user, email: owner.email)
    %EndpointQuery{id: endpoint_id} = insert(:endpoint, user: owner)
    %EndpointQuery{id: other_endpoint_id} = insert(:endpoint, user: team_user.team.user)
    %EndpointQuery{id: forbidden_endpoint_id} = insert(:endpoint, user: build(:user))

    assert %EndpointQuery{id: ^endpoint_id} =
             Endpoints.get_endpoint_query_by_user_access(owner, endpoint_id)

    assert %EndpointQuery{id: ^endpoint_id} =
             Endpoints.get_endpoint_query_by_user_access(team_user, endpoint_id)

    assert %EndpointQuery{id: ^other_endpoint_id} =
             Endpoints.get_endpoint_query_by_user_access(team_user, other_endpoint_id)

    assert nil == Endpoints.get_endpoint_query_by_user_access(owner, forbidden_endpoint_id)
    assert nil == Endpoints.get_endpoint_query_by_user_access(team_user, forbidden_endpoint_id)
  end

  test "get_endpoint_query/1 retrieves endpoint" do
    %{id: id} = insert(:endpoint)
    assert %EndpointQuery{id: ^id} = Endpoints.get_endpoint_query(id)
  end

  test "get_by/1" do
    endpoint = insert(:endpoint, name: "some endpoint")
    assert endpoint.id == Endpoints.get_by(name: "some endpoint").id
  end

  describe "enforced ClickHouse endpoint settings" do
    setup do
      owner = insert(:user)
      admin = insert(:user, admin: true)
      source = insert(:source, user: owner, name: "settings_source")
      backend = insert(:backend, user: owner, type: :clickhouse)

      endpoint =
        insert(:endpoint,
          user: owner,
          backend: backend,
          language: :ch_sql,
          sandboxable: true,
          query: "WITH src AS (SELECT a FROM settings_source) SELECT a FROM src"
        )

      [owner: owner, admin: admin, endpoint: endpoint, source: source]
    end

    test "only an administrator can configure validated limits; user updates cannot change them",
         %{
           owner: owner,
           admin: admin,
           endpoint: endpoint
         } do
      limits = %{"max_bytes_to_read" => 1024}

      assert {:error, :forbidden} =
               Endpoints.configure_enforced_clickhouse_settings(owner, endpoint, limits)

      assert {:error, _} =
               Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, %{
                 "allow_introspection_functions" => 1
               })

      assert {:ok, updated} =
               Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, limits)

      assert updated.enforced_clickhouse_settings == %{
               "max_bytes_to_read" => 1024,
               "read_overflow_mode" => "throw"
             }

      assert {:ok, user_updated} =
               Endpoints.update_query(owner, updated, %{enforced_clickhouse_settings: %{}}, owner)

      assert user_updated.enforced_clickhouse_settings == updated.enforced_clickhouse_settings
    end

    test "historical queries use current operator limits instead of snapshot settings", %{
      admin: admin,
      endpoint: endpoint
    } do
      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 1,
        snapshot_overrides: %{
          "query" => "WITH src AS (SELECT b FROM settings_source) SELECT b FROM src",
          "enforced_clickhouse_settings" => %{"max_execution_time" => 100}
        }
      )

      for settings <- [%{"max_execution_time" => 5}, %{"max_execution_time" => 3}, %{}] do
        assert {:ok, current} =
                 Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, settings)

        assert {:ok, historical} = Endpoints.get_endpoint_query_at_version(current.id, 1)
        assert historical.enforced_clickhouse_settings == current.enforced_clickhouse_settings
        assert {:ok, sql} = Endpoints.get_transformed_query(historical)
        assert sql =~ "SELECT b FROM settings_source"

        if settings == %{} do
          refute sql =~ "max_execution_time"
        else
          assert sql =~ "max_execution_time = #{settings["max_execution_time"]}"
        end
      end
    end

    test "previews reload current policy while preserving unsaved and historical SQL", %{
      admin: admin,
      endpoint: endpoint
    } do
      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 1,
        snapshot_overrides: %{
          "query" => "WITH src AS (SELECT b FROM settings_source) SELECT b FROM src"
        }
      )

      assert {:ok, historical} = Endpoints.get_endpoint_query_at_version(endpoint.id, 1)

      unsaved = %{
        endpoint
        | query: "SELECT 42 AS edited",
          enforced_clickhouse_settings: %{"max_execution_time" => 100}
      }

      for settings <- [%{"max_execution_time" => 5}, %{}] do
        assert {:ok, _} =
                 Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, settings)

        for {query, expected} <- [{historical, "SELECT b"}, {unsaved, "SELECT 42 AS edited"}] do
          assert {:ok, sql} = Endpoints.get_transformed_query(query)
          assert sql =~ expected

          if settings == %{},
            do: refute(sql =~ "max_execution_time"),
            else: assert(sql =~ "max_execution_time = 5")
        end
      end
    end

    test "applies limits to default and caller SQL, rejects overrides", %{
      admin: admin,
      endpoint: endpoint
    } do
      {:ok, endpoint} =
        Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, %{
          "max_execution_time" => 5
        })

      assert {:ok, default_sql} = Endpoints.get_transformed_query(endpoint)
      assert default_sql =~ "SETTINGS max_execution_time = 5"

      assert {:ok, custom_sql} =
               Endpoints.get_transformed_query(endpoint, %{
                 "sql" => "SELECT a FROM src SETTINGS optimize_read_in_order = 1"
               })

      assert custom_sql =~ "optimize_read_in_order = 1"
      assert custom_sql =~ "max_execution_time = 5"

      assert {:error, "ClickHouse setting max_execution_time is not supported in sandboxed SQL"} =
               Endpoints.get_transformed_query(endpoint, %{
                 "sql" => "SELECT a FROM src SETTINGS max_execution_time = 100"
               })
    end

    test "consumer overrides cannot use a different dialect on a ClickHouse backend", %{
      endpoint: endpoint
    } do
      reject(ClickHouseAdaptor, :execute_query, 3)
      endpoint = %{endpoint | language: :bq_sql}
      params = %{"sql" => "SELECT 42 AS value"}

      assert {:error, :sandboxing_disabled} = Endpoints.run_query(endpoint, params)
      assert {:error, :sandboxing_disabled} = Endpoints.run_cached_query(endpoint, params)
      assert {:error, :sandboxing_disabled} = Endpoints.get_transformed_query(endpoint, params)
    end

    test "rejects saving lower-only settings alongside sandboxing", %{
      owner: owner,
      endpoint: endpoint
    } do
      requested_sql = endpoint.query <> " SETTINGS max_threads = 2"

      assert {:error, changeset} =
               Endpoints.update_query(owner, endpoint, %{query: requested_sql}, owner)

      assert "ClickHouse setting max_threads is not supported in sandboxed SQL" in errors_on(
               changeset
             ).query

      assert {:ok, endpoint} =
               Endpoints.update_query(
                 owner,
                 endpoint,
                 %{query: requested_sql, sandboxable: false},
                 owner
               )

      assert {:error, changeset} =
               Endpoints.update_query(owner, endpoint, %{sandboxable: true}, owner)

      assert "ClickHouse setting max_threads is not supported in sandboxed SQL" in errors_on(
               changeset
             ).query

      assert {:ok, endpoint} =
               Endpoints.update_query(
                 owner,
                 endpoint,
                 %{
                   query:
                     "WITH src AS (SELECT a FROM settings_source) SELECT a FROM src " <>
                       "SETTINGS optimize_read_in_order = 1",
                   sandboxable: true
                 },
                 owner
               )

      assert endpoint.sandboxable
    end

    test "saved SQL requests tighten current operator policy without changing it", %{
      owner: owner,
      admin: admin,
      endpoint: endpoint,
      source: source
    } do
      baseline = %{"max_execution_time" => 10, "max_threads" => 4, "priority" => 5}

      assert {:ok, endpoint} =
               Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, baseline)

      requested_sql =
        endpoint.query <> " SETTINGS max_execution_time = 20, max_threads = 2, priority = 1"

      assert {:ok, endpoint} =
               Endpoints.update_query(
                 owner,
                 endpoint,
                 %{query: requested_sql, sandboxable: false},
                 owner
               )

      assert endpoint.source_mapping == %{source.name => to_string(source.token)}
      assert endpoint.enforced_clickhouse_settings["priority"] == 5
      assert {:ok, sql} = Endpoints.get_transformed_query(endpoint)
      assert sql =~ "max_execution_time = 10"
      assert sql =~ "max_threads = 2"
      assert sql =~ "priority = 5"

      assert {:ok, _updated} =
               Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, %{
                 "max_execution_time" => 5,
                 "max_threads" => 1,
                 "priority" => 10
               })

      assert {:ok, sql} = Endpoints.get_transformed_query(endpoint)
      assert sql =~ "max_execution_time = 5"
      assert sql =~ "max_threads = 1"
      assert sql =~ "priority = 10"
      assert Endpoints.get_endpoint_query(endpoint.id).query == requested_sql
    end
  end

  test "EXPLAIN endpoint queries execute with enforced limits" do
    owner = insert(:user)
    admin = insert(:user, admin: true)
    {_source, backend} = setup_clickhouse_test(user: owner)
    start_supervised!({ClickHouseAdaptor, backend})

    endpoint =
      insert(:endpoint,
        user: owner,
        backend: backend,
        language: :ch_sql,
        query: "EXPLAIN SELECT 1 AS n"
      )

    assert {:ok, endpoint} =
             Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, %{
               "max_execution_time" => 5
             })

    assert {:ok, transformed} = Endpoints.get_transformed_query(endpoint)
    assert transformed =~ "EXPLAIN SELECT 1 AS n SETTINGS max_execution_time = 5"
    assert {:ok, %{rows: [_ | _]}} = Endpoints.run_query(endpoint)
  end

  test "records the query class and routing in ClickHouse log_comment when enabled" do
    owner = insert(:user)

    {_source, backend} =
      setup_clickhouse_test(
        user: owner,
        config: %{
          log_read_query_comments: true,
          read_cluster_overrides: [
            %{"match" => %{"label" => "api_free"}, "read_cluster" => "quarantine"}
          ]
        }
      )

    start_supervised!({ClickHouseAdaptor, backend})

    endpoint =
      insert(:endpoint,
        user: owner,
        backend: backend,
        language: :ch_sql,
        query: "SELECT 1 AS n"
      )

    for requested <- ["api_paid", "api_free"] do
      assert {:ok, %{rows: [%{"n" => 1}]}} =
               Endpoints.run_query(endpoint, %{}, read_cluster: requested)
    end

    expected_comments = [
      %{
        "class" => "api_paid",
        "requested" => "api_paid",
        "endpoint_id" => endpoint.id,
        "rule" => nil
      },
      %{
        "class" => "quarantine",
        "requested" => "api_free",
        "endpoint_id" => endpoint.id,
        "rule" => 1
      }
    ]

    TestUtils.retry_assert([sleep: 100], fn ->
      assert {:ok, _} = ClickHouseAdaptor.execute_ch_query(backend, "SYSTEM FLUSH LOGS")

      assert {:ok, {rows, _bytes}} =
               ClickHouseAdaptor.execute_ch_query(
                 backend,
                 "SELECT DISTINCT log_comment FROM system.query_log " <>
                   "WHERE type = 'QueryFinish' AND JSONExtractInt(log_comment, 'endpoint_id') = #{endpoint.id} " <>
                   "AND query LIKE 'SELECT 1 AS n%'"
               )

      comments =
        rows
        |> Enum.map(fn %{"log_comment" => comment} -> Jason.decode!(comment) end)
        |> Enum.sort_by(& &1["class"])

      assert comments == expected_comments
    end)
  end

  test "enforced read limits are observed by ClickHouse execution" do
    owner = insert(:user)
    admin = insert(:user, admin: true)
    source = insert(:source, user: owner, name: "bounded_source")
    {_source, backend} = setup_clickhouse_test(user: owner, source: source)
    start_supervised!({ClickHouseAdaptor, backend})
    assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

    events =
      for i <- 1..5 do
        build_mapped_log_event(source: source, message: "bounded #{i}")
      end

    assert :ok = ClickHouseAdaptor.insert_log_events(backend, events, :log)
    table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

    TestUtils.retry_assert(fn ->
      assert {:ok, {[%{"total" => 5}], _bytes}} =
               ClickHouseAdaptor.execute_ch_query(
                 backend,
                 "SELECT count() AS total FROM #{table_name} WHERE source_name = '#{source.name}'"
               )
    end)

    endpoint =
      insert(:endpoint,
        user: owner,
        backend: backend,
        language: :ch_sql,
        sandboxable: true,
        query:
          "WITH src AS (SELECT event_message FROM #{table_name} WHERE source_name = '#{source.name}') " <>
            "SELECT count() FROM src"
      )

    {:ok, endpoint} =
      Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, %{
        "max_rows_to_read" => 1
      })

    assert {:error, %QueryError{} = error} =
             Endpoints.run_query(endpoint, %{"sql" => "SELECT event_message FROM src"})

    assert inspect(error.raw_error) =~ "max_rows_to_read"
  end

  test "get_mapped_query_by_token/1 transforms renamed source names correctly" do
    user = insert(:user)
    source = insert(:source, user: user, name: "my_table")

    endpoint =
      insert(:endpoint,
        user: user,
        query: "select a from my_table",
        source_mapping: %{"my_table" => source.token}
      )

    # rename the source
    source
    |> Ecto.Changeset.change(name: "new")
    |> Logflare.Repo.update()

    assert %EndpointQuery{query: mapped_query} =
             Endpoints.get_mapped_query_by_token(endpoint.token)

    assert String.downcase(mapped_query) == "select a from new"
  end

  test "source mapping preserves ClickHouse-specific query syntax" do
    endpoint =
      insert(:endpoint,
        language: :ch_sql,
        query: "SELECT id FROM events ARRAY JOIN items",
        source_mapping: %{}
      )

    assert %EndpointQuery{query: query} = Endpoints.map_query_sources(endpoint)
    assert query == "SELECT id FROM events ARRAY JOIN items"
  end

  test "missing saved source tokens fail closed for current and historical cached queries" do
    user = insert(:user)
    replacement = insert(:source, user: user, name: "reused_name")

    endpoint =
      insert(:endpoint,
        user: user,
        query: "SELECT id FROM reused_name",
        source_mapping: %{"reused_name" => Ecto.UUID.generate()}
      )

    insert(:endpoint_version,
      endpoint: endpoint,
      version_number: 1,
      snapshot_overrides: %{"source_mapping" => endpoint.source_mapping}
    )

    reject(&Endpoints.run_query/3)

    assert {:error, "can't find source reused_name"} = Endpoints.map_query_sources(endpoint)

    assert {:error, "can't find source reused_name"} =
             Endpoints.get_mapped_query_by_token(endpoint.token)

    assert {:error, "can't find source reused_name"} =
             Endpoints.get_endpoint_query_at_version(endpoint, 1)

    for version_number <- [nil, 1] do
      state = %ResultsCache{
        endpoint_query_id: endpoint.id,
        endpoint_query_token: endpoint.token,
        endpoint_version_number: version_number
      }

      assert {:error, "can't find source reused_name", nil} = ResultsCache.do_query(state)
    end

    endpoint
    |> Ecto.Changeset.change(source_mapping: %{"reused_name" => to_string(replacement.token)})
    |> Repo.update!()

    Logflare.ContextCache.bust_keys([{Endpoints, endpoint.id}])

    assert %EndpointQuery{query: "SELECT id FROM reused_name"} =
             Endpoints.Cache.get_mapped_query_by_token(endpoint.token)

    assert nil == Endpoints.get_mapped_query_by_token(Ecto.UUID.generate())
  end

  describe "version history" do
    setup do
      [user: insert(:user)]
    end

    test "create_query/3 stores origin", %{user: user} do
      team_user = insert(:team_user, team: user.team)

      [user, team_user]
      |> Enum.each(fn origin ->
        assert {:ok, endpoint} =
                 Endpoints.create_query(user, @endpoint_query_attrs, origin)

        assert_endpoint_version(endpoint, 1, origin.email)
      end)
    end

    test "create_query/3 stores API token origin with description" do
      access_token = insert(:access_token, description: "Acme")
      owner = access_token.resource_owner

      assert {:ok, endpoint} =
               Endpoints.create_query(owner, @endpoint_query_attrs, access_token)

      assert_endpoint_version(endpoint, 1, "API: Acme")
    end

    test "update_query/4 increments the version number and stores the updated snapshot", %{
      user: user
    } do
      insert(:source, user: user, name: "my_table")

      assert {:ok, endpoint} =
               Endpoints.create_query(user, @endpoint_query_attrs, user)

      assert {:ok, updated} =
               Endpoints.update_query(user, endpoint, %{query: "select a from my_table"}, user)

      assert_endpoint_version(endpoint, 1, user.email)
      assert_endpoint_version(updated, 2, user.email)
    end

    test "update_query/4 does not create a version row when the update fails", %{user: user} do
      assert {:ok, endpoint} =
               Endpoints.create_query(user, @endpoint_query_attrs, user)

      assert_endpoint_version(endpoint, 1, user.email)

      assert {:error, %Ecto.Changeset{}} =
               Endpoints.update_query(user, endpoint, %{query: "select b from unknown"}, user)

      assert nil == Endpoints.get_endpoint_query_version(endpoint.id, 2)
    end

    test "update_query/4 verifies user access to backend", %{user: user} do
      endpoint = insert(:endpoint, user: user)
      inaccessible_backend = insert(:backend)

      assert {:error, changeset} =
               Endpoints.update_query(
                 user,
                 endpoint,
                 %{backend_id: inaccessible_backend.id},
                 user
               )

      assert "Backend not found" in errors_on(changeset).base
      assert Endpoints.get_endpoint_query(endpoint.id).backend_id == endpoint.backend_id
      assert nil == Endpoints.get_endpoint_query_version(endpoint.id, 1)
    end

    test "delete_query/2 stores the next version after prior history", %{user: user} do
      assert {:ok, endpoint} =
               Endpoints.create_query(user, @endpoint_query_attrs, user)

      assert {:ok, deleted_endpoint} = Endpoints.delete_query(endpoint, user)
      assert_endpoint_version(endpoint, 1, user.email)
      assert_endpoint_version(deleted_endpoint, 2, user.email)
    end

    test "get_endpoint_query_version/2 returns the requested version", %{
      user: user
    } do
      assert {:ok, endpoint} =
               Endpoints.create_query(
                 user,
                 %{
                   name: "history-endpoint",
                   query: "select current_date() as date",
                   language: :bq_sql
                 },
                 user
               )

      assert_endpoint_version(endpoint, 1, user.email)

      requested_version_number = 1

      assert %Version{meta: %{"version_number" => ^requested_version_number}} =
               Endpoints.get_endpoint_query_version(endpoint.id, 1)

      assert nil == Endpoints.get_endpoint_query_version(endpoint.id, 99)
    end

    test "restore_query_version/4 restores a historical version by requested version number", %{
      user: user
    } do
      endpoint = insert(:endpoint, user: user, description: "second description")

      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 1,
        origin: user.email,
        snapshot_overrides: %{"description" => "first description"}
      )

      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 2,
        origin: user.email
      )

      assert {:ok, restored_endpoint, 1} =
               Endpoints.restore_query_version(user, endpoint, 1, user)

      assert restored_endpoint.description == "first description"
      assert restored_endpoint.token == endpoint.token
      assert_endpoint_version(restored_endpoint, 3, user.email)
    end

    test "restore_query_version/4 rejects a backend inaccessible to the actor", %{user: user} do
      team = insert(:team, user: user)
      team_user = insert(:team_user, team: team)
      current_backend = insert(:backend, user: user)
      inaccessible_backend = insert(:backend)
      endpoint = insert(:endpoint, user: user, backend: current_backend)

      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 1,
        origin: user.email,
        snapshot_overrides: %{"backend_id" => inaccessible_backend.id}
      )

      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 2,
        origin: user.email
      )

      assert %EndpointQuery{} =
               Endpoints.get_endpoint_query_by_user_access(team_user, endpoint.id)

      assert nil == Backends.get_backend_by_user_access(team_user, inaccessible_backend.id)

      assert {:error, changeset} =
               Endpoints.restore_query_version(team_user, endpoint, 1, team_user)

      assert "Backend not found" in errors_on(changeset).base
      assert Endpoints.get_endpoint_query(endpoint.id).backend_id == current_backend.id
      assert nil == Endpoints.get_endpoint_query_version(endpoint.id, 3)
    end

    test "restore_query_version/4 rejects current and missing version numbers", %{
      user: user
    } do
      endpoint = insert(:endpoint, user: user)

      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 1,
        origin: user.email
      )

      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 2,
        origin: user.email
      )

      assert {:error, changeset} = Endpoints.restore_query_version(user, endpoint, 2, user)
      assert "Version is already current" in errors_on(changeset).base

      assert {:error, changeset} = Endpoints.restore_query_version(user, endpoint, 99, user)
      assert "Version not found" in errors_on(changeset).base

      assert nil == Endpoints.get_endpoint_query_version(endpoint.id, 3)
    end
  end

  test "update_query/4" do
    user = insert(:user)
    source = insert(:source, user: user, name: "my_table")
    endpoint = insert(:endpoint, user: user, query: "select current_datetime() as date")
    sql = "select a from my_table"
    allow_context_cache_sandbox()
    warm_endpoint_query_validation_caches(source)

    assert {:ok, %{query: ^sql}} = Endpoints.update_query(user, endpoint, %{query: sql}, user)

    # does not allow updating of query with unknown sources
    assert {:error, %Ecto.Changeset{}} =
             Endpoints.update_query(user, endpoint, %{query: "select b from unknown"}, user)
  end

  describe "endpoint query history" do
    setup do
      [user: insert(:user), endpoint_params: valid_endpoint_params()]
    end

    test "create_query/3 writes version 1 with User origin", %{
      user: user,
      endpoint_params: endpoint_params
    } do
      assert {:ok, endpoint} = Endpoints.create_query(user, endpoint_params, user)
      origin = user.email

      assert [
               %Version{
                 event: "insert",
                 origin: ^origin,
                 meta: %{"version_number" => 1} = version_meta
               }
             ] = versions_for_endpoint(endpoint)

      assert version_meta["endpoint_snapshot"] == expected_endpoint_snapshot(endpoint)
    end

    test "create_query/3 writes version 1 with TeamUser origin", %{
      user: user,
      endpoint_params: endpoint_params
    } do
      team_user = insert(:team_user, team: insert(:team, user: user))

      assert {:ok, endpoint} = Endpoints.create_query(user, endpoint_params, team_user)
      origin = team_user.email

      assert [
               %Version{
                 event: "insert",
                 origin: ^origin,
                 meta: %{"version_number" => 1} = version_meta
               }
             ] = versions_for_endpoint(endpoint)

      assert version_meta["endpoint_snapshot"] == expected_endpoint_snapshot(endpoint)
    end

    test "create_query/3 writes version 1 with the expected API token description origin", %{
      user: user,
      endpoint_params: endpoint_params
    } do
      access_token = build(:access_token, description: "Acme integration")

      assert {:ok, endpoint} = Endpoints.create_query(user, endpoint_params, access_token)

      assert [
               %Version{
                 event: "insert",
                 origin: "API: Acme integration",
                 meta: %{"version_number" => 1} = version_meta
               }
             ] = versions_for_endpoint(endpoint)

      assert version_meta["endpoint_snapshot"] == expected_endpoint_snapshot(endpoint)
    end

    test "update_query/4 increments the version number and preserves the snapshot contract", %{
      user: user,
      endpoint_params: endpoint_params
    } do
      assert {:ok, endpoint} = Endpoints.create_query(user, endpoint_params, user)

      params = %{
        name: "updated-endpoint",
        query: "select current_datetime() as updated_date",
        description: "updated description",
        sandboxable: true,
        cache_duration_seconds: 120,
        proactive_requerying_seconds: 60,
        max_limit: 250,
        enable_auth: false,
        redact_pii: true,
        enable_dynamic_reservation: true,
        labels: "environment"
      }

      assert {:ok, updated_endpoint} = Endpoints.update_query(user, endpoint, params, user)
      origin = user.email

      assert [
               %Version{meta: %{"version_number" => 1}},
               %Version{
                 event: "update",
                 origin: ^origin,
                 meta: %{"version_number" => 2} = update_meta
               }
             ] = versions_for_endpoint(endpoint)

      assert update_meta["endpoint_snapshot"] ==
               expected_endpoint_snapshot(updated_endpoint)
    end

    test "update_query/4 rollback path leaves history unchanged when the update fails", %{
      user: user,
      endpoint_params: endpoint_params
    } do
      assert {:ok, endpoint} = Endpoints.create_query(user, endpoint_params, user)

      assert [%Version{id: create_version_id}] = versions_for_endpoint(endpoint)

      assert {:error, %Ecto.Changeset{}} =
               Endpoints.update_query(user, endpoint, %{query: "select b from unknown"}, user)

      assert [
               %Version{
                 id: ^create_version_id,
                 meta: %{"version_number" => 1}
               }
             ] = versions_for_endpoint(endpoint)
    end

    test "delete_query/2 writes the next version and preserves the final snapshot and origin", %{
      user: user,
      endpoint_params: endpoint_params
    } do
      assert {:ok, endpoint} = Endpoints.create_query(user, endpoint_params, user)

      assert {:ok, updated_endpoint} =
               Endpoints.update_query(user, endpoint, %{labels: "environment"}, user)

      assert {:ok, deleted_endpoint} = Endpoints.delete_query(updated_endpoint, user)
      origin = user.email

      assert [
               %Version{meta: %{"version_number" => 1}},
               %Version{meta: %{"version_number" => 2}},
               %Version{
                 event: "delete",
                 origin: ^origin,
                 meta: %{"version_number" => 3} = delete_meta
               }
             ] = versions_for_endpoint(endpoint)

      assert delete_meta["endpoint_snapshot"] ==
               expected_endpoint_snapshot(deleted_endpoint)
    end

    test "get_endpoint_query_version/2 resolves integer inputs", %{
      user: user,
      endpoint_params: endpoint_params
    } do
      assert {:ok, endpoint} = Endpoints.create_query(user, endpoint_params, user)

      assert {:ok, _updated_endpoint} =
               Endpoints.update_query(user, endpoint, %{labels: "environment"}, user)

      assert %Version{id: version_1_id} =
               Endpoints.get_endpoint_query_version(endpoint.id, 1)

      assert %Version{id: version_2_id} =
               Endpoints.get_endpoint_query_version(endpoint.id, 2)

      assert version_1_id != version_2_id
      assert nil == Endpoints.get_endpoint_query_version(endpoint.id, 3)
      assert nil == Endpoints.get_endpoint_query_version(endpoint.id + 1, 1)
    end

    test "get_endpoint_query_at_version/2 returns the endpoint snapshot", %{
      user: user
    } do
      source = insert(:source, user: user, name: "old_table")

      assert {:ok, endpoint} =
               Endpoints.create_query(
                 user,
                 %{
                   name: "versioned-runnable",
                   query: "select a from old_table",
                   language: :bq_sql,
                   labels: "environment",
                   redact_pii: true,
                   enable_dynamic_reservation: true,
                   cache_duration_seconds: 123,
                   proactive_requerying_seconds: 45
                 },
                 user
               )

      assert {:ok, updated_endpoint} =
               Endpoints.update_query(user, endpoint, %{query: "select b from old_table"}, user)

      source
      |> Ecto.Changeset.change(name: "new_table")
      |> Logflare.Repo.update!()

      assert {:ok, 1} = Logflare.ContextCache.bust_keys([{Catalog, user_id: user.id}])

      endpoint_id = updated_endpoint.id
      token = updated_endpoint.token
      user_id = user.id

      assert {:ok,
              %EndpointQuery{
                id: ^endpoint_id,
                user_id: ^user_id,
                token: ^token,
                version_number: 1,
                labels: "environment",
                redact_pii: true,
                enable_dynamic_reservation: true,
                cache_duration_seconds: 123,
                proactive_requerying_seconds: 45,
                query: query
              }} =
               Endpoints.get_endpoint_query_at_version(updated_endpoint, 1)

      assert String.downcase(query) == "select a from new_table"
    end

    test "get_endpoint_query_at_version/2 accepts snapshots with nil source mappings", %{
      user: user
    } do
      endpoint = insert(:endpoint, user: user)

      insert(:endpoint_version,
        endpoint: endpoint,
        version_number: 1,
        snapshot_overrides: %{"query" => "SELECT 1", "source_mapping" => nil}
      )

      assert {:ok, %EndpointQuery{query: "SELECT 1", source_mapping: nil, version_number: 1}} =
               Endpoints.get_endpoint_query_at_version(endpoint, 1)
    end

    test "get_endpoint_query_at_version/2 rejects invalid version numbers", %{
      user: user,
      endpoint_params: endpoint_params
    } do
      assert {:ok, endpoint} = Endpoints.create_query(user, endpoint_params, user)

      for version <- [0, -1, "1", nil] do
        assert {:error, :invalid_version} =
                 Endpoints.get_endpoint_query_at_version(endpoint, version)
      end
    end
  end

  test "parse_query_string/1" do
    assert {:ok, %{parameters: ["testing"]}} =
             Endpoints.parse_query_string(:bq_sql, "select @testing as date", [], [])
  end

  test "parse_query_string/1 for nested queries" do
    nested = insert(:endpoint, name: "nested", query: "select @other as date")

    assert {:ok, %{parameters: ["other"]}} =
             Endpoints.parse_query_string(:bq_sql, "select date from `nested`", [nested], [])
  end

  test "create endpoint with normal source name" do
    user = insert(:user)
    source = insert(:source, user: user, name: "mysource")

    assert {:ok, %_{query: stored_sql, source_mapping: mapping}} =
             Endpoints.create_query(
               user,
               %{
                 name: "fully-qualified",
                 query: "select @test from #{source.name}",
                 language: :bq_sql
               },
               user
             )

    assert stored_sql =~ "mysource"
    assert mapping["mysource"] == Atom.to_string(source.token)
  end

  test "create endpoint with fully-qualified names " do
    user = insert(:user, bigquery_project_id: "myproject", bigquery_dataset_id: "mydataset")

    assert {:ok, %_{query: stored_sql, source_mapping: mapping}} =
             Endpoints.create_query(
               user,
               %{
                 name: "fully-qualified",
                 query: "select @test from `myproject.mydataset.mytable`",
                 language: :bq_sql
               },
               user
             )

    assert mapping == %{}

    assert stored_sql =~ "myproject"
  end

  test "create an endpoint query with query composition" do
    insert(:plan)
    user = insert(:user)

    insert(:endpoint,
      user: user,
      name: "my.date",
      query: "select current_datetime() as testing"
    )

    assert {:ok, %_{query: stored_sql, source_mapping: mapping}} =
             Endpoints.create_query(
               user,
               %{
                 name: "fully-qualified.name",
                 query: "select testing from `my.date`",
                 language: :bq_sql
               },
               user
             )

    assert mapping == %{}
    assert stored_sql =~ "my.date"
  end

  describe "saved SQL rewrite warnings" do
    test "name the endpoint whose saved-query expansion changes when parsed again" do
      user = insert(:user)

      insert(:endpoint,
        user: user,
        name: "saved",
        query: ~S|select 'a\\b' as a|,
        language: :ch_sql
      )

      endpoint =
        insert(:endpoint, user: user, query: "select a from saved", language: :ch_sql)

      logs =
        capture_log([level: :warning, metadata: [:endpoint_id]], fn ->
          assert {:ok, _sql} = Endpoints.expand_query_subqueries(endpoint)
        end)

      assert logs =~ "Rewritten saved SQL changes when parsed again"
      assert logs =~ "endpoint_id=#{endpoint.id}"
      refute Keyword.has_key?(Logger.metadata(), :endpoint_id)
    end

    test "name the endpoint whose source remap changes when parsed again" do
      user = insert(:user)
      source = insert(:source, user: user, name: "new_name")

      endpoint =
        insert(:endpoint,
          user: user,
          query: ~S|select a from old_name where a = 'a\\b'|,
          language: :ch_sql,
          source_mapping: %{"old_name" => Atom.to_string(source.token)}
        )

      logs =
        capture_log([level: :warning, metadata: [:endpoint_id]], fn ->
          assert %EndpointQuery{} = EndpointQuery.map_query_sources(endpoint)
        end)

      assert logs =~ "Rewritten saved SQL changes when parsed again"
      assert logs =~ "endpoint_id=#{endpoint.id}"
      refute Keyword.has_key?(Logger.metadata(), :endpoint_id)
    end
  end

  describe "language inference from backend" do
    test "postgres backend maps to `pg_sql` language" do
      user = insert(:user)
      backend = insert(:backend, user: user, type: :postgres)

      assert {:ok, endpoint} =
               Endpoints.create_query(
                 user,
                 %{
                   name: "postgres-endpoint",
                   query: "select current_date as date",
                   backend_id: backend.id
                   # Note: no language specified - should be inferred
                 },
                 user
               )

      assert endpoint.language == :pg_sql
      assert endpoint.backend_id == backend.id
    end

    test "bigquery backend maps to `bq_sql` language" do
      user = insert(:user)
      backend = insert(:backend, user: user, type: :bigquery)

      assert {:ok, endpoint} =
               Endpoints.create_query(
                 user,
                 %{
                   name: "bigquery-endpoint",
                   query: "select current_date() as date",
                   backend_id: backend.id
                 },
                 user
               )

      assert endpoint.language == :bq_sql
      assert endpoint.backend_id == backend.id
    end

    test "an explicit language the backend cannot run is refused on save" do
      user = insert(:user)
      backend = insert(:backend, user: user, type: :bigquery)

      assert {:error, %Ecto.Changeset{} = changeset} =
               Endpoints.create_query(
                 user,
                 %{
                   name: "bigquery-endpoint-lql-test",
                   query: "select current_date() as date",
                   backend_id: backend.id,
                   language: :pg_sql
                 },
                 user
               )

      assert %{language: ["Only BigQuery SQL can run on a BigQuery backend"]} =
               errors_on(changeset)

      endpoint = insert(:endpoint, user: user, language: :bq_sql, query: "select 1 as a")
      clickhouse = insert(:backend, user: user, type: :clickhouse)

      assert {:error, %Ecto.Changeset{} = changeset} =
               Endpoints.update_query(
                 user,
                 endpoint,
                 %{backend_id: clickhouse.id, language: "bq_sql"},
                 user
               )

      assert %{language: ["Only ClickHouse SQL can run on a ClickHouse backend"]} =
               errors_on(changeset)
    end

    test "an endpoint saved before the language check can still be edited" do
      user = insert(:user)
      backend = insert(:backend, user: user, type: :clickhouse)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :bq_sql,
          query: "select 1 as a"
        )

      assert {:ok, updated} =
               Endpoints.update_query(user, endpoint, %{description: "edited"}, user)

      assert %{language: :bq_sql, description: "edited"} = updated
    end

    test "an update that leaves the backend alone keeps the stored language" do
      stub(SingleTenant, :backend_type, fn -> :postgres end)
      stub(SingleTenant, :bigquery_sql_on_postgres?, fn -> false end)
      user = insert(:user)
      endpoint = insert(:endpoint, user: user, language: :bq_sql, query: "select 1 as a")

      assert {:ok, updated} =
               Endpoints.update_query(user, endpoint, %{description: "edited"}, user)

      assert updated.language == :bq_sql

      assert {:ok, updated} =
               Endpoints.update_query(
                 user,
                 updated,
                 %{description: "edited again", language: "bq_sql", backend_id: nil},
                 user
               )

      assert updated.language == :bq_sql
    end

    test "changing the backend infers the new language" do
      user = insert(:user)
      endpoint = insert(:endpoint, user: user, language: :bq_sql, query: "select 1 as a")
      backend = insert(:backend, user: user, type: :postgres)

      assert {:ok, updated} =
               Endpoints.update_query(user, endpoint, %{backend_id: backend.id}, user)

      assert updated.language == :pg_sql
    end

    test "a language change validates the stored query in the new language" do
      user = insert(:user)
      endpoint = insert(:endpoint, user: user, language: :bq_sql, query: "select 1 as `a`")

      assert {:error, %Ecto.Changeset{} = changeset} =
               Endpoints.update_query(user, endpoint, %{language: "pg_sql"}, user)

      assert %{query: [_error]} = errors_on(changeset)
    end

    test "an explicit language is kept on create even when it matches the schema default" do
      stub(SingleTenant, :backend_type, fn -> :postgres end)
      stub(SingleTenant, :bigquery_sql_on_postgres?, fn -> false end)
      user = insert(:user)

      assert {:ok, endpoint} =
               Endpoints.create_query(
                 user,
                 %{name: "explicit-bq", query: "select 1 as `a`", language: "bq_sql"},
                 user
               )

      assert endpoint.language == :bq_sql
    end

    test "a stored endpoint in a language that cannot run refuses SQL edits but keeps metadata edits" do
      user = insert(:user)
      endpoint = insert(:endpoint, user: user, language: :lql, query: "select 1 as a")

      assert {:error, %Ecto.Changeset{} = changeset} =
               Endpoints.update_query(user, endpoint, %{query: "select 2 as b"}, user)

      assert %{language: [_message]} = errors_on(changeset)

      assert {:ok, %{language: :lql, description: "edited"}} =
               Endpoints.update_query(user, endpoint, %{description: "edited"}, user)
    end

    test "an explicit language is kept when the backend changes" do
      stub(SingleTenant, :bigquery_sql_on_postgres?, fn -> true end)
      user = insert(:user)
      endpoint = insert(:endpoint, user: user, language: :bq_sql, query: "select 1 as a")
      backend = insert(:backend, user: user, type: :postgres)

      assert {:ok, updated} =
               Endpoints.update_query(
                 user,
                 endpoint,
                 %{backend_id: backend.id, language: "pg_sql"},
                 user
               )

      assert updated.language == :pg_sql
      assert updated.backend_id == backend.id
    end
  end

  describe "running queries in bigquery backends" do
    test "run an endpoint query without caching" do
      pid = self()

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        send(pid, opts[:body].labels)
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)
      insert(:source, user: user, name: "c")

      %{id: endpoint_id} =
        endpoint = insert(:endpoint, user: user, query: "select current_datetime() as testing")

      assert {:ok, %{rows: [%{"testing" => _}]} = result} =
               Endpoints.run_query(endpoint)

      refute Map.has_key?(result, :query_plan_request)
      assert result.execution_details == nil

      endpoint_id_label_value = Integer.to_string(endpoint_id)

      assert_received labels
      assert labels["endpoint_id"] == endpoint_id_label_value
      refute Map.has_key?(labels, "endpoint_version")
    end

    test "run_query/3 uses a 60s timeout when a custom reservation is provided" do
      pid = self()

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        send(pid, {:timeouts, opts[:body].jobTimeoutMs, opts[:body].timeoutMs})
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)
      endpoint = insert(:endpoint, user: user, query: "select current_datetime() as testing")

      assert {:ok, %{rows: [%{"testing" => _}]}} =
               Endpoints.run_query(endpoint, %{},
                 reservation: "projects/p/locations/l/reservations/endpoint"
               )

      assert_received {:timeouts, 60_000, 60_000}
    end

    test "run_query/3 keeps the default timeout when no reservation is provided" do
      pid = self()

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        send(pid, {:timeouts, opts[:body].jobTimeoutMs, opts[:body].timeoutMs})
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)
      endpoint = insert(:endpoint, user: user, query: "select current_datetime() as testing")

      assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_query(endpoint)

      assert_received {:timeouts, 25_000, 25_000}
    end

    test "run an endpoint query with query composition" do
      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        assert opts[:body].query =~ "current_datetime"
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)

      insert(:endpoint,
        user: user,
        name: "my.date",
        query: "select current_datetime() as testing"
      )

      endpoint2 = insert(:endpoint, user: user, query: "select testing from `my.date`")
      assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_query(endpoint2)
    end

    test "run_query/1 will exec a bq query with parsed labels" do
      pid = self()

      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        send(pid, opts[:body].labels)
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)

      endpoint =
        insert(:endpoint,
          user: user,
          name: "my.date",
          language: :bq_sql,
          query: "select current_datetime() as testing",
          parsed_labels: %{"my_label" => "my_value"}
        )

      assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_query(endpoint)
      assert_received labels
      assert labels["my_label"] == "my_value"
      refute Map.has_key?(labels, "endpoint_version")
    end

    test "run_query_string/3" do
      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        assert opts[:body].maxResults == 1_000
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)
      insert(:source, user: user, name: "c")
      query_string = "select current_datetime() as testing"

      assert {:ok, %{rows: [%{"testing" => _}]}} =
               Endpoints.run_query_string(user, {:bq_sql, query_string})
    end

    test "run_query_string/3 uses specified backend_id when provided" do
      user = insert(:user)
      insert(:source, user: user, name: "c")

      # Create two ClickHouse backends for the same user
      _backend1 = insert(:backend, user: user, type: :clickhouse)
      backend2 = insert(:backend, user: user, type: :clickhouse)

      test_pid = self()

      expect(ClickHouseAdaptor, :execute_query, fn backend, _query, _opts ->
        send(test_pid, {:backend_used, backend.id})
        {:ok, QueryResult.new([%{"testing" => "123"}])}
      end)

      query_string = "SELECT 1 as testing"

      assert {:ok, %{rows: [%{"testing" => "123"}]}} =
               Endpoints.run_query_string(user, {:ch_sql, query_string}, backend_id: backend2.id)

      assert_received {:backend_used, backend_id}
      assert backend_id == backend2.id
    end

    test "run_query_string/3 falls back to first backend of type when backend_id is nil" do
      user = insert(:user)
      insert(:source, user: user, name: "c")

      backend = insert(:backend, user: user, type: :clickhouse)

      test_pid = self()

      expect(ClickHouseAdaptor, :execute_query, fn backend, _query, _opts ->
        send(test_pid, {:backend_used, backend.id})
        {:ok, QueryResult.new([%{"testing" => "123"}])}
      end)

      query_string = "SELECT 1 as testing"

      # When backend_id is not specified, it should fall back to finding by type
      assert {:ok, %{rows: [%{"testing" => "123"}]}} =
               Endpoints.run_query_string(user, {:ch_sql, query_string})

      assert_received {:backend_used, backend_id}
      assert backend_id == backend.id
    end

    test "a BigQuery backend refuses queries validated as another language" do
      pid = self()

      stub(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, fn _conn, _proj_id, _opts ->
        send(pid, :bigquery_called)
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)
      bigquery_backend = insert(:backend, user: user, type: :bigquery)
      query_string = "select 1 as testing"
      message = "Only BigQuery SQL can run on a BigQuery backend"

      for language <- [:ch_sql, :pg_sql] do
        assert {:error, ^message} = Endpoints.run_query_string(user, {language, query_string})

        assert {:error, ^message} =
                 Endpoints.run_query_string(user, {language, query_string},
                   backend_id: bigquery_backend.id
                 )

        endpoint = insert(:endpoint, user: user, language: language, query: query_string)
        assert {:error, ^message} = Endpoints.run_query(endpoint)
      end

      refute_received :bigquery_called

      assert {:ok, %{rows: [%{"testing" => "123"}]}} =
               Endpoints.run_query_string(user, {:bq_sql, query_string},
                 backend_id: bigquery_backend.id
               )

      assert_received :bigquery_called
    end

    test "a refused saved endpoint logs a warning naming it" do
      user = insert(:user)
      insert(:backend, user: user, type: :bigquery)
      endpoint = insert(:endpoint, user: user, language: :pg_sql, query: "select 1 as a")

      logs =
        capture_log([level: :warning, metadata: [:endpoint_id, :language]], fn ->
          assert {:error, _message} = Endpoints.run_query(endpoint)
        end)

      assert logs =~ "Endpoint language does not match its backend, query not run"
      assert logs =~ "endpoint_id=#{endpoint.id}"
      assert logs =~ "language=pg_sql"

      ad_hoc_logs =
        capture_log([level: :warning], fn ->
          assert {:error, _message} = Endpoints.run_query_string(user, {:pg_sql, "select 1 as a"})
        end)

      refute ad_hoc_logs =~ "Endpoint language does not match its backend"
    end

    test "a ClickHouse backend refuses queries validated as another language" do
      reject(ClickHouseAdaptor, :execute_query, 3)

      user = insert(:user)
      clickhouse_backend = insert(:backend, user: user, type: :clickhouse)
      query_string = "select 1 as testing"
      message = "Only ClickHouse SQL can run on a ClickHouse backend"

      for language <- [:bq_sql, :pg_sql] do
        assert {:error, ^message} =
                 Endpoints.run_query_string(user, {language, query_string},
                   backend_id: clickhouse_backend.id
                 )

        endpoint =
          insert(:endpoint,
            user: user,
            language: language,
            query: query_string,
            backend_id: clickhouse_backend.id
          )

        assert {:error, ^message} = Endpoints.run_query(endpoint)
      end
    end

    for unavailable <- [nil, {:error, :database_unavailable}] do
      @tag telemetry_backend: unavailable
      test "successful queries survive a telemetry backend lookup returning #{inspect(unavailable)}",
           %{telemetry_backend: unavailable} do
        user = insert(:user)
        backend = insert(:backend, user: user, type: :clickhouse)

        expect(QueryContext, :get_backend, fn id ->
          assert id == backend.id
          backend
        end)

        expect(QueryContext, :get_backend, fn id ->
          assert id == backend.id
          unavailable
        end)

        expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
          {:ok, QueryResult.new([%{"testing" => "123"}])}
        end)

        ref = :telemetry_test.attach_event_handlers(self(), [[:logflare, :endpoints, :query]])
        on_exit(fn -> :telemetry.detach(ref) end)

        assert {:ok, %{rows: [%{"testing" => "123"}]}} =
                 Endpoints.run_query_string(user, {:ch_sql, "SELECT 1 AS testing"},
                   backend_id: backend.id
                 )

        assert_received {[:logflare, :endpoints, :query], ^ref, _, metadata}
        assert metadata["backend_id"] == backend.id
        assert metadata["backend_type"] == nil
      end
    end

    test "emits total_bytes_processed in telemetry for ClickHouse backend" do
      user = insert(:user)
      source = insert(:source, user: user, name: "c")
      {_source, backend} = setup_clickhouse_test(user: user, source: source)

      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

      log_events =
        for i <- 1..5 do
          build_mapped_log_event(
            source: source,
            message: "telemetry test message #{i}",
            body: %{"metadata" => %{"level" => "info", "request_id" => "req-#{i}"}}
          )
        end

      assert :ok = ClickHouseAdaptor.insert_log_events(backend, log_events, :log)
      Process.sleep(200)

      table_name = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)
      test_pid = self()

      handler_id = "test-ch-bytes-telemetry-#{inspect(self())}"

      :telemetry.attach(
        handler_id,
        [:logflare, :endpoints, :query],
        fn _event, measurements, metadata, _config ->
          send(test_pid, {:telemetry_event, measurements, metadata})
        end,
        nil
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      query_string = """
      SELECT event_message
      FROM #{table_name}
      WHERE source_name = '#{source.name}'
      """

      assert {:ok, %{rows: rows, total_bytes_processed: bytes}} =
               Endpoints.run_query_string(user, {:ch_sql, query_string}, backend_id: backend.id)

      assert length(rows) == length(log_events)
      assert_received {:telemetry_event, measurements, metadata}
      assert measurements.total_bytes_processed == bytes
      assert is_integer(bytes) and bytes > 0
      assert metadata["backend_type"] == "clickhouse"
      assert metadata["backend_id"] == backend.id
    end

    test "run_query/1 applies PII redaction based on redact_pii flag" do
      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 2, fn _conn, _proj_id, _opts ->
        {:ok,
         TestUtils.gen_bq_response([
           %{"ip" => "192.168.1.1", "message" => "User 10.0.0.1 logged in"}
         ])}
      end)

      user = insert(:user)

      # test with redact_pii enabled
      endpoint =
        insert(:endpoint,
          user: user,
          query: "select '1.2.3.4' as ip",
          redact_pii: true
        )

      assert {:ok, %{rows: [%{"ip" => "REDACTED", "message" => "User REDACTED logged in"}]}} =
               Endpoints.run_query(endpoint)

      # test with redact_pii disabled
      endpoint =
        insert(:endpoint,
          user: user,
          query: "select 'test' as ip",
          redact_pii: false
        )

      assert {:ok, %{rows: [%{"ip" => "192.168.1.1", "message" => "User 10.0.0.1 logged in"}]}} =
               Endpoints.run_query(endpoint)
    end

    test "run_query_string/3 applies PII redaction to ClickHouse error descriptions" do
      user = insert(:user)
      insert(:source, user: user, name: "c")
      insert(:backend, user: user, type: :clickhouse)

      stub(ClickHouseAdaptor, :execute_query, fn _backend, _query, _opts ->
        {:error,
         QueryErrorNormalizer.normalize(%Ch.Error{
           code: 6,
           message:
             "Code: 6. DB::Exception: Cannot parse string '203.0.113.5' as UInt8: syntax error at position 3 (parsed just '203'). (CANNOT_PARSE_TEXT)"
         })}
      end)

      query = {:ch_sql, "SELECT toUInt8(ip) FROM c"}

      assert {:error, %{description: redacted}} =
               Endpoints.run_query_string(user, query, redact_pii: true)

      assert redacted ==
               "Cannot parse string 'REDACTED' as UInt8: syntax error at position 3 (parsed just '203'). (CANNOT_PARSE_TEXT)"

      assert {:error, %{description: unredacted}} =
               Endpoints.run_query_string(user, query, redact_pii: false)

      assert unredacted =~ "'203.0.113.5'"
    end

    test "run_query_string/3 applies PII redaction to IPv6 values in ClickHouse error descriptions" do
      user = insert(:user)
      insert(:source, user: user, name: "c")
      insert(:backend, user: user, type: :clickhouse)

      stub(ClickHouseAdaptor, :execute_query, fn _backend, _query, _opts ->
        {:error,
         QueryErrorNormalizer.normalize(%Ch.Error{
           code: 6,
           message:
             "Code: 6. DB::Exception: Cannot parse string '2001:db8::1' as UInt8: syntax error at position 4 (parsed just '2001'). (CANNOT_PARSE_TEXT)"
         })}
      end)

      query = {:ch_sql, "SELECT toUInt8(ip) FROM c"}

      assert {:error, %{description: redacted}} =
               Endpoints.run_query_string(user, query, redact_pii: true)

      assert redacted ==
               "Cannot parse string 'REDACTED' as UInt8: syntax error at position 4 (parsed just '2001'). (CANNOT_PARSE_TEXT)"

      assert {:error, %{description: unredacted}} =
               Endpoints.run_query_string(user, query, redact_pii: false)

      assert unredacted =~ "'2001:db8::1'"
    end

    test "run_cached_query/2 applies PII redaction" do
      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"ip" => "192.168.1.1"}])}
      end)

      user = insert(:user)

      endpoint =
        insert(:endpoint,
          user: user,
          query: "select '1.2.3.4' as ip",
          redact_pii: true,
          # Disable caching to ensure fresh query
          cache_duration_seconds: 0
        )

      assert {:ok, %{rows: [%{"ip" => "REDACTED"}]}} =
               Endpoints.run_cached_query(endpoint, %{})
    end

    test "run_cached_query/1" do
      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)

      endpoint =
        insert(:endpoint,
          user: user,
          query: "select current_datetime() as testing",
          cache_duration_seconds: 4
        )

      _pid = start_supervised!({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_cached_query(endpoint)
      # 2nd query should hit local cache
      assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_cached_query(endpoint)
    end

    test "run_cached_query/1 only 1 query run" do
      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, _opts ->
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)

      endpoint =
        insert(:endpoint,
          user: user,
          query: "select current_datetime() as testing",
          cache_duration_seconds: 1
        )

      _pid = start_supervised!({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
      assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_cached_query(endpoint)
      # 2nd query should hit local cache
      assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_cached_query(endpoint)
    end

    for duration <- [0, nil] do
      @tag cache_duration_seconds: duration
      test "run_cached_query/1 bypasses the cache with TTL #{inspect(duration)}", context do
        expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 2, fn _conn,
                                                                           _proj_id,
                                                                           _opts ->
          {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
        end)

        endpoint =
          build(:endpoint,
            user: insert(:user),
            query: "select current_datetime() as testing"
          )
          |> change(cache_duration_seconds: context.cache_duration_seconds)
          |> Repo.insert!()

        assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_cached_query(endpoint)
        assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_cached_query(endpoint)
      end
    end

    test "update_query/4 invalidates the cache when a stale endpoint disables refresh" do
      user = insert(:user)

      stale_endpoint =
        build(:endpoint, user: user)
        |> change(proactive_requerying_seconds: nil)
        |> Repo.insert!()

      assert {:ok, enabled} =
               Endpoints.update_query(
                 user,
                 stale_endpoint,
                 %{proactive_requerying_seconds: 60},
                 user
               )

      cache = start_supervised!({ResultsCache, {enabled, %{}, []}})
      monitor = Process.monitor(cache)
      assert is_reference(:sys.get_state(cache).refresh_timer)

      assert {:ok, %{proactive_requerying_seconds: nil}} =
               Endpoints.update_query(
                 user,
                 stale_endpoint,
                 %{proactive_requerying_seconds: nil},
                 user
               )

      assert_receive {:DOWN, ^monitor, :process, ^cache, :normal}, 1_000
    end

    for field_changed <- [
          :query,
          :sandboxable,
          :cache_duration_seconds,
          :proactive_requerying_seconds,
          :max_limit,
          :enable_auth,
          :labels
        ] do
      test "update_query/4 will kill all existing caches on field change (#{field_changed})" do
        expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 2, fn _, _, _ ->
          {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
        end)

        user = insert(:user)
        endpoint = insert(:endpoint, user: user, query: "select current_datetime() as testing")
        cache_pid = start_supervised!({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})
        assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_cached_query(endpoint)

        params =
          case unquote(field_changed) do
            :query -> %{query: "select 'datetime' as date"}
            :sandboxable -> %{sandboxable: true}
            :enable_auth -> %{enable_auth: !endpoint.enable_auth}
            :labels -> %{labels: "environment"}
            # integer keys
            key -> Map.new([{key, 123}])
          end

        monitor_ref = Process.monitor(cache_pid)
        assert {:ok, updated} = Endpoints.update_query(user, endpoint, params, user)
        assert_receive {:DOWN, ^monitor_ref, :process, ^cache_pid, :normal}

        TestUtils.retry_assert(fn ->
          assert GenServer.whereis(ResultsCache.name(endpoint, %{})) == nil
        end)

        # run_cached_query would create a cache that outlives this test.
        # Start it under ExUnit so it stops before the endpoint fixture is rolled back.
        start_supervised!({Logflare.Endpoints.ResultsCache, {updated, %{}, []}},
          id: :replacement_cache
        )

        # 2nd query should not hit cache
        assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_cached_query(updated)
      end
    end
  end

  describe "query plans" do
    test "ClickHouse plans retain the effective read-cluster override" do
      {source, original} = setup_clickhouse_test()

      endpoint =
        insert(:endpoint,
          user: source.user,
          backend: original,
          language: :ch_sql,
          query: "SELECT 1 AS value"
        )

      assert {:ok, backend} =
               Backends.configure_read_cluster_overrides(source.user, original, [
                 %{"match" => %{"endpoint_id" => endpoint.id}, "read_cluster" => "quarantine"}
               ])

      start_supervised!({ClickHouseAdaptor, backend})
      test_pid = self()

      stub(Ch, :query, fn pool, sql, params, opts ->
        send(test_pid, {:clickhouse_query, sql})
        Mimic.call_original(Ch, :query, [pool, sql, params, opts])
      end)

      assert {:ok, %{rows: [%{"value" => 1}], query_plan_request: request}} =
               Endpoints.run_query(endpoint, %{},
                 read_cluster: "default",
                 prepare_query_plan: true
               )

      assert request.opts[:read_cluster] == "quarantine"
      assert_received {:clickhouse_query, query}
      assert query =~ "max_threads = 2"
      assert query =~ "priority = 20"

      assert {:ok, plan} = Endpoints.explain_query(request)
      assert is_binary(plan) and plan != ""
      assert_received {:clickhouse_query, explain_query}
      assert String.starts_with?(explain_query, "EXPLAIN PLAN indexes = 1 ")
      assert explain_query =~ "max_threads = 2"
      assert explain_query =~ "priority = 20"
    end

    test "ClickHouse plans use endpoint parameters and are not truncated by the row limit" do
      {source, backend} = setup_clickhouse_test()
      start_supervised!({ClickHouseAdaptor, backend})
      assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

      events =
        for message <- ["match", "other", "match"] do
          build_mapped_log_event(source: source, message: message)
        end

      assert :ok = ClickHouseAdaptor.insert_log_events(backend, events, :log)
      table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

      endpoint =
        insert(:endpoint,
          user: source.user,
          backend: backend,
          language: :ch_sql,
          max_limit: 1,
          query: "SELECT event_message FROM #{table} WHERE event_message = @message"
        )

      assert {:ok, %{rows: [%{"event_message" => "match"}]} = result} =
               Endpoints.run_query(endpoint, %{"message" => "match"}, prepare_query_plan: true)

      assert {:ok, plan} = Endpoints.explain_query(result.query_plan_request)
      assert plan =~ "ReadFromMergeTree"
      assert plan =~ "Indexes:"
      assert length(String.split(plan, "\n")) > 1

      assert {:ok, result_without_plan} = Endpoints.run_query(endpoint, %{"message" => "match"})
      refute Map.has_key?(result_without_plan, :query_plan_request)
    end
  end

  describe "running queries in postgres backends" do
    setup do
      cfg = Application.get_env(:logflare, Logflare.Repo)

      url = "postgresql://#{cfg[:username]}:#{cfg[:password]}@#{cfg[:hostname]}/#{cfg[:database]}"

      user = insert(:user)
      source = insert(:source, user: user, name: "c")

      backend =
        insert(:backend,
          type: :postgres,
          config: %{url: url},
          sources: [source],
          user: user
        )

      PostgresAdaptor.create_repo(backend)
      PostgresAdaptor.create_events_table({source, backend})

      on_exit(fn ->
        PostgresAdaptor.destroy_instance({source, backend})
      end)

      %{backend: backend, source: source, user: user}
    end

    test "run an endpoint query without caching", %{source: source, user: user} do
      query = "select body from #{source.name}"
      endpoint = insert(:endpoint, user: user, query: query, language: :pg_sql)
      assert {:ok, %{rows: []}} = Endpoints.run_query(endpoint)
    end

    test "run_query_string/3", %{source: source, user: user} do
      query = "select body from #{source.name}"
      assert {:ok, %{rows: []}} = Endpoints.run_query_string(user, {:pg_sql, query})
    end

    test "query plans use transformed PostgreSQL source names", %{source: source, user: user} do
      query = "SELECT body FROM #{source.name} WHERE body ->> 'ip' = '203.0.113.5'"

      assert {:ok, %{rows: [], query_plan_request: request}} =
               Endpoints.run_query_string(user, {:pg_sql, query},
                 prepare_query_plan: true,
                 redact_pii: true
               )

      assert {:ok, plan} = Endpoints.explain_query(request)
      assert plan =~ PostgresAdaptor.table_name(source)
      assert plan =~ "Filter:"
      assert plan =~ "REDACTED"
      refute plan =~ "203.0.113.5"
    end

    test "self-hosted PostgreSQL runs endpoints without a backend on the configured default", %{
      user: user
    } do
      stub(SingleTenant, :single_tenant?, fn -> true end)
      stub(SingleTenant, :postgres_backend?, fn -> true end)
      stub(SingleTenant, :supabase_mode?, fn -> false end)
      stub(SingleTenant, :backend_type, fn -> :postgres end)
      stub(SingleTenant, :bigquery_sql_on_postgres?, fn -> false end)

      stub(SingleTenant, :postgres_backend_adapter_opts, fn ->
        [url: "postgresql://default/db"]
      end)

      test_pid = self()

      stub(PostgresAdaptor, :execute_query, fn executed_on, _query, _opts ->
        send(test_pid, {:executed_on, executed_on})
        {:ok, QueryResult.new([%{"a" => 1}], %{})}
      end)

      assert {:ok, endpoint} =
               Endpoints.create_query(user, %{name: "default-pg", query: "select 1 as a"}, user)

      assert %{backend_id: nil, language: :pg_sql} = endpoint

      assert {:ok, _result} = Endpoints.run_query(endpoint)
      assert_received {:executed_on, %{id: nil, name: "Default PostgreSQL backend"}}

      assert {:ok, _result} = Endpoints.run_query_string(user, {:pg_sql, "select 1 as a"})
      assert_received {:executed_on, %{id: nil, name: "Default PostgreSQL backend"}}
    end

    test "run_cached_query/1", %{source: source, user: user} do
      query = "select body from #{source.name}"
      endpoint = insert(:endpoint, user: user, query: query, language: :pg_sql)
      assert {:ok, %{rows: []}} = Endpoints.run_cached_query(endpoint)
    end

    test "a PostgreSQL backend refuses BigQuery and ClickHouse SQL", %{
      backend: backend,
      user: user
    } do
      message = "Only PostgreSQL SQL can run on a PostgreSQL backend"

      for language <- [:bq_sql, :ch_sql] do
        assert {:error, ^message} =
                 Endpoints.run_query_string(user, {language, "select 1 as testing"},
                   backend_id: backend.id
                 )
      end

      assert {:ok, %{rows: [%{"testing" => 1}]}} =
               Endpoints.run_query_string(user, {:pg_sql, "select 1 as testing"},
                 backend_id: backend.id
               )
    end

    test "single-tenant PostgreSQL without Supabase mode runs only PostgreSQL SQL", %{
      backend: backend,
      user: user
    } do
      stub(SingleTenant, :backend_type, fn -> :postgres end)
      stub(SingleTenant, :bigquery_sql_on_postgres?, fn -> false end)

      assert EndpointQuery.default_language() == :pg_sql
      assert EndpointQuery.map_backend_to_language(nil, false) == :pg_sql

      assert {:error, "Only PostgreSQL SQL can run on a PostgreSQL backend"} =
               Endpoints.run_query_string(user, {:bq_sql, "select 1 as testing"},
                 backend_id: backend.id
               )
    end

    test "Supabase mode translates BigQuery SQL before it runs on PostgreSQL", %{
      backend: backend,
      user: user
    } do
      stub_supabase_postgres_mode()

      assert EndpointQuery.default_language() == :bq_sql

      assert {:ok, %{rows: [%{"testing" => 7}]}} =
               Endpoints.run_query_string(
                 user,
                 {:bq_sql, "select safe_cast('7' as INT64) as testing"},
                 backend_id: backend.id
               )
    end

    test "a sandboxable PostgreSQL SQL endpoint refuses consumer overrides", %{
      backend: backend,
      user: user
    } do
      reject(PostgresAdaptor, :execute_query, 3)

      endpoint =
        insert(:endpoint,
          user: user,
          backend: backend,
          language: :pg_sql,
          sandboxable: true,
          cache_duration_seconds: 60,
          query: "with src as (select 1 as a) select a from src"
        )

      for params <- [%{"sql" => "select a from src"}, %{"lql" => "a:1"}] do
        assert {:error, :sandboxing_disabled} = Endpoints.run_query(endpoint, params)
        assert {:error, :sandboxing_disabled} = Endpoints.run_cached_query(endpoint, params)
        assert {:error, :sandboxing_disabled} = Endpoints.get_transformed_query(endpoint, params)
      end
    end

    test "Supabase mode runs BigQuery double-quoted strings as PostgreSQL string literals", %{
      backend: backend,
      user: user
    } do
      stub_supabase_postgres_mode()

      assert {:ok, %{rows: [%{"a" => "hello"}]}} =
               Endpoints.run_query_string(user, {:bq_sql, ~s|select "hello" as a|},
                 backend_id: backend.id
               )
    end

    test "Supabase mode runs BigQuery double-quoted strings in IN lists as string literals", %{
      backend: backend,
      user: user
    } do
      stub_supabase_postgres_mode()

      assert {:ok, %{rows: [%{"a" => true}]}} =
               Endpoints.run_query_string(user, {:bq_sql, ~s|select 'x' in ("x", "y") as a|},
                 backend_id: backend.id
               )
    end

    test "a failed translation is not run untranslated", %{backend: backend, user: user} do
      stub_supabase_postgres_mode()

      stub(PostgresAdaptor, :transform_query, fn _query, _language, _context -> {:error, "no"} end)

      reject(PostgresAdaptor, :execute_query, 3)

      assert {:error, "The query could not be translated for this backend"} =
               Endpoints.run_query_string(user, {:bq_sql, "select 1 as testing"},
                 backend_id: backend.id
               )
    end
  end

  test "endpoint metrics - cache count" do
    user = insert(:user)
    endpoint = insert(:endpoint, user: user)
    assert endpoint.metrics == nil

    assert %_{
             metrics: %EndpointQuery.Metrics{
               cache_count: 0
             }
           } = Endpoints.calculate_endpoint_metrics(endpoint)

    _pid = start_supervised!({Logflare.Endpoints.ResultsCache, {endpoint, %{}, []}})

    assert %_{
             metrics: %EndpointQuery.Metrics{
               cache_count: 1
             }
           } = Endpoints.calculate_endpoint_metrics(endpoint)

    # accepts lists
    assert [
             %_{
               metrics: %EndpointQuery.Metrics{
                 cache_count: 1
               }
             }
           ] = Endpoints.calculate_endpoint_metrics([endpoint])
  end

  describe "single tenant mode using bigquery" do
    TestUtils.setup_single_tenant(supabase_mode: true)

    test "run_query/1 will exec a bq query" do
      expect(GoogleApi.BigQuery.V2.Api.Jobs, :bigquery_jobs_query, 1, fn _conn, _proj_id, opts ->
        assert opts[:body].query =~ "current_datetime"
        {:ok, TestUtils.gen_bq_response([%{"testing" => "123"}])}
      end)

      user = insert(:user)

      endpoint =
        insert(:endpoint,
          user: user,
          name: "my.date",
          language: :bq_sql,
          query: "select current_datetime() as testing"
        )

      assert {:ok, %{rows: [%{"testing" => _}]}} = Endpoints.run_query(endpoint)
    end
  end

  describe "default_language/0" do
    test "is BigQuery SQL outside single-tenant PostgreSQL" do
      assert EndpointQuery.default_language() == :bq_sql
      assert EndpointQuery.map_backend_to_language(nil, false) == :bq_sql
    end
  end

  describe "derive_language_from_backend_id/1" do
    test "returns `:bq_sql` for nil" do
      assert Endpoints.derive_language_from_backend_id(nil) == :bq_sql
    end

    test "returns `:bq_sql` for empty string" do
      assert Endpoints.derive_language_from_backend_id("") == :bq_sql
    end

    test "returns `:bq_sql` for invalid string" do
      assert Endpoints.derive_language_from_backend_id("invalid") == :bq_sql
    end

    test "returns `:bq_sql` for non-existent backend id" do
      assert Endpoints.derive_language_from_backend_id(999_999) == :bq_sql
    end

    test "returns correct language for clickhouse backend" do
      user = insert(:user)
      backend = insert(:backend, user: user, type: :clickhouse)

      assert Endpoints.derive_language_from_backend_id(backend.id) == :ch_sql
      assert Endpoints.derive_language_from_backend_id(to_string(backend.id)) == :ch_sql
    end

    test "returns correct language for postgres backend" do
      user = insert(:user)
      backend = insert(:backend, user: user, type: :postgres)

      # In supabase mode, postgres should return :bq_sql
      assert Endpoints.derive_language_from_backend_id(backend.id) == :pg_sql
    end
  end

  describe "enable_dynamic_reservation" do
    test "changeset/2 casts enable_dynamic_reservation" do
      user = insert(:user)

      changeset =
        Endpoints.change_query(%EndpointQuery{user: user}, %{
          "name" => "test-endpoint",
          "query" => "select 1",
          "enable_dynamic_reservation" => true
        })

      assert changeset.valid?
      assert Ecto.Changeset.get_change(changeset, :enable_dynamic_reservation) == true
    end

    test "enable_dynamic_reservation defaults to false" do
      endpoint = insert(:endpoint)
      assert endpoint.enable_dynamic_reservation == false
    end

    test "enable_dynamic_reservation can be persisted as true" do
      endpoint = insert(:endpoint, enable_dynamic_reservation: true)
      assert endpoint.enable_dynamic_reservation == true
    end
  end

  defp valid_endpoint_params(attrs \\ %{}) do
    Map.merge(
      %{
        name: "endpoint-#{System.unique_integer([:positive])}",
        query: "select current_datetime() as date",
        description: "endpoint description",
        language: :bq_sql,
        sandboxable: false,
        cache_duration_seconds: 60,
        proactive_requerying_seconds: 30,
        max_limit: 100,
        enable_auth: true,
        redact_pii: false,
        enable_dynamic_reservation: false,
        labels: "env"
      },
      attrs
    )
  end

  defp warm_endpoint_query_validation_caches(source) do
    user = Logflare.Users.Cache.get(source.user_id)

    Logflare.Billing.Cache.get_billing_account_by(user_id: user.id)
    Logflare.Billing.Cache.get_plan_by(name: "Free")
    Logflare.Billing.Cache.get_plan_by_user(user)
  end

  defp versions_for_endpoint(%EndpointQuery{} = endpoint) do
    endpoint
    |> PaperTrail.get_versions()
    |> Enum.sort_by(& &1.id)
  end

  defp expected_endpoint_snapshot(%EndpointQuery{} = endpoint, overrides \\ %{}) do
    %{
      "backend_id" => endpoint.backend_id,
      "cache_duration_seconds" => endpoint.cache_duration_seconds,
      "description" => endpoint.description,
      "enable_auth" => endpoint.enable_auth,
      "enable_dynamic_reservation" => endpoint.enable_dynamic_reservation,
      "filesystem_cache_policy" => endpoint.filesystem_cache_policy,
      "labels" => endpoint.labels,
      "language" => to_string(endpoint.language),
      "max_limit" => endpoint.max_limit,
      "name" => endpoint.name,
      "proactive_requerying_seconds" => endpoint.proactive_requerying_seconds,
      "query" => endpoint.query,
      "redact_pii" => endpoint.redact_pii,
      "sandboxable" => endpoint.sandboxable,
      "source_mapping" => endpoint.source_mapping
    }
    |> Map.merge(overrides)
  end

  defp assert_endpoint_version(endpoint, version_number, expected_origin) do
    assert version =
             Endpoints.get_endpoint_query_version(endpoint.id, version_number)

    assert version.origin == expected_origin
    assert version.meta["version_number"] == version_number

    assert version.meta["endpoint_snapshot"] ==
             expected_endpoint_snapshot(endpoint)

    version
  end

  defp stub_supabase_postgres_mode do
    stub(SingleTenant, :backend_type, fn -> :postgres end)
    stub(SingleTenant, :bigquery_sql_on_postgres?, fn -> true end)
    stub(SingleTenant, :postgres_backend_adapter_opts, fn -> [] end)
  end
end
