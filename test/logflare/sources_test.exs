defmodule Logflare.SourcesTest do
  use Logflare.DataCase

  import ExUnit.CaptureLog

  alias Logflare.Billing
  alias Logflare.Google.BigQuery
  alias Logflare.Google.BigQuery.GenUtils
  alias Logflare.Sources.Source
  alias Logflare.Sources
  alias Logflare.SourceSchemas
  alias Logflare.Backends
  alias Logflare.Users
  alias Logflare.Sources.Counters
  alias Logflare.Sources.Source.BigQuery.Schema
  alias Logflare.Sources.Source.RateCounterServer
  alias Logflare.Backends.SourceRegistry
  alias Logflare.Backends.SourceSup

  describe "default ingest opt-in" do
    setup do
      insert(:plan)
      user = insert(:user)
      {:ok, user: user}
    end

    test "new sources are opted in by default", %{user: user} do
      assert {:ok, %Source{default_ingest_backend_enabled?: true} = source} =
               Sources.create_source(%{name: "opted-in"}, user)

      assert Sources.get(source.id).default_ingest_backend_enabled? == true
    end

    test "new sources can be created opted out", %{user: user} do
      assert {:ok, %Source{default_ingest_backend_enabled?: false} = source} =
               Sources.create_source(
                 %{name: "opted-out", default_ingest_backend_enabled?: false},
                 user
               )

      assert Sources.get(source.id).default_ingest_backend_enabled? == false
    end

    test "new sources can be created opted out with string keys", %{user: user} do
      assert {:ok, %Source{default_ingest_backend_enabled?: false}} =
               Sources.create_source(
                 %{"name" => "opted-out", "default_ingest_backend_enabled?" => "false"},
                 user
               )
    end

    test "new sources opted in explicitly stay opted in", %{user: user} do
      assert {:ok, %Source{default_ingest_backend_enabled?: true}} =
               Sources.create_source(
                 %{name: "opted-in", default_ingest_backend_enabled?: true},
                 user
               )
    end

    test "system sources are created opted out", %{user: user} do
      sources = Sources.create_user_system_sources(user.id)

      assert sources != []
      assert Enum.all?(sources, &(&1.default_ingest_backend_enabled? == false))
    end

    test "set_default_ingest_opt_in/2 flips every non-system source of the user", %{user: user} do
      opted_out = insert(:source, user: user, default_ingest_backend_enabled?: false)
      already_in = insert(:source, user: user, default_ingest_backend_enabled?: true)

      other_user_source =
        insert(:source, user: insert(:user), default_ingest_backend_enabled?: false)

      [system | _] = Sources.create_user_system_sources(user.id)

      assert {:ok, 1} = Sources.set_default_ingest_opt_in(user.id, true)

      assert Sources.get(opted_out.id).default_ingest_backend_enabled? == true
      assert Sources.get(already_in.id).default_ingest_backend_enabled? == true
      assert Sources.get(other_user_source.id).default_ingest_backend_enabled? == false
      assert Sources.get(system.id).default_ingest_backend_enabled? == false

      assert {:ok, 2} = Sources.set_default_ingest_opt_in(user.id, false)
      assert Sources.get(opted_out.id).default_ingest_backend_enabled? == false
      assert Sources.get(already_in.id).default_ingest_backend_enabled? == false
    end

    test "set_default_ingest_opt_in/2 skips sources managed by IaC", %{user: user} do
      unmanaged = insert(:source, user: user, default_ingest_backend_enabled?: false)

      managed =
        insert(:source,
          user: user,
          default_ingest_backend_enabled?: false,
          managed_by: "logflare-iac"
        )

      assert {:ok, 1} = Sources.set_default_ingest_opt_in(user.id, true)
      assert Sources.get(unmanaged.id).default_ingest_backend_enabled? == true
      assert Sources.get(managed.id).default_ingest_backend_enabled? == false
    end

    test "set_default_ingest_opt_in/2 busts the cached source", %{user: user} do
      source = insert(:source, user: user, default_ingest_backend_enabled?: false)
      assert Sources.Cache.get_by_id(source.id).default_ingest_backend_enabled? == false

      assert {:ok, 1} = Sources.set_default_ingest_opt_in(user.id, true)

      assert Sources.Cache.get_by_id(source.id).default_ingest_backend_enabled? == true
    end

    test "set_default_ingest_opt_in/2 treats a NULL flag as not opted in", %{user: user} do
      source = insert(:source, user: user)
      null_column!(source, :default_ingest_backend_enabled)

      assert {:ok, 1} = Sources.set_default_ingest_opt_in(user.id, true)
      assert Sources.get(source.id).default_ingest_backend_enabled? == true
    end

    test "set_default_ingest_opt_in/2 treats a NULL system_source as a regular source", %{
      user: user
    } do
      source = insert(:source, user: user, default_ingest_backend_enabled?: false)
      null_column!(source, :system_source)

      assert {:ok, 1} = Sources.set_default_ingest_opt_in(user.id, true)
      assert Sources.get(source.id).default_ingest_backend_enabled? == true
    end

    test "set_default_ingest_opt_in/2 still skips real system sources", %{user: user} do
      system =
        insert(:source,
          user: user,
          system_source: true,
          system_source_type: :logs,
          default_ingest_backend_enabled?: false
        )

      assert {:ok, 0} = Sources.set_default_ingest_opt_in(user.id, true)
      assert Sources.get(system.id).default_ingest_backend_enabled? == false
    end

    test "count_default_ingest_opt_in/1 counts the sources set_default_ingest_opt_in/2 updates",
         %{user: user} do
      insert(:source, user: user, default_ingest_backend_enabled?: true)
      null_system = insert(:source, user: user, default_ingest_backend_enabled?: false)
      null_column!(null_system, :system_source)
      null_flag = insert(:source, user: user)
      null_column!(null_flag, :default_ingest_backend_enabled)
      insert(:source, user: insert(:user), default_ingest_backend_enabled?: true)
      Sources.create_user_system_sources(user.id)

      assert %{eligible: 3, opted_in: 1} = Sources.count_default_ingest_opt_in(user.id)

      assert {:ok, 2} = Sources.set_default_ingest_opt_in(user.id, true)
      assert %{eligible: 3, opted_in: 3} = Sources.count_default_ingest_opt_in(user.id)
    end

    test "count_default_ingest_opt_in/1 leaves out sources managed by IaC", %{user: user} do
      insert(:source, user: user, default_ingest_backend_enabled?: false)
      insert(:source, user: user, default_ingest_backend_enabled?: true)

      insert(:source,
        user: user,
        default_ingest_backend_enabled?: false,
        managed_by: "logflare-iac"
      )

      insert(:source,
        user: user,
        default_ingest_backend_enabled?: true,
        managed_by: "logflare-iac"
      )

      assert %{eligible: 2, opted_in: 1} = Sources.count_default_ingest_opt_in(user.id)

      assert {:ok, 1} = Sources.set_default_ingest_opt_in(user.id, true)
      assert %{eligible: 2, opted_in: 2} = Sources.count_default_ingest_opt_in(user.id)

      assert {:ok, 2} = Sources.set_default_ingest_opt_in(user.id, false)
      assert %{eligible: 2, opted_in: 0} = Sources.count_default_ingest_opt_in(user.id)
    end
  end

  defp null_column!(source, column) do
    {1, _} =
      Logflare.Repo.update_all(
        Ecto.Query.from(s in "sources", where: s.id == ^source.id),
        set: [{column, nil}]
      )

    :ok
  end

  describe "changesets" do
    setup do
      [plan: insert(:plan)]
    end

    test "update_by_user_changeset" do
      source = insert(:source, user: insert(:user), labels: "initial=label")

      assert %Ecto.Changeset{changes: changes} = Source.update_by_user_changeset(source, %{})
      assert changes == %{}

      assert %Ecto.Changeset{changes: changes} =
               Source.update_by_user_changeset(source, %{labels: "test=some_label"})

      assert changes == %{labels: "test=some_label"}
    end

    test "source updates cannot change the source token" do
      source = insert(:source, user: insert(:user))
      attrs = %{description: "updated description", token: Ecto.UUID.generate()}

      for changeset <- [
            Source.changeset(source, attrs),
            Source.update_by_user_changeset(source, attrs)
          ] do
        assert Ecto.Changeset.get_change(changeset, :description) == "updated description"
        assert Ecto.Changeset.get_field(changeset, :token) == source.token
      end
    end

    test "bug: update_by_user_changeset  empty string should clear labels" do
      source = insert(:source, user: insert(:user), labels: "status=m.level")

      changeset = Source.update_by_user_changeset(source, %{})
      assert Ecto.Changeset.get_field(changeset, :labels) == "status=m.level"

      changeset = Source.update_by_user_changeset(source, %{labels: ""})
      assert Ecto.Changeset.get_field(changeset, :labels) == ""
    end

    test "update_by_user_changeset trims description and turns blank into nil" do
      source = insert(:source, user: insert(:user), description: "existing description")

      assert %Ecto.Changeset{changes: %{description: "trimmed description"}} =
               Source.update_by_user_changeset(source, %{description: "  trimmed description  "})

      assert %Ecto.Changeset{changes: %{description: nil}} =
               Source.update_by_user_changeset(source, %{description: "   "})
    end
  end

  describe "recommended_query_fields/1" do
    test "preserves required marker in suggested keys" do
      source =
        build(:source,
          bigquery_clustering_fields: "session_id",
          suggested_keys: "metadata.level!,m.user_id"
        )

      assert Source.recommended_query_fields(source) == [
               "session_id",
               "metadata.level!",
               "m.user_id"
             ]
    end

    test "query_field_name/1 and required_query_field?/1 normalize correctly" do
      assert Source.query_field_name("metadata.level!") == "metadata.level"
      assert Source.query_field_name("metadata.level") == "metadata.level"
      assert Source.required_query_field?("metadata.level!")
      refute Source.required_query_field?("metadata.level")
    end
  end

  describe "create_source/2" do
    setup do
      user = insert(:user)
      %{user: user}
    end

    test "creates a source for a given user and creates schema", %{
      user: %{id: user_id} = user
    } do
      insert(:plan, name: "Free")
      assert {:ok, source} = Sources.create_source(%{name: TestUtils.random_string()}, user)
      assert %Source{user_id: ^user_id} = source
      assert SourceSchemas.get_source_schema_by(source_id: source.id)
    end

    test "creates a source with different retention", %{
      user: user
    } do
      insert(:plan, name: "Free", limit_source_ttl: :timer.hours(24) * 20)

      assert {:ok, %Source{retention_days: 10}} =
               Sources.create_source(%{name: "some name", retention_days: 10}, user)
    end
  end

  describe "create_source_with/3" do
    setup do
      insert(:plan, name: "Free")
      %{user: insert(:user)}
    end

    test "runs the callback on the new source inside the insert's transaction", %{user: user} do
      name = TestUtils.random_string()

      assert {:ok, %Source{name: ^name} = source} =
               Sources.create_source_with(%{name: name}, user, fn source ->
                 assert Repo.in_transaction?()
                 {:ok, source.id}
               end)

      assert Sources.get(source.id)
      assert SourceSchemas.get_source_schema_by(source_id: source.id)
    end

    test "rolls back the insert and skips the schema and start when the callback fails", %{
      user: user
    } do
      reject(Logflare.Sources.Source.Supervisor, :start_source, 1)
      name = TestUtils.random_string()

      assert {:error, :rules_failed} =
               Sources.create_source_with(%{name: name}, user, fn _source ->
                 {:error, :rules_failed}
               end)

      refute Repo.get_by(Source, name: name)
    end
  end

  describe "update_source_by_user_with/3" do
    setup do
      insert(:plan, name: "Free", limit_source_ttl: :timer.hours(24) * 20)
      user = insert(:user)
      %{source: insert(:source, user: user, description: "before")}
    end

    test "commits the update and the callback's writes together", %{source: source} do
      assert {:ok, %Source{description: "after"}} =
               Sources.update_source_by_user_with(source, %{"description" => "after"}, fn s ->
                 assert Repo.in_transaction?()
                 {:ok, s}
               end)

      assert Sources.get(source.id).description == "after"
    end

    test "rolls back the update and skips BigQuery patches when the callback fails", %{
      source: source
    } do
      reject(BigQuery, :patch_table_ttl, 4)

      assert {:error, :rules_failed} =
               Sources.update_source_by_user_with(
                 source,
                 %{"description" => "after", "retention_days" => 12},
                 fn _source -> {:error, :rules_failed} end
               )

      assert Sources.get(source.id).description == "before"
    end
  end

  describe "delete_source/1" do
    setup do
      user = insert(:user)
      %{user: user}
    end

    test "deletes a source that has attached backends", %{user: user} do
      backend = insert(:backend, user: user)
      source = insert(:source, user: user, backends: [backend])

      assert {:ok, %Source{}} = Sources.delete_source(source)
      refute Sources.get(source.id)
      assert link_count("sources_backends", source.id) == 0
      assert Backends.get_backend(backend.id)
    end

    test "deletes a source with no backends", %{user: user} do
      source = insert(:source, user: user)

      assert {:ok, %Source{}} = Sources.delete_source(source)
      refute Sources.get(source.id)
    end
  end

  describe "BigQuery source side effects with a single-tenant ClickHouse default" do
    TestUtils.setup_single_tenant(backend_type: :clickhouse)

    setup do
      insert(:plan, name: "Free", limit_source_ttl: :timer.hours(24) * 20)
      [user: insert(:user)]
    end

    test "creates a source without creating a BigQuery schema", %{user: user} do
      assert {:ok, source} = Sources.create_source(%{name: TestUtils.random_string()}, user)
      refute SourceSchemas.get_source_schema_by(source_id: source.id)
    end

    test "updates TTL and clustering without patching a BigQuery table", %{user: user} do
      reject(BigQuery, :patch_table_ttl, 4)
      reject(BigQuery, :patch_table_clustering, 4)

      source = insert(:source, user: user, bigquery_clustering_fields: nil)

      assert {:ok, %Source{retention_days: 12, bigquery_clustering_fields: "session_id"}} =
               Sources.update_source(source, %{
                 retention_days: 12,
                 bigquery_clustering_fields: "session_id"
               })
    end
  end

  describe "update_source/2 with different retention_days" do
    setup do
      user = insert(:user)

      %{user: user}
    end

    test "valid retention days", %{
      user: user
    } do
      Logflare.Google.BigQuery
      |> expect(:patch_table_ttl, fn _source_id, _table_ttl, _dataset_id, _project_id ->
        {:ok, %Tesla.Env{}}
      end)

      insert(:plan, name: "Free", limit_source_ttl: :timer.hours(24) * 20)
      source = insert(:source, user: user)

      assert {:ok, %Source{retention_days: 12, bigquery_table_ttl: 12}} =
               Sources.update_source(source, %{retention_days: 12})
    end

    test "retention days exceeds", %{user: user} do
      insert(:plan, name: "Free", limit_source_ttl: :timer.hours(24))
      source = insert(:source, user: user)

      assert {:error, changeset} = Sources.update_source(source, %{retention_days: 12})
      assert {"ttl is over your plan limit", []} = changeset.errors[:retention_days]
    end
  end

  describe "update_source_by_user/2 disable/enable tailing" do
    setup do
      %{user: insert(:user)}
    end

    test "valid", %{user: user} do
      insert(:plan, name: "Free")
      source = insert(:source, user: user)

      assert {:ok, %Source{disable_tailing: true}} =
               Sources.update_source_by_user(source, %{disable_tailing: true})
    end
  end

  describe "hydrate_retention_days/1" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      {:ok, source: source}
    end

    test "sets retention_days from the user's plan", %{source: source} do
      assert %Source{retention_days: retention_days} = Sources.hydrate_retention_days(source)
      assert is_integer(retention_days)
    end

    test "returns nil for nil" do
      assert Sources.hydrate_retention_days(nil) == nil
    end

    test "returns an error when the user lookup cannot reach the database", %{source: source} do
      stub(Users.Cache, :get, fn _id -> {:error, :database_unavailable} end)

      assert {:error, :database_unavailable} = Sources.hydrate_retention_days(source)
    end

    test "returns an error when the plan lookup cannot reach the database", %{source: source} do
      stub(Billing.Cache, :get_plan_by_user, fn _user -> {:error, :database_unavailable} end)

      assert {:error, :database_unavailable} = Sources.hydrate_retention_days(source)
    end

    test "get_by/1 returns the error instead of raising", %{source: source} do
      stub(Users.Cache, :get, fn _id -> {:error, :database_unavailable} end)

      assert {:error, :database_unavailable} = Sources.get_by(id: source.id)
    end

    test "get_by_and_preload/1 returns the error instead of raising", %{source: source} do
      stub(Users.Cache, :get, fn _id -> {:error, :database_unavailable} end)

      assert {:error, :database_unavailable} = Sources.get_by_and_preload(id: source.id)
    end

    test "Sources.Cache.get_by/1 does not cache a source whose retention days could not be read",
         %{source: source} do
      stub(Users.Cache, :get, fn _id -> {:error, :database_unavailable} end)

      assert {:error, :database_unavailable} = Sources.Cache.get_by(id: source.id)

      stub(Users.Cache, :get, fn id -> call_original(Users.Cache, :get, [id]) end)

      assert %Source{retention_days: retention_days} = Sources.Cache.get_by(id: source.id)
      assert is_integer(retention_days)
    end
  end

  describe "list_sources_by_user/1" do
    setup do
      insert(:plan)
      :ok
    end

    test "lists sources for a given user" do
      user = insert(:user)
      insert(:source, user: user)
      assert [%Source{}] = Sources.list_sources_by_user(user)
      assert [] == insert(:user) |> Sources.list_sources_by_user()
    end
  end

  describe "lookups by token string" do
    setup do
      insert(:plan)
      source = insert(:source, user: insert(:user))
      {:ok, source: source}
    end

    test "an unknown token returns nil without creating an atom" do
      token = Ecto.UUID.generate()

      assert Sources.get_by(token: token) == nil
      assert Sources.Cache.get_by(token: token) == nil
      assert_raise ArgumentError, fn -> String.to_existing_atom(token) end
    end

    test "a known token returns the source with its atom token", %{source: source} do
      source_id = source.id
      token = Atom.to_string(source.token)

      assert %Source{id: ^source_id, token: token_atom} = Sources.get_by(token: token)
      assert token_atom == source.token
      assert %Source{id: ^source_id} = Sources.Cache.get_by(token: token)
    end

    test "a stored token with no atom on this node returns the source with an atom token" do
      token = Ecto.UUID.generate()
      %Source{id: source_id} = insert(:source, token: token, user: insert(:user))
      assert_raise ArgumentError, fn -> String.to_existing_atom(token) end

      assert %Source{id: ^source_id, token: token_atom} = Sources.get_by(token: token)
      assert token_atom == String.to_existing_atom(token)
    end

    test "a cached lookup of a stored token with no atom on this node returns the source" do
      token = Ecto.UUID.generate()
      %Source{id: source_id} = insert(:source, token: token, user: insert(:user))
      assert_raise ArgumentError, fn -> String.to_existing_atom(token) end

      assert %Source{id: ^source_id, token: token_atom} = Sources.Cache.get_by(token: token)
      assert token_atom == String.to_existing_atom(token)
    end
  end

  describe "get_source_by_user_access_and_preload/2" do
    test "get_source_by_user_access_and_preload/2" do
      insert(:plan)
      owner = insert(:user)
      team_user = insert(:team_user, email: owner.email)
      %Source{id: source_id} = insert(:source, user: owner)
      %Source{id: other_source_id} = insert(:source, user: team_user.team.user)
      %Source{id: forbidden_source_id} = insert(:source, user: build(:user))

      assert %Source{id: ^source_id} =
               Sources.get_by_user_access(owner, source_id)

      assert %Source{id: ^source_id} =
               Sources.get_by_user_access(team_user, source_id)

      assert %Source{id: ^other_source_id} =
               Sources.get_by_user_access(team_user, other_source_id)

      assert nil == Sources.get_by_user_access(owner, forbidden_source_id)
      assert nil == Sources.get_by_user_access(team_user, forbidden_source_id)
    end
  end

  describe "get_bq_schema/1" do
    setup do
      user = Users.get_by(email: System.get_env("LOGFLARE_TEST_USER_WITH_SET_IAM"))
      source = insert(:source, token: TestUtils.gen_uuid_atom(), rules: [], user_id: user.id)
      plan = insert(:plan, limit_source_fields_limit: 500)

      start_supervised!(Schema,
        source: source,
        plan: plan,
        bigquery_project_id: "some-id",
        bigquery_dataset_id: "some-id"
      )

      %{source: source}
    end

    @tag :failing
    test "fetches schema for given source", %{source: source, user: user} do
      source_id = source.token

      %{
        bigquery_table_ttl: bigquery_table_ttl,
        bigquery_dataset_location: bigquery_dataset_location,
        bigquery_project_id: bigquery_project_id,
        bigquery_dataset_id: bigquery_dataset_id
      } = GenUtils.get_bq_user_info(source_id)

      BigQuery.init_table!(
        user.id,
        source_id,
        bigquery_project_id,
        bigquery_table_ttl,
        bigquery_dataset_location,
        bigquery_dataset_id
      )

      schema = %GoogleApi.BigQuery.V2.Model.TableSchema{
        fields: [
          %GoogleApi.BigQuery.V2.Model.TableFieldSchema{
            categories: nil,
            description: nil,
            fields: nil,
            mode: "NULLABLE",
            name: "event_message",
            policyTags: nil,
            type: "STRING"
          },
          %GoogleApi.BigQuery.V2.Model.TableFieldSchema{
            categories: nil,
            description: nil,
            fields: nil,
            mode: "NULLABLE",
            name: "id",
            policyTags: nil,
            type: "STRING"
          },
          %GoogleApi.BigQuery.V2.Model.TableFieldSchema{
            categories: nil,
            description: nil,
            fields: nil,
            mode: "REQUIRED",
            name: "timestamp",
            policyTags: nil,
            type: "TIMESTAMP"
          }
        ]
      }

      assert {:ok, _} =
               BigQuery.patch_table(source_id, schema, bigquery_dataset_id, bigquery_project_id)

      {:ok, left_schema} = Sources.get_bq_schema(source)
      assert left_schema == schema
    end
  end

  describe "preload_for_dashboard/1" do
    setup do
      insert(:plan)
      [user: insert(:user)]
    end

    test "returns an empty list for empty input" do
      assert Sources.preload_for_dashboard([]) == []
    end

    test "preloads only the required fields", %{user: user} do
      sources = insert_list(3, :source, %{user_id: user.id})
      assocs = Sources.Source.__schema__(:associations)
      sources = Enum.map(sources, &Ecto.reset_fields(&1, assocs))
      sources = Sources.preload_for_dashboard(sources)

      assert Enum.all?(sources, &Ecto.assoc_loaded?(&1.user))
      assert Enum.all?(sources, &Ecto.assoc_loaded?(&1.backends))
      assert Enum.all?(sources, &Ecto.assoc_loaded?(&1.user.team))
      assert Enum.all?(sources, &Ecto.assoc_loaded?(&1.source_schema))

      refute Enum.any?(sources, &Ecto.assoc_loaded?(&1.rules))
    end

    test "sorts data by name and favorite flag", %{user: user} do
      source_1 = insert(:source, %{user: user, name: "C"})
      source_2 = insert(:source, %{user: user, name: "B", favorite: true})
      source_3 = insert(:source, %{user: user, name: "A"})
      sources = Sources.preload_for_dashboard([source_1, source_2, source_3])

      assert Enum.map(sources, & &1.name) == Enum.map([source_2, source_3, source_1], & &1.name)
    end

    test "association query count does not scale with source count", %{user: user} do
      assocs = Sources.Source.__schema__(:associations)

      count_queries = fn sources ->
        sources = Enum.map(sources, &Ecto.reset_fields(&1, assocs))

        {:ok, counter} = Agent.start_link(fn -> 0 end)

        handler_id = {:preload_for_dashboard_query_count, make_ref()}

        :telemetry.attach(
          handler_id,
          [:logflare, :repo, :query],
          fn _event, _measurements, metadata, _config ->
            if metadata.source in ["users", "teams", "backends", "source_schemas"] do
              Agent.update(counter, &(&1 + 1))
            end
          end,
          nil
        )

        Sources.preload_for_dashboard(sources)

        count = Agent.get(counter, & &1)
        :telemetry.detach(handler_id)
        Agent.stop(counter)
        count
      end

      one_source = insert_list(1, :source, %{user_id: user.id})
      many_sources = insert_list(20, :source, %{user_id: user.id})

      one_source_query_count = count_queries.(one_source)
      many_sources_query_count = count_queries.(many_sources)

      assert one_source_query_count == many_sources_query_count
    end
  end

  describe "Source.Supervisor" do
    setup do
      Logflare.Google.BigQuery
      |> stub(:init_table!, fn _, _, _, _, _, _ -> :ok end)

      insert(:plan)

      on_exit(fn ->
        for {_id, child, _, _} <- DynamicSupervisor.which_children(Logflare.Backends.SourcesSup) do
          DynamicSupervisor.terminate_child(Logflare.Backends.SourcesSup, child)
        end
      end)

      {:ok, user: insert(:user)}
    end

    test "start_source/1, lookup/2, delete_source/1", %{user: user} do
      Logflare.Google.BigQuery
      |> expect(:delete_table, fn _token -> :ok end)
      |> expect(:init_table!, fn _, _, _, _, _, _ -> :ok end)

      %{token: token} = insert(:source, user: user)
      start_supervised!(Source.Supervisor)
      # TODO: cast should return :ok
      assert {:ok, ^token} = Source.Supervisor.start_source(token)
      TestUtils.retry_assert(fn -> assert {:ok, _pid} = Backends.lookup(SourceSup, token) end)
      assert {:ok, ^token} = Source.Supervisor.delete_source(token)

      TestUtils.retry_assert(fn ->
        assert {:error, :not_started} = Backends.lookup(SourceSup, token)
      end)
    end

    test "reset_source/1", %{user: user} do
      %{token: token} = insert(:source, user: user)
      start_supervised!(Source.Supervisor)
      # TODO: cast should return :ok
      assert {:ok, ^token} = Source.Supervisor.start_source(token)

      pid =
        TestUtils.retry_assert(fn ->
          assert {:ok, pid} = Backends.lookup(SourceSup, token)
          pid
        end)

      assert {:ok, ^token} = Source.Supervisor.reset_source(token)

      TestUtils.retry_assert(fn ->
        assert {:ok, new_pid} = Backends.lookup(SourceSup, token)
        assert new_pid != pid
      end)
    end

    test "able to start supervision tree", %{user: user} do
      source = insert(:source, user_id: user.id)

      start_supervised!(Source.Supervisor)
      assert :ok = Source.Supervisor.ensure_started(source)

      TestUtils.retry_assert(fn ->
        assert {:ok, _pid} = Backends.lookup(SourceSup, source.token)
        assert Backends.cached_pending_buffer_len(source) == 0
      end)
    end

    test "able to reset supervision tree", %{user: user} do
      source = insert(:source, user_id: user.id)

      start_supervised!(Source.Supervisor)
      assert :ok = Source.Supervisor.ensure_started(source)

      pid =
        TestUtils.retry_assert(fn ->
          assert {:ok, pid} = Backends.lookup(SourceSup, source.token)
          pid
        end)

      assert {:ok, _} = Source.Supervisor.reset_source(source.token)
      assert {:ok, _} = Source.Supervisor.reset_source(source.token)

      TestUtils.retry_assert(fn ->
        assert {:ok, new_pid} = Backends.lookup(SourceSup, source.token)
        assert pid != new_pid
        assert Backends.cached_pending_buffer_len(source) == 0
      end)
    end

    test "concurrent start attempts", %{user: user} do
      source = insert(:source, user_id: user.id)
      start_supervised!(Source.Supervisor)
      assert :ok = Source.Supervisor.ensure_started(source)

      assert :ok = Source.Supervisor.ensure_started(source)
      assert :ok = Source.Supervisor.ensure_started(source)
      assert :ok = Source.Supervisor.ensure_started(source)
      assert :ok = Source.Supervisor.ensure_started(source)

      TestUtils.retry_assert(fn ->
        assert {:ok, _pid} = Backends.lookup(SourceSup, source.token)
        assert Backends.cached_pending_buffer_len(source) == 0
      end)
    end

    test "terminating Source.Supervisor does not bring everything down", %{user: user} do
      source = insert(:source, user_id: user.id)
      pid = start_supervised!(Source.Supervisor)
      assert :ok = Source.Supervisor.ensure_started(source)

      prev_pid =
        TestUtils.retry_assert(fn ->
          assert {:ok, prev_pid} = Backends.lookup(SourceSup, source.token)
          prev_pid
        end)

      Process.exit(pid, :kill)

      TestUtils.retry_assert(fn ->
        assert {:ok, pid} = Backends.lookup(SourceSup, source.token)
        assert prev_pid == pid
      end)
    end

    test "should start broadcasting metrics on ingest", %{user: user} do
      source = insert(:source, user_id: user.id)
      pid = start_supervised!(Source.Supervisor)
      assert :ok = Source.Supervisor.ensure_started(source)

      prev_pid =
        TestUtils.retry_assert(fn ->
          assert {:ok, prev_pid} = Backends.lookup(SourceSup, source.token)
          prev_pid
        end)

      Process.exit(pid, :kill)

      TestUtils.retry_assert(fn ->
        assert {:ok, pid} = Backends.lookup(SourceSup, source.token)
        assert prev_pid == pid
      end)
    end
  end

  describe "Source.Supervisor with a single-tenant ClickHouse default" do
    TestUtils.setup_single_tenant(backend_type: :clickhouse)

    setup do
      reject(BigQuery, :init_table!, 6)
      reject(BigQuery, :delete_table, 1)

      insert(:plan)
      user = insert(:user)

      on_exit(fn ->
        for {_id, child, _, _} <- DynamicSupervisor.which_children(Logflare.Backends.SourcesSup) do
          DynamicSupervisor.terminate_child(Logflare.Backends.SourcesSup, child)
        end
      end)

      [user: user]
    end

    test "starts and deletes a source without BigQuery table lifecycle calls", %{user: user} do
      %{token: token} = source = insert(:source, user: user)
      Sources.Cache.get_by_id(source.id)
      start_supervised!(Source.Supervisor)

      assert {:ok, ^token} = Source.Supervisor.start_source(token)
      TestUtils.retry_assert(fn -> assert {:ok, _pid} = Backends.lookup(SourceSup, source) end)

      assert {:ok, ^token} = Source.Supervisor.reset_source(token)
      assert {:ok, ^token} = Source.Supervisor.delete_source(token)

      TestUtils.retry_assert(fn ->
        assert {:error, :not_started} = Backends.lookup(SourceSup, source)
      end)
    end
  end

  test "ingest_ets_tables_started?/0" do
    assert Sources.ingest_ets_tables_started?()
  end

  describe "shutdown_idle_sources/0" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)
      Sources.Cache.get_by_id(source.id)
      :ok = Backends.start_source_sup(source)
      {:ok, source: source, user: user}
    end

    test "shuts down sources with 0 avg rate and 0 pending items", %{source: source} do
      # Add a 10-minute old event
      ten_minutes_ago = DateTime.utc_now() |> DateTime.add(-10 * 60, :second)
      old_event = build(:log_event, source: source, ingested_at: ten_minutes_ago)
      Backends.IngestEventQueue.add_to_table({source.id, nil, nil}, [old_event])

      {:ok, [pointer], _tid} =
        Backends.IngestEventQueue.pop_pending_pointers({source.id, nil, nil}, 1)

      Backends.IngestEventQueue.record_recent_event({source.id, nil}, old_event)
      Backends.IngestEventQueue.delete_id(pointer.tid, pointer.gen_event_id)

      TestUtils.retry_assert(fn ->
        assert Backends.source_sup_started?(source)
        assert Sources.get_source_metrics_for_ingest(source).avg == 0
        assert [_event] = Backends.list_recent_logs_local(source, 1)
      end)

      :ok = Sources.shutdown_idle_sources()

      TestUtils.retry_assert(fn ->
        refute Backends.source_sup_started?(source)
      end)
    end

    test "does NOT shut down sources with active ingest", %{source: source} do
      Counters.increment(source.token, 1)
      RateCounterServer.handle_info(:put_rate, source.token)

      assert Sources.get_source_metrics_for_ingest(source).avg > 0

      :ok = Sources.shutdown_idle_sources()
      assert Backends.source_sup_started?(source)
    end

    test "does NOT shut down sources with pending items", %{source: source} do
      event = build(:log_event, source: source)
      Backends.IngestEventQueue.add_to_table({source.id, nil}, [event])
      assert Backends.source_sup_started?(source)
      :ok = Sources.shutdown_idle_sources()
      assert Backends.source_sup_started?(source)
    end

    test "does NOT shut down sources with recent logs within 5 minutes", %{source: source} do
      event = build(:log_event, source: source, ingested_at: DateTime.utc_now())
      Backends.IngestEventQueue.add_to_table({source.id, nil, nil}, [event])

      {:ok, [pointer], _tid} =
        Backends.IngestEventQueue.pop_pending_pointers({source.id, nil, nil}, 1)

      Backends.IngestEventQueue.record_recent_event({source.id, nil}, event)
      Backends.IngestEventQueue.delete_id(pointer.tid, pointer.gen_event_id)

      TestUtils.retry_assert(fn ->
        assert [_event] = Backends.list_recent_logs_local(source, 1)
      end)

      :ok = Sources.shutdown_idle_sources()
      assert Backends.source_sup_started?(source)
    end
  end

  describe "shutdown_idle_sources/0 with a single-tenant ClickHouse default" do
    TestUtils.setup_single_tenant(backend_type: :clickhouse)

    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user)

      backend = Backends.get_default_backend(user)

      Sources.Cache.get_by_id(source.id)
      :ok = Backends.start_source_sup(source)

      {:ok, source: source, backend: backend}
    end

    test "shuts down idle sources without removing their pending ClickHouse events", %{
      source: source,
      backend: backend
    } do
      idle = insert(:source, user_id: source.user_id)
      Sources.Cache.get_by_id(idle.id)
      :ok = Backends.start_source_sup(idle)

      event =
        build(:log_event, source: source, ingested_at: DateTime.add(DateTime.utc_now(), -600))

      queue_key = {:consolidated, backend.id}
      Backends.IngestEventQueue.upsert_tid({:consolidated, backend.id, self()})
      Backends.IngestEventQueue.add_to_table(queue_key, [event])

      assert Backends.system_default_ingest_queue_key(source) == queue_key
      assert Backends.IngestEventQueue.total_pending(queue_key) == 1
      TestUtils.retry_assert(fn -> assert Backends.source_sup_started?(source) end)
      assert Backends.source_sup_started?(idle)
      :ok = Sources.shutdown_idle_sources()

      TestUtils.retry_assert(fn ->
        refute Backends.source_sup_registered?(source)
        refute Backends.source_sup_registered?(idle)
      end)

      assert Backends.IngestEventQueue.total_pending(queue_key) == 1
    end
  end

  describe "list_sources/1" do
    setup do
      insert(:plan)
      [user: insert(:user)]
    end

    test "list_sources/1 with backend_id filter", %{user: user} do
      backend1 = insert(:backend, user: user)
      backend2 = insert(:backend, user: user)

      source1 = insert(:source, user: user)
      source2 = insert(:source, user: user)
      source3 = insert(:source, user: user)

      {:ok, _} = Logflare.Backends.update_source_backends(source1, [backend1])
      {:ok, _} = Logflare.Backends.update_source_backends(source2, [backend2])
      {:ok, _} = Logflare.Backends.update_source_backends(source3, [backend1])

      results = Sources.list_sources(backend_id: backend1.id)
      assert length(results) == 2

      result_ids = Enum.map(results, & &1.id) |> Enum.sort()
      expected_ids = [source1.id, source3.id] |> Enum.sort()
      assert result_ids == expected_ids
    end

    test "list_sources/1 with default_ingest_backend_enabled? filter", %{user: user} do
      source1 = insert(:source, user: user, default_ingest_backend_enabled?: true)
      _source2 = insert(:source, user: user, default_ingest_backend_enabled?: false)
      source3 = insert(:source, user: user, default_ingest_backend_enabled?: true)

      results = Sources.list_sources(default_ingest_backend_enabled?: true)
      assert length(results) == 2

      result_ids = Enum.map(results, & &1.id) |> Enum.sort()
      expected_ids = [source1.id, source3.id] |> Enum.sort()
      assert result_ids == expected_ids

      assert Enum.all?(results, &(&1.default_ingest_backend_enabled? == true))
    end

    test "list_sources/1 with combined backend_id and default_ingest filters", %{user: user} do
      backend = insert(:backend, user: user)

      source1 =
        insert(:source,
          user: user,
          default_ingest_backend_enabled?: true
        )

      source2 =
        insert(:source,
          user: user,
          default_ingest_backend_enabled?: false
        )

      source3 =
        insert(:source,
          user: user,
          default_ingest_backend_enabled?: true
        )

      {:ok, _} = Logflare.Backends.update_source_backends(source1, [backend])
      {:ok, _} = Logflare.Backends.update_source_backends(source2, [backend])
      {:ok, _} = Logflare.Backends.update_source_backends(source3, [backend])

      results =
        Sources.list_sources(
          backend_id: backend.id,
          default_ingest_backend_enabled?: true
        )

      assert length(results) == 2
      result_ids = Enum.map(results, & &1.id) |> Enum.sort()
      expected_ids = [source1.id, source3.id] |> Enum.sort()
      assert result_ids == expected_ids
    end

    test "list_sources/1 ignores unknown filters", %{user: user} do
      source1 = insert(:source, user: user)
      source2 = insert(:source, user: user)

      # Unknown filter should be ignored
      results = Sources.list_sources(unknown_filter: "ignored", user_id: user.id)
      assert length(results) == 2

      result_ids = Enum.map(results, & &1.id) |> Enum.sort()
      expected_ids = [source1.id, source2.id] |> Enum.sort()
      assert result_ids == expected_ids
    end

    test "list_sources/1 does not hydrate retention_days by default", %{user: user} do
      insert(:source, user: user)
      insert(:source, user: user)

      results = Sources.list_sources(user_id: user.id)
      assert Enum.all?(results, &(&1.retention_days == nil))
    end

    test "list_sources/1 hydrates retention_days when hydrate_retention_days?: true", %{
      user: user
    } do
      insert(:source, user: user)

      [result] = Sources.list_sources(user_id: user.id, hydrate_retention_days?: true)
      refute is_nil(result.retention_days)
    end
  end

  describe "stop_source_local/1" do
    setup do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user_id: user.id)
      {:ok, source: source}
    end

    test "stops SourceSup and doesn't restart", %{source: source} do
      assert :ok = Backends.start_source_sup(source)
      assert {:ok, pid} = Backends.lookup(SourceSup, source)
      assert [{^pid, _}] = Registry.lookup(SourceRegistry, {source.id, SourceSup})

      assert :ok = Source.Supervisor.stop_source_local(source)
      Process.sleep(100)

      refute Process.alive?(pid)
      assert [] = Registry.lookup(SourceRegistry, {source.id, SourceSup})
      assert {:error, :not_started} = Backends.lookup(SourceSup, source)
    end

    test "abnormal exit restarts SourceSup", %{source: source} do
      # SourceSup's rate counter reads BigQuery at startup; stub it before starting the tree.
      stub(BigQuery, :get_table, fn _source_token -> {:error, :not_found} end)

      # Also clean up if an assertion fails before the explicit stop below.
      on_exit(fn -> Backends.stop_source_sup(source) end)

      assert :ok = Backends.start_source_sup(source)
      assert {:ok, pid} = Backends.lookup(SourceSup, source)

      # The crash is deliberate; verify its log without printing it in passing runs.
      assert capture_log(fn ->
               Logflare.Utils.try_to_stop_process(pid, :abnormal)
             end) =~ "** (stop) :abnormal"

      refute Process.alive?(pid)

      pid2 =
        TestUtils.retry_assert(fn ->
          assert {:ok, pid2} = Backends.lookup(SourceSup, source)
          assert pid != pid2
          pid2
        end)

      # Registration precedes initialization; wait for the supervisor to start its children.
      assert [_ | _] = Supervisor.which_children(pid2)

      # Stop the restarted tree before its database fixtures and stubs are cleaned up.
      assert :ok = Backends.stop_source_sup(source)
      refute Process.alive?(pid2)
      assert {:error, :not_started} = Backends.lookup(SourceSup, source)
    end
  end

  describe "system sources" do
    setup do
      insert(:plan)
      %{user: insert(:user)}
    end

    test "create_alerts_source/1 creates system.alerts once", %{user: user} do
      assert {:ok, %Source{id: id}} = Sources.create_alerts_source(user.id)
      assert {:ok, %Source{id: nil}} = Sources.create_alerts_source(user.id)
      assert is_integer(id)

      assert [%Source{name: "system.alerts", default_ingest_backend_enabled?: false}] =
               Sources.list_system_sources_by_user(user.id)
    end

    test "create_user_system_sources/1 creates system sources with correct partition type", %{
      user: user
    } do
      sources = Sources.create_user_system_sources(user.id)

      assert length(sources) == length(Source.system_source_types())

      for source <- sources do
        assert source.system_source == true
        assert source.system_source_type in Source.system_source_types()
        assert source.favorite == true
        assert source.bq_table_partition_type == :timestamp
        assert source.user_id == user.id
        assert String.starts_with?(source.name, "system.")
      end
    end

    for existing <- [[:logs], [:traces, "retired"]] do
      test "create_user_system_sources/1 with existing system sources #{inspect(existing)}", %{
        user: user
      } do
        before = insert_system_sources(user, unquote(existing))
        types = Enum.sort(Source.system_source_types())

        assert ^types =
                 user.id
                 |> Sources.create_user_system_sources()
                 |> Enum.map(& &1.system_source_type)
                 |> Enum.sort()

        assert ^before = Map.take(raw_system_source_types(user), Map.keys(before))
      end
    end

    test "create_missing_system_sources/0 with users in different states" do
      test_pid = self()

      stub(Source.Supervisor, :reset_source, fn token ->
        send(test_pid, {:reset_source, token})
        {:ok, token}
      end)

      users =
        for {monitoring?, existing} <- [
              {true, []},
              {true, [:logs]},
              {true, [:traces, "retired"]},
              {false, []}
            ] do
          user = insert(:user, system_monitoring: monitoring?)
          missing = if monitoring?, do: Source.system_source_types() -- existing, else: []
          {user, Enum.sort(missing), insert_system_sources(user, existing)}
        end

      created = Sources.create_missing_system_sources()

      for %Source{token: token} <- created, do: assert_received({:reset_source, ^token})
      created_types = Enum.group_by(created, & &1.user_id, & &1.system_source_type)

      for {user, missing, before} <- users do
        assert ^missing = created_types |> Map.get(user.id, []) |> Enum.sort()
        assert ^before = Map.take(raw_system_source_types(user), Map.keys(before))
      end
    end

    test "type unknown to this release", %{user: user} do
      before = insert_system_sources(user, ["retired"])
      [id] = Map.keys(before)

      assert %Source{system_source_type: {:unknown, "retired"}} = source = Sources.get(id)
      assert [%Source{id: ^id}] = Sources.list_system_sources_by_user(user.id)
      assert {:ok, _} = Sources.update_source(source, %{description: "x"})
      assert ^before = raw_system_source_types(user)
    end
  end

  defp insert_system_sources(user, types) do
    for type <- types do
      {1, _} =
        :source
        |> insert(user: user, system_source: true, system_source_type: nil)
        |> then(&Ecto.Query.from(s in "sources", where: s.id == ^&1.id))
        |> Logflare.Repo.update_all(set: [system_source_type: to_string(type)])
    end

    raw_system_source_types(user)
  end

  defp raw_system_source_types(user) do
    Ecto.Query.from(s in "sources",
      where: s.user_id == ^user.id and s.system_source,
      select: {s.id, s.system_source_type}
    )
    |> Logflare.Repo.all()
    |> Map.new()
  end

  describe "labels validation and normalization" do
    setup do
      insert(:plan)
      user = insert(:user)
      %{source: insert(:source, user_id: user.id)}
    end

    test "normalizes whitespace around commas and equals", %{source: source} do
      for {input, expected} <- [
            {"key1=value1 , key2=value2", "key1=value1,key2=value2"},
            {"key1 = value1,key2= value2", "key1=value1,key2=value2"},
            {"  key1=value1 , key2=value2  ", "key1=value1,key2=value2"},
            {"key1=value1,,key2=value2,", "key1=value1,key2=value2"}
          ] do
        assert %_{valid?: true} = changeset = Source.changeset(source, %{labels: input})
        assert get_change(changeset, :labels) == expected
      end
    end

    test "accepts valid formats and empty string", %{source: source} do
      assert Source.changeset(source, %{labels: ""}).valid?
      assert Source.changeset(source, %{labels: "status=m.level,project=name"}).valid?
    end

    test "rejects invalid label formats", %{source: source} do
      invalid_cases = [
        {"no_equals", "each label must be in key=value format"},
        {"=value", "each label must have a non-empty key"},
        {"key=", "each label must have a non-empty value"},
        {"key=val=extra", "each label must have exactly one '=' sign"},
        {"valid=ok,invalid", "each label must be in key=value format"}
      ]

      for {input, expected_error} <- invalid_cases do
        assert %_{valid?: false} = changeset = Source.changeset(source, %{labels: input})
        assert expected_error in errors_on(changeset).labels
      end
    end
  end

  describe "reserved label names" do
    setup do
      insert(:plan)
      :ok
    end

    test "labels can't use the names of ingest metric fields" do
      source = insert(:source, user: insert(:user))

      for name <- ~w(user_id source_id source_uuid backend_id system_source) do
        changeset = Source.changeset(source, %{labels: "lvl=m.level, #{name} = m.value"})
        assert "#{name} is a reserved label name" in errors_on(changeset).labels
      end

      for labels <- ["my_user_id=m.user_id", "project=m.source_id", "backend=m.backend_id"] do
        assert Source.changeset(source, %{labels: labels}).valid?
      end
    end

    test "sources with an older label can still be updated" do
      source = insert(:source, user: insert(:user), labels: "user_id=m.user_id")
      assert Source.changeset(source, %{description: "new"}).valid?
    end
  end

  describe "label directives" do
    test "get_labels_mapping/1 leaves out __LF_ directive labels" do
      source =
        build(:source,
          labels:
            "__LF_ONLY_DEFAULT_BACKENDS=excluded_by_user_config,__LF_MONITORING_EXCLUDE_BYTES=m.skip,lvl=m.level,project"
        )

      assert Sources.get_labels_mapping(source) == %{
               "lvl" => ["metadata", "level"],
               "project" => ["project"]
             }
    end

    test "get_labels_mapping/1 returns an empty map without labels" do
      assert Sources.get_labels_mapping(build(:source, labels: nil)) == %{}
      assert Sources.get_labels_mapping(build(:source, labels: "")) == %{}
    end

    test "get_directive_path/2 returns the directive's field path" do
      source = build(:source, labels: "__LF_ONLY_DEFAULT_BACKENDS=m.flags.excluded,lvl=m.level")

      assert Sources.get_directive_path(source, "__LF_ONLY_DEFAULT_BACKENDS") ==
               ["metadata", "flags", "excluded"]

      assert Sources.get_directive_path(source, "__LF_MONITORING_EXCLUDE_BYTES") == nil

      assert Sources.get_directive_path(build(:source, labels: nil), "__LF_ONLY_DEFAULT_BACKENDS") ==
               nil
    end

    test "directive_set?/2 is true only for the boolean true" do
      path = ["excluded_by_user_config"]

      assert Sources.directive_set?(path, build(:log_event, excluded_by_user_config: true))
      refute Sources.directive_set?(path, build(:log_event, excluded_by_user_config: "true"))
      refute Sources.directive_set?(path, build(:log_event, message: "unflagged"))
      refute Sources.directive_set?(nil, build(:log_event, excluded_by_user_config: true))
    end
  end

  describe "recent events touch" do
    setup do
      insert(:plan)
      user = insert(:user)
      {:ok, user: user}
    end

    test "updates source.log_events_updated_at across a month boundary", %{user: user} do
      timestamp = ~N[2026-12-01 01:29:00]
      last_update = NaiveDateTime.add(timestamp, -2, :hour)
      source = insert(:source, user_id: user.id, log_events_updated_at: last_update)
      Sources.Cache.get_by_id(source.id)
      start_supervised!({SourceSup, source})

      assert {:ok, 1} = Sources.recent_events_touch(timestamp)
      assert Sources.get_by(id: source.id).log_events_updated_at == timestamp

      Sources.Cache.get_by_id(source.id)
      assert {:ok, 0} = Sources.recent_events_touch(NaiveDateTime.add(timestamp, 1, :second))
      assert Sources.get_by(id: source.id).log_events_updated_at == timestamp
    end

    test "skips missing and fresh cache timestamps even when the database rows are stale", %{
      user: user
    } do
      timestamp = ~N[2026-12-01 00:29:00]
      last_update = NaiveDateTime.add(timestamp, -2, :hour)

      source_ids =
        for cached_timestamp <- [nil, timestamp] do
          source = insert(:source, user_id: user.id, log_events_updated_at: last_update)
          cached = Sources.Cache.get_by_id(source.id)
          :ok = Sources.Cache.update_by_id(%{cached | log_events_updated_at: cached_timestamp})

          assert %Source{log_events_updated_at: ^cached_timestamp} =
                   Sources.Cache.get_by_id(source.id)

          source.id
        end

      assert {:ok, 0} = Sources.recent_events_touch(timestamp)

      Enum.each(source_ids, fn id ->
        assert Sources.get_by(id: id).log_events_updated_at == last_update
      end)
    end
  end

  describe "get_by_name_and_user_access/2" do
    test "returns source when user owns it" do
      insert(:plan)
      user = insert(:user)
      source = insert(:source, user: user, name: "my_source")

      result = Sources.get_by_name_and_user_access(user, "my_source")

      assert %Logflare.Sources.Source{id: id} = result
      assert id == source.id
    end

    test "returns source when team_user has access" do
      insert(:plan)
      team_owner = insert(:user)
      team = insert(:team, user: team_owner)
      source = insert(:source, user: team_owner, name: "team_source")

      team_user = insert(:team_user, email: "member@example.com", team: team)

      result = Sources.get_by_name_and_user_access(team_user, "team_source")

      assert %Logflare.Sources.Source{id: id} = result
      assert id == source.id
    end

    test "returns nil when user does not have access" do
      insert(:plan)
      user1 = insert(:user)
      user2 = insert(:user)
      insert(:source, user: user1, name: "private_source")

      result = Sources.get_by_name_and_user_access(user2, "private_source")

      assert is_nil(result),
             "Expected nil when user2 does not have access to user1's source, got: #{inspect(result)}"
    end

    test "returns nil when source does not exist" do
      insert(:plan)
      user = insert(:user)

      result = Sources.get_by_name_and_user_access(user, "nonexistent_source_name")

      assert is_nil(result),
             "Expected nil when querying for non-existent source name, got: #{inspect(result)}"
    end
  end

  defp link_count(table, source_id) do
    %{rows: [[count]]} =
      Repo.query!("SELECT count(*) FROM #{table} WHERE source_id = $1", [source_id])

    count
  end
end
