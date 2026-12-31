defmodule Logflare.SingleTenantTest do
  @moduledoc false
  use Logflare.DataCase
  import Logflare.Utils.Guards
  alias Logflare.Auth
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.BigQueryAdaptor
  alias Logflare.Backends.Backend
  alias Logflare.Backends.ConsolidatedSup
  alias Logflare.Billing
  alias Logflare.Billing.Plan
  alias Logflare.Endpoints
  alias Logflare.Endpoints.EndpointQuery
  alias Logflare.SingleTenant
  alias Logflare.Sources
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.BigQuery.Schema
  alias Logflare.User
  alias Logflare.Users

  describe "ClickHouse connection URL" do
    test "builds adapter options from a URL" do
      for {url, expected} <- [
            {
              "https://logflare%40example.com:s%3Acret@clickhouse.example.com:9440/otel%5Flogs",
              [
                url: "https://clickhouse.example.com:9440",
                username: "logflare@example.com",
                password: "s:cret",
                database: "otel_logs",
                port: 9440
              ]
            },
            {
              "https://localhost/logs",
              [url: "https://localhost:8443", database: "logs", port: 8443]
            },
            {
              "http://localhost",
              [url: "http://localhost:8123", database: "default", port: 8123]
            }
          ] do
        assert SingleTenant.clickhouse_backend_adapter_opts_from_url!(url) == expected
      end
    end

    test "preserves explicit standard ports for reads and ingestion" do
      for {url, port} <- [{"http://localhost:80", 80}, {"https://localhost:443", 443}] do
        opts = SingleTenant.clickhouse_backend_adapter_opts_from_url!(url)
        assert URI.new!(opts[:url]).port == port
        assert opts[:port] == port
      end
    end

    test "requires a hostname" do
      assert_raise RuntimeError, ~r/must include a hostname/, fn ->
        SingleTenant.clickhouse_backend_adapter_opts_from_url!("not-a-url")
      end
    end
  end

  describe "single tenant mode using Big Query" do
    TestUtils.setup_single_tenant()

    test "create_default_plan/0 creates default enterprise plan if not present" do
      assert {:ok, plan} = SingleTenant.create_default_plan()
      assert plan.name == "Enterprise"
      assert {:error, :already_created} = SingleTenant.create_default_plan()
    end

    test "create_default_plan/0 with existing data" do
      insert(:plan, name: "Enterprise")
      insert(:plan, name: "Enterprise")
      assert {:ok, plan} = SingleTenant.create_default_plan()
      assert plan.name == "Enterprise"
      assert Billing.get_plan_by(name: "Enterprise") == plan
      assert {:error, :already_created} = SingleTenant.create_default_plan()
    end

    test "create_default_plan/0 will override previous values" do
      assert {:ok, correct_plan} = SingleTenant.create_default_plan()
      Repo.update_all(Plan, set: [limit_sources: 999])
      assert {:ok, fetched} = SingleTenant.create_default_plan()
      assert fetched.limit_sources == correct_plan.limit_sources
    end

    test "get_default_user/0" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      assert {:ok, _user} = SingleTenant.create_default_user()
      assert %User{name: "default"} = SingleTenant.get_default_user()
    end

    test "get_default_plan/0" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      assert %Plan{name: "Enterprise"} = SingleTenant.get_default_plan()
    end

    test "bug: get_default_plan/0 handles past value changes" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      Repo.update_all(Plan, set: [limit_sources: 999])
      assert %Plan{name: "Enterprise"} = SingleTenant.get_default_plan()
    end

    test "create_default_user/0, get_default_user/0 :inserts a default enterprise user if not present" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      assert {:ok, user} = SingleTenant.create_default_user()
      assert {:ok, _user} = SingleTenant.create_access_tokens()
      assert user.email_preferred
      assert user.endpoints_beta

      # create two access tokens
      assert_access_tokens(user)

      # create the default plan
      plan = Billing.get_plan_by_user(user)
      assert plan.name == "Enterprise"
      assert {:error, :already_created} = SingleTenant.create_default_user()
    end

    test "get_default_backend" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      assert {:ok, user} = SingleTenant.create_default_user()
      assert %Backend{type: :bigquery} = SingleTenant.get_default_backend()
      assert %Backend{type: :bigquery} = Backends.get_default_backend(user)
      assert SingleTenant.get_default_clickhouse_backend() == nil
    end

    test "single_tenant? returns true when in single tenant mode" do
      assert SingleTenant.single_tenant?()
    end

    test "Logflare.Application.startup_tasks/0 should insert plan and user" do
      expect(BigQueryAdaptor, :on_system_start, fn ->
        assert SingleTenant.get_default_user() == nil
        :ok
      end)

      Logflare.Application.startup_tasks()

      assert [_] = Billing.list_plans()
      assert 1 = Users.count_users()
    end

    test "startup invokes Supabase setup after sources and endpoints are seeded" do
      previous_supabase_mode = Application.get_env(:logflare, :supabase_mode)
      Application.put_env(:logflare, :supabase_mode, true)
      on_exit(fn -> Application.put_env(:logflare, :supabase_mode, previous_supabase_mode) end)

      expect(BigQueryAdaptor, :on_system_start, fn -> :ok end)
      expect(SingleTenant, :create_supabase_sources, fn -> send(self(), :sources_seeded) end)
      expect(SingleTenant, :create_supabase_endpoints, fn -> send(self(), :endpoints_seeded) end)

      expect(SingleTenant, :ensure_supabase_sources_started, fn ->
        send(self(), :sources_started)
      end)

      expect(BigQueryAdaptor, :on_supabase_start, fn ->
        assert_received :sources_seeded
        assert_received :endpoints_seeded
        assert_received :sources_started
        :ok
      end)

      Logflare.Application.startup_tasks()
    end
  end

  describe ":postgres_backend_url" do
    TestUtils.setup_single_tenant()

    setup do
      %{username: username, password: password, database: database, hostname: hostname} =
        Application.get_env(:logflare, Logflare.Repo) |> Map.new()

      url = "postgresql://#{username}:#{password}@#{hostname}/#{database}"

      prev = Application.get_env(:logflare, :postgres_backend_adapter)
      previous_backend = Application.get_env(:logflare, :single_tenant_backend)
      Application.put_env(:logflare, :postgres_backend_adapter, url: url)
      Application.put_env(:logflare, :single_tenant_backend, :postgres)

      on_exit(fn ->
        Application.put_env(:logflare, :postgres_backend_adapter, prev)
        Application.put_env(:logflare, :single_tenant_backend, previous_backend)
      end)

      [url: url, password: password]
    end

    test "if is set and single tenant, default backend uses postgres backend", %{url: url} do
      Logflare.Application.startup_tasks()
      %{id: user_id} = user = SingleTenant.get_default_user()
      assert {:ok, source} = Sources.create_source(%{name: TestUtils.random_string()}, user)
      assert %Source{user_id: ^user_id} = source
      assert [] == Logflare.Backends.list_backends(source_id: source.id)
      assert %Backend{type: :postgres, config: %{url: ^url}} = SingleTenant.get_default_backend()
      assert %Backend{type: :postgres, config: %{url: ^url}} = Backends.get_default_backend(user)
    end

    test "if :postgres_backend_url is set and single tenant, updates an existing postgres backend",
         %{url: url, password: password} do
      Logflare.Application.startup_tasks()
      new_url = String.replace(url, ":" <> password <> "@", ":new_password@")
      Application.put_env(:logflare, :postgres_backend_adapter, url: new_url)
      Logflare.Application.startup_tasks()

      assert %Backend{type: :postgres, config: %{url: ^new_url}} =
               SingleTenant.get_default_backend()
    end
  end

  test "single_tenant? returns false when not in single tenant mode" do
    refute SingleTenant.single_tenant?()
    refute SingleTenant.bigquery_backend?()
    assert Backends.bigquery_default_backend?()
  end

  test "does not look up the default user outside single-tenant mode" do
    stub(Users, :get_by, fn _ -> flunk("unexpected default user lookup") end)

    assert SingleTenant.get_default_clickhouse_backend() == nil
  end

  test "backend_type/0 requires runtime configuration" do
    previous_backend = Application.fetch_env(:logflare, :single_tenant_backend)
    Application.delete_env(:logflare, :single_tenant_backend)

    on_exit(fn ->
      case previous_backend do
        {:ok, backend} -> Application.put_env(:logflare, :single_tenant_backend, backend)
        :error -> Application.delete_env(:logflare, :single_tenant_backend)
      end
    end)

    assert_raise ArgumentError, ~r/could not fetch application environment/, fn ->
      SingleTenant.backend_type()
    end
  end

  describe "supabase_mode=true using Big Query" do
    TestUtils.setup_single_tenant(seed_user: true, supabase_mode: true)

    setup do
      stub(Schema, :update, fn _token, _le, _source -> :ok end)
      :ok
    end

    test "PostgreSQL backends don't accept BigQuery SQL" do
      refute SingleTenant.bigquery_sql_on_postgres?()
      assert EndpointQuery.default_language() == :bq_sql
    end

    test "every seeded source has an ingest sample" do
      assert {:ok, [_ | _] = seeded} = SingleTenant.create_supabase_sources()
      samples_dir = Application.app_dir(:logflare, "priv/supabase/ingest_samples")

      for %{name: name} <- seeded do
        path = Path.join(samples_dir, "#{name}.json")

        assert File.regular?(path), "missing sample for #{name}"

        assert match?({:ok, %{}}, path |> File.read!() |> Jason.decode()),
               "invalid sample for #{name}"
      end
    end

    test "create_supabase_sources/0, create_supabase_endpoints/0" do
      assert {:ok, [_ | _]} = SingleTenant.create_supabase_sources()
      assert {:error, :already_created} = SingleTenant.create_supabase_sources()

      # must have sources created first
      assert {:ok, [_ | _]} = SingleTenant.create_supabase_endpoints()
      assert {:error, :already_created} = SingleTenant.create_supabase_endpoints()
    end

    test "startup tasks inserts log sources/endpoints" do
      expect(Schema, :update, 9, fn _source_token, _log_event, _source -> :ok end)

      SingleTenant.create_supabase_sources()
      SingleTenant.create_supabase_endpoints()
      SingleTenant.update_supabase_source_schemas()

      user = SingleTenant.get_default_user()
      sources = Sources.list_sources_by_user(user)

      assert is_non_empty_list(sources)
      assert Endpoints.list_endpoints_by(user_id: user.id) != []
    end

    test "update_supabase_source_schemas/0 updates every seeded source and skips other sources" do
      test_pid = self()

      stub(Schema, :update, fn _pid, _log_event, source ->
        send(test_pid, {:schema_updated, source.name})
        :ok
      end)

      {:ok, seeded} = SingleTenant.create_supabase_sources()
      {:ok, _} = Sources.create_source(%{name: "custom.logs"}, SingleTenant.get_default_user())

      SingleTenant.update_supabase_source_schemas()

      for %{name: name} <- seeded do
        assert_received {:schema_updated, ^name}
      end

      refute_received {:schema_updated, "custom.logs"}
    end

    test "update_supabase_source_schemas/0 logs skipped sources" do
      SingleTenant.create_supabase_sources()

      seeded_only_log =
        ExUnit.CaptureLog.capture_log(fn ->
          SingleTenant.update_supabase_source_schemas()
        end)

      refute seeded_only_log =~ "Skipping schema samples"

      {:ok, _} = Sources.create_source(%{name: "custom.logs"}, SingleTenant.get_default_user())

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          SingleTenant.update_supabase_source_schemas()
        end)

      assert log =~ "Skipping schema samples for sources outside the seeded set"
      assert log =~ ~s("custom.logs")
    end

    @tag :tmp_dir
    test "update_supabase_source_schemas/0 does not read sample files outside ingest_samples",
         %{tmp_dir: tmp_dir} do
      test_pid = self()

      stub(Schema, :update, fn _pid, log_event, _source ->
        send(test_pid, {:schema_body, log_event.body})
        :ok
      end)

      outside = Path.join(tmp_dir, "outside.json")
      File.write!(outside, ~s({"outside_marker": true, "event_message": "outside"}))

      samples_dir = Application.app_dir(:logflare, "priv/supabase/ingest_samples")
      parent_hops = String.duplicate("../", length(Path.split(samples_dir)) - 1)
      relative_name = parent_hops <> String.trim_leading(Path.rootname(outside), "/")

      SingleTenant.create_supabase_sources()
      {:ok, _} = Sources.create_source(%{name: relative_name}, SingleTenant.get_default_user())

      SingleTenant.update_supabase_source_schemas()

      assert_received {:schema_body, _seeded_body}
      refute_received {:schema_body, %{"outside_marker" => true}}
    end

    test "supabase_mode_status/0" do
      SingleTenant.create_supabase_sources()

      assert %{
               seed_user: :ok,
               seed_plan: :ok,
               seed_sources: :ok,
               seed_endpoints: nil,
               source_schemas_updated: nil
             } = SingleTenant.supabase_mode_status()
    end
  end

  describe "single tenant mode using Postgres" do
    TestUtils.setup_single_tenant(backend_type: :postgres)

    test "the default backend runs PostgreSQL SQL only" do
      refute SingleTenant.bigquery_sql_on_postgres?()
      assert EndpointQuery.default_language() == :pg_sql
    end

    test "does not return a synthetic ClickHouse backend" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      assert {:ok, _user} = SingleTenant.create_default_user()

      stub(Users, :get_by, fn _ -> flunk("unexpected default user lookup") end)
      assert SingleTenant.get_default_clickhouse_backend() == nil
    end

    test "create_default_plan/0 creates default enterprise plan if not present" do
      assert {:ok, plan} = SingleTenant.create_default_plan()
      assert plan.name == "Enterprise"
      assert {:error, :already_created} = SingleTenant.create_default_plan()
    end

    test "get_default_user/0" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      assert {:ok, _user} = SingleTenant.create_default_user()
      assert %User{name: "default"} = SingleTenant.get_default_user()
    end

    test "get_default_plan/0" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      assert %Plan{name: "Enterprise"} = SingleTenant.get_default_plan()
    end

    test "create_default_user/0, get_default_user/0 :inserts a default enterprise user if not present" do
      assert {:ok, _plan} = SingleTenant.create_default_plan()
      assert {:ok, user} = SingleTenant.create_default_user()
      assert {:ok, _user} = SingleTenant.create_access_tokens()
      assert user.email_preferred
      assert user.endpoints_beta

      # provision access tokens
      assert_access_tokens(user)

      # create plans
      plan = Billing.get_plan_by_user(user)
      assert plan.name == "Enterprise"
      assert {:error, :already_created} = SingleTenant.create_default_user()
    end

    test "single_tenant? returns true when in single tenant mode" do
      assert SingleTenant.single_tenant?()
    end

    test "Logflare.Application.startup_tasks/0 should insert plan and user" do
      Logflare.Application.startup_tasks()

      assert [_] = Billing.list_plans()
      assert 1 = Users.count_users()
    end
  end

  describe "single tenant mode using ClickHouse" do
    TestUtils.setup_single_tenant(
      backend_type: :clickhouse,
      clickhouse_backend_adapter_opts: [
        url: "http://localhost:8123",
        database: "logflare_test",
        port: 8123
      ]
    )

    test "returns nil before the default user exists" do
      assert SingleTenant.get_default_user() == nil
      assert SingleTenant.get_default_clickhouse_backend() == nil
      assert Backends.get_backend(0) == nil
    end

    test "rejects plain maps in place of user structs" do
      assert_raise FunctionClauseError, fn ->
        apply(SingleTenant, :get_default_clickhouse_backend, [%{id: 123}])
      end
    end

    test "provides both credential keys for ClickHouse provisioning even when omitted" do
      for {url, username} <- [{"http://localhost", nil}, {"http://default@localhost", "default"}] do
        opts = SingleTenant.clickhouse_backend_adapter_opts_from_url!(url)
        Application.put_env(:logflare, :clickhouse_backend_adapter, opts)

        assert %{config: %{username: ^username, password: nil}} =
                 SingleTenant.get_default_clickhouse_backend(%User{id: 123})
      end
    end

    test "startup uses a synthetic ClickHouse backend" do
      Logflare.Application.startup_tasks()

      user = SingleTenant.get_default_user()

      assert %Backend{
               id: 0,
               token: nil,
               user_id: user_id,
               type: :clickhouse,
               config: %{
                 url: "http://localhost:8123",
                 database: "logflare_test",
                 port: 8123
               }
             } = backend = Backends.get_default_backend(user)

      assert SingleTenant.default_clickhouse_backend?(backend)
      refute SingleTenant.default_clickhouse_backend?(%{backend | id: 1})
      refute SingleTenant.default_clickhouse_backend?(%{backend | type: :postgres})
      assert user.id == user_id
      assert SingleTenant.get_default_backend() == backend
      assert Backends.get_backend(0) == backend
      assert Backends.list_backends(user_id: user_id) == []

      on_exit(fn -> ConsolidatedSup.stop_pipeline(backend.id) end)
    end
  end

  describe "supabase_mode=true using Postgres" do
    TestUtils.setup_single_tenant(
      backend_type: :postgres,
      seed_user: true,
      supabase_mode: true,
      seed_backend: true
    )

    setup do
      stub(Schema, :update, fn _token, _le, _source -> :ok end)
      :ok
    end

    test "the default backend accepts BigQuery SQL" do
      assert SingleTenant.bigquery_sql_on_postgres?()
      assert EndpointQuery.default_language() == :bq_sql
    end

    test "create_supabase_sources/0, create_supabase_endpoints/0" do
      assert {:ok, [_ | _]} = SingleTenant.create_supabase_sources()
      assert {:error, :already_created} = SingleTenant.create_supabase_sources()

      # must have sources created first
      assert {:ok, [_ | _]} = SingleTenant.create_supabase_endpoints()
      assert {:error, :already_created} = SingleTenant.create_supabase_endpoints()
    end

    test "startup tasks inserts log sources/endpoints" do
      expect(Schema, :update, 9, fn _source_token, _log_event, _source -> :ok end)

      SingleTenant.create_supabase_sources()
      SingleTenant.create_supabase_endpoints()
      SingleTenant.update_supabase_source_schemas()

      user = SingleTenant.get_default_user()
      sources = Sources.list_sources_by_user(user)

      assert is_non_empty_list(sources)
      assert Endpoints.list_endpoints_by(user_id: user.id) != []
    end

    test "supabase_mode_status/0" do
      SingleTenant.create_supabase_sources()

      assert %{
               seed_user: :ok,
               seed_plan: :ok,
               seed_sources: :ok,
               seed_endpoints: nil,
               source_schemas_updated: :ok
             } = SingleTenant.supabase_mode_status()

      assert %{source_schemas_updated: :ok} = SingleTenant.supabase_mode_status()
    end
  end

  describe "create_access_tokens/0 - changing of public/private access token envs" do
    TestUtils.setup_single_tenant(
      backend_type: :postgres,
      seed_user: true
    )

    test "on change, should revoke only default provisioned access tokens" do
      initial_public_access_token = Application.get_env(:logflare, :public_access_token)

      initial_private_access_token =
        Application.get_env(:logflare, :private_access_token)

      SingleTenant.create_access_tokens()

      new_public_access_token = Logflare.TestUtils.random_string(12)
      new_private_access_token = Logflare.TestUtils.random_string(12)
      Application.put_env(:logflare, :public_access_token, new_public_access_token)
      Application.put_env(:logflare, :private_access_token, new_private_access_token)

      SingleTenant.create_access_tokens()
      user = SingleTenant.get_default_user()
      # revokes initial access tokens
      refute Auth.get_valid_access_token(user, initial_public_access_token)
      refute Auth.get_valid_access_token(user, initial_private_access_token)
      # provisions the new keys
      assert Auth.get_valid_access_token(user, new_public_access_token)
      assert Auth.get_valid_access_token(user, new_private_access_token)

      # user.api_key field
      assert user.api_key != initial_public_access_token
    end

    test "the account API key follows the public access token" do
      user = seed_configured_user()
      first = user.api_key
      assert first == Application.get_env(:logflare, :public_access_token)

      second = put_token(:public_access_token)
      SingleTenant.create_access_tokens()

      assert SingleTenant.get_default_user().api_key == second
      refute Users.get_by(api_key: first)
    end

    test "the account API key catches up when the token changed on an earlier boot" do
      user = seed_configured_user()
      first = user.api_key
      put_token(:public_access_token)
      SingleTenant.create_access_tokens()

      {:ok, _user} =
        Users.update_user_all_fields(SingleTenant.get_default_user(), %{api_key: first})

      SingleTenant.create_access_tokens()

      assert SingleTenant.get_default_user().api_key ==
               Application.get_env(:logflare, :public_access_token)
    end

    test "an account API key reset from the account page is kept" do
      user = seed_configured_user()
      {:ok, _user} = Users.update_user_all_fields(user, %{api_key: "reset-by-user"})

      put_token(:public_access_token)
      SingleTenant.create_access_tokens()

      assert SingleTenant.get_default_user().api_key == "reset-by-user"
    end

    test "returning to an earlier value makes it the only active token" do
      user = seed_configured_user()
      first = Application.get_env(:logflare, :public_access_token)
      second = put_token(:public_access_token)
      SingleTenant.create_access_tokens()

      Application.put_env(:logflare, :public_access_token, first)
      SingleTenant.create_access_tokens()

      refute Auth.get_valid_access_token(user, second)
      assert_access_tokens(user)
      assert SingleTenant.get_default_user().api_key == first
    end

    test "swapped values take the scopes they are configured with" do
      user = seed_configured_user()
      public = Application.get_env(:logflare, :public_access_token)
      private = Application.get_env(:logflare, :private_access_token)

      Application.put_env(:logflare, :public_access_token, private)
      Application.put_env(:logflare, :private_access_token, public)
      SingleTenant.create_access_tokens()

      assert_access_tokens(user)
      assert {:error, _reason} = Auth.verify_access_token(private, "private")
    end

    test "a revoked token stays revoked while its value is unchanged" do
      user = seed_configured_user()
      public = Application.get_env(:logflare, :public_access_token)
      :ok = Auth.revoke_access_token(user, public)

      put_token(:private_access_token)
      SingleTenant.create_access_tokens()

      refute Auth.get_valid_access_token(user, public)
      refute Users.get_by(api_key: public)
    end

    test "the API key does not take the value of a revoked token" do
      user = seed_configured_user()
      first = user.api_key
      second = put_token(:public_access_token)
      SingleTenant.create_access_tokens()
      :ok = Auth.revoke_access_token(user, second)

      {:ok, _user} =
        Users.update_user_all_fields(SingleTenant.get_default_user(), %{api_key: first})

      SingleTenant.create_access_tokens()
      api_key = SingleTenant.get_default_user().api_key
      assert is_non_empty_binary(api_key)
      refute api_key in [first, second]

      SingleTenant.create_access_tokens()
      assert SingleTenant.get_default_user().api_key == api_key
    end

    test "other tokens and unset values are left alone" do
      user = seed_configured_user()
      public = Application.get_env(:logflare, :public_access_token)
      {:ok, other} = Auth.create_access_token(user, %{description: "other", scopes: "public"})

      Application.put_env(:logflare, :public_access_token, nil)
      put_token(:private_access_token)
      SingleTenant.create_access_tokens()

      assert Auth.get_valid_access_token(user, other.token)
      assert Auth.get_valid_access_token(user, public)
      assert SingleTenant.get_default_user().api_key == public
    end
  end

  defp seed_configured_user do
    user = SingleTenant.get_default_user()
    public = Application.get_env(:logflare, :public_access_token)
    {:ok, user} = Users.update_user_all_fields(user, %{api_key: public})
    SingleTenant.create_access_tokens()
    user
  end

  defp put_token(key) do
    value = TestUtils.random_string(12)
    Application.put_env(:logflare, key, value)
    value
  end

  defp assert_access_tokens(%_{id: user_id} = user) do
    assert length(Auth.list_valid_access_tokens(user)) == 2
    public = Application.get_env(:logflare, :public_access_token)
    assert {:ok, _token, %_{id: ^user_id}} = Auth.verify_access_token(public, "public")
    private = Application.get_env(:logflare, :private_access_token)
    assert {:ok, _token, %_{id: ^user_id}} = Auth.verify_access_token(private, "private")
  end
end
