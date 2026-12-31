defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.ReadClusterOverridesTest do
  use Logflare.DataCase

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ConnectionManager
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.ReadClusterOverrides
  alias Logflare.ClickHouseRequests
  alias Logflare.Endpoints
  alias Logflare.Endpoints.EndpointQuery

  @rule %{
    "match" => %{"endpoint_id" => 238, "label" => "api_paid", "project" => "example"},
    "read_cluster" => "quarantine",
    "note" => "incident response"
  }

  test "matches all conditions and keeps the first match" do
    fallback = %{"match" => %{"endpoint_name" => "logs"}, "read_cluster" => "alternate"}
    config = %{read_cluster_overrides: [@rule, fallback]}
    endpoint = %EndpointQuery{id: 238, name: "logs", parsed_labels: %{"project" => "example"}}

    assert {"quarantine", 1} = ReadClusterOverrides.match(config, endpoint, "api_paid")
    assert {"alternate", 2} = ReadClusterOverrides.match(config, endpoint, nil)

    assert {"alternate", 2} =
             ReadClusterOverrides.match(config, %{endpoint | parsed_labels: %{}}, "api_paid")

    refute ReadClusterOverrides.match(config, %{endpoint | name: "other", id: 123}, "api_paid")
    refute ReadClusterOverrides.match(config, nil, "api_paid")
  end

  test "only accepts configured clusters or classes and rejects malformed rules" do
    assert :ok = ReadClusterOverrides.validate([@rule], %{}, %{})
    rule = %{@rule | "read_cluster" => "api_free"}

    assert {:error, "Rule 1: target must have a read cluster or query-class policy"} =
             ReadClusterOverrides.validate([rule], %{}, %{"default" => %{"priority" => 5}})

    assert :ok = ReadClusterOverrides.validate([rule], %{"api_free" => "http://localhost"}, %{})
    assert :ok = ReadClusterOverrides.validate([rule], %{}, %{"api_free" => %{"priority" => 10}})

    for invalid <- [
          %{@rule | "match" => %{}},
          %{@rule | "match" => %{"endpoint_id" => "238"}},
          Map.put(@rule, "unexpected", true)
        ] do
      assert {:error, "Rule 1:" <> _} = ReadClusterOverrides.validate([invalid], %{}, %{})
    end
  end

  test "endpoint IDs must fit in the database column" do
    max_id = 9_223_372_036_854_775_807
    rule = put_in(@rule, ["match", "endpoint_id"], max_id)
    assert :ok = ReadClusterOverrides.validate([rule], %{}, %{})

    for invalid <- [0, max_id + 1] do
      rule = put_in(rule, ["match", "endpoint_id"], invalid)

      assert {:error, "Rule 1: invalid match condition"} =
               ReadClusterOverrides.validate([rule], %{}, %{})
    end
  end

  test "endpoint version selectors only accept canonical positive integers as strings" do
    rule = %{@rule | "match" => %{"endpoint_version" => "1"}}
    assert :ok = ReadClusterOverrides.validate([rule], %{}, %{})
    config = %{read_cluster_overrides: [rule]}

    assert {"quarantine", 1} =
             ReadClusterOverrides.match(config, %EndpointQuery{version_number: 1}, nil)

    assert nil == ReadClusterOverrides.match(config, %EndpointQuery{}, nil)

    for invalid <- ["01", "0", "-1", "+1", "1\n", "latest", 1, nil] do
      invalid_rule = put_in(rule, ["match", "endpoint_version"], invalid)

      assert {:error, "Rule 1: endpoint_version must be a canonical positive integer string" <> _} =
               ReadClusterOverrides.validate([invalid_rule], %{}, %{})
    end
  end

  test "the dedicated writer allows owners, team members, and platform admins" do
    insert(:plan)
    admin = insert(:user, admin: true)
    owner = insert(:user)
    outsider = insert(:user)
    member = insert(:team_user, team: insert(:team, user: owner))

    backend =
      insert(:backend,
        user: owner,
        type: :clickhouse,
        config: %{url: "http://localhost:8123", port: 8123, database: "default"}
      )
      |> then(&Backends.get_backend(&1.id))

    assert {:error, :forbidden} =
             Backends.configure_read_cluster_overrides(%{outsider | admin: true}, backend, [@rule])

    assert {:error, changeset} =
             Backends.update_backend(backend, %{config: %{read_cluster_overrides: [@rule]}})

    assert Keyword.has_key?(changeset.errors, :"config.read_cluster_overrides")

    assert {:ok, configured} =
             Backends.configure_read_cluster_overrides(owner, backend, [@rule],
               expected_rules: []
             )

    assert {:error, :stale_rules} =
             Backends.configure_read_cluster_overrides(member, backend, [], expected_rules: [])

    assert {:ok, _} = Backends.configure_read_cluster_overrides(member, backend, [@rule])
    assert Backends.get_backend(backend.id).config.read_cluster_overrides == [@rule]

    Logflare.Repo.delete!(member)
    assert {:error, :forbidden} = Backends.configure_read_cluster_overrides(member, backend, [])

    refute Map.has_key?(
             ClickHouseAdaptor.redact_config(configured.config),
             :read_cluster_overrides
           )

    assert {:error, changeset} =
             Backends.update_backend(configured, %{config: %{read_cluster_overrides: []}})

    assert Keyword.has_key?(changeset.errors, :"config.read_cluster_overrides")
    assert {:ok, _} = Backends.configure_read_cluster_overrides(admin, configured, [])
  end

  test "a class targeted by a rule cannot be cleared until the rule is moved or removed" do
    insert(:plan)
    {_source, backend} = setup_clickhouse_test()
    owner = Logflare.Users.get(backend.user_id)
    policy = %{"default" => %{"priority" => 5}, "api_free" => %{"priority" => 10}}
    rule = %{@rule | "read_cluster" => "api_free"}

    assert {:ok, _} = Backends.configure_query_class_settings(owner, backend, policy)
    assert {:ok, _} = Backends.configure_read_cluster_overrides(owner, backend, [rule])
    assert {:error, changeset} = Backends.configure_query_class_settings(owner, backend, %{})

    assert ["Rule 1: target must have a read cluster or query-class policy"] =
             errors_on(changeset)[:"config.read_cluster_overrides"]

    assert {:ok, _} = Backends.configure_read_cluster_overrides(owner, backend, [])
    assert {:ok, _} = Backends.configure_query_class_settings(owner, backend, %{})
  end

  test "a cluster targeted by a rule cannot be removed unless its class remains configured" do
    insert(:plan)
    {_source, backend} = setup_clickhouse_test()
    owner = Logflare.Users.get(backend.user_id)
    url = "http://localhost:8123"
    rule = %{@rule | "read_cluster" => "api_free"}

    assert {:ok, backend} =
             Backends.update_backend(backend, %{
               config: %{
                 read_only_urls: %{"general" => url, "api_free" => url},
                 default_read_cluster: "general"
               }
             })

    assert {:ok, _} = Backends.configure_read_cluster_overrides(owner, backend, [rule])
    attrs = %{config: %{read_only_urls: %{"general" => url}}}
    assert {:error, changeset} = Backends.update_backend(backend, attrs)

    assert ["Rule 1: target must have a read cluster or query-class policy"] =
             errors_on(changeset)[:"config.read_cluster_overrides"]

    assert {:ok, _} =
             Backends.configure_query_class_settings(owner, backend, %{
               "default" => %{"priority" => 5},
               "api_free" => %{"priority" => 10}
             })

    assert {:ok, updated} = Backends.update_backend(backend, attrs)
    assert updated.config.read_only_urls == %{"general" => url}
    assert updated.config.read_cluster_overrides == [rule]
  end

  test "pausing rule writes preserves and enforces the saved route on the default cluster" do
    insert(:plan)
    admin = insert(:user, admin: true)
    {_source, original} = setup_clickhouse_test()
    owner = Logflare.Users.get(original.user_id)

    endpoint =
      insert(:endpoint,
        user: owner,
        backend: original,
        language: :ch_sql,
        query: "SELECT 0 AS threads"
      )

    rules = [put_in(@rule, ["match", "endpoint_id"], endpoint.id)]
    assert {:ok, _} = Backends.configure_read_cluster_overrides(admin, original, rules)

    on_exit(fn ->
      Application.put_env(:logflare, :clickhouse_read_routing_writes_enabled, true)
    end)

    Application.delete_env(:logflare, :clickhouse_read_routing_writes_enabled)

    assert {:error, :read_routing_writes_disabled} =
             Backends.configure_read_cluster_overrides(admin, original, [])

    policy = %{"default" => %{"priority" => 5}}
    assert {:ok, _} = Backends.configure_query_class_settings(owner, original, policy)
    assert {:ok, backend} = Backends.update_backend(original, %{config: %{read_pool_size: 3}})
    assert backend.config.read_cluster_overrides == rules

    start_supervised!({ClickHouseAdaptor, backend})
    TestUtils.attach_forwarder([:logflare, :clickhouse, :read_cluster_override])
    read_settings_in_clickhouse()

    assert {:ok, %{rows: [%{"threads" => 2}]}} =
             Endpoints.run_query(%{endpoint | parsed_labels: %{"project" => "example"}}, %{},
               read_cluster: "api_paid"
             )

    backend_id = backend.id

    assert_receive {:telemetry_event, [:logflare, :clickhouse, :read_cluster_override],
                    %{count: 1},
                    %{
                      backend_id: ^backend_id,
                      requested_label: "api_paid",
                      final_label: "quarantine",
                      rule_index: 1
                    }}
  end

  test "an explicit quarantine request uses the effective class when a rule replaces it" do
    insert(:plan)
    {_source, backend} = setup_clickhouse_test()
    owner = Logflare.Users.get(backend.user_id)

    assert {:ok, backend} =
             Backends.configure_query_class_settings(owner, backend, %{
               "default" => %{"priority" => 5},
               "api_paid" => %{"max_threads" => 4}
             })

    endpoint =
      insert(:endpoint,
        user: owner,
        backend: backend,
        language: :ch_sql,
        query: "SELECT 0 AS threads"
      )

    start_supervised!({ClickHouseAdaptor, backend})
    read_settings_in_clickhouse()

    assert {:ok, %{rows: [%{"threads" => 2}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "quarantine")

    assert {:ok, _} =
             Backends.configure_read_cluster_overrides(owner, backend, [
               %{"match" => %{"endpoint_id" => endpoint.id}, "read_cluster" => "api_paid"}
             ])

    assert {:ok, %{rows: [%{"threads" => 4}]}} =
             Endpoints.run_cached_query(endpoint, %{}, read_cluster: "quarantine")
  end

  test "a named override uses its target class both on its own pool and on failover" do
    insert(:plan)
    {_source, original} = setup_clickhouse_test()
    owner = Logflare.Users.get(original.user_id)

    assert {:ok, backend} =
             Backends.update_backend(original, %{
               config: %{
                 password: original.config.password,
                 default_read_cluster: "general",
                 read_only_urls: %{
                   "general" => "http://localhost:8123",
                   "quarantine" => "http://127.0.0.1:8123"
                 }
               }
             })

    assert {:ok, backend} =
             Backends.configure_read_cluster_overrides(owner, backend, [
               %{"match" => %{"endpoint_name" => "routed"}, "read_cluster" => "quarantine"}
             ])

    start_supervised!({ClickHouseAdaptor, backend})

    endpoint =
      insert(:endpoint,
        user: owner,
        backend: backend,
        language: :ch_sql,
        name: "routed",
        query: "SELECT 0 AS priority"
      )

    test_pid = self()

    stub(Ch, :query, fn pool, sql, params, opts ->
      send(test_pid, {:queried, pool})
      Mimic.call_original(Ch, :query, [pool, with_setting_columns(sql), params, opts])
    end)

    assert {:ok, %{rows: [%{"priority" => 20}]}} =
             Endpoints.run_query(endpoint, %{}, read_cluster: "general")

    target = ConnectionManager.get_pool_pid(backend, "quarantine")
    assert_received {:queried, ^target}
    refute_received {:queried, _other_pool}

    ClickHouseRequests.stub_closed_queries("127.0.0.1", "getSetting('priority')")

    assert {:ok, %{rows: [%{"priority" => 20}]}} =
             Endpoints.run_query(endpoint, %{}, read_cluster: "general")

    default = ConnectionManager.get_pool_pid(backend, "general")
    assert_received {:closed_before_query, "127.0.0.1"}
    assert_received {:closed_before_query, "127.0.0.1"}
    refute_received {:closed_before_query, _host}
    assert_received {:queried, ^target}
    assert_received {:queried, ^target}
    assert_received {:queried, ^default}
    refute_received {:queried, _other_pool}
  end

  defp read_settings_in_clickhouse do
    stub(Ch, :query, fn pool, sql, params, opts ->
      Mimic.call_original(Ch, :query, [pool, with_setting_columns(sql), params, opts])
    end)
  end

  defp with_setting_columns(sql) do
    Regex.replace(~r/\b0 AS (threads|priority)\b/, sql, fn _match, column ->
      setting = if column == "threads", do: "max_threads", else: "priority"
      "toUInt64(getSetting('#{setting}')) AS #{column}"
    end)
  end
end
