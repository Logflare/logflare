defmodule Logflare.Endpoints.EndpointPolicyDistributedTest do
  use ExUnit.Case, async: false

  import Ecto.Query
  import Logflare.ClickHouseMappedEvents, only: [build_mapped_log_event: 1]
  import Logflare.DataCase
  import Logflare.Factory
  import Mimic

  alias Ecto.Adapters.SQL.Sandbox
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.QueryResult
  alias Logflare.Backends.QueryError
  alias Logflare.Endpoints
  alias Logflare.Endpoints.Resolver
  alias Logflare.Endpoints.ResultsCache
  alias Logflare.QueryContext
  alias Logflare.Repo
  alias Logflare.TestUtils

  require Logflare.TestUtils
  alias PaperTrail.Version

  @moduletag :cluster

  setup :set_mimic_global
  setup :verify_on_exit!

  setup_all do
    unless Node.alive?() do
      {_output, 0} = System.cmd(System.find_executable("epmd"), ["-daemon"])
      {:ok, _} = :net_kernel.start(:"endpoint_policy_test@127.0.0.1", %{})
      on_exit(fn -> :net_kernel.stop() end)
    end

    :ok
  end

  setup do
    :ok = Sandbox.mode(Repo, :auto)

    on_exit(fn ->
      ClickHouseAdaptor.QueryConnectionSup.terminate_all()
      Sandbox.mode(Repo, :manual)
    end)

    :ok
  end

  test "operator saves stop remote caches and replacement queries ignore stale remote policy" do
    {:ok, {plan, owner, admin, source, backend, endpoint}} =
      Repo.transaction(fn ->
        plan = insert(:plan)
        owner = insert(:user)
        admin = insert(:user, admin: true)
        {source, backend} = setup_clickhouse_test(user: owner, cleanup?: false)
        table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

        endpoint =
          insert(:endpoint,
            user: owner,
            backend: backend,
            language: :ch_sql,
            query: "SELECT event_message FROM #{table} WHERE source_name = '#{source.name}'",
            enforced_clickhouse_settings: %{"max_rows_to_read" => 100},
            cache_duration_seconds: 60,
            proactive_requerying_seconds: 60
          )

        {plan, owner, admin, source, backend, endpoint}
      end)

    on_exit(fn ->
      Repo.transaction(fn ->
        Repo.delete_all(
          from(v in Version, where: v.item_type == "EndpointQuery" and v.item_id == ^endpoint.id)
        )

        Repo.delete!(endpoint)
        Repo.delete_all(from(sb in "sources_backends", where: sb.backend_id == ^backend.id))
        Repo.delete!(backend)
        Repo.delete!(source)
        Repo.delete!(admin)
        Repo.delete!(owner)
        Repo.delete!(plan)
      end)
    end)

    start_supervised!({ClickHouseAdaptor, backend})
    on_exit(fn -> cleanup_clickhouse_tables(backend) end)
    assert :ok = ClickHouseAdaptor.provision_ingest_tables(backend)

    events =
      for i <- 1..5, do: build_mapped_log_event(source: source, message: "remote policy #{i}")

    assert :ok = ClickHouseAdaptor.insert_log_events(backend, events, :log)
    table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

    TestUtils.retry_assert(fn ->
      assert {:ok, {[%{"total" => 5}], _}} =
               ClickHouseAdaptor.execute_ch_query(
                 backend,
                 "SELECT count() AS total FROM #{table}"
               )
    end)

    peer_node = start_peer()
    assert :erpc.call(peer_node, System, :schedulers_online, []) != System.schedulers_online()

    assert {:ok, %{rows: rows}} =
             :erpc.call(peer_node, Endpoints, :run_cached_query, [endpoint])

    assert length(rows) == 5

    assert %{enforced_clickhouse_settings: %{"max_rows_to_read" => 100}} =
             :erpc.call(peer_node, Endpoints.Cache, :get_endpoint_policy, [endpoint.id])

    [cache] = :erpc.call(peer_node, Endpoints.Resolver, :list_caches, [endpoint, :all_versions])
    assert node(cache) == peer_node
    monitor = Process.monitor(cache)

    TestUtils.retry_assert(fn ->
      assert cache in Endpoints.Resolver.list_caches(endpoint, :all_versions)
    end)

    assert {:ok, _} =
             Endpoints.configure_enforced_clickhouse_settings(admin, endpoint, %{
               "max_rows_to_read" => 1
             })

    assert_receive {:DOWN, ^monitor, :process, ^cache, :normal}, 5_000

    assert {:ok, nil} =
             :erpc.call(peer_node, Cachex, :get, [
               Endpoints.Cache,
               {:get_endpoint_policy, [endpoint.id]}
             ])

    assert {:ok, true} =
             :erpc.call(peer_node, Cachex, :put, [
               Endpoints.Cache,
               {:get_query_with_user_by_token, [endpoint.token]},
               {:cached, endpoint}
             ])

    assert %{} =
             stale =
             :erpc.call(peer_node, Endpoints.Cache, :get_mapped_query_by_token, [endpoint.token])

    assert stale.enforced_clickhouse_settings == %{"max_rows_to_read" => 100}

    assert {:error, %QueryError{} = error} =
             :erpc.call(peer_node, Endpoints, :run_cached_query, [endpoint])

    assert inspect(error.raw_error) =~ "max_rows_to_read"

    expect(Resolver, :resolve, fn _, _, _, _ -> cache end)
    assert {:error, %QueryError{} = retried_error} = Endpoints.run_cached_query(endpoint)
    assert inspect(retried_error.raw_error) =~ "max_rows_to_read"

    refute cache in :erpc.call(peer_node, Endpoints.Resolver, :list_caches, [
             endpoint,
             :all_versions
           ])
  end

  test "isolated caches share workers across scheduler counts and retry with each caller's label" do
    marker = "run_#{System.unique_integer([:positive])}"

    {:ok, {plan, owner, backend, endpoint}} =
      Repo.transaction(fn ->
        plan = insert(:plan)
        owner = insert(:user)

        backend =
          insert(:backend,
            user: owner,
            type: :clickhouse,
            config: %{
              url: "http://localhost:8123",
              port: 8123,
              database: "logflare_test",
              username: "logflare",
              password: "logflare",
              read_pool_size: 2
            }
          )

        endpoint =
          insert(:endpoint,
            user: owner,
            backend: backend,
            language: :ch_sql,
            query: "SELECT 0 AS threads, '#{marker}' AS run",
            cache_duration_seconds: 60,
            proactive_requerying_seconds: 0
          )

        {plan, owner, backend, endpoint}
      end)

    on_exit(fn ->
      Repo.delete!(endpoint)
      Repo.delete!(backend)
      Repo.delete!(owner)
      Repo.delete!(plan)
    end)

    assert {:ok, backend} =
             Backends.configure_query_class_settings(owner, backend, %{
               "default" => %{"priority" => 1},
               "api_free" => %{"max_threads" => 3},
               "api_paid" => %{"max_threads" => 4}
             })

    assert {:ok, old_backend} =
             Backends.configure_read_cluster_overrides(owner, backend, [
               %{"match" => %{"endpoint_id" => endpoint.id}, "read_cluster" => "quarantine"}
             ])

    peer_node = start_peer()
    params = params_in_different_legacy_scopes(endpoint, peer_node)
    quarantine = {:quarantine, backend.id, endpoint.redact_pii}
    quarantine_opts = [read_cluster: "quarantine"]

    quarantine_cache =
      :erpc.call(peer_node, Resolver, :resolve, [endpoint, params, quarantine_opts, quarantine])

    TestUtils.retry_assert(fn ->
      assert GenServer.whereis(ResultsCache.name(endpoint, params, quarantine)) ==
               quarantine_cache

      assert Resolver.list_caches(endpoint) == [quarantine_cache]
    end)

    assert Resolver.resolve(endpoint, params, quarantine_opts, quarantine) == quarantine_cache
    monitor = Process.monitor(quarantine_cache)
    assert {:ok, :stopped} = ResultsCache.invalidate(quarantine_cache)
    assert_receive {:DOWN, ^monitor, :process, ^quarantine_cache, :normal}, 5_000

    old_route = {:routed, {backend.id, "quarantine", endpoint.redact_pii}}

    cache =
      :erpc.call(peer_node, Resolver, :resolve, [
        endpoint,
        params,
        [read_cluster: "free"],
        old_route
      ])

    assert node(cache) == peer_node

    TestUtils.retry_assert(fn ->
      assert GenServer.whereis(ResultsCache.name(endpoint, params, old_route)) == cache
      assert Resolver.list_caches(endpoint) == [cache]
    end)

    monitor = Process.monitor(cache)
    :ok = :sys.suspend(cache)

    callers =
      try do
        assert {:ok, _} =
                 Backends.configure_read_cluster_overrides(owner, backend, [
                   %{"match" => %{"label" => "free"}, "read_cluster" => "api_free"},
                   %{"match" => %{"label" => "paid"}, "read_cluster" => "api_paid"}
                 ])

        expect(QueryContext, :get_backend, 2, fn _id -> old_backend end)

        callers =
          for {label, threads} <- [{"free", 3}, {"paid", 4}] do
            {threads,
             Task.async(fn ->
               Endpoints.run_cached_query(endpoint, params, read_cluster: label)
             end)}
          end

        TestUtils.retry_assert(fn ->
          assert {:messages, messages} = :erpc.call(peer_node, Process, :info, [cache, :messages])
          assert length(for {:"$gen_call", _from, :query} <- messages, do: :query) == 2
        end)

        callers
      after
        :sys.resume(cache)
      end

    assert_receive {:DOWN, ^monitor, :process, ^cache, :normal}, 5_000

    for {_threads, caller} <- callers do
      assert {:ok, %{rows: [%{"run" => ^marker}]}} = Task.await(caller, 10_000)
    end

    applied = applied_max_threads(marker)
    assert "3" in applied
    assert "4" in applied
  end

  test "retries locally when the remote node has no cache retry entry point" do
    :ok = Sandbox.checkout(Repo)
    :ok = Sandbox.mode(Repo, {:shared, self()})

    insert(:plan)
    owner = insert(:user)

    backend =
      insert(:backend,
        user: owner,
        type: :clickhouse,
        config: %{url: "http://localhost:8123", port: 8123, database: "default"}
      )

    endpoint =
      insert(:endpoint,
        user: owner,
        backend: backend,
        language: :ch_sql,
        query: "SELECT 1 AS n",
        cache_duration_seconds: 60
      )

    peer_node = start_bare_peer(other_scheduler_count(), [~c"-hidden"])
    assert :non_existing = :erpc.call(peer_node, :code, :which, [Endpoints])
    stale_pid = :erpc.call(peer_node, :erlang, :spawn, [:erlang, :exit, [:normal]])
    monitor = Process.monitor(stale_pid)
    assert_receive {:DOWN, ^monitor, :process, ^stale_pid, _reason}, 2_000

    stub(Resolver, :resolve, fn query, params, opts, route ->
      if Process.put(:resolved, true),
        do: Mimic.call_original(Resolver, :resolve, [query, params, opts, route]),
        else: stale_pid
    end)

    expect(ClickHouseAdaptor, :execute_query, fn _, _, _ ->
      {:ok, QueryResult.new([%{"n" => 1}], %{total_bytes_processed: 0})}
    end)

    assert {:ok, %{rows: [%{"n" => 1}]}} = Endpoints.run_cached_query(endpoint)
  end

  defp other_scheduler_count, do: if(System.schedulers_online() == 2, do: 1, else: 2)

  defp start_bare_peer(schedulers, extra_args \\ []) do
    {:ok, peer, peer_node} =
      :peer.start(%{
        name: :endpoint_policy_peer,
        host: ~c"127.0.0.1",
        args: [~c"+S", String.to_charlist("#{schedulers}:#{schedulers}") | extra_args],
        env: [{~c"ERL_AFLAGS", ~c"-setcookie #{:erlang.get_cookie()}"}]
      })

    on_exit(fn -> if Process.alive?(peer), do: :peer.stop(peer) end)
    peer_node
  end

  defp params_in_different_legacy_scopes(endpoint, peer_node) do
    {id, version} = ResultsCache.endpoint_cache_key(endpoint)
    local = System.schedulers_online()
    remote = :erpc.call(peer_node, System, :schedulers_online, [])
    assert local != remote

    assert %{} =
             params =
             Enum.find_value(0..63, fn value ->
               params = %{"scope_probe" => value}
               key = {id, version, params}
               if :erlang.phash2(key, local) != :erlang.phash2(key, remote), do: params
             end)

    params
  end

  defp applied_max_threads(marker) do
    {:ok, conn} =
      Ch.start_link(
        scheme: "http",
        hostname: "localhost",
        port: 8123,
        database: "logflare_test",
        username: "logflare",
        password: "logflare"
      )

    Ch.query!(conn, "SYSTEM FLUSH LOGS")

    %{rows: rows} =
      Ch.query!(
        conn,
        """
        SELECT DISTINCT Settings['max_threads'] FROM system.query_log
        WHERE type = 'QueryFinish' AND position(query, {marker:String}) > 0
        """,
        %{"marker" => marker}
      )

    GenServer.stop(conn)
    List.flatten(rows)
  end

  defp start_peer do
    peer_node = start_bare_peer(other_scheduler_count())
    :erpc.call(peer_node, :code, :add_paths, [:code.get_path()])

    for {app, _, _} <- Application.loaded_applications(),
        {key, value} <- Application.get_all_env(app) do
      :erpc.call(peer_node, Application, :put_env, [app, key, value, [persistent: true]])
    end

    :erpc.call(peer_node, Application, :put_env, [:logflare, :enable_cainophile, false])

    :erpc.call(peer_node, Application, :put_env, [
      :logflare,
      :context_cache_gossip,
      %{enabled: false}
    ])

    {:ok, _apps} = :erpc.call(peer_node, Application, :ensure_all_started, [:logflare])
    :ok = :erpc.call(peer_node, Sandbox, :mode, [Repo, :auto])
    peer_node
  end
end
