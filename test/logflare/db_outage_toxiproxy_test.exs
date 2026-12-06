defmodule Logflare.DbOutageToxiproxyTest do
  use ExUnit.Case, async: false

  alias Ecto.Adapters.SQL.Sandbox
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.EndpointUtils
  alias Logflare.Backends.Backend
  alias Logflare.Backends.ConsolidatedSup
  alias Logflare.DataCase
  alias Logflare.Factory
  alias Logflare.JSON
  alias Logflare.Repo
  alias Logflare.SystemMetrics.AllLogsLogged
  alias Logflare.TestUtils
  alias Logflare.TestUtils.Toxiproxy
  alias Logflare.User
  alias Logflare.Users
  alias LogflareWeb.Endpoint

  @moduletag :toxiproxy
  @moduletag timeout: 90_000

  setup do
    user = Sandbox.unboxed_run(Repo, fn -> Factory.insert(:user, billing_enabled: false) end)

    on_exit(fn ->
      Sandbox.unboxed_run(Repo, fn -> Repo.delete!(user) end)
    end)

    upstream = System.get_env("TOXIPROXY_UPSTREAM", "db:5432")
    db_proxy = Toxiproxy.create!(upstream)
    peer = start_peer(db_proxy, Repo.config())

    assert %User{id: id} = call(peer, Users.Cache, :get, [user.id])
    assert id == user.id

    processes =
      for name <- [Logflare.Supervisor, Repo, Users.Cache], into: %{} do
        pid = call(peer, Process, :whereis, [name])
        assert is_pid(pid)
        {name, pid}
      end

    {:ok, peer: peer, db_proxy: db_proxy, user: user, processes: processes}
  end

  test "cached reads survive resets and an uncached read recovers without caching the failure", %{
    peer: peer,
    db_proxy: db_proxy,
    user: %{id: id},
    processes: processes
  } do
    Toxiproxy.add_toxic!(db_proxy, %{
      name: "disconnect",
      type: "reset_peer",
      stream: "downstream",
      toxicity: 1.0,
      attributes: %{timeout: 0}
    })

    assert %User{id: ^id} = call(peer, Users.Cache, :get, [id])
    assert {:ok, true} = call(peer, Cachex, :del, [Users.Cache, {:get, [id]}])
    assert {:error, :database_unavailable} = call(peer, Users.Cache, :get, [id])
    assert {:ok, nil} = call(peer, Cachex, :get, [Users.Cache, {:get, [id]}])
    assert_processes_unchanged(peer, processes)

    Toxiproxy.remove_toxic!(db_proxy, "disconnect")

    assert_user_recovers(peer, id, System.monotonic_time(:millisecond) + 20_000)

    assert {:ok, {:cached, %User{id: ^id}}} =
             call(peer, Cachex, :get, [Users.Cache, {:get, [id]}])

    assert_processes_unchanged(peer, processes)
  end

  test "a stalled established connection can fail and recover without restarting the application",
       %{
         peer: peer,
         db_proxy: db_proxy,
         user: %{id: id},
         processes: processes
       } do
    assert {:ok, %{rows: [[1]]}} =
             call(peer, Repo, :query, ["SELECT 1", [], [timeout: 1_000, queue: false]])

    Toxiproxy.add_toxic!(db_proxy, %{
      name: "stall",
      type: "timeout",
      stream: "downstream",
      toxicity: 1.0,
      attributes: %{timeout: 0}
    })

    task =
      Task.async(fn ->
        call(peer, Repo, :query, ["SELECT 1", [], [timeout: 500, queue: false]])
      end)

    assert Task.yield(task, 100) == nil
    assert %User{id: ^id} = call(peer, Users.Cache, :get, [id])
    result = Task.yield(task, 600)
    assert_processes_unchanged(peer, processes)

    Toxiproxy.remove_toxic!(db_proxy, "stall")
    Toxiproxy.enable!(db_proxy, false)
    Toxiproxy.enable!(db_proxy, true)

    assert {:ok, {:error, %DBConnection.ConnectionError{}}} = result || Task.yield(task, 10_000)
    assert {:ok, true} = call(peer, Cachex, :del, [Users.Cache, {:get, [id]}])
    assert_user_recovers(peer, id, System.monotonic_time(:millisecond) + 20_000)
    assert_processes_unchanged(peer, processes)
  end

  test "a warm peer delivers an HTTP log to ClickHouse while PostgreSQL is disconnected", %{
    peer: peer,
    db_proxy: db_proxy,
    user: user
  } do
    {source, backend} = clickhouse_fixture!(user)
    ch = start_supervised!({Ch, clickhouse_opts(backend)})

    google = Application.fetch_env!(:logflare, Logflare.Google) |> Keyword.put(:project_id, nil)
    assert :ok = call(peer, Application, :put_env, [:logflare, Logflare.Google, google])

    assert {:ok, _} =
             call(peer, Agent, :start, [
               AllLogsLogged,
               :create,
               [:total_logs_logged],
               [name: AllLogsLogged]
             ])

    assert :ok = call(peer, ClickHouseAdaptor, :provision_ingest_tables, [backend])
    assert {:ok, _} = call(peer, ConsolidatedSup, :start_pipeline, [backend])
    assert {:ok, {{127, 0, 0, 1}, port}} = call(peer, Endpoint, :server_info, [:http])
    url = "http://127.0.0.1:#{port}/logs?source=#{source.token}"
    table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)

    assert_ingested(url, user.api_key, ch, table, "before outage")

    Toxiproxy.enable!(db_proxy, false)

    assert {:error, %DBConnection.ConnectionError{}} =
             call(peer, Repo, :query, ["SELECT 1", [], [timeout: 1_000, queue: false]])

    assert_ingested(url, user.api_key, ch, table, "during outage")
  end

  @spec clickhouse_fixture!(User.t()) :: {Logflare.Sources.Source.t(), Backend.t()}
  defp clickhouse_fixture!(user) do
    config = %{ingest_pool_size: 1, query_pool_size: 1}

    config =
      case System.get_env("TOXIPROXY_TEST_CLICKHOUSE_URL") do
        nil -> config
        url -> Map.put(config, :url, url)
      end

    {source, backend} =
      Sandbox.unboxed_run(Repo, fn ->
        DataCase.setup_clickhouse_test(user: user, config: config, cleanup?: false)
      end)

    on_exit(fn ->
      Sandbox.unboxed_run(Repo, fn ->
        Repo.query!("DELETE FROM sources_backends WHERE backend_id = $1", [backend.id])
        Repo.delete!(backend)
        Repo.delete!(source)
      end)

      {:ok, ch} = Ch.start_link(clickhouse_opts(backend))

      try do
        for type <- [:log, :metric, :trace] do
          table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, type)
          assert {:ok, _} = Ch.query(ch, "DROP TABLE IF EXISTS #{table}")
        end
      after
        GenServer.stop(ch)
      end
    end)

    {source, backend}
  end

  @spec clickhouse_opts(Backend.t()) :: keyword
  defp clickhouse_opts(%Backend{config: config}) do
    {scheme, hostname, port} = EndpointUtils.origin(config.url, config.port)

    [
      scheme: scheme,
      hostname: hostname,
      port: port,
      database: config.database,
      username: config.username,
      password: config.password
    ]
  end

  @spec assert_ingested(String.t(), String.t(), pid, String.t(), String.t()) :: term
  defp assert_ingested(url, api_key, ch, table, message) do
    headers = [{"content-type", "application/json"}, {"x-api-key", api_key}]

    assert %Finch.Response{status: 200} =
             Finch.build(:post, url, headers, JSON.encode!(%{message: message}))
             |> Finch.request!(Logflare.FinchDefault, receive_timeout: to_timeout(second: 5))

    TestUtils.retry_assert([duration: to_timeout(second: 15)], fn ->
      assert {:ok, %Ch.Result{rows: [[^message]]}} =
               Ch.query(
                 ch,
                 "SELECT event_message FROM #{table} WHERE event_message = {message:String}",
                 %{"message" => message}
               )
    end)
  end

  @spec start_peer(Toxiproxy.proxy(), keyword()) :: pid()
  defp start_peer(db_proxy, config) do
    {:ok, peer, _node} =
      :peer.start(%{
        connection: :standard_io,
        args: [~c"+S", ~c"2:2"],
        wait_boot: 60_000
      })

    on_exit(fn ->
      if Process.alive?(peer), do: :peer.stop(peer)
    end)

    :ok = :peer.call(peer, :code, :add_paths, [:code.get_path()])
    {:ok, _apps} = :peer.call(peer, :application, :ensure_all_started, [:elixir])

    environment =
      for {app, _description, _version} <- Application.loaded_applications() do
        {app, Application.get_all_env(app)}
      end

    :ok = call(peer, Application, :put_all_env, [environment, [persistent: true]])

    repo_config =
      config
      |> Keyword.drop([:url, :socket, :socket_dir, :name])
      |> Keyword.merge(
        hostname: db_proxy.host,
        port: db_proxy.port,
        pool: DBConnection.ConnectionPool,
        pool_size: 4,
        queue_target: 2_000,
        queue_interval: 1_000,
        timeout: 30_000
      )

    for {key, value} <- [
          {Repo, repo_config},
          {:env, :test},
          {:read_replicas, []},
          {:enable_cainophile, false},
          {:single_tenant, false},
          {:supabase_mode, false},
          {Endpoint,
           Application.fetch_env!(:logflare, Endpoint)
           |> Keyword.merge(server: true, http: [ip: {127, 0, 0, 1}, port: 0])}
        ] do
      :ok = call(peer, Application, :put_env, [:logflare, key, value, [persistent: true]])
    end

    :ok =
      call(peer, Application, :put_env, [
        :logger,
        :default_handler,
        [filters: [], level: :error],
        [persistent: true]
      ])

    {:ok, _apps} = :peer.call(peer, Application, :ensure_all_started, [:logflare], 60_000)
    peer
  end

  @spec call(pid(), module(), atom(), list()) :: term()
  defp call(peer, module, function, args) do
    :peer.call(peer, module, function, args, 40_000)
  end

  @spec assert_processes_unchanged(pid(), %{module() => pid()}) :: :ok
  defp assert_processes_unchanged(peer, processes) do
    for {name, pid} <- processes do
      assert call(peer, Process, :whereis, [name]) == pid
    end

    :ok
  end

  @spec assert_user_recovers(pid(), integer(), integer()) :: :ok
  defp assert_user_recovers(peer, id, deadline) do
    case call(peer, Users.Cache, :get, [id]) do
      %User{id: ^id} ->
        :ok

      {:error, :database_unavailable} ->
        assert System.monotonic_time(:millisecond) < deadline,
               "user #{id} did not become readable after restoring the proxy"

        Process.sleep(100)
        assert_user_recovers(peer, id, deadline)
    end
  end
end
