defmodule Logflare.DBOutageToxiproxyTest do
  use ExUnit.Case, async: false

  alias Ecto.Adapters.SQL.Sandbox
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.EndpointUtils
  alias Logflare.Backends.Backend
  alias Logflare.Backends.ConsolidatedSup
  alias Logflare.DataCase
  alias Logflare.Factory
  alias Logflare.JSON
  alias Logflare.Repo
  alias Logflare.Sources.Source
  alias Logflare.Sources.Source.RateCounterServer
  alias Logflare.SystemMetrics.AllLogsLogged
  alias Logflare.TestUtils
  alias Logflare.TestUtils.Peer
  alias Logflare.TestUtils.Toxiproxy
  alias Logflare.User
  alias Logflare.Users
  alias LogflareWeb.Endpoint

  @moduletag :toxiproxy
  @moduletag timeout: to_timeout(second: 90)

  setup context do
    user = Sandbox.unboxed_run(Repo, fn -> Factory.insert(:user, billing_enabled: false) end)

    on_exit(fn ->
      Sandbox.unboxed_run(Repo, fn -> Repo.delete!(user) end)
    end)

    clickhouse = if context[:clickhouse_fixture], do: clickhouse_fixture!(user)

    db_proxy = Toxiproxy.create!("db:5432")
    peer = start_peer(db_proxy, Repo.config())

    assert %User{id: id, bigquery_project_id: nil} =
             :peer.call(peer, Users.Cache, :get, [user.id])

    assert id == user.id

    processes =
      for name <- [Logflare.Supervisor, Repo, Users.Cache], into: %{} do
        pid = :peer.call(peer, Process, :whereis, [name])
        assert is_pid(pid)
        {name, pid}
      end

    {:ok,
     peer: peer, db_proxy: db_proxy, user: user, processes: processes, clickhouse: clickhouse}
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

    assert %User{id: ^id} = :peer.call(peer, Users.Cache, :get, [id])
    assert {:ok, true} = :peer.call(peer, Cachex, :del, [Users.Cache, {:get, [id]}])

    assert {:error, :database_unavailable} =
             :peer.call(peer, Users.Cache, :get, [id], to_timeout(second: 40))

    assert {:ok, nil} = :peer.call(peer, Cachex, :get, [Users.Cache, {:get, [id]}])
    assert_processes_unchanged(peer, processes)

    Toxiproxy.remove_toxic!(db_proxy, "disconnect")

    assert_user_recovers(peer, id, System.monotonic_time(:millisecond) + 20_000)

    assert {:ok, {:cached, %User{id: ^id}}} =
             :peer.call(peer, Cachex, :get, [Users.Cache, {:get, [id]}])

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
             :peer.call(peer, Repo, :query, ["SELECT 1", [], [timeout: 1_000, queue: false]])

    Toxiproxy.add_toxic!(db_proxy, %{
      name: "stall",
      type: "timeout",
      stream: "downstream",
      toxicity: 1.0,
      attributes: %{timeout: 0}
    })

    task =
      Task.async(fn ->
        :peer.call(
          peer,
          Repo,
          :query,
          ["SELECT 1", [], [timeout: 500, queue: false]],
          to_timeout(second: 40)
        )
      end)

    assert Task.yield(task, 100) == nil
    assert %User{id: ^id} = :peer.call(peer, Users.Cache, :get, [id])

    assert {:ok, {:error, %DBConnection.ConnectionError{}}} =
             Task.yield(task, to_timeout(second: 5))

    assert_processes_unchanged(peer, processes)

    Toxiproxy.remove_toxic!(db_proxy, "stall")
    Toxiproxy.enable!(db_proxy, false)
    Toxiproxy.enable!(db_proxy, true)

    assert {:ok, true} = :peer.call(peer, Cachex, :del, [Users.Cache, {:get, [id]}])
    assert_user_recovers(peer, id, System.monotonic_time(:millisecond) + 20_000)
    assert_processes_unchanged(peer, processes)
  end

  @tag clickhouse_fixture: true
  test "a warm peer delivers an HTTP log to ClickHouse while PostgreSQL is disconnected", %{
    peer: peer,
    db_proxy: db_proxy,
    user: user,
    clickhouse: {source, backend}
  } do
    ch = start_supervised!({Ch, clickhouse_opts(backend)})

    assert {:ok, _} =
             :peer.call(peer, Agent, :start, [
               AllLogsLogged,
               :create,
               [:total_logs_logged],
               [name: AllLogsLogged]
             ])

    assert :ok = :peer.call(peer, ClickHouseAdaptor, :provision_ingest_tables, [backend])
    assert {:ok, _} = :peer.call(peer, ConsolidatedSup, :start_pipeline, [backend])
    assert {:ok, {{127, 0, 0, 1}, port}} = :peer.call(peer, Endpoint, :server_info, [:http])
    url = "http://127.0.0.1:#{port}/logs?source=#{source.token}"
    table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, :log)
    query = "SELECT event_message FROM #{table} WHERE event_message = {message:String}"
    headers = [{"content-type", "application/json"}, {"x-api-key", user.api_key}]

    event = [:logflare, :clickhouse, :insert, :result]
    backend_id = backend.id
    mailbox = :peer.call(peer, :erlang, :spawn, [:timer, :sleep, [:infinity]])
    ref = :peer.call(peer, :telemetry_test, :attach_event_handlers, [mailbox, [event]])

    successful_inserts = fn ->
      {:messages, messages} = :peer.call(peer, Process, :info, [mailbox, :messages])

      Enum.count(messages, fn message ->
        match?(
          {^event, ^ref, _, %{backend_id: ^backend_id, event_type: :log, result: :ok}},
          message
        )
      end)
    end

    assert %Finch.Response{status: 200} =
             Finch.build(:post, url, headers, JSON.encode!(%{message: "before outage"}))
             |> Finch.request!(Logflare.FinchDefault, receive_timeout: to_timeout(second: 5))

    TestUtils.retry_assert([duration: to_timeout(second: 15)], fn ->
      assert successful_inserts.() == 1
    end)

    assert {:ok, %Ch.Result{rows: [["before outage"]]}} =
             Ch.query(ch, query, %{"message" => "before outage"})

    rate_counter = Backends.via_source(source, RateCounterServer)
    rate_counter_pid = :peer.call(peer, GenServer, :whereis, [rate_counter])
    assert is_pid(rate_counter_pid)

    Toxiproxy.enable!(db_proxy, false)

    assert {:error, %DBConnection.ConnectionError{}} =
             :peer.call(peer, Repo, :query, ["SELECT 1", [], [timeout: 1_000, queue: false]])

    assert %Finch.Response{status: 200} =
             Finch.build(:post, url, headers, JSON.encode!(%{message: "during outage"}))
             |> Finch.request!(Logflare.FinchDefault, receive_timeout: to_timeout(second: 5))

    TestUtils.retry_assert([duration: to_timeout(second: 15)], fn ->
      assert successful_inserts.() == 2
    end)

    assert {:ok, %Ch.Result{rows: [["during outage"]]}} =
             Ch.query(ch, query, %{"message" => "during outage"})

    assert :peer.call(peer, GenServer, :whereis, [rate_counter]) == rate_counter_pid
  end

  @spec clickhouse_fixture!(User.t()) :: {Source.t(), Backend.t()}
  defp clickhouse_fixture!(user) do
    config = %{ingest_pool_size: 1, query_pool_size: 1}

    config =
      case System.get_env("TOXIPROXY_TEST_CLICKHOUSE_URL") do
        nil -> config
        url -> Map.put(config, :url, url)
      end

    {:ok, {source, backend}} =
      Sandbox.unboxed_run(Repo, fn ->
        Repo.transact(fn ->
          source = Factory.insert(:source, user: user, lock_schema: true)

          {:ok,
           DataCase.setup_clickhouse_test(
             user: user,
             source: source,
             config: config,
             cleanup?: false
           )}
        end)
      end)

    on_exit(fn -> delete_postgres_fixture!(source, backend) end)
    on_exit(fn -> drop_clickhouse_tables!(backend) end)

    {source, backend}
  end

  @spec delete_postgres_fixture!(Source.t(), Backend.t()) :: :ok
  defp delete_postgres_fixture!(source, backend) do
    assert {:ok, _} =
             Sandbox.unboxed_run(Repo, fn ->
               Repo.transact(fn ->
                 Repo.delete!(source)
                 {:ok, Repo.delete!(backend)}
               end)
             end)

    :ok
  end

  @spec drop_clickhouse_tables!(Backend.t()) :: :ok
  defp drop_clickhouse_tables!(backend) do
    {:ok, ch} = Ch.start_link(clickhouse_opts(backend))

    try do
      results =
        for type <- [:log, :metric, :trace] do
          table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, type)
          {table, Ch.query(ch, "DROP TABLE IF EXISTS #{table} SYNC")}
        end

      assert Enum.all?(results, &match?({_table, {:ok, _}}, &1)),
             "ClickHouse fixture cleanup failed: #{inspect(results)}"

      :ok
    after
      GenServer.stop(ch)
    end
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

  @spec start_peer(Toxiproxy.proxy(), keyword()) :: pid()
  defp start_peer(db_proxy, config) do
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

    endpoint_opts =
      Application.fetch_env!(:logflare, Endpoint)
      |> Keyword.merge(server: true, http: [ip: {127, 0, 0, 1}, port: 0])

    google_opts =
      Application.fetch_env!(:logflare, Logflare.Google) |> Keyword.put(:project_id, nil)

    Peer.start!(%{}, [
      {Repo, repo_config},
      {Endpoint, endpoint_opts},
      {Logflare.Google, google_opts},
      env: :test,
      read_replicas: [],
      single_tenant: false,
      supabase_mode: false
    ])
  end

  @spec assert_processes_unchanged(pid(), %{module() => pid()}) :: :ok
  defp assert_processes_unchanged(peer, processes) do
    for {name, pid} <- processes do
      assert :peer.call(peer, Process, :whereis, [name]) == pid
    end

    :ok
  end

  @spec assert_user_recovers(pid(), integer(), integer()) :: :ok
  defp assert_user_recovers(peer, id, deadline) do
    case :peer.call(peer, Users.Cache, :get, [id], to_timeout(second: 40)) do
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
