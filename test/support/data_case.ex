defmodule Logflare.DataCase do
  @moduledoc """
  This module defines the setup for tests requiring
  access to the application's data layer.

  You may define functions here to be used as helpers in
  your tests.

  Finally, if the test case interacts with the database,
  it cannot be async. For this reason, every test runs
  inside a transaction which is reset at the beginning
  of the test unless the test case is marked as async.
  """

  use ExUnit.CaseTemplate

  alias Ecto.Adapters.SQL
  alias Logflare.Backends
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor
  alias Logflare.Backends.Backend
  alias Logflare.Backends.ConsolidatedSup
  alias Logflare.ContextCache
  alias Logflare.Repo

  using do
    quote do
      alias Logflare.Repo
      alias Logflare.TestUtils
      alias Logflare.TestUtilsGrpc
      alias Logflare.Backends.Adaptor.ClickHouseAdaptor
      alias Logflare.Backends.IngestEventQueue
      alias Logflare.PubSubRates
      require TestUtils

      import Ecto
      import Ecto.Changeset
      import Ecto.Query
      import Logflare.DataCase
      import Logflare.Factory
      use Mimic

      setup context do
        Mimic.verify_on_exit!(context)
        stub(Logflare.Mailer)
        stub(Goth, :fetch, fn _mod -> {:ok, %Goth.Token{token: "auth-token"}} end)

        stub(Logflare.Cluster.Utils, :rpc_call, fn _node, func ->
          func.()
        end)

        stub(Logflare.Cluster.Utils, :rpc_multicast, fn mod, fun, args ->
          apply(mod, fun, args)
          :ok
        end)

        caches = Logflare.ContextCache.Supervisor.list_caches()
        Enum.each(caches, & &1.reset())
        Logflare.RecordUsages.Cache.reset()

        on_exit(fn ->
          # Deterministic, not timer-based: IngestEventQueue's generation-store
          # tables are owned by its own long-lived GenServer, not by this (ephemeral)
          # test process, so nothing but an explicit :ets.delete ever reclaims them —
          # unlike delete_all_mappings/0 below, which only clears the mapper's rows.
          # Without this, that data is a global, never-restarted-between-tests
          # singleton that only GenerationJanitor's production-tuned timer ever
          # sweeps, letting residue from every prior test accumulate for the rest of
          # the suite run. Pruning here, keyed off the same liveness check
          # GenerationJanitor's own pruning uses, converges that to near-zero
          # regardless of how that timer happens to be tuned. Order matters: this
          # must run before delete_all_mappings/0 wipes the mapper, so "live" is
          # judged against genuinely-still-live state — including other concurrently
          # running tests' own queues_keys — not a mapper this same callback is about
          # to clear out from under them.
          IngestEventQueue.delete_stale_mappings()

          for queues_key <- IngestEventQueue.list_generation_queues_keys(),
              IngestEventQueue.list_queues(queues_key) == [] do
            IngestEventQueue.prune_generations(queues_key)
          end

          IngestEventQueue.delete_all_mappings()
          PubSubRates.Cache.clear()
          ClickHouseAdaptor.QueryConnectionSup.terminate_all()
        end)

        :ok
      end
    end
  end

  setup tags do
    setup_sandbox(tags)
    setup_mocking(tags)

    :ok
  end

  @doc """
  Sets up the sandbox based on the test tags.
  """
  def setup_sandbox(tags) do
    pid = SQL.Sandbox.start_owner!(Logflare.Repo, shared: not tags[:async])
    on_exit(fn -> SQL.Sandbox.stop_owner(pid) end)
  end

  @doc """
  Sets up mocking configuration based on the test tags.
  """
  def setup_mocking(tags) do
    if !tags[:async] do
      # for global Mimic mocks
      Mimic.set_mimic_global(tags)
    end
  end

  @doc """
  A helper that transforms changeset errors to a map of messages.

  Delegates to `LogflareWeb.Utils.changeset_errors/1`.

      assert {:error, changeset} = Accounts.create_user(%{password: "short"})
      assert "password is too short" in errors_on(changeset).password
      assert %{password: ["password is too short"]} = errors_on(changeset)

  """
  defdelegate errors_on(changeset), to: LogflareWeb.Utils, as: :changeset_errors

  @doc """
  Sets up a ClickHouse test environment with automatic cleanup.

  Returns `{source, backend}` tuple. Registers cleanup via `on_exit/1`.

  ## Options
  - `:config` - Custom ClickHouse configuration (merged with defaults)
  - `:user` - Existing user to use (creates one if not provided)
  - `:source` - Existing source to use (creates one if not provided)
  - `:default_ingest_backend?` - Whether to set the backend as the default ingest backend (requires a source to be provided with the default ingest backend option set to true)
  - `:cleanup?` - Whether to drop the backend's ClickHouse tables on exit (defaults to true)
  """
  def setup_clickhouse_test(opts \\ []) do
    config = Keyword.get(opts, :config, %{})
    default_ingest_backend? = Keyword.get(opts, :default_ingest_backend?, false)

    if not (is_map_key(config, :url) or is_map_key(config, :port)) do
      ensure_clickhouse_reachable!()
    end

    user =
      case Keyword.get(opts, :user) do
        nil ->
          Logflare.Factory.insert(:user)

        existing_user ->
          existing_user
      end

    source = Keyword.get(opts, :source) || Logflare.Factory.insert(:source, user: user)

    default_config = %{
      url: "http://localhost:8123",
      database: "logflare_test",
      username: "logflare",
      password: "logflare",
      port: 8123,
      ingest_pool_size: 5,
      query_pool_size: 3
    }

    backend =
      Logflare.Factory.insert(:backend,
        type: :clickhouse,
        config: Map.merge(default_config, config),
        default_ingest?: default_ingest_backend?,
        user: user,
        sources: [source]
      )

    if Keyword.get(opts, :cleanup?, true) do
      on_exit(fn -> cleanup_clickhouse_tables(backend) end)
    end

    {source, backend}
  end

  @doc """
  Merges `changes` into the saved config of `backend` and evicts its cached entry,
  without the side effects of `Logflare.Backends.update_backend/2`. Returns the saved
  backend.
  """
  @spec save_backend_config!(Backend.t(), map()) :: Backend.t()
  def save_backend_config!(%Backend{} = backend, changes) do
    backend
    |> Backend.changeset(%{config: Map.merge(backend.config, changes)})
    |> Repo.update!()

    {:ok, _busted} = ContextCache.bust_keys([{Backends, backend.id}])
    Backends.get_backend(backend.id)
  end

  @spec ensure_clickhouse_reachable!() :: :ok
  defp ensure_clickhouse_reachable! do
    case :gen_tcp.connect(~c"localhost", 8123, [:binary, active: false], 500) do
      {:ok, socket} ->
        :gen_tcp.close(socket)

      {:error, reason} ->
        raise "ClickHouse is not reachable on localhost:8123 (#{inspect(reason)}). " <>
                "Start it with `docker compose up -d clickhouse`."
    end
  end

  @doc """
  Builds ClickHouse connection options for testing.
  """
  def build_clickhouse_connection_opts(_source, _backend, type) when type in [:ingest, :query] do
    base_opts = [
      scheme: "http",
      hostname: "localhost",
      port: 8123,
      database: "logflare_test",
      username: "logflare",
      password: "logflare"
    ]

    type_specific_opts =
      case type do
        :ingest -> [pool_size: 5, timeout: 15_000]
        :query -> [pool_size: 3, timeout: 60_000]
      end

    Keyword.merge(base_opts, type_specific_opts)
  end

  @doc """
  Cleanup ClickHouse tables for a given `Backend`.

  Stops ingestion before dropping each type table on the shared test instance.
  A dedicated connection bypasses per-test read routes, credentials and query mocks.
  """
  @spec cleanup_clickhouse_tables(Logflare.Backends.Backend.t()) :: :ok
  def cleanup_clickhouse_tables(backend) do
    case ConsolidatedSup.stop_pipeline(backend.id) do
      :ok -> :ok
      {:error, :not_found} -> :ok
    end

    opts =
      build_clickhouse_connection_opts(nil, backend, :query)
      |> Keyword.merge(pool_size: 1, name: Backends.via_backend(backend, __MODULE__))

    driver = if Mimic.Module.copied?(Ch), do: Mimic.Module.original(Ch), else: Ch
    {:ok, conn} = driver.start_link(opts)

    try do
      failures =
        [:log, :metric, :trace]
        |> Enum.map(fn type ->
          table = ClickHouseAdaptor.clickhouse_ingest_table_name(backend, type)

          {table, drop_clickhouse_table(driver, conn, table, 3)}
        end)
        |> Enum.reject(&match?({_table, {:ok, _result}}, &1))

      case failures do
        [] -> :ok
        failures -> raise "ClickHouse fixture cleanup failed: #{inspect(failures)}"
      end
    after
      GenServer.stop(conn)
    end
  end

  @spec drop_clickhouse_table(module(), pid(), String.t(), pos_integer()) ::
          {:ok, term()} | {:error, term()}
  defp drop_clickhouse_table(driver, conn, table, attempts) do
    case driver.query(conn, "DROP TABLE IF EXISTS #{table} SYNC", [],
           decode: false,
           timeout: 5_000
         ) do
      {:error, %DBConnection.ConnectionError{}} when attempts > 1 ->
        Process.sleep(500)
        drop_clickhouse_table(driver, conn, table, attempts - 1)

      result ->
        result
    end
  end

  def allow_context_cache_sandbox do
    Logflare.ContextCache.Supervisor.list_caches()
    |> Enum.each(fn cache ->
      allow_sandbox(cache)
      allow_sandbox(:"#{cache}_courier")
    end)
  end

  defp allow_sandbox(process_name) do
    if pid = Process.whereis(process_name) do
      Ecto.Adapters.SQL.Sandbox.allow(Logflare.Repo, self(), pid)
    end
  end
end
