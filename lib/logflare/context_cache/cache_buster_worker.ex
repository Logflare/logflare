defmodule Logflare.ContextCache.CacheBusterWorker do
  @moduledoc """
    Monitors our Postgres replication log and busts the cache accordingly.
  """

  use GenServer

  require Logger

  alias Logflare.Backends
  alias Logflare.ContextCache
  alias Logflare.Rules
  alias Logflare.Utils

  @supervisor_name __MODULE__.Supervisor

  @spec supervisor_spec() :: Supervisor.module_spec()
  def supervisor_spec do
    {PartitionSupervisor, child_spec: __MODULE__, name: @supervisor_name}
  end

  @spec cast_to_bust([{context, args}], [pos_integer()], [pos_integer()]) :: :ok
        when context: module(), args: term()
  def cast_to_bust(records, backend_owner_ids \\ [], rule_tree_backend_ids \\ []) do
    GenServer.cast(
      {:via, PartitionSupervisor, {@supervisor_name, records}},
      {:to_bust, records, backend_owner_ids, rule_tree_backend_ids}
    )
  end

  def start_link(init_args) do
    GenServer.start_link(__MODULE__, init_args)
  end

  @impl true
  def init(state) do
    {:ok, state}
  end

  @impl true
  def handle_cast({:to_bust, context_pkeys, backend_owner_ids, rule_tree_backend_ids}, state) do
    ContextCache.Gossip.record_tombstones(context_pkeys)

    default_ingest_user_ids =
      context_pkeys
      |> backend_ids()
      |> Backends.cached_default_ingest_user_ids()
      |> Enum.concat(backend_owner_ids)
      |> Enum.uniq()

    ContextCache.bust_keys(context_pkeys)
    refresh_default_ingest_caches(default_ingest_user_ids)

    for record <- Enum.uniq(context_pkeys) do
      maybe_sync_record(record, rule_tree_backend_ids)
    end

    {:noreply, state}
  end

  defp refresh_default_ingest_caches([]), do: :ok

  defp refresh_default_ingest_caches(user_ids) do
    Utils.Tasks.start_child(fn -> Enum.each(user_ids, &refresh_default_ingest_cache/1) end)

    :ok
  end

  defp refresh_default_ingest_cache(user_id) do
    Backends.refresh_default_ingest_backends_cache(user_id)
  catch
    :exit, reason ->
      Logger.warning("Default ingest lookup refresh exited: #{inspect(reason)}",
        user_id: user_id
      )
  end

  defp backend_ids(context_pkeys) do
    for {Backends, backend_id} when is_integer(backend_id) <- context_pkeys, do: backend_id
  end

  @spec maybe_sync_record({module(), term()}, [pos_integer()]) ::
          {:ok, pid()} | {:error, term()} | :noop
  defp maybe_sync_record({Backends, backend_id}, rule_tree_backend_ids)
       when is_integer(backend_id) do
    bust_rule_trees? = backend_id in rule_tree_backend_ids

    Utils.Tasks.start_child(fn ->
      Backends.sync_backend_across_cluster(backend_id)

      if bust_rule_trees? do
        Rules.bust_trees_for_backend(backend_id)
      end
    end)
  end

  defp maybe_sync_record({Rules, rule_id}, _rule_tree_backend_ids) when is_integer(rule_id) do
    # sync rule
    Utils.Tasks.start_child(fn ->
      Rules.sync_rule(rule_id)
    end)
  end

  defp maybe_sync_record(_record, _rule_tree_backend_ids), do: :noop
end
