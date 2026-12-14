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

  @typedoc """
  - `:backend_owner_ids` - users whose cached default ingest lookups to refresh.
  - `:deleted_backends` - `{id, type}` of deleted backends to stop on this node.
  """
  @type bust_opts :: [
          backend_owner_ids: [pos_integer()],
          deleted_backends: [{pos_integer(), atom()}]
        ]

  @spec supervisor_spec() :: Supervisor.module_spec()
  def supervisor_spec do
    {PartitionSupervisor, child_spec: __MODULE__, name: @supervisor_name}
  end

  @spec cast_to_bust([{context, args}], bust_opts()) :: :ok
        when context: module(), args: term()
  def cast_to_bust(records, opts \\ []) do
    GenServer.cast(
      {:via, PartitionSupervisor, {@supervisor_name, records}},
      {:to_bust, records, opts}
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
  def handle_cast({:to_bust, context_pkeys, opts}, state) do
    backend_owner_ids = Keyword.get(opts, :backend_owner_ids, [])
    deleted_backends = Keyword.get(opts, :deleted_backends, [])
    ContextCache.Gossip.record_tombstones(context_pkeys)

    default_ingest_user_ids =
      context_pkeys
      |> backend_ids()
      |> Backends.cached_default_ingest_user_ids()
      |> Enum.concat(backend_owner_ids)
      |> Enum.uniq()

    ContextCache.bust_keys(context_pkeys)
    refresh_default_ingest_caches(default_ingest_user_ids)

    deleted_ids = for {backend_id, _type} <- deleted_backends, do: backend_id

    context_pkeys
    |> Enum.reject(fn
      {Backends, backend_id} -> backend_id in deleted_ids
      _record -> false
    end)
    |> Enum.each(&apply_change/1)

    for {backend_id, type} <- deleted_backends do
      Utils.Tasks.start_child(fn -> Backends.apply_backend_deletion_local(backend_id, type) end)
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

  defp apply_change({Backends, backend_id}) when is_integer(backend_id) do
    Utils.Tasks.start_child(fn -> Backends.apply_saved_backend_local(backend_id) end)
  end

  defp apply_change({Rules, rule_id}) when is_integer(rule_id) do
    Utils.Tasks.start_child(fn -> Rules.sync_rule(rule_id) end)
  end

  defp apply_change(_record), do: :noop
end
