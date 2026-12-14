defmodule Logflare.Backends.Reconciler do
  @moduledoc """
  Periodically re-applies recently saved backends on the local node, so a node that
  missed a save or failed to apply it catches up with the primary database. Deleted
  backends are not listed, so a missed deletion is not repaired.

  Every `:interval_ms`, it applies each backend saved within `:window_ms` before its last
  successful listing with `Logflare.Backends.apply_saved_backend_local/1`, at most
  `:max_backends` of the most recently saved ones, `:max_concurrency` at a time. A failed
  listing leaves the window open until one succeeds. The first run waits a random part of
  the interval, so nodes started together don't list at once.

  Options default to the `:logflare, #{inspect(__MODULE__)}` app env.
  """

  use GenServer

  require Logger

  alias Logflare.Backends

  @apply_timeout_ms :timer.minutes(1)

  @type option ::
          {:name, GenServer.name()}
          | {:interval_ms, pos_integer()}
          | {:window_ms, pos_integer()}
          | {:max_backends, pos_integer()}
          | {:max_concurrency, pos_integer()}

  @spec start_link([option()]) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  Reconciles now, returning once every listed backend has been applied.
  """
  @spec reconcile(GenServer.server()) :: :ok
  def reconcile(server \\ __MODULE__), do: GenServer.call(server, :reconcile, :infinity)

  @impl GenServer
  def init(opts) do
    state =
      :logflare
      |> Application.get_env(__MODULE__, [])
      |> Keyword.merge(opts)
      |> Map.new()
      |> Map.put(:listed_at, nil)

    Process.send_after(self(), :reconcile, :rand.uniform(state.interval_ms) - 1)
    {:ok, state}
  end

  @impl GenServer
  def handle_call(:reconcile, _from, state), do: {:reply, :ok, run(state)}

  @impl GenServer
  def handle_info(:reconcile, state) do
    state = run(state)
    Process.send_after(self(), :reconcile, state.interval_ms)
    {:noreply, state}
  end

  defp run(state) do
    now = NaiveDateTime.utc_now()
    since = NaiveDateTime.add(state.listed_at || now, -state.window_ms, :millisecond)

    case Backends.list_saved_backend_ids_from_primary(since, state.max_backends) do
      {:ok, backend_ids} ->
        apply_backends(backend_ids, state.max_concurrency)
        %{state | listed_at: now}

      {:error, error} ->
        Logger.warning("Listing saved backends failed", error_string: inspect(error))
        state
    end
  end

  defp apply_backends(backend_ids, max_concurrency) do
    {:via, PartitionSupervisor, {Logflare.TaskSupervisors, self()}}
    |> Task.Supervisor.async_stream_nolink(backend_ids, &Backends.apply_saved_backend_local/1,
      max_concurrency: max_concurrency,
      timeout: @apply_timeout_ms,
      on_timeout: :kill_task
    )
    |> Stream.zip(backend_ids)
    |> Enum.each(fn
      {{:ok, :ok}, _backend_id} ->
        :ok

      {{:exit, reason}, backend_id} ->
        Logger.warning("Applying saved backend exited",
          backend_id: backend_id,
          error_string: inspect(reason)
        )
    end)
  end
end
