defmodule Logflare.Backends.ConsolidatedSupWorker do
  @moduledoc """
  Worker that performs periodic reconciliation for consolidated backend pipelines.

  Ensures that:
  - Pipelines are started for all backends that support consolidated ingestion
  - Stale pipelines are stopped when backends are deleted or no longer support consolidation

  The first check runs as soon as the worker starts. Until it completes, `ready?/0` is
  false and the spool consumer does not receive, because a consolidated backend has no
  queue to dispatch into before its pipeline is running.
  """

  use GenServer

  require Logger

  alias Logflare.Backends
  alias Logflare.Backends.Adaptor
  alias Logflare.Backends.ConsolidatedSup
  alias Logflare.SingleTenant

  @default_interval 30_000
  @startup_retry_interval 1_000
  @ready_key {__MODULE__, :ready?}

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @doc """
  True once this node has completed a check since the worker last started.

  A completed check does not mean that every pipeline started: one backend that cannot
  start must not stop the node from consuming for the others. Defaults to true when the
  worker never ran on this node.
  """
  @spec ready?() :: boolean()
  def ready?, do: :persistent_term.get(@ready_key, true)

  @impl GenServer
  def init(opts) do
    # Set here rather than in handle_continue/2, so it is false before the supervisor
    # goes on to start the spool consumer.
    :persistent_term.put(@ready_key, false)

    {:ok, %{interval: Keyword.get(opts, :interval, @default_interval)}, {:continue, :check}}
  end

  @impl GenServer
  def handle_continue(:check, state), do: run_check(state)

  @impl GenServer
  def handle_info(:check, state), do: run_check(state)

  @spec run_check(map()) :: {:noreply, map()}
  defp run_check(state) do
    if safely("Consolidated pipeline check failed", [], &do_check/0) == :ok do
      :persistent_term.put(@ready_key, true)
    end

    Process.send_after(self(), :check, next_check_in(state))
    {:noreply, state}
  end

  @spec next_check_in(map()) :: non_neg_integer()
  defp next_check_in(%{interval: interval}) do
    if ready?(), do: interval, else: min(interval, @startup_retry_interval)
  end

  # The metadata database can be unavailable at boot. Crashing on it would use up the
  # restart intensity of ConsolidatedSup and take the running pipelines down.
  @spec safely(String.t(), keyword(), (-> term())) :: :ok | :error
  defp safely(message, metadata, fun) do
    fun.()
    :ok
  catch
    kind, reason ->
      Logger.warning(
        message,
        [error_string: Exception.format(kind, reason, __STACKTRACE__)] ++ metadata
      )

      :error
  end

  defp do_check do
    expected_backend_ids = list_expected_backend_ids()
    running_backend_ids = list_running_backend_ids()

    for backend_id <- expected_backend_ids,
        backend_id not in running_backend_ids do
      safely("Failed to start consolidated pipeline", [backend_id: backend_id], fn ->
        start_pipeline(backend_id)
      end)
    end

    for backend_id <- running_backend_ids,
        backend_id not in expected_backend_ids do
      stop_pipeline(backend_id)
    end
  end

  defp list_expected_backend_ids do
    default_backend_ids =
      case SingleTenant.get_default_clickhouse_backend() do
        nil -> []
        backend -> [backend.id]
      end

    backend_ids =
      Backends.list_backends(has_sources_or_rules: true)
      |> Enum.filter(&Adaptor.consolidated_ingest?/1)
      |> Enum.map(& &1.id)

    default_backend_ids
    |> Enum.concat(backend_ids)
    |> MapSet.new()
  end

  defp list_running_backend_ids do
    ConsolidatedSup.list_pipelines()
    |> Enum.map(fn {backend_id, _pid} -> backend_id end)
    |> MapSet.new()
  end

  defp start_pipeline(backend_id) do
    case Backends.Cache.get_backend(backend_id) do
      nil ->
        Logger.warning("Cannot start consolidated pipeline: backend not found",
          backend_id: backend_id
        )

      backend ->
        case ConsolidatedSup.start_pipeline(backend) do
          {:ok, _pid} ->
            Logger.info("Started consolidated pipeline", backend_id: backend_id)

          {:error, {:already_started, _pid}} ->
            :ok

          {:error, reason} ->
            Logger.warning("Failed to start consolidated pipeline",
              backend_id: backend_id,
              reason: inspect(reason)
            )
        end
    end
  end

  defp stop_pipeline(backend_id) do
    reason =
      if Backends.Cache.get_backend(backend_id),
        do: "no longer supports consolidated ingest",
        else: "backend no longer exists"

    Logger.info("Stopping consolidated pipeline: #{reason}", backend_id: backend_id)
    ConsolidatedSup.stop_pipeline(backend_id)
  end
end
