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
  @startup_report_interval 30_000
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

    state = %{
      interval: Keyword.get(opts, :interval, @default_interval),
      started_at: System.monotonic_time(:millisecond),
      next_report_ms: nil
    }

    {:ok, state, {:continue, :check}}
  end

  @impl GenServer
  def handle_continue(:check, state), do: run_check(state)

  @impl GenServer
  def handle_info(:check, state), do: run_check(state)

  @spec run_check(map()) :: {:noreply, map()}
  defp run_check(state) do
    state = check_pipelines(state)
    delay = if ready?(), do: state.interval, else: min(state.interval, @startup_retry_interval)
    Process.send_after(self(), :check, delay)
    {:noreply, state}
  end

  # A metadata outage must not exhaust ConsolidatedSup's restart budget and
  # take down the pipelines that are still running.
  @spec check_pipelines(map()) :: map()
  defp check_pipelines(state) do
    reconcile()

    unless ready?(), do: :persistent_term.put(@ready_key, true)

    if state.next_report_ms do
      Logger.info("Consolidated pipeline startup recovered after #{elapsed_ms(state)}ms")
    end

    %{state | next_report_ms: nil}
  catch
    kind, reason ->
      error = Exception.format(kind, reason, __STACKTRACE__)
      report_failure(state, error)
  end

  @spec report_failure(map(), String.t()) :: map()
  defp report_failure(state, error) do
    elapsed = elapsed_ms(state)

    cond do
      ready?() ->
        Logger.warning("Consolidated pipeline check failed", error_string: error)
        state

      elapsed >= (state.next_report_ms || @startup_report_interval) ->
        Logger.error("Spool receives still paused after #{elapsed}ms: pipeline startup failed",
          error_string: error
        )

        %{state | next_report_ms: elapsed + @startup_report_interval}

      is_nil(state.next_report_ms) ->
        Logger.warning("Consolidated pipeline startup failed; retrying", error_string: error)
        %{state | next_report_ms: @startup_report_interval}

      true ->
        state
    end
  end

  @spec elapsed_ms(map()) :: integer()
  defp elapsed_ms(state), do: System.monotonic_time(:millisecond) - state.started_at

  @spec reconcile() :: :ok
  defp reconcile do
    expected = expected_backends()
    running = MapSet.new(ConsolidatedSup.list_pipelines(), fn {id, _pid} -> id end)

    for {id, backend} <- expected, id not in running do
      safely("Failed to start consolidated pipeline", id, fn ->
        Backends.maybe_start_consolidated_pipeline(backend)
      end)
    end

    for id <- running, not Map.has_key?(expected, id) do
      safely("Failed to stop consolidated pipeline", id, fn -> stop_pipeline(id) end)
    end

    :ok
  end

  @spec safely(String.t(), integer(), (-> term())) :: term()
  defp safely(message, backend_id, fun) do
    fun.()
  catch
    kind, reason ->
      Logger.warning(message,
        backend_id: backend_id,
        error_string: Exception.format(kind, reason, __STACKTRACE__)
      )
  end

  @spec expected_backends() :: map()
  defp expected_backends do
    backends =
      Backends.list_backends(has_sources_or_rules: true)
      |> Enum.filter(&Adaptor.consolidated_ingest?/1)
      |> Map.new(&{&1.id, &1})

    case SingleTenant.get_default_clickhouse_backend() do
      nil -> backends
      backend -> Map.put(backends, backend.id, backend)
    end
  end

  @spec stop_pipeline(integer()) :: :ok | {:error, :not_found}
  defp stop_pipeline(backend_id) do
    reason =
      if Backends.Cache.get_backend(backend_id),
        do: "no longer supports consolidated ingest",
        else: "backend no longer exists"

    Logger.info("Stopping consolidated pipeline: #{reason}", backend_id: backend_id)
    ConsolidatedSup.stop_pipeline(backend_id)
  end
end
