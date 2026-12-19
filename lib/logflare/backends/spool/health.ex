defmodule Logflare.Backends.Spool.Health do
  @moduledoc """
  Tracks whether this node's spool can currently write and commit data,
  as two independently-tracked scopes: `:disk` (local WAL fsync, `:wal`
  buffer mode only) and `:upload` (the Cloud backend's GCS/queue commit,
  used directly in `:mem` mode and via `RotatingWal`'s workers in `:wal`
  mode). Keeping them separate means a `:wal`-mode node's frequent local
  fsync successes can't mask a persistently failing upload path.

  Self-healing per scope: a scope flips unhealthy after a run of
  consecutive failures (config `max_spool_health_failures`, default 3),
  and any success on that scope resets its counter and clears its
  unhealthy state. Emits `[:logflare, :backends, :spool, :write_health]`
  telemetry, tagged with `scope`, on every change.

  Separately, `consumer_ready?/0` tells the spool consumer when it may start fetching. It is not
  part of `healthy?/1` or the node health check.
  """

  alias Logflare.KeyValues.CacheWarmer

  @scopes [:disk, :upload]
  @healthy 1
  @unhealthy 0
  @healthy_index 1
  @failure_count_index 2
  @default_max_spool_health_failures 3
  @default_consumer_ready_timeout to_timeout(minute: 5)

  @spec initialize() :: :ok
  def initialize do
    for scope <- @scopes do
      state = :atomics.new(2, signed: false)
      :atomics.put(state, @healthy_index, @healthy)
      :persistent_term.put(key(scope), state)
    end

    :ok
  end

  @doc """
  Whether the spool consumer may fetch: once the key-value cache warmer has finished its first run
  on this node, or once the node has been up for the `:spool` config's `:consumer_ready_timeout`
  (default 5 minutes).
  """
  @spec consumer_ready?() :: boolean()
  def consumer_ready? do
    CacheWarmer.first_run_done?() or uptime_ms() >= consumer_ready_timeout()
  end

  defp uptime_ms do
    System.convert_time_unit(
      System.monotonic_time() - :erlang.system_info(:start_time),
      :native,
      :millisecond
    )
  end

  @doc "Defaults to healthy if initialize/0 was never called (e.g. a node not running the spool producer at all)."
  @spec healthy?(:disk | :upload) :: boolean()
  def healthy?(scope) do
    case :persistent_term.get(key(scope), nil) do
      nil -> true
      state -> :atomics.get(state, @healthy_index) == @healthy
    end
  end

  @spec report_failure!(:disk | :upload) :: :ok
  def report_failure!(scope) do
    case :persistent_term.get(key(scope), nil) do
      nil ->
        :ok

      state ->
        if :atomics.add_get(state, @failure_count_index, 1) >= max_spool_health_failures() do
          :atomics.put(state, @healthy_index, @unhealthy)
        end

        emit_telemetry(scope, state)
        :ok
    end
  end

  @spec report_recovery!(:disk | :upload) :: :ok
  def report_recovery!(scope) do
    case :persistent_term.get(key(scope), nil) do
      nil ->
        :ok

      state ->
        :atomics.put(state, @failure_count_index, 0)
        :atomics.put(state, @healthy_index, @healthy)
        emit_telemetry(scope, state)
        :ok
    end
  end

  defp key(scope), do: {__MODULE__, :state, scope}

  defp max_spool_health_failures do
    Application.get_env(:logflare, :spool, [])
    |> Keyword.get(:max_spool_health_failures, @default_max_spool_health_failures)
  end

  defp consumer_ready_timeout do
    Application.get_env(:logflare, :spool, [])
    |> Keyword.get(:consumer_ready_timeout, @default_consumer_ready_timeout)
  end

  defp emit_telemetry(scope, state) do
    :telemetry.execute(
      [:logflare, :backends, :spool, :write_health],
      %{
        healthy: :atomics.get(state, @healthy_index),
        failure_count: :atomics.get(state, @failure_count_index)
      },
      %{scope: scope}
    )
  end
end
