defmodule Logflare.Backends.Spool.DatabaseGate do
  @moduledoc """
  Keeps spool receives paused at startup and after a metadata database failure.
  Recovery probes run separately from both outage reports and backlog scans.
  """

  use GenServer

  alias Logflare.Repo

  @table __MODULE__
  @probe_timeout 1_000
  @retry_base 750
  @retry_jitter 500

  @type status :: :checking | :unavailable | :ready | :not_started

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @spec status() :: status()
  def status do
    :ets.lookup_element(@table, :status, 2, :not_started)
  rescue
    ArgumentError -> :not_started
  end

  @spec ready?() :: boolean()
  def ready?, do: status() == :ready

  @spec report_unavailable() :: :ok
  def report_unavailable do
    GenServer.call(__MODULE__, :report_unavailable)
  catch
    :exit, {reason, _call} when reason in [:noproc, :normal, :shutdown] -> :ok
  end

  @impl GenServer
  def init(_opts) do
    :ets.new(@table, [:named_table, :set, :protected, read_concurrency: true])
    put_status(:checking)
    Process.send_after(self(), :probe, :rand.uniform(@retry_jitter) - 1)
    {:ok, %{generation: 0, probe: nil, scheduled?: true}}
  end

  @impl GenServer
  def handle_call(:report_unavailable, _from, state) do
    put_status(:unavailable)
    state = %{state | generation: state.generation + 1}
    {:reply, :ok, schedule_probe(state)}
  end

  @impl GenServer
  def handle_info(:probe, state) do
    task =
      Task.Supervisor.async_nolink(
        {:via, PartitionSupervisor, {Logflare.TaskSupervisors, self()}},
        fn -> Repo.metadata_pools_available?(@probe_timeout) end
      )

    {:noreply, %{state | probe: {task.ref, state.generation}, scheduled?: false}}
  end

  def handle_info({ref, available?}, %{probe: {ref, generation}} = state) do
    Process.demonitor(ref, [:flush])
    state = %{state | probe: nil}

    if available? and generation == state.generation do
      put_status(:ready)
      {:noreply, state}
    else
      put_status(:unavailable)
      {:noreply, schedule_probe(state)}
    end
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{probe: {ref, _generation}} = state) do
    put_status(:unavailable)
    {:noreply, schedule_probe(%{state | probe: nil})}
  end

  defp schedule_probe(%{probe: nil, scheduled?: false} = state) do
    Process.send_after(self(), :probe, @retry_base + :rand.uniform(@retry_jitter))
    %{state | scheduled?: true}
  end

  defp schedule_probe(state), do: state

  defp put_status(status), do: :ets.insert(@table, {:status, status})
end
