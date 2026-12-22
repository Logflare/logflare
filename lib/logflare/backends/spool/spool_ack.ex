defmodule Logflare.Backends.Spool.SpoolAck do
  @moduledoc """
  Tracks, per spool queue message (`handle` — an SQS receipt handle or
  PubSub ack id), how many pipeline completions are still outstanding
  before that message can be acked.

  `register/4` creates the row at count 0. `bump/2` and `ack/2` are plain
  ETS counter updates, safe to call from any process, any number of times,
  in any order. A `nil` handle is a no-op for both. Once a decrement
  brings the count to zero or below, the real queue ack (`queue_mod.ack/2`)
  is performed asynchronously and the row removed. When the row carries a
  spool object (`{storage_mod, bucket, key}`) and `delete_on_ack` is enabled
  (default; `SPOOL_DELETE_ON_ACK=false` or
  `config :logflare, :spool, delete_on_ack: false` to disable), that object is
  handed to `ObjectDeleter` after the queue ack succeeds, so a slow or hanging
  storage request never delays acks. Nacked and swept rows never delete, so
  the object survives for the redelivery.

  Deleting assumes each spool object has exactly one consuming group. Where
  several groups read the same objects, disable `delete_on_ack` on all of them,
  or the first to ack removes the object for the rest.

  A failed segment abandons its entire handle. Neither later completions
  nor the stale sweep may acknowledge a known failure.

  Some terminal outcomes (e.g. a pointer whose generation was rotated out
  before a retry could resolve it) are intentionally never acked here —
  the message redelivers instead, giving it a fresh attempt from the
  durable spool file. That leaves the old handle's row orphaned, so a
  periodic sweep (`sweep_stale/1`) reclaims any row older than
  `@stale_after_ms`. Set `SPOOL_ACK_STALE=true` (or
  `config :logflare, #{inspect(__MODULE__)}, ack_stale: true`) to also ack
  those rows instead of just discarding them — on by default.
  """

  use GenServer

  import Logflare.Utils.Guards, only: [is_pos_integer: 1]

  require Ex2ms

  alias Logflare.Backends.Spool.ObjectDeleter
  alias Logflare.Backends.Spool.Storage
  alias Logflare.Utils.Tasks

  @table :spool_ack
  @sweep_interval_ms :timer.minutes(1)
  @stale_after_ms :timer.minutes(10)
  @nack_concurrency 16
  @nack_timeout_ms 5_000

  @type entry :: %{
          count: integer(),
          queue_mod: module(),
          queue_url: String.t(),
          registered_at: integer(),
          object: Storage.object() | nil
        }

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl GenServer
  def init(_opts) do
    :ets.new(@table, [:public, :named_table, :set, write_concurrency: true])
    schedule_sweep()
    {:ok, %{}}
  end

  @doc """
  Creates the counter row for `handle`, starting at 0. Call this exactly
  once, when `handle` is first obtained — before anything can legitimately
  call `bump/2` or `ack/2` for it.
  """
  @spec register(term(), module(), String.t(), Storage.object() | nil) :: :ok
  def register(handle, queue_mod, queue_url, object \\ nil) when not is_nil(handle) do
    :ets.insert(
      @table,
      {handle, 0, queue_mod, queue_url, System.monotonic_time(:millisecond), object}
    )

    :ok
  end

  @doc "Increments `handle`'s outstanding count by `n`. No-op for a nil handle."
  @spec bump(term(), pos_integer()) :: :ok
  def bump(nil, _n), do: :ok

  def bump(handle, n) when is_pos_integer(n) do
    :ets.update_counter(@table, handle, {2, n})
    :ok
  rescue
    ArgumentError ->
      emit_missing_handle_telemetry(:bump)
      :ok
  end

  @doc """
  Decrements `handle`'s outstanding count by `n`. No-op for a nil handle.
  Triggers the real queue ack once the count reaches zero.
  """
  @spec ack(term(), pos_integer()) :: :ok
  def ack(nil, _n), do: :ok

  def ack(handle, n) when is_pos_integer(n) do
    case :ets.update_counter(@table, handle, {2, -n}) do
      count when count <= 0 -> perform_ack(handle)
      _ -> :ok
    end
  rescue
    ArgumentError ->
      emit_missing_handle_telemetry(:ack)
      :ok
  end

  @doc """
  Forgets a failed delivery without acknowledging it or deleting the object.
  The queue's visibility timeout controls redelivery.
  """
  @spec abandon(term()) :: :ok
  def abandon(nil), do: :ok

  def abandon(handle) do
    :ets.delete(@table, handle)
    :ok
  end

  @doc "Returns what is tracked for `handle`, or `:error` once it is acked, nacked or swept."
  @spec lookup(term()) :: {:ok, entry()} | :error
  def lookup(handle) do
    case :ets.lookup(@table, handle) do
      [{^handle, count, queue_mod, queue_url, registered_at, object}] ->
        {:ok,
         %{
           count: count,
           queue_mod: queue_mod,
           queue_url: queue_url,
           registered_at: registered_at,
           object: object
         }}

      [] ->
        :error
    end
  end

  @doc "Number of handles still waiting on outstanding work."
  @spec pending_count() :: non_neg_integer()
  def pending_count, do: :ets.info(@table, :size)

  @doc """
  Nacks every pending handle so its message redelivers immediately instead of
  after the queue's visibility timeout, and forgets it. Nacks run concurrently,
  each is killed if it takes longer than `:nack_timeout_ms` (default 5s), and
  any still running after `timeout_ms` are abandoned.
  """
  @spec nack_pending(timeout(), keyword()) :: :ok | :timeout
  def nack_pending(timeout_ms, opts \\ []) do
    nack_timeout_ms = Keyword.get(opts, :nack_timeout_ms, @nack_timeout_ms)

    ms =
      Ex2ms.fun do
        {handle, _count, _queue_mod, _queue_url, _registered_at, _object} -> handle
      end

    handles = :ets.select(@table, ms)

    nack_all = fn ->
      handles
      |> Task.async_stream(&nack_taken/1,
        max_concurrency: @nack_concurrency,
        timeout: nack_timeout_ms,
        on_timeout: :kill_task,
        ordered: false
      )
      |> Stream.run()
    end

    case Tasks.run_within(nack_all, timeout_ms) do
      {:ok, :ok} -> :ok
      _ -> :timeout
    end
  end

  defp nack_taken(handle) do
    case :ets.take(@table, handle) do
      [{^handle, _count, queue_mod, queue_url, _registered_at, _object}] ->
        queue_mod.nack(queue_url, handle)
        true

      [] ->
        false
    end
  end

  @doc """
  Returns once every queue ack already handed to this process has been sent,
  or `:timeout` if that takes longer than `timeout_ms`.
  """
  @spec flush(timeout()) :: :ok | :timeout
  def flush(timeout_ms) do
    GenServer.call(__MODULE__, :flush, timeout_ms)
  catch
    :exit, {:timeout, _call} -> :timeout
  end

  defp emit_missing_handle_telemetry(op) do
    :telemetry.execute([:logflare, :backends, :spool, :ack, :missing_handle], %{}, %{op: op})
  end

  defp perform_ack(handle) do
    case :ets.take(@table, handle) do
      [{^handle, _count, queue_mod, queue_url, _registered_at, object}] ->
        GenServer.cast(__MODULE__, {:perform_ack, queue_mod, queue_url, handle, object})

      [] ->
        :ok
    end
  end

  @impl GenServer
  def handle_call(:flush, _from, state), do: {:reply, :ok, state}

  @impl GenServer
  def handle_cast({:perform_ack, queue_mod, queue_url, handle, object}, state) do
    result = queue_mod.ack(queue_url, handle)

    :telemetry.execute([:logflare, :backends, :spool, :queue, :ack], %{}, %{
      reason: :events_processed,
      result: if(result == :ok, do: :ok, else: :error)
    })

    if result == :ok, do: delete_object(object)

    {:noreply, state}
  end

  @impl GenServer
  def handle_info(:sweep, state) do
    sweep_stale(@stale_after_ms)
    schedule_sweep()
    {:noreply, state}
  end

  defp schedule_sweep, do: Process.send_after(self(), :sweep, @sweep_interval_ms)

  @doc false
  @spec sweep_stale(non_neg_integer()) :: :ok
  def sweep_stale(stale_after_ms) do
    cutoff = System.monotonic_time(:millisecond) - stale_after_ms

    match_spec =
      Ex2ms.fun do
        {handle, _count, _queue_mod, _queue_url, registered_at, _object}
        when registered_at < ^cutoff ->
          handle
      end

    deleted =
      @table
      |> :ets.select(match_spec)
      |> Enum.count(&reclaim_stale/1)

    if deleted > 0 do
      :telemetry.execute(
        [:logflare, :backends, :spool, :ack, :swept_stale],
        %{count: deleted},
        %{}
      )
    end

    :ok
  end

  defp reclaim_stale(handle) do
    case :ets.take(@table, handle) do
      [{^handle, _count, queue_mod, queue_url, _registered_at, _object}] ->
        if ack_stale?(),
          do: GenServer.cast(__MODULE__, {:perform_ack, queue_mod, queue_url, handle, nil})

        true

      [] ->
        false
    end
  end

  defp delete_object(nil), do: :ok

  defp delete_object({_storage_mod, _bucket, _key} = object) do
    if delete_on_ack?(), do: ObjectDeleter.enqueue(object)
    :ok
  end

  defp delete_on_ack? do
    Application.get_env(:logflare, :spool, [])[:delete_on_ack] != false
  end

  defp ack_stale? do
    Application.get_env(:logflare, __MODULE__, [])[:ack_stale] || false
  end
end
