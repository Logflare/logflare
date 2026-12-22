defmodule Logflare.KeyValues.CacheWarmer do
  @moduledoc false

  use Cachex.Warmer

  alias Logflare.KeyValues.Cache
  alias Logflare.KeyValues.KeyFilter
  alias Logflare.KeyValues.KeyValue
  alias Logflare.KeyValues.KeyValueUsage
  alias Logflare.Repo

  require Logger
  import Ecto.Query

  @pt_key {__MODULE__, :initialized}
  @pt_warmed_at {__MODULE__, :warmed_at}
  @pt_filter_built_at {__MODULE__, :filter_built_at}
  @pt_recent_since {__MODULE__, :recent_since}
  @retry_task {__MODULE__, :filter_retry_task}
  @warm_limit Application.compile_env!(:logflare, [__MODULE__, :warm_limit])
  @filter_rebuild_interval to_timeout(hour: 12)
  @filter_page_size 10_000
  @replica_lag_overlap to_timeout(minute: 5)
  @retry_base_delay to_timeout(second: 1)
  @retry_max_delay to_timeout(minute: 5)
  @put_chunk 500
  @default_ready_timeout to_timeout(minute: 5)

  @impl true
  def execute(_state) do
    if filter_due?() and not filter_retrying?(), do: refresh_filter_or_retry()

    if initialized?() do
      warm_recent_or_log()
    else
      warm_on_startup()
    end

    :ignore
  end

  defp refresh_filter_or_retry do
    with :error <- refresh_filter() do
      {:ok, pid} = Task.start_link(fn -> retry_filter(@retry_base_delay) end)
      Process.put(@retry_task, pid)
    end
  end

  defp filter_retrying? do
    case Process.get(@retry_task) do
      nil -> false
      pid -> Process.alive?(pid)
    end
  end

  defp retry_filter(delay) do
    Process.sleep(div(delay, 2) + :rand.uniform(div(delay, 2)))

    with :error <- refresh_filter() do
      retry_filter(min(delay * 2, @retry_max_delay))
    end
  end

  defp refresh_filter do
    {:ok, _count} = Repo.apply_with_replica(__MODULE__, :rebuild_filter, [])
    sweep()
    :persistent_term.put(@pt_filter_built_at, DateTime.utc_now())
  rescue
    e ->
      Logger.error("Error rebuilding the KeyValues filter: #{inspect(e)}")
      :error
  end

  @spec warm_recent_or_log() :: :ok
  defp warm_recent_or_log do
    Repo.apply_with_replica(__MODULE__, :warm_recent, [])
  rescue
    e in [DBConnection.ConnectionError, Postgrex.Error] ->
      Logger.error("Error warming recent KeyValues: #{Exception.message(e)}")
  end

  defp warm_on_startup do
    started_at = DateTime.utc_now()
    {:ok, :ok} = Repo.apply_with_replica(__MODULE__, :warm_top_n, [])
    :persistent_term.put(@pt_recent_since, started_at)
    :persistent_term.put(@pt_warmed_at, DateTime.utc_now())
    :persistent_term.put(@pt_key, true)
  rescue
    e -> Logger.error("Error performing full KeyValues.Cache warming: #{inspect(e)}")
  end

  @doc """
  Rebuilds the `KeyFilter` from every key on the replica, then adds keys from the primary whose
  `updated_at` is within `@replica_lag_overlap` of the rebuild start.

  The overlap is a time window, not a verified replay position: if the replica lags by more than
  it, a key inserted before the window that the replica has not replayed reads as absent until the
  next rebuild.
  """
  @spec rebuild_filter() :: {:ok, non_neg_integer()}
  def rebuild_filter do
    since = DateTime.add(DateTime.utc_now(), -@replica_lag_overlap, :millisecond)

    count =
      KeyValue
      |> Repo.aggregate(:count)
      |> KeyFilter.rebuild(fn filter ->
        count = add_keys_after(filter, 0, 0)
        KeyFilter.add_all(filter, Repo.with_primary(fn -> keys_updated_since(since) end))
        count
      end)

    {:ok, count}
  end

  defp add_keys_after(filter, last_id, count) do
    rows =
      KeyValue
      |> where([kv], kv.id > ^last_id)
      |> order_by(:id)
      |> limit(@filter_page_size)
      |> select([kv], {kv.id, kv.user_id, kv.key})
      |> Repo.all()

    KeyFilter.add_all(filter, for({_id, user_id, key} <- rows, do: {user_id, key}))

    case List.last(rows) do
      nil -> count
      {id, _user_id, _key} -> add_keys_after(filter, id, count + length(rows))
    end
  end

  defp keys_updated_since(since) do
    KeyValue
    |> where([kv], kv.updated_at >= ^since)
    |> select([kv], {kv.user_id, kv.key})
    |> Repo.all()
  end

  @doc """
  Deletes cached lookups for keys the `KeyFilter` reports do not exist.
  """
  @spec sweep() :: non_neg_integer()
  def sweep do
    Cache
    |> Cachex.stream!(Cachex.Query.build(output: :key))
    |> Stream.filter(fn
      {:lookup, [user_id, key, _accessor_path]} -> not KeyFilter.maybe_exists?(user_id, key)
      _key -> false
    end)
    |> Enum.reduce(0, fn key, count ->
      {:ok, _} = Cachex.del(Cache, key)
      count + 1
    end)
  end

  @doc """
  Warms up to `limit` entries: keys with recorded usage, most recently used
  first, then keys never used, most recently updated first.
  """
  @spec warm_top_n(pos_integer()) :: {:ok, :ok} | {:error, term()}
  def warm_top_n(limit \\ @warm_limit) do
    Repo.transaction(fn ->
      warmed = limit |> recently_used_query() |> put_all()
      remaining = limit - warmed
      if remaining > 0, do: remaining |> never_used_query() |> put_all()
      :ok
    end)
  end

  defp recently_used_query(limit) do
    KeyValueUsage
    |> join(:inner, [u], kv in assoc(u, :key_value))
    |> order_by([u], desc: u.last_used_at)
    |> limit(^limit)
    |> select([_u, kv], kv)
  end

  defp never_used_query(limit) do
    used = where(KeyValueUsage, [u], u.key_value_id == parent_as(:kv).id)

    from(kv in KeyValue, as: :kv)
    |> where(not exists(used))
    |> order_by(desc: :updated_at)
    |> limit(^limit)
  end

  defp put_all(query) do
    query
    |> Repo.stream()
    |> Stream.chunk_every(@put_chunk)
    |> Enum.reduce(0, fn chunk, count ->
      put_entries(chunk)
      count + length(chunk)
    end)
  end

  @doc """
  Caches and adds to the `KeyFilter` every key changed since the previous successful run started,
  less a margin for replica lag. Without a previous run, it looks back one hour.
  """
  @spec warm_recent() :: :ok
  def warm_recent do
    started_at = DateTime.utc_now()

    since =
      @pt_recent_since
      |> :persistent_term.get(DateTime.add(started_at, -1, :hour))
      |> DateTime.add(-@replica_lag_overlap, :millisecond)

    key_values = KeyValue |> where([kv], kv.updated_at >= ^since) |> Repo.all()

    Enum.each(key_values, &KeyFilter.add(&1.user_id, &1.key))
    key_values |> Enum.chunk_every(@put_chunk) |> Enum.each(&put_entries/1)
    :persistent_term.put(@pt_recent_since, started_at)
  end

  @spec put_entries([KeyValue.t()]) :: {:ok, boolean()}
  defp put_entries(key_values) do
    Cachex.put_many(Cache, Enum.map(key_values, &to_cache_entry/1), expire: Cache.lookup_ttl())
  end

  defp to_cache_entry(%KeyValue{} = kv) do
    {{:lookup, [kv.user_id, kv.key, nil]}, {:cached, kv.value}}
  end

  @doc """
  When the last full warm completed on this node, or `nil` if none has.

  Entries `put` by the warmer were written at or before this moment, so consumers
  of write-recency (like `Cache.touch_recent_usages/1`) can use it to tell warmed
  entries apart from genuine cache misses.
  """
  @spec warmed_at() :: DateTime.t() | nil
  def warmed_at do
    :persistent_term.get(@pt_warmed_at, nil)
  end

  @doc """
  Whether key-value lookups on this node can serve the spool consumer.

  Always requires a built `KeyFilter`, because without one every uncached key reads as absent. Also
  requires the first full warm to have succeeded, until the node has been up for the `:ready_timeout`
  config (default 5 minutes). After that, uncached keys are read from the database.
  """
  @spec ready?() :: boolean()
  def ready? do
    KeyFilter.built?() and (initialized?() or uptime_ms() >= ready_timeout())
  end

  defp uptime_ms do
    System.convert_time_unit(
      System.monotonic_time() - :erlang.system_info(:start_time),
      :native,
      :millisecond
    )
  end

  defp ready_timeout do
    :logflare
    |> Application.get_env(__MODULE__, [])
    |> Keyword.get(:ready_timeout, @default_ready_timeout)
  end

  defp initialized? do
    :persistent_term.get(@pt_key, false)
  end

  defp filter_due? do
    case :persistent_term.get(@pt_filter_built_at, nil) do
      nil ->
        true

      built_at ->
        DateTime.diff(DateTime.utc_now(), built_at, :millisecond) >= @filter_rebuild_interval
    end
  end
end
