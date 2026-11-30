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
  @retry_delay {__MODULE__, :filter_retry_delay}
  @warm_limit Application.compile_env!(:logflare, [__MODULE__, :warm_limit])
  @filter_rebuild_interval to_timeout(hour: 12)
  @filter_page_size 10_000
  @replica_lag_margin to_timeout(minute: 5)
  @retry_base_delay to_timeout(second: 1)
  @retry_max_delay to_timeout(minute: 5)

  @impl true
  def execute(_state) do
    if filter_due?(), do: refresh_filter()

    if initialized?() do
      Repo.apply_with_replica(__MODULE__, :warm_recent, [])
    else
      warm_on_startup()
    end

    :ignore
  end

  defp refresh_filter do
    {:ok, _count} = Repo.apply_with_replica(__MODULE__, :rebuild_filter, [])
    sweep()
    :persistent_term.put(@pt_filter_built_at, DateTime.utc_now())
    Process.delete(@retry_delay)
  rescue
    e ->
      Logger.error("Error rebuilding the KeyValues filter: #{inspect(e)}")
      schedule_filter_retry()
  end

  defp schedule_filter_retry do
    delay = Process.get(@retry_delay, @retry_base_delay)
    Process.put(@retry_delay, min(delay * 2, @retry_max_delay))

    Process.send_after(
      self(),
      {:cachex_warmer, nil},
      div(delay, 2) + :rand.uniform(div(delay, 2))
    )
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
  Rebuilds the `KeyFilter` from every key, then adds keys changed shortly before the rebuild from
  the primary, in case the replica has not replayed them yet.
  """
  @spec rebuild_filter() :: {:ok, non_neg_integer()}
  def rebuild_filter do
    since = DateTime.add(DateTime.utc_now(), -@replica_lag_margin, :millisecond)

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
    |> Stream.chunk_every(500)
    |> Enum.reduce(0, fn chunk, count ->
      Cachex.put_many(Cache, Enum.map(chunk, &to_cache_entry/1))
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
      |> DateTime.add(-@replica_lag_margin, :millisecond)

    key_values = KeyValue |> where([kv], kv.updated_at >= ^since) |> Repo.all()

    Enum.each(key_values, &KeyFilter.add(&1.user_id, &1.key))
    if key_values != [], do: Cachex.put_many(Cache, Enum.map(key_values, &to_cache_entry/1))
    :persistent_term.put(@pt_recent_since, started_at)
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
