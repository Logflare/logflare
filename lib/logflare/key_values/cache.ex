defmodule Logflare.KeyValues.Cache do
  @moduledoc false

  use Logflare.ContextCache

  alias Logflare.Cache.CachexOps
  alias Logflare.ContextCache
  alias Logflare.KeyValues
  alias Logflare.KeyValues.CacheWarmer
  alias Logflare.KeyValues.KeyFilter
  alias Logflare.Repo

  @usage_touch_window :timer.minutes(20)
  @usage_touch_chunk 1_000

  def child_spec(_) do
    CachexOps.child_spec(__MODULE__,
      limit: 10_000_000,
      ttl: to_timeout(day: 1),
      purge_interval: to_timeout(hour: 1),
      compressed: true,
      warmer: {KeyValues.CacheWarmer, interval: :timer.hours(1)}
    )
  end

  @spec count(integer()) :: non_neg_integer()
  def count(user_id) do
    cache_key = {:count, user_id}

    Cachex.fetch(__MODULE__, cache_key, fn _key ->
      {:commit, {:cached, Repo.apply_with_replica(KeyValues, :count_key_values, [user_id])}}
    end)
    |> case do
      {:commit, {:cached, v}} -> v
      {:ok, {:cached, v}} -> v
    end
  end

  @doc """
  Returns the value for a key, or `nil` when it has none.

  Only keys the `KeyFilter` reports may exist reach the database on a miss; other misses return
  `nil` without a query or a cache entry.
  """
  @spec lookup(integer(), String.t()) :: map() | nil
  def lookup(user_id, key) do
    cache_key = {:lookup, [user_id, key]}

    Cachex.execute!(__MODULE__, &get_or_fetch(&1, cache_key, user_id, key))
    |> case do
      {:commit, {:cached, v}} -> v
      {:ok, {:cached, v}} -> v
      false -> nil
    end
  end

  @spec lookup(integer(), String.t(), KeyValues.prepared_accessor() | nil) :: term() | nil
  def lookup(user_id, key, nil), do: lookup(user_id, key)

  def lookup(user_id, key, {raw_path, _prepared} = accessor_path) when is_binary(raw_path) do
    whole_value = lookup(user_id, key)
    KeyValues.extract_value(whole_value, accessor_path)
  end

  def lookup(_user_id, _key, other) do
    raise ArgumentError,
          "expected accessor path to be nil or a prepared accessor, got: #{inspect(other)}"
  end

  defp get_or_fetch(worker, cache_key, user_id, key) do
    with {:ok, nil} <- Cachex.get(worker, cache_key),
         true <- KeyFilter.maybe_exists?(user_id, key) do
      Cachex.fetch(worker, cache_key, fn _key ->
        :telemetry.execute([:logflare, :key_values, :cache, :db_lookup], %{count: 1}, %{})
        whole_value = Repo.apply_with_replica(KeyValues, :lookup, [user_id, key])
        {:commit, {:cached, whole_value}}
      end)
    end
  end

  @doc """
  Records which key-values were recently in use so the next full warm can
  prioritise them.

  Usage is inferred from entries that entered this node's cache since the last
  run, excluding those loaded by the warmer itself. The signal is approximate:
  it captures that a key was needed, not how often it was read.

  Returns the number of `{user_id, key}` pairs whose usage was recorded.
  """
  @spec touch_recent_usages(DateTime.t()) :: {:ok, non_neg_integer()}
  def touch_recent_usages(now \\ DateTime.utc_now()) do
    query = Cachex.Query.build(where: {:>=, :modified, touch_cutoff(now)}, output: :key)

    __MODULE__
    |> Cachex.stream!(query)
    |> Stream.flat_map(fn
      {:lookup, [user_id, key]} -> [{user_id, key}]
      _ -> []
    end)
    |> Stream.chunk_every(@usage_touch_chunk)
    |> Enum.reduce(0, fn pairs, acc ->
      KeyValues.bump_usages(pairs, now)
      acc + length(pairs)
    end)
    |> then(&{:ok, &1})
  end

  defp touch_cutoff(now) do
    window_start = DateTime.to_unix(now, :millisecond) - @usage_touch_window

    case CacheWarmer.warmed_at() do
      nil -> window_start
      warmed_at -> max(window_start, DateTime.to_unix(warmed_at, :millisecond) + 1)
    end
  end

  @doc """
  Deletes the cached entries for a key. With `exists: true`, from a WAL insert or update, it first
  adds the key to the `KeyFilter`.
  """
  @impl ContextCache
  def bust_by(kw) do
    maybe_add_to_filter(kw[:user_id], kw[:key], kw[:exists])
    delete_keys(keys_to_bust(kw))
  end

  defp maybe_add_to_filter(user_id, key, true) when is_integer(user_id) and is_binary(key),
    do: KeyFilter.add(user_id, key)

  defp maybe_add_to_filter(_user_id, _key, _exists), do: :ok

  @impl ContextCache
  def keys_to_bust(kw) do
    user_id = Keyword.get(kw, :user_id)
    key = Keyword.get(kw, :key)

    entries = if user_id, do: [{:count, user_id}], else: []

    if user_id && key do
      [{:lookup, [user_id, key]} | entries]
    else
      entries
    end
  end
end
