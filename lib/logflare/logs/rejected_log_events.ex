defmodule Logflare.Logs.RejectedLogEvents do
  @moduledoc """
  Handles and caches LogEvents that failed validation. To genereate a rejected log:
  `Logger.info("should be rejected", users_1: [%{id: "1"}, %{id: 1}] )`

  or

  ```
  curl -X "POST" "http://localhost:4000/logs/cloudflare" \
    -H 'Content-Type: application/json' \
    -H 'X-API-KEY: ZvQ2p6Rf-TbR' \
    -d $'{
      "metadata": {
        "users": [
          {"id": "1"},
          {"id": 1}
        ]
      },
      "event_message": "should be rejected",
      "source": "1a5c639d-1e1c-4e2f-ae24-60af0c10e654"
    }'
  ```
  """

  use Logflare.Cache

  import Logflare.Utils.Guards, only: [is_pos_integer: 1]

  alias Logflare.Cache.CachexOps
  alias Logflare.Sources.Source
  alias Logflare.LogEvent, as: LE
  alias Logflare.Sources

  @cache __MODULE__

  def child_spec(_) do
    CachexOps.child_spec(@cache,
      limit: 10_000,
      ttl: to_timeout(hour: 1),
      purge_interval: to_timeout(minute: 5)
    )
  end

  @spec get_by_source(Source.t()) :: list(LE.t())
  def get_by_source(%Source{token: token}) do
    get!(token)
    |> case do
      %{log_events: events} -> events
      other -> other
    end
  end

  def count(%Source{} = s) do
    count = Cachex.get!(@cache, counter_name(s.token))
    count || 0
  end

  def delete_by_source(%Source{token: token}) do
    results = query(token)

    for r <- results do
      {:ok, true} = Cachex.del(@cache, {token, r.id})
      Cachex.decr(@cache, counter_name(token))
    end

    {:ok, true}
  end

  @doc """
  Records a rejected event against its source. Best effort: an event whose source cannot
  be resolved, or a cache that will not take the write, is skipped rather than raised on,
  so recording never fails the caller's dispatch.
  """
  @spec ingest(LE.t()) :: :ok
  def ingest(%LE{source_id: source_id, valid: false, id: id} = le)
      when is_pos_integer(source_id) do
    with %Source{token: token} <- Sources.Cache.get_by_id(source_id),
         {:ok, _} <- Cachex.put(@cache, {token, id}, le) do
      Cachex.incr(@cache, counter_name(token))
    end

    :ok
  end

  def ingest(%LE{valid: false}), do: :ok

  def query(token) when is_atom(token) do
    filter = {:==, {:element, 1, :key}, {:const, token}}
    query = Cachex.Query.build(where: filter, output: :value)

    @cache
    |> Cachex.stream!(query)
    |> Enum.reverse()
    |> Enum.take(100)
  end

  @spec get!(atom) :: %{log_events: list(LE.t()), count: non_neg_integer}
  defp get!(key) do
    events = query(key)
    count = Cachex.get!(@cache, counter_name(key))

    case events do
      [] ->
        %{log_events: [], count: 0}

      events ->
        %{log_events: events, count: count || 0}
    end
  end

  defp counter_name(token) do
    "#{token}-count"
  end
end
