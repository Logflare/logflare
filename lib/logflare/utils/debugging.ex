defmodule Logflare.Utils.Debugging do
  @moduledoc false

  alias Logflare.Backends
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Sources

  def list_counts(source_id) do
    :erpc.multicall(all_nodes(), __MODULE__, :list_counts_callback, [source_id], 5000)
  end

  def list_counts_callback(source_id) do
    key = queue_key(source_id)
    {Node.self(), IngestEventQueue.list_counts(key)}
  end

  def list_pending_counts(source_id) do
    :erpc.multicall(all_nodes(), __MODULE__, :list_pending_counts_callback, [source_id], 5000)
  end

  def list_pending_counts_callback(source_id) do
    key = queue_key(source_id)
    {Node.self(), IngestEventQueue.list_pending_counts(key)}
  end

  @spec queue_key(pos_integer()) :: Backends.ingest_queue_key()
  defp queue_key(source_id) do
    case Sources.Cache.get_by_id(source_id) do
      nil -> {source_id, nil}
      source -> Backends.system_default_ingest_queue_key(source)
    end
  end

  defp all_nodes, do: [Node.self() | Node.list()]
end
