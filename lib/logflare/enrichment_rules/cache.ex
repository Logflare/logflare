defmodule Logflare.EnrichmentRules.Cache do
  @moduledoc false

  use Logflare.ContextCache

  alias Logflare.Cache.CachexOps
  alias Logflare.ContextCache.CatalogCache
  alias Logflare.EnrichmentRules

  def child_spec(_) do
    CachexOps.child_spec(__MODULE__,
      limit: 100_000,
      ttl: to_timeout(hour: 1),
      purge_interval: to_timeout(minute: 5)
    )
  end

  @doc """
  Reads from the primary on a miss. A refill that started before a WAL bust is not served
  after it, so a node can't keep the rules from before a change.
  """
  @spec compiled_by_source_id(integer()) ::
          EnrichmentRules.compiled() | nil | CatalogCache.error()
  def compiled_by_source_id(source_id),
    do:
      CatalogCache.fetch(__MODULE__, {:compiled_by_source_id, [source_id]}, fn ->
        EnrichmentRules.compiled_by_source_id(source_id)
      end)

  @impl Logflare.ContextCache
  def keys_to_bust(kw) do
    entries = for {:source_id, source_id} <- kw, do: {:compiled_by_source_id, [source_id]}
    CatalogCache.keys_to_bust(__MODULE__, entries)
  end
end
