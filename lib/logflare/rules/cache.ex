defmodule Logflare.Rules.Cache do
  @moduledoc false

  use Logflare.ContextCache

  alias Logflare.Backends.Backend
  alias Logflare.Cache.CachexOps
  alias Logflare.ContextCache
  alias Logflare.Repo
  alias Logflare.Rules
  alias Logflare.Sources.Source
  alias Logflare.Sources.SourceRouter.RulesTree

  def child_spec(_) do
    CachexOps.child_spec(__MODULE__,
      limit: 100_000,
      ttl: to_timeout(hour: 1),
      purge_interval: to_timeout(minute: 5),
      warmer: Rules.CacheWarmer
    )
  end

  @spec list_rules(Source.t() | Backend.t()) :: [Rules.Rule.t()]
  def list_rules(%Source{id: source_id}), do: list_by_source_id(source_id)
  def list_rules(%Backend{id: backend_id}), do: list_by_backend_id(backend_id)

  def get_rule(id), do: apply_repo_fun(__ENV__.function, [id])

  @spec get_rules([Rules.Rule.id()]) :: [Rules.Rule.t() | nil | {:error, :database_unavailable}]
  def get_rules([]), do: []

  def get_rules(ids) do
    Cachex.execute!(__MODULE__, fn cache ->
      Enum.map(ids, &fetch_rule(cache, &1))
    end)
  end

  def list_by_source_id(id), do: apply_repo_fun(__ENV__.function, [id])
  def list_by_backend_id(id), do: apply_repo_fun(__ENV__.function, [id])

  @spec rules_tree_by_source_id(pos_integer()) ::
          RulesTree.t() | {:error, :database_unavailable}
  def rules_tree_by_source_id(id) do
    fetch({:rules_tree_by_source_id, [id]}, fn ->
      Repo.with_primary(fn -> Rules.rules_tree_by_source_id(id) end)
    end)
  end

  @impl ContextCache
  def keys_to_bust(kw) do
    Enum.flat_map(kw, fn
      {:id, id} ->
        [{:get_rule, [id]}]

      {:source_id, source_id} ->
        [{:list_by_source_id, [source_id]}, {:rules_tree_by_source_id, [source_id]}]

      {:backend_id, backend_id} ->
        [{:list_by_backend_id, [backend_id]}]
    end)
  end

  defp fetch_rule(cache, id) do
    CachexOps.fetch(cache, {:get_rule, [id]}, fn ->
      Repo.with_replica(fn -> Rules.get_rule(id) end)
    end)
  end

  defp apply_repo_fun(fun, args) do
    Logflare.ContextCache.apply_fun(Rules, fun, args)
  end
end
