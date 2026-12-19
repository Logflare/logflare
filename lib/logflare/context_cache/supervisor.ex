defmodule Logflare.ContextCache.Supervisor do
  @moduledoc false

  use Supervisor

  alias Logflare.Alerting
  alias Logflare.Auth
  alias Logflare.Backends
  alias Logflare.Billing
  alias Logflare.ContextCache
  alias Logflare.ContextCache.CacheBuster
  alias Logflare.ContextCache.CacheBusterWorker
  alias Logflare.ContextCache.CatalogCache
  alias Logflare.ContextCache.ReplicationAdapter
  alias Logflare.ContextCache.Tombstones
  alias Logflare.Endpoints
  alias Logflare.EnrichmentRules
  alias Logflare.GenSingleton
  alias Logflare.KeyValues
  alias Logflare.Partners
  alias Logflare.QueryContext
  alias Logflare.RecordUsages
  alias Logflare.Repo
  alias Logflare.Repo.ConnectionOptions
  alias Logflare.Rules
  alias Logflare.SavedSearches
  alias Logflare.Sources
  alias Logflare.Sources.Catalog
  alias Logflare.SourceSchemas
  alias Logflare.SystemCache
  alias Logflare.TeamUsers
  alias Logflare.Users

  def start_link(_) do
    Supervisor.start_link(__MODULE__, [], name: __MODULE__)
  end

  @impl Supervisor
  def init(_) do
    Application.get_env(:logflare, :env)
    |> get_children()
    |> Supervisor.init(strategy: :one_for_one)
  end

  defp get_children(env) do
    caches = list_caches()

    maybe_transaction_broadcaster =
      if env != :test do
        ContextCache.TransactionBroadcaster
      end

    maybe_cainophile =
      if Application.get_env(:logflare, :enable_cainophile, true) do
        {GenSingleton, child_spec: cainophile_child_spec()}
      end

    maybe_busters =
      if env != :test do
        buster_specs()
      end

    caches ++
      [RecordUsages.Cache, RecordUsages.Writer] ++
      List.wrap(maybe_transaction_broadcaster) ++
      List.wrap(maybe_cainophile) ++
      List.wrap(maybe_busters)
  end

  def buster_specs do
    [
      CacheBusterWorker.supervisor_spec(),
      ContextCache.CacheBuster
    ]
  end

  def list_caches_with_metrics do
    [
      {TeamUsers.Cache, :team_users},
      {Partners.Cache, :partners},
      {Users.Cache, :users},
      {Backends.Cache, :backends},
      {QueryContext.Cache, :query_context},
      {Alerting.Cache, :alerting},
      {Sources.Cache, :sources},
      {CatalogCache, :catalog_generations},
      {Catalog.Cache, :source_catalog},
      {Billing.Cache, :billing},
      {SourceSchemas.Cache, :source_schemas},
      {Auth.Cache, :auth},
      {Endpoints.Cache, :endpoints},
      {Rules.Cache, :rules},
      {EnrichmentRules.Cache, :enrichment_rules},
      {KeyValues.Cache, :key_values},
      {SavedSearches.Cache, :saved_searches},
      {Tombstones.Cache, :context_cache_tombstones},
      {SystemCache, :system}
    ]
  end

  def list_caches do
    Enum.map(list_caches_with_metrics(), fn {cache, _} -> cache end)
  end

  @doc """
  Returns the publisher :via name used for syn registry.
  """
  def publisher_name do
    {:via, :syn, {:core, Logflare.PgPublisher}}
    # {:global, Logflare.PgPublisher}
  end

  defp cainophile_child_spec do
    cache_buster_config = Application.get_env(:logflare, CacheBuster, [])

    epgsql =
      ConnectionOptions.prepare_replication_epgsql(
        Application.get_env(:logflare, Repo, []),
        cache_buster_config[:db_url_options]
      )

    slot = cache_buster_config[:replication_slot]
    publications = cache_buster_config[:publications]

    %{
      id: Cainophile.Adapters.Postgres,
      restart: :permanent,
      type: :worker,
      start:
        {Cainophile.Adapters.Postgres, :start_link,
         [
           [
             register: publisher_name(),
             postgres_adapter: ReplicationAdapter,
             epgsql: epgsql,
             slot: slot,
             wal_position: {"0", "0"},
             publications: publications,
             flush_confirmation_interval: cache_buster_config[:flush_confirmation_interval]
           ]
         ]}
    }
  end
end
