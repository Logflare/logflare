defmodule Logflare.ContextCache.CacheBuster do
  @moduledoc """
    Monitors our Postgres replication log and busts the cache accordingly.
  """
  use GenServer

  alias Cainophile.Changes.DeletedRecord
  alias Cainophile.Changes.NewRecord
  alias Cainophile.Changes.Transaction
  alias Cainophile.Changes.UpdatedRecord
  alias Logflare.Alerting
  alias Logflare.Auth
  alias Logflare.Backends
  alias Logflare.Billing
  alias Logflare.ContextCache.CacheBusterWorker
  alias Logflare.Endpoints
  alias Logflare.EnrichmentRules
  alias Logflare.KeyValues
  alias Logflare.PubSub
  alias Logflare.QueryContext
  alias Logflare.Rules
  alias Logflare.SavedSearches
  alias Logflare.SourceSchemas
  alias Logflare.Sources
  alias Logflare.Sources.Catalog
  alias Logflare.TeamUsers
  alias Logflare.Users

  require Logger

  @source_catalog_fields ~w(name token user_id)

  def start_link(init_args) do
    GenServer.start_link(__MODULE__, init_args, name: __MODULE__)
  end

  def init(_state) do
    subscribe_to_transactions()
    {:ok, %{}}
  end

  def subscribe_to_transactions do
    Phoenix.PubSub.subscribe(PubSub, "wal_transactions")
  end

  @doc """
  Sets the Logger level for this process. It's started with level :error.

  To debug wal records set process to level :debug and each transaction will be logged.

  iex> Logflare.ContextCache.CacheBuster.set_log_level(:debug)
  """

  @spec set_log_level(Logger.level()) :: :ok
  def set_log_level(level) when is_atom(level) do
    GenServer.call(__MODULE__, {:put_level, level})
  end

  def handle_call({:put_level, level}, _from, state) do
    :ok = Logger.put_process_level(self(), level)

    {:reply, :ok, state}
  end

  def handle_info(%Transaction{changes: changes} = transaction, state) do
    Logger.debug("WAL record received from pubsub: #{inspect(transaction)}")

    for record <- changes,
        bust <- query_context_records(record) ++ List.wrap(handle_record(record)),
        bust != :noop do
      bust
    end
    |> tap(fn
      [] ->
        nil

      records ->
        :telemetry.execute([:logflare, :cache_buster, :to_bust], %{count: length(records)})

        CacheBusterWorker.cast_to_bust(
          records,
          backend_owner_ids(changes),
          rule_tree_backend_ids(changes)
        )
    end)

    {:noreply, state}
  end

  @spec query_context_records(struct()) :: [{module(), keyword()}]
  defp query_context_records(record) do
    case query_context_fields(record) do
      [] -> []
      fields -> [{QueryContext, fields}]
    end
  end

  defp query_context_fields(%DeletedRecord{relation: relation, old_record: record}) do
    query_context_fields(%{relation: relation, record: record})
  end

  defp query_context_fields(%UpdatedRecord{
         relation: {_schema, "backends"},
         record: %{"id" => id, "type" => type, "user_id" => owner_id},
         old_record: %{"type" => type, "user_id" => owner_id}
       })
       when is_binary(id) and is_binary(type) and is_binary(owner_id),
       do: [
         backend_id: String.to_integer(id),
         owner_id: String.to_integer(owner_id),
         keep_backend_type: true
       ]

  defp query_context_fields(%UpdatedRecord{
         relation: {_schema, "backends"},
         record: %{"id" => id, "user_id" => owner_id},
         old_record: %{"user_id" => old_owner_id}
       })
       when is_binary(id) and is_binary(owner_id) and is_binary(old_owner_id) do
    [
      backend_id: String.to_integer(id),
      owner_id: String.to_integer(owner_id),
      owner_id: String.to_integer(old_owner_id)
    ]
  end

  defp query_context_fields(%{relation: {_schema, "users"}, record: %{"id" => id}})
       when is_binary(id),
       do: [user_id: String.to_integer(id)]

  defp query_context_fields(%{
         relation: {_schema, "backends"},
         record: %{"id" => id, "user_id" => owner_id}
       })
       when is_binary(id) and is_binary(owner_id),
       do: [backend_id: String.to_integer(id), owner_id: String.to_integer(owner_id)]

  defp query_context_fields(%{relation: {_schema, "backends"}, record: %{"id" => id}})
       when is_binary(id),
       do: [backend_id: String.to_integer(id)]

  defp query_context_fields(_change), do: []

  defp backend_owner_ids(changes) do
    for change <- changes,
        user_id = backend_owner_id(change),
        is_integer(user_id),
        uniq: true,
        do: user_id
  end

  defp backend_owner_id(%UpdatedRecord{
         relation: {_schema, "backends"},
         record: %{"user_id" => user_id, "default_ingest" => "t"}
       })
       when is_binary(user_id),
       do: String.to_integer(user_id)

  defp backend_owner_id(%NewRecord{
         relation: {_schema, "backends"},
         record: %{"user_id" => user_id, "default_ingest" => "t"}
       })
       when is_binary(user_id),
       do: String.to_integer(user_id)

  defp backend_owner_id(_change), do: nil

  @spec rule_tree_backend_ids([struct()]) :: [pos_integer()]
  defp rule_tree_backend_ids(changes) do
    for change <- changes,
        backend_id = rule_tree_backend_id(change),
        is_integer(backend_id),
        uniq: true,
        do: backend_id
  end

  @spec rule_tree_backend_id(struct()) :: pos_integer() | nil
  defp rule_tree_backend_id(%UpdatedRecord{
         relation: {_schema, "backends"},
         record: %{"enabled" => enabled},
         old_record: %{"enabled" => enabled}
       })
       when enabled in ["t", "f"],
       do: nil

  defp rule_tree_backend_id(%UpdatedRecord{
         relation: {_schema, "backends"},
         record: %{"id" => id}
       })
       when is_binary(id),
       do: String.to_integer(id)

  defp rule_tree_backend_id(_change), do: nil

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "sources"},
         record: %{"id" => id, "user_id" => user_id} = record,
         old_record: old_record
       })
       when is_binary(id) and is_binary(user_id) do
    catalogs =
      if source_catalog_changed?(record, old_record),
        do: catalog_owners(Catalog, [record, old_record]),
        else: []

    [{Sources, String.to_integer(id)} | catalogs]
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "sources"},
         record: %{"id" => id}
       })
       when is_binary(id) do
    {Sources, String.to_integer(id)}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "rules"},
         record: record,
         old_record: old_record
       }) do
    {Rules, handle_rule_record(record) ++ handle_rule_record(old_record)}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "users"},
         record: %{"id" => id}
       })
       when is_binary(id) do
    user_id = String.to_integer(id)
    [{Users, user_id}, {Billing, [user_id: user_id]}]
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "billing_accounts"},
         record: %{"id" => id, "user_id" => user_id}
       })
       when is_binary(id) and is_binary(user_id) do
    {Billing, [id: String.to_integer(id), user_id: String.to_integer(user_id)]}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "plans"},
         record: %{"id" => id}
       })
       when is_binary(id) do
    {Billing, String.to_integer(id)}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "source_schemas"},
         record: %{"id" => id}
       })
       when is_binary(id) do
    {SourceSchemas, String.to_integer(id)}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "backends"},
         record: %{"id" => id}
       })
       when is_binary(id) do
    {Backends, String.to_integer(id)}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "team_users"},
         record: %{"id" => id}
       })
       when is_binary(id) do
    {TeamUsers, String.to_integer(id)}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "oauth_access_tokens"},
         record: %{"id" => id}
       })
       when is_binary(id) do
    {Auth, String.to_integer(id)}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "endpoint_queries"},
         record: %{"id" => id} = record,
         old_record: old_record
       })
       when is_binary(id) do
    [{Endpoints, String.to_integer(id)} | catalog_owners(Endpoints, [record, old_record])]
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "alert_queries"},
         record: %{"id" => id} = record,
         old_record: old_record
       })
       when is_binary(id) do
    [{Alerting, String.to_integer(id)} | catalog_owners(Alerting, [record, old_record])]
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "saved_searches"},
         record: %{"source_id" => source_id}
       }) do
    {SavedSearches, [source_id: String.to_integer(source_id)]}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "billing_accounts"},
         record: %{"user_id" => user_id}
       })
       when is_binary(user_id) do
    [
      {Billing, :not_found},
      {Billing, [user_id: String.to_integer(user_id)]}
    ]
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "endpoint_queries"},
         record: %{"id" => _id, "user_id" => user_id}
       })
       when is_binary(user_id) do
    [
      {Endpoints, :not_found},
      {Endpoints, [user_id: String.to_integer(user_id)]}
    ]
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "endpoint_queries"},
         record: %{"id" => _id}
       }) do
    # When new records are created they were previously cached as `nil` so we need to bust the :not_found keys
    {Endpoints, :not_found}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "saved_searches"},
         record: %{"source_id" => source_id}
       })
       when is_binary(source_id) do
    {SavedSearches, [source_id: String.to_integer(source_id)]}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "alert_queries"},
         record: %{"user_id" => user_id}
       })
       when is_binary(user_id) do
    {Alerting, [user_id: String.to_integer(user_id)]}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "source_schemas"},
         record: %{"id" => _id}
       }) do
    # When new records are created they were previously cached as `nil` so we need to bust the :not_found keys
    {SourceSchemas, :not_found}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "sources"},
         record: %{"id" => _id, "user_id" => user_id}
       })
       when is_binary(user_id) do
    # Bust both negative source lookups and the owner's cached catalog.
    [
      {Sources, :not_found},
      {Catalog, [user_id: String.to_integer(user_id)]}
    ]
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "rules"},
         record: record
       }) do
    {Rules, handle_rule_record(record)}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "users"},
         record: %{"id" => _id}
       }) do
    # When new records are created they were previously cached as `nil` so we need to bust the :not_found keys
    {Users, :not_found}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "backends"},
         record: %{"id" => _id}
       }) do
    # When new records are created they were previously cached as `nil` so we need to bust the :not_found keys
    {Backends, :not_found}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "team_users"},
         record: %{"id" => _id}
       }) do
    # When new records are created they were previously cached as `nil` so we need to bust the :not_found keys
    {TeamUsers, :not_found}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "oauth_access_tokens"},
         record: %{"id" => _id}
       }) do
    # When new records are created they were previously cached as `nil` so we need to bust the :not_found keys
    {Auth, :not_found}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "saved_searches"},
         record: %{"source_id" => source_id}
       }) do
    {SavedSearches, [source_id: String.to_integer(source_id)]}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "billing_accounts"},
         old_record: %{"id" => id}
       })
       when is_binary(id) do
    {Billing, [id: String.to_integer(id), billing_accounts: :changed]}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "plans"},
         old_record: %{"id" => id}
       })
       when is_binary(id) do
    {Billing, String.to_integer(id)}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "sources"},
         old_record: %{"id" => id, "user_id" => user_id}
       })
       when is_binary(id) and is_binary(user_id) do
    [
      {Sources, String.to_integer(id)},
      {Catalog, [user_id: String.to_integer(user_id)]}
    ]
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "sources"},
         old_record: %{"id" => id}
       })
       when is_binary(id) do
    {Sources, String.to_integer(id)}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "endpoint_queries"},
         old_record: %{"id" => id} = record
       })
       when is_binary(id) do
    [{Endpoints, String.to_integer(id)} | catalog_owners(Endpoints, [record])]
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "alert_queries"},
         old_record: %{"id" => id} = record
       })
       when is_binary(id) do
    [{Alerting, String.to_integer(id)} | catalog_owners(Alerting, [record])]
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "source_schemas"},
         old_record: %{"id" => id}
       })
       when is_binary(id) do
    {SourceSchemas, String.to_integer(id)}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "users"},
         old_record: %{"id" => id}
       })
       when is_binary(id) do
    user_id = String.to_integer(id)
    [{Users, user_id}, {Billing, [user_id: user_id]}]
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "backends"},
         old_record: %{"id" => id}
       })
       when is_binary(id) do
    {Backends, String.to_integer(id)}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "rules"},
         old_record: record
       }) do
    # Must do `alter table rules replica identity full` to get full records on deletes otherwise all fields are null
    {Rules, handle_rule_record(record)}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "team_users"},
         old_record: %{"id" => id}
       })
       when is_binary(id) do
    # Must do `alter table rules replica identity full` to get full records on deletes otherwise all fields are null
    {TeamUsers, String.to_integer(id)}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "oauth_access_tokens"},
         old_record: %{"id" => id}
       })
       when is_binary(id) do
    # Must do `alter table rules replica identity full` to get full records on deletes otherwise all fields are null
    {Auth, String.to_integer(id)}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "saved_searches"},
         old_record: %{"source_id" => source_id}
       }) do
    {SavedSearches, [source_id: String.to_integer(source_id)]}
  end

  defp handle_record(%UpdatedRecord{
         relation: {_schema, "key_values"},
         record: %{"user_id" => uid, "key" => key}
       })
       when is_binary(uid) and is_binary(key) do
    {KeyValues, [user_id: String.to_integer(uid), key: key, exists: true]}
  end

  defp handle_record(%NewRecord{
         relation: {_schema, "key_values"},
         record: %{"user_id" => uid, "key" => key}
       })
       when is_binary(uid) and is_binary(key) do
    {KeyValues, [user_id: String.to_integer(uid), key: key, exists: true]}
  end

  defp handle_record(%DeletedRecord{
         relation: {_schema, "key_values"},
         old_record: %{"user_id" => uid, "key" => key}
       })
       when is_binary(uid) and is_binary(key) do
    {KeyValues, [user_id: String.to_integer(uid), key: key]}
  end

  defp handle_record(%{relation: {_schema, "enrichment_rules"}} = change) do
    records = [Map.get(change, :record), Map.get(change, :old_record)]

    for %{"source_id" => <<source_id::binary>>} <- records, uniq: true do
      {EnrichmentRules, [source_id: String.to_integer(source_id)]}
    end
  end

  defp handle_record(_record) do
    :noop
  end

  @spec source_catalog_changed?(map(), term()) :: boolean()
  defp source_catalog_changed?(record, old_record) when is_map(old_record) do
    Enum.any?(@source_catalog_fields, fn field ->
      not Map.has_key?(record, field) or not Map.has_key?(old_record, field) or
        record[field] != old_record[field]
    end)
  end

  defp source_catalog_changed?(_record, _old_record), do: true

  defp catalog_owners(context, records) do
    records
    |> Enum.flat_map(fn
      %{"user_id" => user_id} when is_binary(user_id) -> [String.to_integer(user_id)]
      _record -> []
    end)
    |> Enum.uniq()
    |> Enum.map(&{context, [user_id: &1]})
  end

  def handle_rule_record(%{
        "id" => <<id::binary>>,
        "source_id" => <<sid::binary>>,
        "backend_id" => <<bid::binary>>
      }) do
    [
      id: String.to_integer(id),
      source_id: String.to_integer(sid),
      backend_id: String.to_integer(bid)
    ]
  end

  def handle_rule_record(%{"id" => <<id::binary>>, "backend_id" => <<bid::binary>>}) do
    [id: String.to_integer(id), backend_id: String.to_integer(bid)]
  end

  def handle_rule_record(%{"id" => <<id::binary>>, "source_id" => <<sid::binary>>}) do
    [id: String.to_integer(id), source_id: String.to_integer(sid)]
  end

  def handle_rule_record(%{"id" => <<id::binary>>}) do
    [id: String.to_integer(id)]
  end
end
